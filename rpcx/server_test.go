package rpcx_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/rpcx"
)

type verifier struct{}

func (verifier) Verify(_ context.Context, raw string) (auth.Principal, error) {
	if raw != "good" {
		return auth.Principal{}, auth.ErrInvalidToken
	}
	return auth.Principal{ActorID: uuid.New(), TenantID: uuid.New(), Permissions: map[string]struct{}{"echo.say": {}}}, nil
}

const (
	say      = "/test.v1.Echo/Say"
	wait     = "/test.v1.Echo/Wait"
	noPolicy = "/test.v1.Echo/Forgotten"
)

func unary(fn func(ctx context.Context, in string) (string, error)) connect.ServerFunc {
	return func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		var req wrapperspb.StringValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		out, err := fn(ctx, req.Value)
		if err != nil {
			return err
		}
		return stream.Send(wrapperspb.String(out))
	}
}

func newServer(t *testing.T, policies rpcx.Policies) *httptest.Server {
	t.Helper()
	return newDrainableServer(t, policies, make(chan struct{}))
}

func newDrainableServer(t *testing.T, policies rpcx.Policies, drain chan struct{}) *httptest.Server {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	srv := connect.NewServer(rpcx.Errors(logger), rpcx.Guard(verifier{}, policies, logger))
	srv.Register(
		connect.Method{Spec: connect.Spec{Procedure: say, StreamType: connect.StreamTypeUnary}, Handler: unary(func(ctx context.Context, in string) (string, error) {
			switch in {
			case "missing":
				return "", apperr.NotFound("invoice not found")
			case "bad":
				return "", apperr.Invalid("invalid request", apperr.FieldViolation{Field: "currency", Description: "ISO code"})
			case "boom":
				return "", errors.New(`pq: relation "billing.secret" does not exist`)
			}
			p, _ := auth.PrincipalFromContext(ctx)
			return in + " from " + p.TenantID.String()[:4], nil
		})},
		connect.Method{Spec: connect.Spec{Procedure: wait, StreamType: connect.StreamTypeServer}, Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if err := stream.Send(wrapperspb.String("started")); err != nil {
				return err
			}
			select { // a stream that never ends on its own
			case <-ctx.Done():
				return ctx.Err()
			case <-rpcx.Draining(ctx):
				return connect.NewError(connect.CodeUnavailable, "server draining")
			}
		}},
		connect.Method{Spec: connect.Spec{Procedure: noPolicy, StreamType: connect.StreamTypeUnary}, Handler: unary(func(context.Context, string) (string, error) { return "leak", nil })},
	)
	r := chi.NewRouter()
	rpcx.Mount(r, srv, rpcx.MountOptions{MaxMessageBytes: 1 << 20, MaxStreamDuration: 300 * time.Millisecond, Draining: drain})
	ts := httptest.NewServer(r)
	t.Cleanup(ts.Close)
	return ts
}

// call posts JSON the way a browser's Connect client does.
func call(t *testing.T, ts *httptest.Server, procedure, token, body string) (int, map[string]any, string) {
	t.Helper()
	req, _ := http.NewRequest("POST", ts.URL+procedure, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, _ := io.ReadAll(res.Body)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	return res.StatusCode, m, string(raw)
}

func TestConnectEndToEnd(t *testing.T) {
	ts := newServer(t, rpcx.Policies{say: auth.Require("echo.say"), wait: auth.Authenticated()})

	if code, m, _ := call(t, ts, say, "", `"hi"`); code != 401 || m["code"] != "unauthenticated" {
		t.Errorf("no token: %d %v", code, m)
	}
	if code, m, _ := call(t, ts, say, "forged", `"hi"`); code != 401 || m["code"] != "unauthenticated" {
		t.Errorf("bad token: %d %v", code, m)
	}
	if code, _, raw := call(t, ts, say, "good", `"hi"`); code != 200 || !strings.HasPrefix(raw, `"hi from `) {
		t.Errorf("ok call: %d %s", code, raw)
	}
	if code, m, _ := call(t, ts, say, "good", `"missing"`); code != 404 || m["code"] != "not_found" || m["message"] != "invoice not found" {
		t.Errorf("not found: %d %v", code, m)
	}
	if code, m, _ := call(t, ts, say, "good", `"bad"`); code != 400 || m["code"] != "invalid_argument" || m["details"] == nil {
		t.Errorf("field violations: %d %v", code, m)
	}
	if code, m, raw := call(t, ts, say, "good", `"boom"`); code != 500 || m["code"] != "internal" || strings.Contains(raw, "billing.secret") {
		t.Errorf("internal error leaked or unmapped: %d %s", code, raw)
	}
	if code, m, _ := call(t, ts, noPolicy, "good", `"x"`); code != 403 || m["code"] != "permission_denied" {
		t.Errorf("procedure without a policy: %d %v", code, m)
	}
}

func TestStreamsEndAtTheirMaximumDuration(t *testing.T) {
	ts := newServer(t, rpcx.Policies{say: auth.Require("echo.say"), wait: auth.Authenticated()})
	req, _ := http.NewRequest("POST", ts.URL+wait, strings.NewReader("\x00\x00\x00\x00\x04\"go\""))
	req.Header.Set("Content-Type", "application/connect+json")
	req.Header.Set("Authorization", "Bearer good")
	start := time.Now()
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(res.Body) // returns when the server ends the stream
	_ = res.Body.Close()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("stream ran %s; the 300ms bound was not applied", elapsed)
	}
	if !strings.Contains(string(raw), "started") || !strings.Contains(string(raw), "deadline_exceeded") {
		t.Fatalf("stream body = %q", raw)
	}
}

func TestCheckPolicies(t *testing.T) {
	srv := connect.NewServer()
	srv.Register(
		connect.Method{Spec: connect.Spec{Procedure: say}, Handler: unary(nil)},
		connect.Method{Spec: connect.Spec{Procedure: noPolicy}, Handler: unary(nil)},
	)
	err := rpcx.CheckPolicies(srv, rpcx.Policies{say: auth.Public()})
	if err == nil || !strings.Contains(err.Error(), noPolicy) {
		t.Fatalf("got %v, want the forgotten procedure named", err)
	}
	if err := rpcx.CheckPolicies(srv, rpcx.Policies{say: auth.Public(), noPolicy: auth.Authenticated()}); err != nil {
		t.Fatal(err)
	}
}

func TestStreamsEndWhenTheServerDrains(t *testing.T) {
	drain := make(chan struct{})
	ts := newDrainableServer(t, rpcx.Policies{say: auth.Require("echo.say"), wait: auth.Authenticated()}, drain)
	req, _ := http.NewRequest("POST", ts.URL+wait, strings.NewReader("\x00\x00\x00\x00\x04\"go\""))
	req.Header.Set("Content-Type", "application/connect+json")
	req.Header.Set("Authorization", "Bearer good")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	close(drain) // shutdown starts while the stream is open
	raw, _ := io.ReadAll(res.Body)
	if !strings.Contains(string(raw), "unavailable") || !strings.Contains(string(raw), "server draining") {
		t.Fatalf("stream body = %q, want it ended with unavailable", raw)
	}
}

func TestDrainingOutsideAnRPCNeverFires(t *testing.T) {
	if rpcx.Draining(context.Background()) != nil {
		t.Fatal("Draining outside an RPC must be nil")
	}
}
