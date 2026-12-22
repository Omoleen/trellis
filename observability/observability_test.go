package observability_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/omoleen/trellis/observability"
)

// Init sets process-wide providers, so these tests run in sequence.

func initTo(t *testing.T, buf *bytes.Buffer, format string) *observability.Providers {
	t.Helper()
	p, err := observability.Init(context.Background(), observability.Config{
		ServiceName: "billing-api", Version: "1.2.3", InstanceID: "pod-a", Environment: "local",
		LogLevel: slog.LevelInfo, LogFormat: format, SampleRatio: 1, Output: buf,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func lastLine(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	var m map[string]any
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &m); err != nil {
		t.Fatalf("not JSON: %q", lines[len(lines)-1])
	}
	return m
}

func TestLogLinesCarryServiceTraceAndRequestAttrs(t *testing.T) {
	var buf bytes.Buffer
	p := initTo(t, &buf, "")
	ctx, span := otel.Tracer("t").Start(context.Background(), "op")
	defer span.End()
	ctx = observability.WithLogAttrs(ctx, slog.String("correlation_id", "req-1"))
	ctx = observability.WithLogAttrs(ctx, slog.String("tenant_id", "t-1"))
	p.Logger.InfoContext(ctx, "hello")

	line := lastLine(t, &buf)
	sc := trace.SpanContextFromContext(ctx)
	want := map[string]any{
		"msg": "hello", "service": "billing-api", "version": "1.2.3", "instance": "pod-a",
		"trace_id": sc.TraceID().String(), "span_id": sc.SpanID().String(),
		"correlation_id": "req-1", "tenant_id": "t-1",
	}
	for k, v := range want {
		if line[k] != v {
			t.Errorf("%s = %v, want %v", k, line[k], v)
		}
	}
	if slog.Default() != p.Logger {
		t.Error("Init did not make its logger the default")
	}
}

func TestLevelAndTextFormat(t *testing.T) {
	var buf bytes.Buffer
	p := initTo(t, &buf, "text")
	p.Logger.Debug("hidden")
	p.Logger.Info("shown", "k", "v")
	if strings.Contains(buf.String(), "hidden") {
		t.Error("debug line written at info level")
	}
	if !strings.Contains(buf.String(), "msg=shown") || !strings.Contains(buf.String(), "k=v") {
		t.Errorf("text format: %q", buf.String())
	}
}

func TestSecretsAreRedacted(t *testing.T) {
	var buf bytes.Buffer
	p := initTo(t, &buf, "")
	p.Logger.Info("login", "Authorization", "Bearer xyz", "password", "hunter2", "email", "a@b.c", "invoice_id", "inv-1")
	line := lastLine(t, &buf)
	for _, k := range []string{"Authorization", "password", "email"} {
		if line[k] != "[REDACTED]" {
			t.Errorf("%s = %v, want [REDACTED]", k, line[k])
		}
	}
	if line["invoice_id"] != "inv-1" {
		t.Errorf("non-secret attribute changed: %v", line["invoice_id"])
	}
	if strings.Contains(buf.String(), "hunter2") || strings.Contains(buf.String(), "xyz") {
		t.Error("secret value reached the log")
	}
}

func TestLoggerWithAttrsAndGroupsKeepsContextAttrs(t *testing.T) {
	var buf bytes.Buffer
	p := initTo(t, &buf, "")
	ctx := observability.WithLogAttrs(context.Background(), slog.String("correlation_id", "req-2"))
	p.Logger.With("component", "queue").WithGroup("job").InfoContext(ctx, "ran", "kind", "billing.x")
	line := lastLine(t, &buf)
	if line["component"] != "queue" {
		t.Errorf("With attrs lost: %v", line)
	}
	if job, _ := line["job"].(map[string]any); job["kind"] != "billing.x" || job["correlation_id"] != "req-2" {
		t.Errorf("group or context attrs lost: %v", line)
	}
}

func TestTraceparentRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	initTo(t, &buf, "")
	if got := observability.Traceparent(context.Background()); got != "" {
		t.Fatalf("traceparent without a span = %q", got)
	}
	ctx, span := otel.Tracer("t").Start(context.Background(), "enqueue")
	defer span.End()
	tp := observability.Traceparent(ctx)
	if !strings.HasPrefix(tp, "00-"+span.SpanContext().TraceID().String()+"-") {
		t.Fatalf("traceparent %q does not carry the trace", tp)
	}
	cont := observability.ContinueTrace(context.Background(), tp)
	if got := trace.SpanContextFromContext(cont).TraceID(); got != span.SpanContext().TraceID() {
		t.Fatalf("ContinueTrace trace %s, want %s", got, span.SpanContext().TraceID())
	}
	if ctx := context.Background(); observability.ContinueTrace(ctx, "") != ctx {
		t.Fatal("an empty traceparent must leave the context alone")
	}
}

func TestCorrelationID(t *testing.T) {
	if got := observability.CorrelationID(context.Background()); got != "" {
		t.Fatalf("empty context = %q", got)
	}
	if got := observability.CorrelationID(observability.WithCorrelationID(context.Background(), "req-3")); got != "req-3" {
		t.Fatalf("got %q", got)
	}
}

func TestExportBuildsOTLPExportersFromTheEnvironment(t *testing.T) {
	// Nothing listens here: exporters connect lazily, and Shutdown gives up
	// at its deadline rather than hanging.
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	var buf bytes.Buffer
	p, err := observability.Init(context.Background(), observability.Config{ServiceName: "t", Export: true, SampleRatio: 1, Output: &buf})
	if err != nil {
		t.Fatal(err)
	}
	_, span := otel.Tracer("t").Start(context.Background(), "op")
	span.End()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	_ = p.Shutdown(ctx) // an export error is expected: nothing is listening
	if time.Since(start) > 3*time.Second {
		t.Fatal("Shutdown did not respect its deadline")
	}
}
