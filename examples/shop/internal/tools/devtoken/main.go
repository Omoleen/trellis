// Command devtoken prints an access token from the local OIDC issuer
// (mock-oauth2-server in deploy/docker-compose.yml) for curl or an HTTP
// client. Local only: it signs whatever claims it is given.
//
//	go run ./internal/tools/devtoken -tenant <uuid> -perms orders.orders.read,orders.orders.write
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
)

func main() {
	idp := flag.String("idp", "http://localhost:8090", "where the local issuer listens")
	host := flag.String("host", "", "the issuer's host as the API sees it (make up: idp:8080); empty: the -idp host")
	tenant := flag.String("tenant", "", "tenant_id claim (required)")
	perms := flag.String("perms", "", "comma-separated permissions")
	subject := flag.String("subject", "", "sub claim; a new UUID when empty")
	audience := flag.String("audience", "http://localhost:8080", "aud claim: the API_AUDIENCE")
	flag.Parse()
	tok, err := token(*idp, *host, *tenant, *perms, *subject, *audience)
	if err != nil {
		fmt.Fprintln(os.Stderr, "devtoken:", err)
		os.Exit(1)
	}
	fmt.Println(tok)
}

func token(idp, host, tenant, perms, subject, audience string) (string, error) {
	if _, err := uuid.Parse(tenant); err != nil {
		return "", errors.New("-tenant must be a UUID")
	}
	if subject == "" {
		subject = uuid.NewString()
	}
	permissions := []string{}
	for _, p := range strings.Split(perms, ",") {
		if p = strings.TrimSpace(p); p != "" {
			permissions = append(permissions, p)
		}
	}
	claims, err := json.Marshal(map[string]any{"tenant_id": tenant, "permissions": permissions, "aud": audience})
	if err != nil {
		return "", err
	}
	// The issuer's login form takes the subject and the claims; its answer
	// redirects with a code, which the token endpoint exchanges.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	do := func(path string, form url.Values) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, idp+path, strings.NewReader(form.Encode()))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if host != "" {
			req.Host = host // the issuer names itself after the Host it is asked on
		}
		return client.Do(req)
	}
	const redirect = "http://localhost/callback"
	res, err := do("/default/authorize?"+url.Values{
		"client_id": {"devtoken"}, "response_type": {"code"}, "redirect_uri": {redirect},
		"scope": {"openid"}, "state": {"devtoken"}, "nonce": {uuid.NewString()},
	}.Encode(), url.Values{"username": {subject}, "claims": {string(claims)}})
	if err != nil {
		return "", fmt.Errorf("is the local issuer running (make deps)? %w", err)
	}
	_ = res.Body.Close()
	loc, err := url.Parse(res.Header.Get("Location"))
	if err != nil || loc.Query().Get("code") == "" {
		return "", fmt.Errorf("login answered %s without a code", res.Status)
	}
	res, err = do("/default/token", url.Values{
		"grant_type": {"authorization_code"}, "code": {loc.Query().Get("code")},
		"client_id": {"devtoken"}, "client_secret": {"local"}, "redirect_uri": {redirect},
	})
	if err != nil {
		return "", err
	}
	defer func() { _ = res.Body.Close() }()
	var body struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil || body.AccessToken == "" {
		return "", fmt.Errorf("token endpoint answered %s", res.Status)
	}
	return body.AccessToken, nil
}
