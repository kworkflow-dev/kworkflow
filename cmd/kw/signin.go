package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

// signIn gets the ID tokens of a person who signed in at an OIDC provider. The person enters a code in a
// browser on any device, and kw keeps a refresh token to renew the ID token with.
type signIn struct {
	path     string // of the savedSignIn
	issuer   string
	config   oauth2.Config
	verifier *oidc.IDTokenVerifier
	http     *http.Client

	mu      sync.Mutex
	idToken string
	expiry  time.Time
}

// savedSignIn names the provider and the client, because another one can't use the refresh token.
type savedSignIn struct {
	Issuer       string `json:"issuer"`
	ClientID     string `json:"clientID"`
	RefreshToken string `json:"refreshToken"`
}

const (
	// renewBefore leaves a request the time to arrive before its token expires.
	renewBefore = time.Minute
	// codeLasts is for a provider that doesn't say how long its code works.
	codeLasts = 10 * time.Minute
)

var errSignedOut = errors.New("your sign-in ended. Sign in with kw in another terminal, and this one goes on. Or copy what you typed, quit, and start kw again")

func newSignIn(issuer, clientID, path string) (*signIn, error) {
	u, err := url.Parse(issuer)
	if err != nil {
		return nil, fmt.Errorf("read the OIDC provider's address: %w", err)
	}
	if u.Host == "" || !private(u) {
		return nil, fmt.Errorf("the OIDC provider's address must be an https URL, not %q", issuer)
	}
	if clientID == "" {
		return nil, errors.New("name kw's client at the OIDC provider, with -oidc-client-id or KWORKFLOW_OIDC_CLIENT_ID")
	}
	return &signIn{path: path, issuer: issuer, config: oauth2.Config{ClientID: clientID}, http: &http.Client{
		Timeout: requestTimeout,
		// A 307 would send the refresh token on to another address.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("the OIDC provider sent a redirect. Use the issuer exactly as its discovery document has it")
		},
	}}, nil
}

// start continues the saved sign-in, or tells the person on out how to sign in and waits for it.
func (s *signIn) start(ctx context.Context, out io.Writer) error {
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, s.http), s.issuer)
	if err != nil {
		return fmt.Errorf("reach the OIDC provider. Start kw again later, or use a token: %w", err)
	}
	var offered struct {
		Scopes []string `json:"scopes_supported"`
	}
	if err := provider.Claims(&offered); err != nil {
		return fmt.Errorf("read what the OIDC provider offers: %w", err)
	}
	s.verifier = provider.Verifier(&oidc.Config{ClientID: s.config.ClientID})
	s.config.Endpoint = provider.Endpoint()
	s.config.Endpoint.AuthStyle = oauth2.AuthStyleInParams
	for _, endpoint := range []string{s.config.Endpoint.TokenURL, s.config.Endpoint.DeviceAuthURL} {
		if u, err := url.Parse(endpoint); err != nil || endpoint != "" && !private(u) {
			return fmt.Errorf("the OIDC provider names an address that isn't https: %q", endpoint)
		}
	}
	s.config.Scopes = slices.DeleteFunc([]string{oidc.ScopeOpenID, "profile", "email", "groups", oidc.ScopeOfflineAccess}, func(scope string) bool {
		return len(offered.Scopes) > 0 && !slices.Contains(offered.Scopes, scope)
	})
	if _, err := s.token(ctx); !errors.Is(err, errSignedOut) {
		return err
	}
	return s.ask(ctx, out)
}

func (s *signIn) ask(ctx context.Context, out io.Writer) error {
	if s.config.Endpoint.DeviceAuthURL == "" {
		return errors.New("the OIDC provider can't sign you in with a code. Use a token instead")
	}
	ctx = oidc.ClientContext(ctx, s.http)
	code, err := s.config.DeviceAuth(ctx)
	if err != nil {
		return fmt.Errorf("ask the OIDC provider for a code: %w", err)
	}
	if code.Expiry.IsZero() {
		code.Expiry = time.Now().Add(codeLasts)
	}
	fmt.Fprintf(out, "To sign in, open this page on any device:\n\n  %s\n\nand enter this code:\n\n  %s\n\n", oneLine(clean(code.VerificationURI)), oneLine(clean(code.UserCode)))
	token, err := s.wait(ctx, code)
	if err != nil {
		return err
	}
	f, err := s.open(ctx)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := s.save(f, token); err != nil {
		return err
	}
	return s.use(ctx, token)
}

// wait asks for the token until the person entered the code. A provider that doesn't answer doesn't end it
// (TestAPollThatFailsIsTriedAgain).
func (s *signIn) wait(ctx context.Context, code *oauth2.DeviceAuthResponse) (*oauth2.Token, error) {
	var failed error // the last poll that the provider didn't answer
	for {
		token, err := s.config.DeviceAccessToken(ctx, code)
		if err == nil {
			return token, nil
		}
		refused, _ := errors.AsType[*oauth2.RetrieveError](err)
		switch {
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case !time.Now().Before(code.Expiry) || refused != nil && refused.ErrorCode == "expired_token":
			if failed != nil {
				return nil, fmt.Errorf("the code ended, and the OIDC provider didn't always answer. Start kw again for a new one: %w", failed)
			}
			return nil, errors.New("nobody entered the code in time. Start kw again for a new one")
		case refused != nil && refused.ErrorCode == "access_denied":
			return nil, errors.New("the OIDC provider refused the sign-in. Ask who runs it whether you may use kw, or start kw again for a new code")
		case refused != nil && refused.Response.StatusCode < http.StatusInternalServerError && refused.Response.StatusCode != http.StatusTooManyRequests:
			return nil, fmt.Errorf("sign in: %w", err)
		}
		failed = err
		code.Interval = max(code.Interval, 1) * 2 // RFC 8628, section 3.5
	}
}

// token returns an ID token for the next request.
func (s *signIn) token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Until(s.expiry) > renewBefore {
		return s.idToken, nil
	}
	f, err := s.open(ctx)
	if err != nil {
		return "", err
	}
	defer f.Close()
	var saved savedSignIn
	if json.NewDecoder(f).Decode(&saved) != nil || saved.RefreshToken == "" || saved.Issuer != s.issuer || saved.ClientID != s.config.ClientID {
		return "", errSignedOut
	}
	ctx = oidc.ClientContext(ctx, s.http)
	token, err := s.config.TokenSource(ctx, &oauth2.Token{RefreshToken: saved.RefreshToken}).Token()
	if refused, ok := errors.AsType[*oauth2.RetrieveError](err); ok && refusedForGood(refused) {
		return "", errSignedOut
	}
	if err != nil {
		return "", fmt.Errorf("renew your sign-in: %w", err)
	}
	if err := s.save(f, token); err != nil {
		return "", err
	}
	if idToken(token) == "" { // A provider may leave it out of a renewal.
		return "", errSignedOut
	}
	if err := s.use(ctx, token); err != nil {
		return "", err
	}
	return s.idToken, nil
}

// refusedForGood is whether the same refresh token would be refused again. RFC 6749, section 5.2, has 400 and
// 401 for that. Some providers answer invalid_grant with another status.
func refusedForGood(r *oauth2.RetrieveError) bool {
	return r.ErrorCode == "invalid_grant" || r.Response.StatusCode == http.StatusBadRequest || r.Response.StatusCode == http.StatusUnauthorized
}

func idToken(t *oauth2.Token) string {
	raw, _ := t.Extra("id_token").(string)
	return raw
}

// open opens the saved sign-in and locks it until it is closed. A provider can end a sign-in when two
// programs use one refresh token, so each kw reads it, uses it and saves the next one under the lock
// (TestTwoProgramsShareASignIn).
func (s *signIn) open(ctx context.Context) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return nil, fmt.Errorf("make the folder for your sign-in: %w", err)
	}
	f, err := os.OpenFile(s.path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("kw must be able to read and write your sign-in: %w", err)
	}
	if err := lock(ctx, f); err != nil {
		f.Close()
		return nil, err
	}
	if err := onlyMine(f); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (s *signIn) save(f *os.File, token *oauth2.Token) error {
	b, err := json.Marshal(savedSignIn{Issuer: s.issuer, ClientID: s.config.ClientID, RefreshToken: token.RefreshToken})
	if err != nil {
		return err
	}
	_, err = f.WriteAt(b, 0)
	if err := cmp.Or(err, f.Truncate(int64(len(b)))); err != nil {
		return fmt.Errorf("save your sign-in: %w", err)
	}
	return nil
}

func (s *signIn) use(ctx context.Context, token *oauth2.Token) error {
	raw := idToken(token)
	if raw == "" {
		return errors.New("the OIDC provider sent no ID token, which kw signs in with")
	}
	id, err := s.verifier.Verify(ctx, raw)
	if _, expired := errors.AsType[*oidc.TokenExpiredError](err); expired {
		return fmt.Errorf("check this machine's clock, because the new ID token looks expired: %w", err)
	}
	if err != nil {
		return fmt.Errorf("check the OIDC provider's ID token: %w", err)
	}
	s.idToken, s.expiry = raw, id.Expiry
	return nil
}
