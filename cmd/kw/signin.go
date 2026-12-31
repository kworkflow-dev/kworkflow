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

// renewBefore leaves a request the time to arrive before its token expires.
const renewBefore = time.Minute

var errSignedOut = errors.New("your sign-in ended. Quit kw and start it again to sign in")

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
	return &signIn{path: path, issuer: issuer, config: oauth2.Config{ClientID: clientID}, http: &http.Client{Timeout: requestTimeout}}, nil
}

// start continues the saved sign-in, or tells the person on out how to sign in and waits for it.
func (s *signIn) start(ctx context.Context, out io.Writer) error {
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, s.http), s.issuer)
	if err != nil {
		return fmt.Errorf("reach the OIDC provider: %w", err)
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
	fmt.Fprintf(out, "To sign in, open this page on any device:\n\n  %s\n\nand enter this code:\n\n  %s\n\n", clean(code.VerificationURI), clean(code.UserCode))
	token, err := s.config.DeviceAccessToken(ctx, code)
	if refused, ok := errors.AsType[*oauth2.RetrieveError](err); errors.Is(err, context.DeadlineExceeded) || ok && refused.ErrorCode == "expired_token" {
		return errors.New("nobody entered the code in time. Start kw again for a new one")
	}
	if err != nil {
		return fmt.Errorf("sign in: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.open()
	if err != nil {
		return err
	}
	defer f.Close()
	return s.keep(ctx, f, token)
}

// token returns an ID token for the next request.
func (s *signIn) token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Until(s.expiry) > renewBefore {
		return s.idToken, nil
	}
	f, err := s.open()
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
	if refused, ok := errors.AsType[*oauth2.RetrieveError](err); ok && refused.ErrorCode == "invalid_grant" {
		return "", errSignedOut
	}
	if err != nil {
		return "", fmt.Errorf("renew your sign-in: %w", err)
	}
	if err := s.keep(ctx, f, token); err != nil {
		return "", err
	}
	return s.idToken, nil
}

// open opens the saved sign-in and locks it until it is closed. A provider can end a sign-in when two
// programs use one refresh token, so each kw reads it, uses it and saves the next one under the lock
// (TestTwoProgramsShareASignIn).
func (s *signIn) open() (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return nil, fmt.Errorf("save your sign-in: %w", err)
	}
	f, err := os.OpenFile(s.path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open your sign-in: %w", err)
	}
	if err := cmp.Or(onlyMine(f), lock(f)); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (s *signIn) keep(ctx context.Context, f *os.File, token *oauth2.Token) error {
	b, err := json.Marshal(savedSignIn{Issuer: s.issuer, ClientID: s.config.ClientID, RefreshToken: token.RefreshToken})
	if err != nil {
		return err
	}
	if err := f.Truncate(0); err != nil {
		return fmt.Errorf("save your sign-in: %w", err)
	}
	if _, err := f.WriteAt(b, 0); err != nil {
		return fmt.Errorf("save your sign-in: %w", err)
	}
	raw, _ := token.Extra("id_token").(string)
	id, err := s.verifier.Verify(ctx, raw)
	if err != nil {
		return fmt.Errorf("check the OIDC provider's ID token: %w", err)
	}
	s.idToken, s.expiry = raw, id.Expiry
	return nil
}
