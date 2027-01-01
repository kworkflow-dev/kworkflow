package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
	path     string // of the refresh token
	issuer   string
	config   oauth2.Config
	verifier *oidc.IDTokenVerifier
	http     *http.Client

	mu      sync.Mutex
	idToken string
	expiry  time.Time
}

const (
	// renewBefore leaves a request the time to arrive before its token expires.
	renewBefore = time.Minute
	// codeLasts is for a provider that doesn't say how long its code works.
	codeLasts = 10 * time.Minute
)

const signInAgain = "Sign in with kw in another terminal, and this one goes on. Or copy what you typed, quit, and start kw again"

var (
	errSignedOut = errors.New("your sign-in ended. " + signInAgain)
	// errRefused is for an answer that doesn't say whether it refuses the sign-in or kw's client.
	errRefused = errors.New("the OIDC provider refused with status 401. " + signInAgain + ". If that doesn't help, ask who runs kworkflow")
	errClient  = errors.New("the OIDC provider refuses kw's client. Ask who runs kworkflow to check that client")
)

// newSignIn keeps the refresh token in dir, in a file for this provider and client. Another one can't use it.
func newSignIn(issuer, clientID, dir string) (*signIn, error) {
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
	name := sha256.Sum256([]byte(issuer + "\n" + clientID))
	return &signIn{path: filepath.Join(dir, fmt.Sprintf("sign-in-%x", name[:8])), issuer: issuer, config: oauth2.Config{ClientID: clientID}, http: &http.Client{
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
	if _, err := s.token(ctx); !errors.Is(err, errSignedOut) && !errors.Is(err, errRefused) {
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
	if token.RefreshToken == "" {
		return errors.New("the OIDC provider gave kw no refresh token, so you would have to sign in again and again. Let kw's client have one, often with the scope offline_access, or use a token")
	}
	f, err := s.lock(ctx)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := s.save(token); err != nil {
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
		case refused != nil && refused.ErrorCode == "invalid_client":
			return nil, errClient
		case refused != nil && refused.Response.StatusCode < http.StatusInternalServerError && refused.Response.StatusCode != http.StatusTooManyRequests:
			return nil, fmt.Errorf("sign in: %w", withoutSecrets(err))
		}
		failed = withoutSecrets(err)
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
	f, err := s.lock(ctx)
	if err != nil {
		return "", err
	}
	defer f.Close()
	refresh, err := s.saved()
	if err != nil {
		return "", err
	}
	if refresh == "" {
		return "", errSignedOut
	}
	ctx = oidc.ClientContext(ctx, s.http)
	token, err := s.config.TokenSource(ctx, &oauth2.Token{RefreshToken: refresh}).Token()
	if refused, ok := errors.AsType[*oauth2.RetrieveError](err); ok {
		switch {
		case refused.ErrorCode == "invalid_client":
			return "", errClient
		case refused.ErrorCode == "" && refused.Response.StatusCode == http.StatusUnauthorized:
			return "", errRefused
		case refusedForGood(refused):
			return "", errSignedOut
		}
		return "", fmt.Errorf("renew your sign-in: %w. Try again later", withoutSecrets(err))
	}
	if err != nil {
		return "", fmt.Errorf("renew your sign-in: %w", withoutSecrets(err))
	}
	if err := s.save(token); err != nil {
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

// withoutSecrets leaves out what a provider wrote in its answer to a token request, and the address that it
// redirects to. Both can repeat the refresh token or the device code.
func withoutSecrets(err error) error {
	if refused, ok := errors.AsType[*oauth2.RetrieveError](err); ok {
		return fmt.Errorf("the OIDC provider answered with status %d", refused.Response.StatusCode)
	}
	if u, ok := errors.AsType[*url.Error](err); ok {
		return u.Err
	}
	return err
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

// lock keeps other programs from the saved sign-in until the file is closed. A provider can end a sign-in
// when two programs use one refresh token, so each kw reads it, uses it and saves the next one under the
// lock (TestTwoProgramsShareASignIn). The lock has a file of its own, because save replaces the other one.
func (s *signIn) lock(ctx context.Context) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return nil, fmt.Errorf("make the folder for your sign-in: %w", err)
	}
	f, err := os.OpenFile(s.path+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("kw must be able to write in the folder of your sign-in: %w", err)
	}
	if err := lock(ctx, f); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// saved returns the refresh token, or nothing before the first sign-in.
func (s *signIn) saved() (string, error) {
	f, err := os.Open(s.path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read your sign-in: %w", err)
	}
	defer f.Close()
	if err := onlyMine(f); err != nil {
		return "", err
	}
	b, err := io.ReadAll(f)
	if err != nil {
		return "", fmt.Errorf("read your sign-in: %w", err)
	}
	return string(b), nil
}

// save replaces the file in one step, so a kw that is killed leaves no half-written one. The provider may
// already have ended the refresh token in the file by then, and the person signs in again.
func (s *signIn) save(token *oauth2.Token) error {
	next := s.path + ".new"
	err := os.Remove(next) // WriteFile would keep the mode of one that a killed kw left.
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		err = os.WriteFile(next, []byte(token.RefreshToken), 0o600)
	}
	if err == nil {
		err = os.Rename(next, s.path)
	}
	if err != nil {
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
