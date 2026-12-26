package kagent_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// Each namespace's agents see that namespace's invoker, and a minted token is reused.
func TestInvokerTokensMintOneIdentityPerNamespace(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{})
	require.NoError(t, err)
	ctx := context.Background()
	for _, ns := range []string{"team-a", "team-b"} {
		require.NoError(t, kube.Create(ctx, &corev1.Namespace{Name: ns}))
		require.NoError(t, kube.Create(ctx, &corev1.ServiceAccount{Namespace: ns, Name: "invoker"}))
	}

	tokens := &kagent.InvokerTokens{Kube: kube, ServiceAccount: "invoker", Audience: "kagent-invocation"}
	for _, ns := range []string{"team-a", "team-b"} {
		token, err := tokens.Token(ctx, ns, "")
		require.NoError(t, err)
		review := &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: []string{"kagent-invocation"}}}
		require.NoError(t, kube.Create(ctx, review))
		require.True(t, review.Status.Authenticated, review.Status.Error)
		require.Equal(t, "system:serviceaccount:"+ns+":invoker", review.Status.User.Username)

		again, err := tokens.Token(ctx, ns, "")
		require.NoError(t, err)
		require.Equal(t, token, again, "a fresh token is reused, not minted per call")
	}

	_, err = tokens.Token(ctx, "team-c", "")
	require.ErrorContains(t, err, "team-c/invoker")
}

// A token is refreshed before the expiry the API server granted, which can be shorter than
// the hour the worker asks for, so kagent never sees an expired token.
func TestInvokerTokensRefreshBeforeTheGrantedExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		minted := 0
		kube := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
			SubResourceCreate: func(_ context.Context, _ ctrlclient.Client, _ string, _, sub ctrlclient.Object, _ ...ctrlclient.SubResourceCreateOption) error {
				minted++
				sub.(*authenticationv1.TokenRequest).Status = authenticationv1.TokenRequestStatus{
					Token:               fmt.Sprint("token-", minted),
					ExpirationTimestamp: metav1.NewTime(time.Now().Add(10 * time.Minute)),
				}
				return nil
			},
		})
		tokens := &kagent.InvokerTokens{Kube: kube, ServiceAccount: "invoker", Audience: "kagent-invocation"}
		token := func() string {
			t.Helper()
			token, err := tokens.Token(t.Context(), "team-a", "")
			require.NoError(t, err)
			return token
		}

		require.Equal(t, "token-1", token())
		time.Sleep(7 * time.Minute)
		require.Equal(t, "token-1", token(), "a token is reused for most of its life")
		time.Sleep(2 * time.Minute)
		require.Equal(t, "token-2", token(), "a token is replaced before it expires")
	})
}

// An API server whose clock runs ahead grants an expiry that looks later than it is, so a
// token is still refreshed within the hour the worker asked for.
func TestInvokerTokensRefreshWithinTheRequestedLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		minted := 0
		kube := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
			SubResourceCreate: func(_ context.Context, _ ctrlclient.Client, _ string, _, sub ctrlclient.Object, _ ...ctrlclient.SubResourceCreateOption) error {
				minted++
				sub.(*authenticationv1.TokenRequest).Status = authenticationv1.TokenRequestStatus{
					Token:               fmt.Sprint("token-", minted),
					ExpirationTimestamp: metav1.NewTime(time.Now().Add(time.Hour + 20*time.Minute)),
				}
				return nil
			},
		})
		tokens := &kagent.InvokerTokens{Kube: kube, ServiceAccount: "invoker", Audience: "kagent-invocation"}
		token := func() string {
			t.Helper()
			token, err := tokens.Token(t.Context(), "team-a", "")
			require.NoError(t, err)
			return token
		}

		require.Equal(t, "token-1", token())
		time.Sleep(50 * time.Minute)
		require.Equal(t, "token-2", token(), "a token is replaced before the hour it really lasts")
	})
}

// A slow mint for one namespace holds up only that namespace's callers.
func TestInvokerTokensSlowMintBlocksOnlyItsNamespace(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(release) })
	tokens := &kagent.InvokerTokens{Kube: tokenClient(func(namespace string) (string, error) {
		if namespace == "team-a" {
			close(entered)
			<-release
		}
		return "token-" + namespace, nil
	}), ServiceAccount: "invoker", Audience: "kagent-invocation"}

	go func() { _, _ = tokens.Token(t.Context(), "team-a", "") }()
	<-entered
	for _, lookup := range []string{"fresh", "cached"} {
		done := make(chan string, 1)
		go func() {
			token, _ := tokens.Token(t.Context(), "team-b", "")
			done <- token
		}()
		select {
		case token := <-done:
			require.Equal(t, "token-team-b", token, lookup)
		case <-time.After(5 * time.Second):
			t.Fatalf("a %s lookup for team-b waited on team-a's mint", lookup)
		}
	}
}

// Callers for one namespace that arrive during a mint share it instead of each minting.
func TestInvokerTokensShareAMintPerNamespace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var minted atomic.Int32
		release := make(chan struct{})
		tokens := &kagent.InvokerTokens{Kube: tokenClient(func(string) (string, error) {
			n := minted.Add(1)
			<-release
			return fmt.Sprint("token-", n), nil
		}), ServiceAccount: "invoker", Audience: "kagent-invocation"}

		const callers = 5
		results := make(chan string, callers)
		for range callers {
			go func() {
				token, _ := tokens.Token(t.Context(), "team-a", "")
				results <- token
			}()
		}
		synctest.Wait()
		mints := minted.Load()
		close(release)
		require.EqualValues(t, 1, mints, "concurrent callers mint once")
		for range callers {
			require.Equal(t, "token-1", <-results)
		}
	})
}

// A failed mint is not remembered, so the next call asks the API server again.
func TestInvokerTokensRetryAFailedMint(t *testing.T) {
	minted := 0
	tokens := &kagent.InvokerTokens{Kube: tokenClient(func(string) (string, error) {
		minted++
		if minted == 1 {
			return "", errors.New("apiserver unavailable")
		}
		return "token", nil
	}), ServiceAccount: "invoker", Audience: "kagent-invocation"}

	_, err := tokens.Token(t.Context(), "team-a", "")
	require.ErrorContains(t, err, "apiserver unavailable")
	token, err := tokens.Token(t.Context(), "team-a", "")
	require.NoError(t, err)
	require.Equal(t, "token", token)
}

// kagent refuses the invoker's token once its ServiceAccount was deleted and made again. The
// next call mints another token and is sent once more with it. While kagent refuses every
// token, a namespace gets one more token a minute, however many calls it makes, and other
// namespaces keep theirs.
func TestARefusedInvokerTokenIsReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		minted := map[string]int{}
		live, sent := []string{"team-a-1", "team-b-1"}, 0
		c := invokerClient(live, &sent, func(ns string) (string, error) {
			minted[ns]++
			return fmt.Sprintf("%s-%d", ns, minted[ns]), nil
		})
		get := func(ns string) error {
			_, err := c.GetTask(t.Context(), ns, "coder", "t")
			return err
		}
		require.NoError(t, get("team-a"))
		require.NoError(t, get("team-b"))

		live[0], sent = "team-a-2", 0
		require.NoError(t, get("team-a"), "the first call after the change")
		require.Equal(t, 2, sent, "sent with the dead token, then with the new one")
		require.NoError(t, get("team-a"))
		require.Equal(t, 3, sent, "the new token is cached")

		live[0] = "none"
		time.Sleep(time.Minute)
		for range 5 {
			require.True(t, kagent.Refused(get("team-a")))
		}
		require.Equal(t, 9, sent, "one of five refused calls is sent again")
		require.Equal(t, 3, minted["team-a"])
		time.Sleep(time.Minute)
		live[0] = "team-a-4"
		require.NoError(t, get("team-a"), "a minute later")

		require.NoError(t, get("team-b"))
		require.Equal(t, 1, minted["team-b"], "team-a's refusals leave team-b's token alone")
		live[1] = "team-b-2"
		require.NoError(t, get("team-b"), "team-b's token is replaced in the same minute as team-a's")
	})
}

// A lost connection, a 502 or a JSON-RPC error can come after an agent got the call, so a second
// send could start a second task.
func TestACallThatAnAgentMayHaveIsNotSentAgain(t *testing.T) {
	for name, answer := range map[string]func(http.ResponseWriter) error{
		"lost connection": func(http.ResponseWriter) error { return io.ErrUnexpectedEOF },
		"bad gateway": func(w http.ResponseWriter) error {
			http.Error(w, "Bad Gateway", http.StatusBadGateway)
			return nil
		},
		"JSON-RPC error": func(w http.ResponseWriter) error {
			_, err := fmt.Fprint(w, `{"error":{"code":-32603,"message":"internal error"}}`)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			minted, sent := 0, 0
			c := invokerClient(nil, &sent, func(string) (string, error) {
				minted++
				return fmt.Sprint("token-", minted), nil
			})
			c.HTTP.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
				sent++
				w := httptest.NewRecorder()
				if err := answer(w); err != nil {
					return nil, err
				}
				return w.Result(), nil
			})
			_, err := c.GetTask(t.Context(), "team-a", "coder", "t")
			require.Error(t, err)
			require.Equal(t, []int{1, 1}, []int{minted, sent})
		})
	}
}

// A mint goes on without its callers, so it needs an end of its own when the API server never
// answers.
func TestAMintThatGetsNoAnswerEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tokens := &kagent.InvokerTokens{Kube: interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
			SubResourceCreate: func(ctx context.Context, _ ctrlclient.Client, _ string, _, _ ctrlclient.Object, _ ...ctrlclient.SubResourceCreateOption) error {
				<-ctx.Done()
				return ctx.Err()
			},
		}), ServiceAccount: "invoker", Audience: "kagent-invocation"}
		_, err := tokens.Token(t.Context(), "team-a", "")
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

// A 403 is about what the caller may do, so another token for the same caller won't help.
func TestAForbiddenCallKeepsTheToken(t *testing.T) {
	minted, sent := 0, 0
	c := invokerClient(nil, &sent, func(string) (string, error) {
		minted++
		return "token", nil
	})
	c.HTTP.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		sent++
		w := httptest.NewRecorder()
		http.Error(w, "Forbidden", http.StatusForbidden)
		return w.Result(), nil
	})
	_, err := c.GetTask(t.Context(), "team-a", "coder", "t")
	require.True(t, kagent.Refused(err))
	require.Equal(t, []int{1, 1}, []int{minted, sent})
}

// A refused token whose replacement can't be minted is still a refusal, so the engine knows
// that no task was created. The next call mints again.
func TestARefusedInvokerTokenWithNoReplacement(t *testing.T) {
	var mintErr error
	live, sent, n := []string{"token-1"}, 0, 0
	c := invokerClient(live, &sent, func(string) (string, error) {
		if mintErr != nil {
			return "", mintErr
		}
		n++
		return fmt.Sprint("token-", n), nil
	})
	_, err := c.GetTask(t.Context(), "team-a", "coder", "t")
	require.NoError(t, err)
	live[0], mintErr = "token-2", errors.New("no such ServiceAccount")
	_, err = c.GetTask(t.Context(), "team-a", "coder", "t")
	require.True(t, kagent.Refused(err), err)
	require.ErrorContains(t, err, "no such ServiceAccount")
	mintErr = nil
	_, err = c.GetTask(t.Context(), "team-a", "coder", "t")
	require.NoError(t, err)
}

// Callers that kagent refuses at once with one token share the mint of the next, and a
// caller that got its refusal late takes the token that replaced it.
func TestCallersWithOneRefusedTokenShareItsReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var minted atomic.Int32
		tokens := &kagent.InvokerTokens{Kube: tokenClient(func(string) (string, error) {
			n := minted.Add(1)
			time.Sleep(time.Second)
			return fmt.Sprint("token-", n), nil
		}), ServiceAccount: "invoker", Audience: "kagent-invocation"}
		_, err := tokens.Token(t.Context(), "team-a", "")
		require.NoError(t, err)
		results := make(chan string, 5)
		for i := range 5 {
			go func() {
				if i == 4 {
					time.Sleep(time.Hour / 2)
				}
				token, _ := tokens.Token(t.Context(), "team-a", "token-1")
				results <- token
			}()
		}
		for range 5 {
			require.Equal(t, "token-2", <-results)
		}
		require.EqualValues(t, 2, minted.Load())
	})
}

// The caller that starts a shared mint is cancelled. It returns at once, and the others
// still get the token.
func TestACancelledCallerLeavesTheMintToTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kube := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
			SubResourceCreate: func(ctx context.Context, _ ctrlclient.Client, _ string, _, sub ctrlclient.Object, _ ...ctrlclient.SubResourceCreateOption) error {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Second):
				}
				sub.(*authenticationv1.TokenRequest).Status = authenticationv1.TokenRequestStatus{Token: "token", ExpirationTimestamp: metav1.NewTime(time.Now().Add(time.Hour))}
				return nil
			},
		})
		tokens := &kagent.InvokerTokens{Kube: kube, ServiceAccount: "invoker", Audience: "kagent-invocation"}
		first, cancel := context.WithCancel(t.Context())
		start, ended := time.Now(), make(chan error, 1)
		go func() {
			_, err := tokens.Token(first, "team-a", "")
			ended <- err
		}()
		synctest.Wait()
		time.AfterFunc(time.Second, cancel)
		token, err := tokens.Token(t.Context(), "team-a", "")
		require.NoError(t, err)
		require.Equal(t, "token", token)
		require.ErrorIs(t, <-ended, context.Canceled)
		require.Equal(t, 10*time.Second, time.Since(start), "one mint served both")
	})
}

// roundTrip answers a request without a network, which a synctest bubble can't wait on.
type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// invokerClient is a client whose kagent accepts only the tokens in live, and counts in sent
// what it gets. mint answers each TokenRequest.
func invokerClient(live []string, sent *int, mint func(namespace string) (string, error)) *kagent.Client {
	return &kagent.Client{
		BaseURL: "http://kagent",
		Tokens:  &kagent.InvokerTokens{Kube: tokenClient(mint), ServiceAccount: "invoker", Audience: "kagent-invocation"},
		HTTP: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			*sent++
			w := httptest.NewRecorder()
			if !slices.Contains(live, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")) {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
			} else {
				fmt.Fprint(w, `{"result":{"id":"t"}}`)
			}
			return w.Result(), nil
		})},
	}
}

// tokenClient answers each TokenRequest with mint's result for the ServiceAccount's
// namespace, valid for an hour.
func tokenClient(mint func(namespace string) (string, error)) ctrlclient.Client {
	return interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
		SubResourceCreate: func(_ context.Context, _ ctrlclient.Client, _ string, obj, sub ctrlclient.Object, _ ...ctrlclient.SubResourceCreateOption) error {
			token, err := mint(obj.GetNamespace())
			if err != nil {
				return err
			}
			sub.(*authenticationv1.TokenRequest).Status = authenticationv1.TokenRequestStatus{
				Token:               token,
				ExpirationTimestamp: metav1.NewTime(time.Now().Add(time.Hour)),
			}
			return nil
		},
	})
}
