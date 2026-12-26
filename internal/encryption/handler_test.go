package encryption_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/kworkflow-dev/kworkflow/internal/encryption"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const origin = "https://temporal.example.com"

func TestHandler(t *testing.T) {
	dir := ring(t, "k1", map[string][]byte{"k1": newKey()})
	codec, err := encryption.Load(dir, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ib := &inbox.Inbox{Logger: slog.New(slog.DiscardHandler), Tokens: inbox.Tokens{
		"alice-token": {User: "alice"}, "bob-token": {User: "bob", Groups: []string{"sre"}}, "carol-token": {User: "carol"},
	}}
	var audit bytes.Buffer
	handler := func(allow ir.Policy) http.Handler {
		authorize := func(r *http.Request) (string, error) { return ib.Authorize(r, allow) }
		return encryption.Handler(codec, authorize, origin, slog.New(slog.NewTextHandler(&audit, nil)))
	}
	h := handler(ir.Policy{Users: []string{"alice"}, Groups: []string{"sre"}})
	encrypted, err := load(t, dir).ToPayload(secret)
	if err != nil {
		t.Fatal(err)
	}
	body, err := protojson.Marshal(&commonpb.Payloads{Payloads: []*commonpb.Payload{encrypted}})
	if err != nil {
		t.Fatal(err)
	}
	call := func(h http.Handler, path string, body []byte, header ...string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		r.Header.Set("Origin", origin)
		r.Header.Set("Content-Type", "application/json")
		for i := 0; i < len(header); i += 2 {
			r.Header.Set(header[i], header[i+1])
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	plaintext := func(t *testing.T, w *httptest.ResponseRecorder) string {
		t.Helper()
		var out commonpb.Payloads
		if err := protojson.Unmarshal(w.Body.Bytes(), &out); err != nil || len(out.Payloads) != 1 {
			t.Fatalf("%d %v: %s", w.Code, err, w.Body)
		}
		var got string
		_ = converter.GetDefaultDataConverter().FromPayload(out.Payloads[0], &got)
		return got
	}

	t.Run("an unauthenticated caller is refused", func(t *testing.T) {
		for _, header := range [][]string{nil, {"Authorization", "Bearer wrong"}} {
			if w := call(h, "/codec/decode", body, header...); w.Code != http.StatusUnauthorized || strings.Contains(w.Body.String(), secret) {
				t.Errorf("%v: %d %s", header, w.Code, w.Body)
			}
		}
	})

	t.Run("a flood of refusals writes few lines", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			audit.Reset()
			h := handler(ir.Policy{})
			for range 200 {
				call(h, "/codec/decode", body)
			}
			if n := strings.Count(audit.String(), "codec refused"); n != 10 {
				t.Errorf("wrote %d lines, want 10", n)
			}
		})
	})

	t.Run("a caller outside the allow-list is forbidden, and the refusal is logged", func(t *testing.T) {
		audit.Reset()
		if w := call(h, "/codec/decode", body, "Authorization", "Bearer carol-token"); w.Code != http.StatusForbidden {
			t.Errorf("%d %s", w.Code, w.Body)
		}
		if !strings.Contains(audit.String(), "codec refused") {
			t.Errorf("the log lacks the refusal:\n%s", audit.String())
		}
	})

	t.Run("only POST is served", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/codec/decode", bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer alice-token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusMethodNotAllowed {
			t.Errorf("%d %s", w.Code, w.Body)
		}
	})

	t.Run("an empty allow-list forbids everyone", func(t *testing.T) {
		if w := call(handler(ir.Policy{}), "/codec/decode", body, "Authorization", "Bearer alice-token"); w.Code != http.StatusForbidden {
			t.Errorf("%d %s", w.Code, w.Body)
		}
	})

	t.Run("a listed user or group member gets the plaintext, and the call is logged", func(t *testing.T) {
		audit.Reset()
		for _, token := range []string{"alice-token", "bob-token"} {
			w := call(h, "/codec/decode", body, "Authorization", "Bearer "+token)
			if got := plaintext(t, w); got != secret {
				t.Errorf("%s: decoded %q", token, got)
			}
			if got := w.Header().Get("Access-Control-Allow-Origin"); got != origin {
				t.Errorf("%s: Access-Control-Allow-Origin = %q", token, got)
			}
		}
		for _, line := range []string{"user=alice path=/codec/decode payloads=1", "user=bob path=/codec/decode payloads=1"} {
			if !strings.Contains(audit.String(), line) {
				t.Errorf("the log lacks %q:\n%s", line, audit.String())
			}
		}
	})

	t.Run("the Temporal UI's ID token in Authorization-Extras identifies the caller", func(t *testing.T) {
		w := call(h, "/codec/decode", body, "Authorization", "Bearer an-access-token", "Authorization-Extras", "alice-token")
		if got := plaintext(t, w); got != secret {
			t.Errorf("decoded %q", got)
		}
	})

	t.Run("encode encrypts", func(t *testing.T) {
		plain, err := converter.GetDefaultDataConverter().ToPayload(secret)
		if err != nil {
			t.Fatal(err)
		}
		in, err := protojson.Marshal(&commonpb.Payloads{Payloads: []*commonpb.Payload{plain}})
		if err != nil {
			t.Fatal(err)
		}
		w := call(h, "/codec/encode", in, "Authorization", "Bearer alice-token")
		if w.Code != http.StatusOK || strings.Contains(w.Body.String(), string(in)) {
			t.Errorf("%d %s", w.Code, w.Body)
		}
	})

	t.Run("an oversized body is refused", func(t *testing.T) {
		if w := call(h, "/codec/decode", make([]byte, 5<<20), "Authorization", "Bearer alice-token"); w.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%d %s", w.Code, w.Body)
		}
	})

	t.Run("a path other than decode or encode is not found", func(t *testing.T) {
		if w := call(h, "/codec/rotate", body, "Authorization", "Bearer alice-token"); w.Code != http.StatusNotFound {
			t.Errorf("%d %s", w.Code, w.Body)
		}
	})

	t.Run("a body that is not Payloads in JSON is refused", func(t *testing.T) {
		if w := call(h, "/codec/decode", []byte("not json"), "Authorization", "Bearer alice-token"); w.Code != http.StatusBadRequest {
			t.Errorf("%d %s", w.Code, w.Body)
		}
	})

	t.Run("a payload under a key outside the ring is refused", func(t *testing.T) {
		foreign, err := load(t, ring(t, "k9", map[string][]byte{"k9": newKey()})).ToPayload(secret)
		if err != nil {
			t.Fatal(err)
		}
		in, err := protojson.Marshal(&commonpb.Payloads{Payloads: []*commonpb.Payload{foreign}})
		if err != nil {
			t.Fatal(err)
		}
		if w := call(h, "/codec/decode", in, "Authorization", "Bearer alice-token"); w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), secret) {
			t.Errorf("%d %s", w.Code, w.Body)
		}
	})

	t.Run("only the Temporal UI's origin may call from a browser", func(t *testing.T) {
		preflight := func(h http.Handler, from string) string {
			r := httptest.NewRequest(http.MethodOptions, "/codec/decode", nil)
			r.Header.Set("Origin", from)
			r.Header.Set("Access-Control-Request-Method", http.MethodPost)
			r.Header.Set("Access-Control-Request-Headers", "authorization,authorization-extras,content-type,x-namespace")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			return w.Header().Get("Access-Control-Allow-Origin")
		}
		if got := preflight(h, origin); got != origin {
			t.Errorf("the UI's preflight: Access-Control-Allow-Origin = %q", got)
		}
		if got := preflight(h, "https://evil.example.com"); got != "" {
			t.Errorf("another origin's preflight: Access-Control-Allow-Origin = %q", got)
		}
		noOrigin := encryption.Handler(codec, nil, "", slog.New(slog.DiscardHandler))
		if got := preflight(noOrigin, origin); got != "" {
			t.Errorf("with no origin set: Access-Control-Allow-Origin = %q", got)
		}
	})
}
