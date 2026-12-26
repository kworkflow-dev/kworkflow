package main

import (
	"bytes"
	"encoding/base64"
	"flag"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/kworkflow-dev/kworkflow/internal/encryption"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// A storage reference sent to /codec/ comes back as itself, whatever bucket it names:
// the endpoint never reaches the bucket, so it can't read another team's objects with
// the server's credentials or write to the payload bucket.
func TestCodecEndpointNeverReachesStorage(t *testing.T) {
	backend := s3mem.New()
	for _, b := range []string{"payloads", "other-team"} {
		if err := backend.CreateBucket(b); err != nil {
			t.Fatal(err)
		}
	}
	var s3Calls atomic.Int32
	fake := gofakes3.New(backend).Server()
	s3srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s3Calls.Add(1)
		fake.ServeHTTP(w, r)
	}))
	t.Cleanup(s3srv.Close)
	keys := t.TempDir()
	for name, content := range map[string]string{"current": "k1", "k1": base64.StdEncoding.EncodeToString(make([]byte, 32))} {
		if err := os.WriteFile(filepath.Join(keys, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("AWS_ENDPOINT_URL_S3", s3srv.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("EXTERNAL_STORAGE_PATH_STYLE", "true")
	t.Setenv("EXTERNAL_STORAGE_THRESHOLD", "1")
	t.Setenv("PAYLOAD_KEYS_DIR", keys)
	options := func(bucket string) converter.ExternalStorage {
		t.Setenv("EXTERNAL_STORAGE_BUCKET", bucket)
		var c commonFlags
		fs := flag.NewFlagSet(bucket, flag.PanicOnError)
		c.register(fs)
		if err := parse(fs, nil); err != nil {
			t.Fatal(err)
		}
		opts, err := c.temporal(t.Context(), slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		return opts.ExternalStorage
	}

	// Another release stores a payload in its own bucket, and an inbox user replays the
	// reference to this server.
	other, err := converter.NewPayloadHTTPHandler(converter.PayloadHTTPHandlerOptions{ExternalStorage: options("other-team")})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := converter.GetDefaultDataConverter().ToPayload("the other team's prompt")
	if err != nil {
		t.Fatal(err)
	}
	w := codecCall(t, other, "/encode", "", &common.Payloads{Payloads: []*common.Payload{plain}})
	var refs common.Payloads
	if err := protojson.Unmarshal(w.Body.Bytes(), &refs); err != nil {
		t.Fatalf("%v: %s", err, w.Body)
	}

	codec, err := encryption.Load(keys, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ib := &inbox.Inbox{Tokens: inbox.Tokens{"alice-token": {User: "alice"}}, Logger: slog.New(slog.DiscardHandler)}
	authorize := func(r *http.Request) (string, error) { return ib.Authorize(r, ir.Policy{Users: []string{"alice"}}) }
	h := encryption.Handler(codec, authorize, "", slog.New(slog.DiscardHandler))
	before := s3Calls.Load()
	for _, path := range []string{"/codec/decode", "/codec/encode", "/codec/download"} {
		w := codecCall(t, h, path, "alice-token", &refs)
		if bytes.Contains(w.Body.Bytes(), []byte(base64.StdEncoding.EncodeToString(plain.Data))) {
			t.Errorf("%s returned the other bucket's object: %s", path, w.Body)
		}
		var got common.Payloads
		if path == "/codec/decode" && (protojson.Unmarshal(w.Body.Bytes(), &got) != nil || !proto.Equal(&got, &refs)) {
			t.Errorf("%s: %d %s, want the reference back unchanged", path, w.Code, w.Body)
		}
	}
	if n := s3Calls.Load() - before; n != 0 {
		t.Errorf("the endpoint made %d S3 requests", n)
	}
}

func codecCall(t *testing.T, h http.Handler, path, token string, payloads *common.Payloads) *httptest.ResponseRecorder {
	t.Helper()
	body, err := protojson.Marshal(payloads)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}
