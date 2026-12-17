// Package encryption encrypts Temporal payloads with AES-256-GCM, in the shape of
// Temporal's encryption sample: each payload is marshalled whole, so its original encoding
// is inside the ciphertext, and the result names the key that sealed it.
package encryption

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/rs/cors"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/jayaras/kagent-workflows/internal/httpx"
)

const (
	encoding = "binary/encrypted"
	keyID    = "encryption-key-id"
	// currentFile names the key that encrypts. Every other file in the ring is a key.
	currentFile = "current"
)

// Codec is a converter.PayloadCodec over a key ring. Every key decrypts, and the current
// one encrypts. A ring without a current key only decrypts.
type Codec struct {
	current string
	keys    map[string]cipher.AEAD
}

// Load reads a key ring from dir, such as a mounted Secret: one file per key ID holding 32
// random bytes in base64, and an optional file named current holding the ID that encrypts.
func Load(dir string) (*Codec, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	c := &Codec{keys: map[string]cipher.AEAD{}}
	for _, e := range entries {
		// A mounted Secret also holds Kubernetes' own ..data entries.
		if strings.HasPrefix(e.Name(), "..") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		text := strings.TrimSpace(string(data))
		if e.Name() == currentFile {
			// An empty current would switch encryption off without a word, so leaving the
			// file out is the only way to ask for a ring that only decrypts.
			if text == "" {
				return nil, fmt.Errorf("%s/%s is empty; name a key, or leave the file out to only decrypt", dir, currentFile)
			}
			c.current = text
			continue
		}
		key, err := base64.StdEncoding.DecodeString(text)
		if err != nil || len(key) != 32 {
			return nil, fmt.Errorf("key %s in %s: want 32 bytes in base64", e.Name(), dir)
		}
		// Neither fails for a 32 byte AES key.
		block, _ := aes.NewCipher(key)
		c.keys[e.Name()], _ = cipher.NewGCMWithRandomNonce(block)
	}
	if len(c.keys) == 0 {
		return nil, fmt.Errorf("%s holds no key", dir)
	}
	if c.current != "" && c.keys[c.current] == nil {
		return nil, fmt.Errorf("%s/%s names %q, which is not a key in the ring", dir, currentFile, c.current)
	}
	return c, nil
}

// Current is the ID of the key that encrypts, or "" when the ring only decrypts.
func (c *Codec) Current() string { return c.current }

// Encode encrypts each payload with the current key. Without one, payloads pass through.
func (c *Codec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	if c.current == "" {
		return payloads, nil
	}
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		plain, err := proto.Marshal(p)
		if err != nil {
			return nil, err
		}
		out[i] = &commonpb.Payload{
			Metadata: map[string][]byte{converter.MetadataEncoding: []byte(encoding), keyID: []byte(c.current)},
			Data:     c.keys[c.current].Seal(nil, nil, plain, nil),
		}
	}
	return out, nil
}

// Decode decrypts each encrypted payload with the key it names. Any other payload passes
// through, so histories written before encryption was turned on stay readable.
func (c *Codec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		if string(p.GetMetadata()[converter.MetadataEncoding]) != encoding {
			out[i] = p
			continue
		}
		id := string(p.GetMetadata()[keyID])
		aead, ok := c.keys[id]
		if !ok {
			return nil, fmt.Errorf("payload encrypted with key %q, which is not in the key ring", id)
		}
		plain, err := aead.Open(nil, nil, p.GetData(), nil)
		if err != nil {
			return nil, fmt.Errorf("decrypt payload with key %q: %w", id, err)
		}
		out[i] = &commonpb.Payload{}
		if err := proto.Unmarshal(plain, out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Handler serves Temporal's codec endpoints, /decode and /encode, under any prefix. It
// works only on the payloads in the request and never reads external storage, so a stored
// payload stays a reference (TestCodecEndpointNeverReachesStorage). authorize names the
// caller or returns the error to send, and each call is logged with its caller. A browser
// may call it only from origin.
func Handler(c *Codec, authorize func(*http.Request) (string, error), origin string, logger *slog.Logger) http.Handler {
	h := httpx.Handler(logger, func(w http.ResponseWriter, r *http.Request) error {
		if r.Method != http.MethodPost {
			return httpx.Error(http.StatusMethodNotAllowed, "POST only")
		}
		// Temporal's UI sends its access token as Authorization and the ID token, which
		// the inbox verifies, as Authorization-Extras.
		if idToken := r.Header.Get("Authorization-Extras"); idToken != "" {
			r.Header.Set("Authorization", "Bearer "+idToken)
		}
		user, err := authorize(r)
		if err != nil {
			logger.InfoContext(r.Context(), "codec refused", "path", r.URL.Path, "error", err)
			return err
		}
		var transform func([]*commonpb.Payload) ([]*commonpb.Payload, error)
		switch path.Base(r.URL.Path) {
		case "decode":
			transform = c.Decode
		case "encode":
			transform = c.Encode
		default:
			return httpx.Error(http.StatusNotFound, "not found")
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return httpx.Error(http.StatusRequestEntityTooLarge, "body too large")
		}
		var in commonpb.Payloads
		if err != nil || protojson.Unmarshal(body, &in) != nil {
			return httpx.Error(http.StatusBadRequest, "want Payloads in JSON")
		}
		logger.InfoContext(r.Context(), "codec", "user", user, "path", r.URL.Path, "payloads", len(in.Payloads))
		out, err := transform(in.Payloads)
		if err != nil {
			return httpx.Error(http.StatusBadRequest, err.Error())
		}
		data, err := protojson.Marshal(&commonpb.Payloads{Payloads: out})
		if err != nil {
			return err
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
		return nil
	})
	// Outside authorization, because a browser's preflight carries no credentials. An
	// empty origin matches no browser's.
	return cors.New(cors.Options{
		AllowedOrigins: []string{origin},
		AllowedMethods: []string{http.MethodPost},
		AllowedHeaders: []string{"Authorization", "Authorization-Extras", "Content-Type", "X-Namespace"},
	}).Handler(h)
}
