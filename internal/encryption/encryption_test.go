package encryption_test

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"

	"github.com/kworkflow-dev/kworkflow/internal/encryption"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

const secret = "summarise the incident for the on-call channel"

// ring writes a key ring the way a mounted Secret lays it out: the files live in a
// timestamped directory, reached through the ..data link, and each name links into it.
// An empty current leaves the current file out.
func ring(t *testing.T, current string, keys map[string][]byte) string {
	t.Helper()
	dir := t.TempDir()
	data := filepath.Join(dir, "..2026_11_12_00_00_00.000000001")
	if err := os.Mkdir(data, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	if current != "" {
		files["current"] = current
	}
	for id, key := range keys {
		files[id] = base64.StdEncoding.EncodeToString(key) + "\n"
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(data, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Base(data), filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	return dir
}

func newKey() []byte {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return key
}

func load(t *testing.T, dir string) converter.DataConverter {
	t.Helper()
	codec, err := encryption.Load(dir, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec)
}

func TestRoundTrip(t *testing.T) {
	dc := load(t, ring(t, "k1", map[string][]byte{"k1": newKey()}))
	p, err := dc.ToPayload(map[string]string{"prompt": secret})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(p.Data, []byte(secret)) || bytes.Contains(p.Data, []byte("json/plain")) {
		t.Errorf("the payload holds plaintext: %q", p.Data)
	}
	var got map[string]string
	if err := dc.FromPayload(p, &got); err != nil || got["prompt"] != secret {
		t.Fatalf("decoded %v, %v", got, err)
	}
}

func TestRotation(t *testing.T) {
	k1, k2 := newKey(), newKey()
	old, err := load(t, ring(t, "k1", map[string][]byte{"k1": k1})).ToPayload(secret)
	if err != nil {
		t.Fatal(err)
	}
	rotated := load(t, ring(t, "k2", map[string][]byte{"k1": k1, "k2": k2}))
	var got string
	if err := rotated.FromPayload(old, &got); err != nil || got != secret {
		t.Fatalf("after rotation the old payload decoded to %q, %v", got, err)
	}
	fresh, err := rotated.ToPayload(secret)
	if err != nil {
		t.Fatal(err)
	}

	// Once k1 is retired, the ring reads what k2 wrote and refuses what k1 wrote.
	retired := load(t, ring(t, "k2", map[string][]byte{"k2": k2}))
	if err := retired.FromPayload(fresh, &got); err != nil || got != secret {
		t.Errorf("a payload written after rotation decoded to %q, %v", got, err)
	}
	if err := retired.FromPayload(old, &got); err == nil {
		t.Error("a payload under a retired key decoded")
	}
}

func TestUnencryptedPassesThrough(t *testing.T) {
	plain, err := converter.GetDefaultDataConverter().ToPayload(secret)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := load(t, ring(t, "k1", map[string][]byte{"k1": newKey()})).FromPayload(plain, &got); err != nil || got != secret {
		t.Fatalf("decoded %q, %v", got, err)
	}
}

func TestTamperedIsRefused(t *testing.T) {
	codec, err := encryption.Load(ring(t, "k1", map[string][]byte{"k1": newKey(), "k2": newKey()}), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	p, err := converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec).ToPayload(secret)
	if err != nil {
		t.Fatal(err)
	}
	flipped := &commonpb.Payload{Metadata: p.Metadata, Data: bytes.Clone(p.Data)}
	flipped.Data[len(flipped.Data)/2] ^= 1
	relabelled := &commonpb.Payload{Metadata: map[string][]byte{"encoding": p.Metadata["encoding"], "encryption-key-id": []byte("k2")}, Data: p.Data}
	for name, bad := range map[string]*commonpb.Payload{"a flipped bit": flipped, "another key's ID": relabelled} {
		if got, err := codec.Decode([]*commonpb.Payload{bad}); err == nil {
			t.Errorf("%s: decoded to %v", name, got)
		}
	}
}

func TestAPayloadItCannotDecryptIsLoggedAndCounted(t *testing.T) {
	p, err := load(t, ring(t, "old", map[string][]byte{"old": newKey()})).ToPayload(secret)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	codec, err := encryption.Load(ring(t, "new", map[string][]byte{"new": newKey()}), slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	before := metricstest.Value(t, "kw_payload_decrypt_failures_total", nil)
	if _, err := codec.Decode([]*commonpb.Payload{p}); err == nil {
		t.Fatal("decoded a payload whose key is not in the ring")
	}
	if got := metricstest.Value(t, "kw_payload_decrypt_failures_total", nil) - before; got != 1 {
		t.Errorf("counted %v failures, want 1", got)
	}
	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), `\"old\"`) {
		t.Errorf("log = %s, want an error that names the key", logs.String())
	}
}

// Temporal retries a workflow task that meets such a payload, and a caller of /decode picks the key's ID.
func TestAPayloadItCannotDecryptWritesFewShortLines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		codec, err := encryption.Load(ring(t, "k1", map[string][]byte{"k1": newKey()}), slog.New(slog.NewTextHandler(&logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		p, err := codec.Encode([]*commonpb.Payload{{Data: []byte(secret)}})
		if err != nil {
			t.Fatal(err)
		}
		p[0].Metadata["encryption-key-id"] = []byte(strings.Repeat("x", 5000))
		for range 200 {
			if _, err := codec.Decode(p); err == nil {
				t.Fatal("decoded a payload whose key is not in the ring")
			}
		}
		if lines, ids := strings.Count(logs.String(), "\n"), strings.Count(logs.String(), "x"); lines != 10 || ids != 10*100 {
			t.Errorf("wrote %d lines with %d characters of the ID, want 10 with 100 each", lines, ids)
		}
	})
}

// The test runs itself again as a process that has decrypted nothing yet.
func TestTheDecryptFailureCountStartsAtZero(t *testing.T) {
	if os.Getenv("KW_TEST_COUNTS") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), "KW_TEST_COUNTS=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return
	}
	load(t, ring(t, "k1", map[string][]byte{"k1": newKey()}))
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == "kw_payload_decrypt_failures_total" && f.GetMetric()[0].GetCounter().GetValue() == 0 {
			return
		}
	}
	t.Error("the series doesn't exist before the first failure, so increase() misses it")
}

func TestLoadRefusesABadRing(t *testing.T) {
	for name, dir := range map[string]string{
		"current names no key": ring(t, "k2", map[string][]byte{"k1": newKey()}),
		"a short key":          ring(t, "k1", map[string][]byte{"k1": newKey()[:16]}),
		"no key":               ring(t, "", nil),
		"an empty current":     ring(t, "\n", map[string][]byte{"k1": newKey()}),
	} {
		if _, err := encryption.Load(dir, slog.New(slog.DiscardHandler)); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
}

// A ring without current lets every process read encrypted payloads before any writes
// one, and lets encryption be turned off without losing what it wrote.
func TestRingWithoutCurrentOnlyDecrypts(t *testing.T) {
	k1 := newKey()
	encrypted, err := load(t, ring(t, "k1", map[string][]byte{"k1": k1})).ToPayload(secret)
	if err != nil {
		t.Fatal(err)
	}
	decryptOnly := load(t, ring(t, "", map[string][]byte{"k1": k1}))
	written, err := decryptOnly.ToPayload(secret)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(written.Data, []byte(secret)) {
		t.Errorf("a ring without current encrypted: %v", written)
	}
	var got string
	if err := decryptOnly.FromPayload(encrypted, &got); err != nil || got != secret {
		t.Errorf("a ring without current decoded %q, %v", got, err)
	}
}
