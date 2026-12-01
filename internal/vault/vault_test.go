package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func newTestVault(t *testing.T) *Vault {
	t.Helper()
	v, err := New(make([]byte, 32))
	if err != nil {
		t.Fatalf("New() with a 32-byte key: %v", err)
	}
	return v
}

func TestSealOpenRoundtrip(t *testing.T) {
	v := newTestVault(t)
	plain := []byte("test plaintext")
	blob := v.Seal("acc-1", plain)
	if got, want := len(blob), 12+len(plain)+16; got != want {
		t.Fatalf("sealed length = %d, want %d", got, want)
	}
	second := v.Seal("acc-1", plain)
	if len(second) < 12 || bytes.Equal(blob[:12], second[:12]) {
		t.Error("Seal() did not produce a fresh nonce prefix")
	}
	got, err := v.Open("acc-1", blob)
	if err != nil {
		t.Fatalf("Open() with matching account ID: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Error("Open() did not recover the original plaintext")
	}
}

func TestOpenWrongAADFails(t *testing.T) {
	v := newTestVault(t)
	blob := v.Seal("acc-1", []byte("test plaintext"))
	if _, err := v.Open("acc-2", blob); err == nil {
		t.Error("Open() accepted a different account ID")
	}
}

func TestOpenTamperFails(t *testing.T) {
	v := newTestVault(t)
	blob := v.Seal("acc-1", []byte("test plaintext"))
	if len(blob) == 0 {
		t.Fatal("Seal() returned an empty blob")
	}
	for i := range blob {
		blob[i] ^= 1
		if _, err := v.Open("acc-1", blob); err == nil {
			t.Errorf("Open() accepted tampering at byte %d", i)
		}
		blob[i] ^= 1
	}
}

func TestLoadOrCreateKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "master.key")
	first, err := LoadOrCreateKey(path)
	if err != nil {
		t.Fatalf("creating a key: %v", err)
	}
	if len(first) != 32 {
		t.Errorf("created key has %d bytes, want 32", len(first))
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat of created key file: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("key file mode = %04o, want 0600", mode)
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading created key file: %v", err)
	}
	if len(saved) != 32 || !bytes.Equal(saved, first) {
		t.Error("key file did not contain the 32-byte key returned on creation")
	}
	second, err := LoadOrCreateKey(path)
	if err != nil {
		t.Fatalf("loading an existing key: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Error("loading the key again returned a different key")
	}
}

func TestNewMemberKey(t *testing.T) {
	plain, digest, prefix := NewMemberKey()
	encoded, ok := strings.CutPrefix(plain, "fpk_")
	if !ok || len(plain) != 47 || strings.Contains(plain, "=") {
		t.Fatal("member key does not have the 47-character fpk_ format")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || len(decoded) != 32 {
		t.Error("member key suffix is not an unpadded base64url encoding of 32 bytes")
	}
	if prefix != plain[:10] {
		t.Error("member key prefix does not match its first 10 characters")
	}
	sum := sha256.Sum256([]byte(plain))
	if digest != hex.EncodeToString(sum[:]) || Digest(plain) != digest {
		t.Error("member key digest does not match its SHA-256 hex digest")
	}
	second, _, _ := NewMemberKey()
	if plain == second {
		t.Error("two generated member keys were identical")
	}
}
