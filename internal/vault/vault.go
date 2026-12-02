package vault

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const keySize = 32

type Vault struct {
	aead cipher.AEAD
}

func New(key []byte) (*Vault, error) {
	if len(key) != keySize {
		return nil, errors.New("vault key must be 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &Vault{aead: aead}, nil
}

func (v *Vault) Seal(aad string, plain []byte) []byte {
	return v.aead.Seal(nil, nil, plain, []byte(aad))
}

func (v *Vault) Open(aad string, blob []byte) ([]byte, error) {
	return v.aead.Open(nil, nil, blob, []byte(aad))
}

func LoadOrCreateKey(path string) ([]byte, error) {
	key, err := loadKey(path)
	if !errors.Is(err, os.ErrNotExist) {
		return key, err
	}

	file, err := os.CreateTemp(filepath.Dir(path), ".master-key-*")
	if err != nil {
		return nil, fmt.Errorf("create temporary key file: %w", err)
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err := file.Chmod(0o600); err != nil {
		return nil, fmt.Errorf("set key file permissions: %w", err)
	}
	key = make([]byte, keySize)
	rand.Read(key)
	if _, err := file.Write(key); err != nil {
		return nil, fmt.Errorf("write key file: %w", err)
	}
	if err := file.Sync(); err != nil {
		return nil, fmt.Errorf("sync key file: %w", err)
	}

	// Publish the complete key without replacing one created by another caller.
	if err := os.Link(file.Name(), path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return loadKey(path)
		}
		return nil, fmt.Errorf("publish key file: %w", err)
	}
	return key, nil
}

func loadKey(path string) ([]byte, error) {
	key, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read key file: %w", err)
	}
	if len(key) != keySize {
		return nil, errors.New("key file must contain 32 bytes")
	}
	return key, nil
}

func NewMemberKey() (plain, digest, prefix string) {
	var random [keySize]byte
	rand.Read(random[:])
	plain = "fpk_" + base64.RawURLEncoding.EncodeToString(random[:])
	return plain, Digest(plain), plain[:10]
}

func Digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
