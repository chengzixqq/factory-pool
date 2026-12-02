// Package refresh rotates and persists Factory account credentials.
package refresh

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"factorypool/internal/vault"
)

// ParseJWT reads unverified claims for display and expiry hints.
func ParseJWT(tok string) (sub, email string, exp time.Time, ok bool) {
	_, tail, ok := strings.Cut(tok, ".")
	payload, signature, found := strings.Cut(tail, ".")
	if !ok || !found || strings.Contains(signature, ".") {
		return "", "", time.Time{}, false
	}
	data, err := base64.RawURLEncoding.DecodeString(payload)
	var claims struct {
		Sub   string `json:"sub"`
		Email string `json:"email"`
		Exp   *int64 `json:"exp"`
	}
	if err != nil || len(data) == 0 || data[0] != '{' || json.Unmarshal(data, &claims) != nil {
		return "", "", time.Time{}, false
	}
	if claims.Exp != nil {
		exp = time.Unix(*claims.Exp, 0)
	}
	return claims.Sub, claims.Email, exp, true
}

type credential struct {
	Access  string `json:"a"`
	Refresh string `json:"r"`
}

func SealCred(v *vault.Vault, id, access, refresh string) []byte {
	plain, _ := json.Marshal(credential{access, refresh})
	return v.Seal(id, plain)
}

func OpenCred(v *vault.Vault, id string, blob []byte) (access, refresh string, err error) {
	plain, err := v.Open(id, blob)
	if err != nil {
		return "", "", err
	}
	var c credential
	if json.Unmarshal(plain, &c) != nil || c.Access == "" || c.Refresh == "" {
		return "", "", errors.New("invalid stored credentials")
	}
	return c.Access, c.Refresh, nil
}
