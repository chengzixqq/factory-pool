package refresh

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"factorypool/internal/config"
	"factorypool/internal/vault"
)

func TestParseJWT(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		ts, err := f.o.Refresh(t.Context(), f.m.Issue("u1@example.org"))
		if err != nil {
			t.Fatal(err)
		}
		payload, err := base64.RawURLEncoding.DecodeString(strings.Split(ts.Access, ".")[1])
		var claims struct{ Exp int64 }
		if err != nil || json.Unmarshal(payload, &claims) != nil {
			t.Fatal("invalid mock fixture")
		}
		sub, email, exp, ok := ParseJWT(ts.Access)
		if !ok || sub != "u1@example.org" || email != "u1@example.org@mock.test" || exp.Unix() != claims.Exp || claims.Exp == 0 || ts.Identity != sub || ts.Email != email {
			t.Fatal("JWT claims not parsed")
		}
		if _, _, _, ok := ParseJWT("opaque"); ok {
			t.Fatal("non-JWT accepted")
		}
	})
}

func TestTokenFormatForm(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.o.Upstream = func() config.Upstream {
			return config.Upstream{TokenURL: f.m.URL + "/token", ClientID: "client+id", TokenFormat: "form"}
		}
		rt := f.m.Issue("u1")
		if _, err := f.o.Refresh(t.Context(), rt); err != nil {
			t.Fatal(err)
		}
		request := f.m.Requests()[0]
		values, err := url.ParseQuery(string(request.Body))
		if err != nil || request.Header.Get("Content-Type") != "application/x-www-form-urlencoded" || values.Get("client_id") != "client+id" || values.Get("refresh_token") != rt || values.Get("grant_type") != "refresh_token" {
			t.Fatal("wrong form encoding")
		}
	})
}

func TestOAuthResponseRules(t *testing.T) {
	now := time.Unix(100, 0)
	jwt := "e30." + base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"test","exp":500}`)) + "."
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		exp     int64
		invalid bool
	}{
		{"expires_in", 200, `{"access_token":"` + jwt + `","refresh_token":"new","expires_in":120}`, 220, false},
		{"JWT exp", 200, `{"access_token":"` + jwt + `","refresh_token":"new"}`, 500, false},
		{"unusable optional TTL", 200, `{"access_token":"opaque","refresh_token":"new","expires_in":"unknown"}`, 28900, false},
		{"fallback", 200, `{"access_token":"opaque","refresh_token":"new"}`, 28900, false},
		{"bad request", 400, "invalid_grant secret", 0, true}, {"unauthorized", 401, "invalid_grant secret", 0, true},
		{"server error", 500, "invalid_grant secret", 0, false}, {"other 400", 400, "bad secret", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := OAuth{Now: func() time.Time { return now }, Upstream: func() config.Upstream { return config.Upstream{TokenURL: "http://test/token", TokenFormat: "json"} }, HTTP: &http.Client{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
				var fields map[string]string
				defer req.Body.Close()
				if json.NewDecoder(req.Body).Decode(&fields) != nil || req.Method != "POST" || req.Header.Get("Content-Type") != "application/json" || len(fields) != 2 || fields["refresh_token"] != "secret" || fields["grant_type"] != "refresh_token" {
					t.Error("incorrect JSON request")
				}
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body)), Header: http.Header{}}, nil
			})}}
			ts, err := o.Refresh(context.Background(), "secret")
			if tc.status == 200 {
				if err != nil || ts.Expires.Unix() != tc.exp {
					t.Fatal("incorrect expiry precedence")
				}
				return
			}
			if err == nil || errors.Is(err, ErrInvalidGrant) != tc.invalid || strings.Contains(err.Error(), "secret") {
				t.Fatal("incorrect or sensitive OAuth error")
			}
		})
	}
	o := OAuth{Upstream: func() config.Upstream { return config.Upstream{} }}
	if _, err := o.Refresh(t.Context(), "secret"); !errors.Is(err, ErrNoTokenURL) {
		t.Fatal("missing token URL")
	}
}

func TestSealedCredentialFormat(t *testing.T) {
	v, err := vault.New(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	blob := SealCred(v, "u1", "a+", "r+")
	plain, err := v.Open("u1", blob)
	if err != nil || string(plain) != `{"a":"a+","r":"r+"}` {
		t.Fatal("wrong credential encoding")
	}
	if _, _, err := OpenCred(v, "u2", blob); err == nil {
		t.Fatal("AAD did not bind credential to account")
	}
}
