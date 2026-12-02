package mockupstream

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestMockRotation(t *testing.T) {
	s := New()
	t.Cleanup(s.Close)
	refresh := s.Issue("user@example.com")
	client := &http.Client{Timeout: 5 * time.Second}
	for attempt := range 2 {
		body := `{"grant_type":"refresh_token","refresh_token":"` + refresh + `","client_id":"test"}`
		resp, err := client.Post(s.URL+"/token", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if attempt == 0 {
			var tokens struct {
				AccessToken  string `json:"access_token"`
				RefreshToken string `json:"refresh_token"`
				ExpiresIn    int    `json:"expires_in"`
			}
			if err := json.Unmarshal(data, &tokens); err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusOK || tokens.AccessToken == "" || tokens.RefreshToken == "" || tokens.RefreshToken == refresh || tokens.ExpiresIn != 28800 {
				t.Fatalf("first refresh: status=%d body=%s", resp.StatusCode, data)
			}
		} else if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(data), `"invalid_grant"`) {
			t.Fatalf("reused refresh: status=%d body=%s", resp.StatusCode, data)
		}
	}
	if got := s.RefreshCount("user@example.com"); got != 2 {
		t.Fatalf("refresh requests = %d, want 2", got)
	}
}

func TestMockStream(t *testing.T) {
	s := New()
	t.Cleanup(s.Close)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.PostForm(s.URL+"/token", url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {s.Issue("stream@example.com")},
		"client_id":     {"test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var tokens struct {
		AccessToken string `json:"access_token"`
	}
	err = json.NewDecoder(resp.Body).Decode(&tokens)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || tokens.AccessToken == "" {
		t.Fatalf("refresh: status=%d error=%v", resp.StatusCode, err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.URL+"/v1/messages", strings.NewReader(`{"model":"mock-model","stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tokens.AccessToken)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("stream: status=%d headers=%v", resp.StatusCode, resp.Header)
	}
	var events []string
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		if line := scanner.Text(); strings.HasPrefix(line, "event: ") {
			events = append(events, strings.TrimPrefix(line, "event: "))
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	want := []string{"message_start", "content_block_start", "content_block_delta", "content_block_stop", "message_delta", "message_stop"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

// A missing per-issuance nonce would make same-second generations identical.
func TestMockAccessClaims(t *testing.T) {
	s := New()
	t.Cleanup(s.Close)
	synctest.Test(t, func(t *testing.T) {
		s.mu.Lock()
		first := s.issueTokensLocked("user")
		second := s.issueTokensLocked("user")
		s.mu.Unlock()
		if first.AccessToken == second.AccessToken {
			t.Error("same-second access tokens must be unique")
		}
		var previousJTI string
		for _, tok := range []string{first.AccessToken, second.AccessToken} {
			parts := strings.Split(tok, ".")
			if len(parts) != 3 {
				t.Fatal("access token must have three JWT segments")
			}
			data, err := base64.RawURLEncoding.DecodeString(parts[1])
			var claims struct {
				Sub, Email, JTI string
				Exp             int64
			}
			if err != nil || json.Unmarshal(data, &claims) != nil {
				t.Fatal("invalid JWT payload")
			}
			if claims.Sub != "user" || claims.Email != "user@mock.test" || claims.Exp != time.Now().Add(8*time.Hour).Unix() {
				t.Error("JWT identity, email or expiry incorrect")
			}
			if claims.JTI == "" || claims.JTI == previousJTI {
				t.Error("JWT jti must be nonempty and unique")
			}
			previousJTI = claims.JTI
		}
	})
}

func issueAccess(t *testing.T, s *Server, identity string) string {
	t.Helper()
	resp, err := http.PostForm(s.URL+"/token", url.Values{"grant_type": {"refresh_token"}, "refresh_token": {s.Issue(identity)}})
	if err != nil {
		t.Fatal("token request failed")
	}
	defer resp.Body.Close()
	var tokens tokenResponse
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&tokens) != nil {
		t.Fatal("token issuance failed")
	}
	return tokens.AccessToken
}

func TestMockMessagesDefaultsToJSON(t *testing.T) {
	s := New()
	t.Cleanup(s.Close)
	tok := issueAccess(t, s, "user")
	for _, body := range []string{`{"model":"mock-model"}`, `{"model":"mock-model","stream":false}`} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.URL+"/v1/messages", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var msg struct {
			Type  string
			Usage struct {
				Input int `json:"input_tokens"`
			}
		}
		err = json.NewDecoder(resp.Body).Decode(&msg)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" || err != nil || msg.Type != "message" || msg.Usage.Input != 42 {
			t.Error("omitted or false stream must return a JSON message with usage")
		}
	}
}

func TestMockCountTokensRequiresBearer(t *testing.T) {
	s := New()
	t.Cleanup(s.Close)
	valid := issueAccess(t, s, "user")
	s.SetTokenTTL(-time.Second)
	expired := issueAccess(t, s, "expired")
	for _, tc := range []struct {
		name, auth string
		status     int
	}{
		{"missing", "", 401}, {"invalid", "Bearer invalid", 401}, {"expired", "Bearer " + expired, 401}, {"valid", "Bearer " + valid, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.URL+"/v1/messages/count_tokens", strings.NewReader(`{}`))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", tc.auth)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Errorf("count_tokens status = %d, want %d", resp.StatusCode, tc.status)
			}
			if tc.status == 200 {
				var result struct {
					Input int `json:"input_tokens"`
				}
				if json.NewDecoder(resp.Body).Decode(&result) != nil || result.Input != 42 {
					t.Error("incorrect token count")
				}
			}
		})
	}
}

func TestMockDropAfterRotateConsumesToken(t *testing.T) {
	s := New()
	t.Cleanup(s.Close)
	rt := s.Issue("dropped")
	s.DropAfterRotate("dropped", 1)
	fields := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {rt}}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.PostForm(s.URL+"/token", fields)
	if resp != nil {
		resp.Body.Close()
	}
	if err == nil {
		t.Fatal("rotation must drop the first response")
	}
	if s.RefreshCount("dropped") != 1 {
		t.Fatal("dropped request was not counted")
	}
	resp, err = client.PostForm(s.URL+"/token", fields)
	if err != nil {
		t.Fatal("second token request failed")
	}
	defer resp.Body.Close()
	var result struct{ Error string }
	if json.NewDecoder(resp.Body).Decode(&result) != nil || resp.StatusCode != 400 || result.Error != "invalid_grant" {
		t.Fatal("dropped response must still consume the refresh token")
	}
	if s.RefreshCount("dropped") != 2 {
		t.Error("reused token request was not counted")
	}
	requests := s.Requests()
	if len(requests) != 2 || requests[0].Identity != "dropped" || requests[1].Identity != "dropped" {
		t.Error("request identity lost after consumption")
	}
}
