package mockupstream

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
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
	if got := s.RefreshCount("user@example.com"); got != 1 {
		t.Fatalf("successful refreshes = %d, want 1", got)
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
