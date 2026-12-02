package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"factorypool/internal/config"
)

type RequestError struct {
	Status        int
	Type, Message string
}

func (e *RequestError) Error() string { return e.Message }

type Rewritten struct {
	Body                            []byte
	Model, UpstreamModel, SessionID string
	Stream                          bool
}

func Rewrite(body []byte, h http.Header, mm *ModelMap, up config.Upstream) (Rewritten, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return Rewritten{}, invalidRequest("请求体必须是 JSON 对象")
	}

	var model string
	modelJSON := fields["model"]
	if len(modelJSON) == 0 || modelJSON[0] != '"' || json.Unmarshal(modelJSON, &model) != nil {
		return Rewritten{}, invalidRequest("model 必须是字符串")
	}
	upstream, ok := mm.Resolve(model)
	if !ok {
		return Rewritten{}, invalidRequest(fmt.Sprintf("未知模型 %s，可用：%s", model, strings.Join(mm.Listed(), ", ")))
	}
	if upstream != model {
		fields["model"] = quoteJSONString(upstream)
	}

	var stream bool
	if raw, ok := fields["stream"]; ok && json.Unmarshal(raw, &stream) != nil {
		return Rewritten{}, invalidRequest("stream 必须是布尔值")
	}
	sessionID, err := stripUserID(fields, h.Get("X-Claude-Code-Session-Id"))
	if err != nil {
		return Rewritten{}, err
	}
	if up.SystemPrefix != "" {
		fields["system"], err = prependSystemPrefix(fields["system"], up.SystemPrefix)
		if err != nil {
			return Rewritten{}, err
		}
	}

	return Rewritten{
		Body:          marshalRawObject(fields),
		Model:         model,
		UpstreamModel: upstream,
		SessionID:     sessionID,
		Stream:        stream,
	}, nil
}

func invalidRequest(message string) *RequestError {
	return &RequestError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: message}
}

func stripUserID(fields map[string]json.RawMessage, sessionID string) (string, error) {
	raw, hasMetadata := fields["metadata"]
	if !hasMetadata {
		return sessionID, nil
	}
	var metadata map[string]json.RawMessage
	if err := json.Unmarshal(raw, &metadata); err != nil {
		return "", invalidRequest("metadata 必须是 JSON 对象")
	}
	userID, hasUserID := metadata["user_id"]
	if sessionID == "" && hasUserID {
		var user string
		if json.Unmarshal(userID, &user) == nil {
			_, sessionID, _ = strings.Cut(user, "session_")
		}
	}
	delete(metadata, "user_id")
	if len(metadata) == 0 {
		delete(fields, "metadata")
	} else if hasUserID {
		fields["metadata"] = marshalRawObject(metadata)
	}
	return sessionID, nil
}

func prependSystemPrefix(system json.RawMessage, prefix string) (json.RawMessage, error) {
	out := appendTextBlock([]byte{'['}, quoteJSONString(prefix))
	if len(system) == 0 || string(system) == "null" {
		return append(out, ']'), nil
	}
	switch system[0] {
	case '"':
		out = appendTextBlock(append(out, ','), system)
		return append(out, ']'), nil
	case '[':
		// The input array has already been validated by json.Unmarshal.
		if len(bytes.TrimSpace(system[1:len(system)-1])) != 0 {
			out = append(out, ',')
		}
		return append(out, system[1:]...), nil
	default:
		return nil, invalidRequest("system 必须是字符串或数组")
	}
}

func appendTextBlock(dst, text []byte) []byte {
	dst = append(dst, `{"type":"text","text":`...)
	dst = append(dst, text...)
	return append(dst, '}')
}

// marshalRawObject copies validated values verbatim. json.Marshal would compact
// RawMessage values and HTML-escape their strings, changing cached prompt bytes.
func marshalRawObject(fields map[string]json.RawMessage) []byte {
	out := []byte{'{'}
	for i, key := range slices.Sorted(maps.Keys(fields)) {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, quoteJSONString(key)...)
		out = append(out, ':')
		out = append(out, fields[key]...)
	}
	return append(out, '}')
}

func quoteJSONString(s string) []byte {
	encoded, _ := json.Marshal(s) // Marshaling a string cannot fail.
	return encoded
}

func UpstreamHeaders(in http.Header, up config.Upstream, accessToken string) http.Header {
	out := make(http.Header)
	version := in.Get("anthropic-version")
	if version == "" {
		version = "2023-06-01"
	}
	out.Set("anthropic-version", version)
	out.Set("Content-Type", "application/json")
	if accept := in.Values("Accept"); len(accept) != 0 {
		out["Accept"] = slices.Clone(accept)
	}

	var betas []string
	for _, value := range in.Values("anthropic-beta") {
		for token := range strings.SplitSeq(value, ",") {
			beta := strings.TrimSpace(token)
			if beta != "" && slices.Contains(up.BetaAllowlist, beta) {
				betas = append(betas, beta)
			}
		}
	}
	if len(betas) != 0 {
		out.Set("anthropic-beta", strings.Join(betas, ","))
	}
	for name, value := range up.StaticHeaders {
		out.Set(name, value)
	}
	out.Set("Authorization", "Bearer "+accessToken)
	return out
}
