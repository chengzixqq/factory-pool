package proxy

import (
	"bufio"
	"io"
	"strings"
	"testing"

	"factorypool/internal/mockupstream"
)

func TestMeterSplitChunks(t *testing.T) {
	stream := []byte(strings.Join(mockupstream.DefaultStreamEvents("test-model"), ""))
	var whole, split Meter
	whole.Feed(stream)
	for i := range stream {
		split.Feed(stream[i : i+1])
	}
	want := Meter{Input: 42, Output: 5, SawStop: true}
	if whole != want {
		t.Errorf("whole-stream usage = %+v, want %+v", whole, want)
	}
	if split != whole {
		t.Errorf("byte-by-byte usage = %+v, want %+v", split, whole)
	}
}

func TestMeterCumulativeOutput(t *testing.T) {
	var m Meter
	m.Feed([]byte("event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"cache_read_input_tokens\":3,\"cache_creation_input_tokens\":4}}}\n\n"))
	if m.Input != 2 || m.Output != 1 || m.CacheRead != 3 || m.CacheWrite != 4 {
		t.Errorf("start input/output/cache read/cache write = %d/%d/%d/%d, want 2/1/3/4",
			m.Input, m.Output, m.CacheRead, m.CacheWrite)
	}

	m.Feed([]byte("event: message_delta\ndata: {\"usage\":{\"input_tokens\":6,\"output_tokens\":10,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":8}}\n\n"))
	m.Feed([]byte("event: message_delta\ndata: {\"usage\":{\"output_tokens\":25}}\n\n"))
	if m.Output != 25 {
		t.Errorf("output = %d, want 25", m.Output)
	}
	if m.Input != 6 || m.CacheRead != 0 || m.CacheWrite != 8 {
		t.Errorf("delta input/cache read/cache write = %d/%d/%d, want 6/0/8",
			m.Input, m.CacheRead, m.CacheWrite)
	}
}

func TestMeterErrorEvent(t *testing.T) {
	var m Meter
	m.Feed([]byte("event: error\r\ndata: {\"type\":\"error\",\r\ndata: \"error\":{\"type\":\"overloaded_error\",\"message\":\"busy\"}}\r\n\r\n"))
	if m.ErrType != "overloaded_error" {
		t.Errorf("error type = %q, want overloaded_error", m.ErrType)
	}
}

func TestMeterParseUsage(t *testing.T) {
	m := ParseUsage([]byte(`{"usage":{"input_tokens":12,"output_tokens":34,"cache_read_input_tokens":56,"cache_creation_input_tokens":78}}`))
	if m.Input != 12 || m.Output != 34 || m.CacheRead != 56 || m.CacheWrite != 78 {
		t.Errorf("response input/output/cache read/cache write = %d/%d/%d/%d, want 12/34/56/78",
			m.Input, m.Output, m.CacheRead, m.CacheWrite)
	}
}

func TestPeekFirstEvent(t *testing.T) {
	events := mockupstream.DefaultStreamEvents("test-model")
	r := bufio.NewReaderSize(strings.NewReader(strings.Join(events, "")), 16)
	event, err := PeekFirstEvent(r, len(events[0]))
	if err != nil {
		t.Fatalf("peek failed: %v", err)
	}
	if event.Name != "message_start" || string(event.Raw) != events[0] {
		t.Errorf("first event name = %q, raw prefix matches = %t", event.Name, string(event.Raw) == events[0])
	}
	if want := strings.TrimSuffix(strings.TrimPrefix(events[0], "event: message_start\ndata: "), "\n\n"); string(event.Data) != want {
		t.Error("first event data does not match its data field")
	}
	rest, err := io.ReadAll(r)
	if err != nil || string(rest) != strings.Join(events[1:], "") {
		t.Errorf("remaining events do not match: %v", err)
	}

	t.Run("limit", func(t *testing.T) {
		r := bufio.NewReader(strings.NewReader(events[0]))
		if _, err := PeekFirstEvent(r, len(events[0])-1); err == nil {
			t.Error("peek succeeded without the blank-line terminator")
		}
		if next, err := r.ReadByte(); err != nil || next != '\n' {
			t.Errorf("byte beyond the limit = %q, %v, want newline", next, err)
		}
	})
}
