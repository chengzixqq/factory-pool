package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

const maxSSELine = 1 << 20

// Meter extracts usage and terminal status from one upstream SSE stream.
// Its zero value is ready to use.
type Meter struct {
	Input, Output, CacheRead, CacheWrite int64
	SawStop                              bool
	ErrType                              string

	pending *meterFrame
}

type meterFrame struct {
	line     []byte
	skipLine bool
	event    string
	data     []byte
}

// Feed consumes complete lines directly and keeps only the unfinished line
// and the data for the current event being metered.
func (m *Meter) Feed(chunk []byte) {
	var scratch meterFrame
	frame := m.pending
	if frame == nil {
		frame = &scratch
	}
	for len(chunk) > 0 {
		line, rest, complete := bytes.Cut(chunk, []byte("\n"))
		if !frame.skipLine {
			// Allow one extra byte for the CR in a CRLF ending.
			if len(frame.line)+len(line) > maxSSELine+1 {
				frame.line = nil
				frame.skipLine = true
			} else {
				if !complete || len(frame.line) > 0 {
					frame.line = append(frame.line, line...)
					line = frame.line
				}
				if complete {
					line = bytes.TrimSuffix(line, []byte("\r"))
					if len(line) <= maxSSELine {
						frame.consumeLine(m, line)
					}
					clear(frame.line)
					frame.line = frame.line[:0]
				}
			}
		}
		if !complete {
			break
		}
		frame.skipLine = false
		chunk = rest
	}
	if len(frame.line) == 0 && !frame.skipLine && frame.event == "" && len(frame.data) == 0 {
		m.pending = nil
	} else if m.pending == nil {
		m.pending = new(meterFrame)
		*m.pending = scratch
	}
}

func (frame *meterFrame) consumeLine(m *Meter, line []byte) {
	if len(line) == 0 {
		frame.finishEvent(m)
		return
	}

	field, value := sseField(line)
	switch string(field) {
	case "event":
		switch string(value) {
		case "message_start":
			frame.event = "message_start"
		case "message_delta":
			frame.event = "message_delta"
		case "error":
			frame.event = "error"
		case "message_stop":
			frame.event = "message_stop"
		default:
			frame.event = "-"
		}
	case "data":
		switch frame.event {
		case "", "message_start", "message_delta", "error":
			frame.data = append(frame.data, value...)
			frame.data = append(frame.data, '\n')
		}
	}
}

func (frame *meterFrame) finishEvent(m *Meter) {
	if frame.event == "message_stop" {
		m.SawStop = true
	}
	if len(frame.data) != 0 {
		switch frame.event {
		case "message_start":
			var body struct {
				Message struct{ Usage usageFields }
			}
			if json.Unmarshal(frame.data, &body) == nil {
				m.applyUsage(body.Message.Usage)
			}
		case "message_delta":
			var body struct{ Usage usageFields }
			if json.Unmarshal(frame.data, &body) == nil {
				m.applyUsage(body.Usage)
			}
		case "error":
			var body struct{ Error struct{ Type string } }
			if json.Unmarshal(frame.data, &body) == nil {
				m.ErrType = body.Error.Type
			}
		}
	}
	clear(frame.data)
	frame.data = frame.data[:0]
	frame.event = ""
}

type usageFields struct {
	Input      *int64 `json:"input_tokens"`
	Output     *int64 `json:"output_tokens"`
	CacheRead  *int64 `json:"cache_read_input_tokens"`
	CacheWrite *int64 `json:"cache_creation_input_tokens"`
}

func (m *Meter) applyUsage(u usageFields) {
	if u.Input != nil {
		m.Input = *u.Input
	}
	if u.Output != nil {
		m.Output = *u.Output
	}
	if u.CacheRead != nil {
		m.CacheRead = *u.CacheRead
	}
	if u.CacheWrite != nil {
		m.CacheWrite = *u.CacheWrite
	}
}

// ParseUsage extracts the top-level usage of a non-streaming response.
func ParseUsage(body []byte) Meter {
	var response struct{ Usage usageFields }
	var m Meter
	if json.Unmarshal(body, &response) == nil {
		m.applyUsage(response.Usage)
	}
	return m
}

// Event holds the first SSE frame and its parsed event and data fields.
type Event struct {
	Raw  []byte
	Name string
	Data []byte
}

// PeekFirstEvent consumes the first blank-line-terminated frame from r.
// The terminator counts toward max and is included in Raw.
func PeekFirstEvent(r *bufio.Reader, max int) (Event, error) {
	var event Event
	lineStart := 0
	for len(event.Raw) < max {
		b, err := r.ReadByte()
		if err != nil {
			if err == io.EOF && len(event.Raw) > 0 {
				err = io.ErrUnexpectedEOF
			}
			return Event{}, err
		}
		event.Raw = append(event.Raw, b)
		if b != '\n' {
			continue
		}

		line := bytes.TrimSuffix(event.Raw[lineStart:len(event.Raw)-1], []byte("\r"))
		if len(line) == 0 {
			event.Data = bytes.TrimSuffix(event.Data, []byte("\n"))
			return event, nil
		}
		lineStart = len(event.Raw)
		field, value := sseField(line)
		switch string(field) {
		case "event":
			event.Name = string(value)
		case "data":
			event.Data = append(event.Data, value...)
			event.Data = append(event.Data, '\n')
		}
	}
	return Event{}, errors.New("first SSE event exceeds byte limit")
}

func sseField(line []byte) (field, value []byte) {
	field, value, _ = bytes.Cut(line, []byte(":"))
	return field, bytes.TrimPrefix(value, []byte(" "))
}
