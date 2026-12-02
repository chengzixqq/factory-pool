package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

func TestPumpPingsResetIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ping = "event: ping\ndata: {\"type\":\"ping\"}\n\n"
		src := timedPipe(t, func(upstream *io.PipeWriter) {
			for range 12 {
				time.Sleep(40 * time.Millisecond)
				if _, err := io.WriteString(upstream, ping); err != nil {
					return
				}
			}
			time.Sleep(20 * time.Millisecond)
		})

		w := httptest.NewRecorder()
		start := time.Now()
		n, err := Pump(context.Background(), w, src, nil, 100*time.Millisecond, &Meter{})
		if err != nil {
			t.Errorf("pump ended during ping stream: %v", err)
		}
		if elapsed := time.Since(start); elapsed != 500*time.Millisecond {
			t.Errorf("pump ended after %v, want 500ms", elapsed)
		}
		if n != int64(12*len(ping)) || w.Body.String() != strings.Repeat(ping, 12) {
			t.Errorf("forwarded %d bytes, want all 12 pings", n)
		}
	})
}

func TestPumpIdleTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := timedPipe(t, func(upstream *io.PipeWriter) {
			time.Sleep(200 * time.Millisecond)
		})

		start := time.Now()
		n, err := Pump(context.Background(), httptest.NewRecorder(), src, nil, 100*time.Millisecond, nil)
		if !errors.Is(err, ErrIdleTimeout) {
			t.Errorf("pump error = %v, want ErrIdleTimeout", err)
		}
		if elapsed := time.Since(start); elapsed != 100*time.Millisecond || n != 0 {
			t.Errorf("forwarded %d bytes after %v, want zero at 100ms", n, elapsed)
		}
	})
}

type slowWriter struct {
	*httptest.ResponseRecorder
	delay time.Duration
}

func (w *slowWriter) Write(p []byte) (int, error) {
	time.Sleep(w.delay)
	return w.ResponseRecorder.Write(p)
}

func TestPumpSlowClientIsNotUpstreamIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := timedPipe(t, func(upstream *io.PipeWriter) {
			io.WriteString(upstream, "a")
			io.WriteString(upstream, "b")
		})
		w := &slowWriter{ResponseRecorder: httptest.NewRecorder(), delay: 150 * time.Millisecond}
		n, err := Pump(context.Background(), w, src, nil, 100*time.Millisecond, nil)
		if n != 2 || err != nil {
			t.Errorf("pump = %d, %v; want 2, nil", n, err)
		}
	})
}

func timedPipe(t *testing.T, produce func(*io.PipeWriter)) *io.PipeReader {
	t.Helper()
	src, upstream := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer upstream.Close()
		produce(upstream)
	}()
	t.Cleanup(func() {
		src.Close()
		<-done
	})
	return src
}

type flushRecorder struct {
	*httptest.ResponseRecorder
	times   []time.Time
	lengths []int
}

func (w *flushRecorder) Flush() {
	w.ResponseRecorder.Flush()
	w.times = append(w.times, time.Now())
	w.lengths = append(w.lengths, w.Body.Len())
}

func TestPumpFlushesEachChunk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		chunks := []string{"a", "bc", "def"}
		src := timedPipe(t, func(upstream *io.PipeWriter) {
			for _, chunk := range chunks {
				time.Sleep(10 * time.Millisecond)
				if _, err := io.WriteString(upstream, chunk); err != nil {
					return
				}
			}
		})

		w := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
		start := time.Now()
		n, err := Pump(context.Background(), w, src, nil, 100*time.Millisecond, nil)
		if n != 6 || err != nil || w.Body.String() != "abcdef" {
			t.Errorf("pump forwarded %d bytes, body length %d, error %v, want all 6 bytes and EOF",
				n, w.Body.Len(), err)
		}
		if len(w.times) < len(chunks) {
			t.Fatalf("flushes = %d, want at least %d", len(w.times), len(chunks))
		}
		for i, wantLength := range []int{1, 3, 6} {
			if elapsed := w.times[i].Sub(start); elapsed != time.Duration(i+1)*10*time.Millisecond || w.lengths[i] != wantLength {
				t.Errorf("flush %d = %d bytes at %v, want %d bytes at %dms",
					i+1, w.lengths[i], elapsed, wantLength, (i+1)*10)
			}
		}
	})

	t.Run("prefix and oversized line", func(t *testing.T) {
		const prefix = "event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":2}}}\n\n"
		const first = "event: message_delta\ndata: {\"usage\":{\"input_tokens\":999}}"
		const last = "\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
		source := first + strings.Repeat(" ", 1<<20) + last
		w := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
		var meter Meter
		n, err := Pump(context.Background(), w, strings.NewReader(source), []byte(prefix), 0, &meter)
		if n != int64(len(prefix)+len(source)) || err != nil || w.Body.String() != prefix+source {
			t.Errorf("forwarded %d of %d bytes, error %v", n, len(prefix)+len(source), err)
		}
		if len(w.lengths) == 0 || w.lengths[0] != len(prefix) {
			t.Error("prefix was not flushed before the first source chunk")
		}
		if len(w.lengths) < 2 || w.lengths[1]-w.lengths[0] != 32<<10 {
			t.Error("first source flush did not contain one 32 KiB read")
		}
		if meter.Input != 2 || !meter.SawStop {
			t.Errorf("meter input = %d, stop = %t, want 2 and true", meter.Input, meter.SawStop)
		}
	})
}

type shortResponseWriter struct {
	http.ResponseWriter
}

func (w shortResponseWriter) Write(p []byte) (int, error) {
	return w.ResponseWriter.Write(p[:1])
}

func TestPumpClientGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		src, upstream := io.Pipe()
		defer src.Close()
		defer upstream.Close()
		start := time.Now()
		n, err := Pump(ctx, httptest.NewRecorder(), src, nil, 100*time.Millisecond, nil)
		if !errors.Is(err, ErrClientGone) {
			t.Errorf("pump error = %v, want ErrClientGone", err)
		}
		if elapsed := time.Since(start); elapsed != 10*time.Millisecond || n != 0 {
			t.Errorf("forwarded %d bytes after %v, want zero at 10ms", n, elapsed)
		}
	})

	t.Run("short write", func(t *testing.T) {
		w := shortResponseWriter{httptest.NewRecorder()}
		n, err := Pump(context.Background(), w, iotest.DataErrReader(strings.NewReader("chunk")), nil, 0, nil)
		if n != 1 || !errors.Is(err, ErrClientGone) {
			t.Errorf("pump returned %d, %v, want one byte and ErrClientGone", n, err)
		}
	})
}

func TestPumpWriteSSEError(t *testing.T) {
	w := httptest.NewRecorder()
	const msg = "try again\nshortly"
	WriteSSEError(w, "api_error", msg)
	line, rest, ok := strings.Cut(w.Body.String(), "\n")
	if !w.Flushed || !ok || line != "event: error" || !strings.HasPrefix(rest, "data: ") || !strings.HasSuffix(rest, "\n\n") {
		t.Fatal("error event was not framed and flushed")
	}
	var body struct {
		Type  string
		Error struct{ Type, Message string }
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(rest, "data: ")), &body); err != nil {
		t.Fatalf("malformed error JSON: %v", err)
	}
	if body.Type != "error" || body.Error.Type != "api_error" || body.Error.Message != msg {
		t.Errorf("error event fields = %+v, want error/api_error with the supplied message", body)
	}
}
