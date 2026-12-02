package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

const downstreamWriteTimeout = 15 * time.Second

var (
	ErrIdleTimeout = errors.New("upstream idle timeout")
	ErrClientGone  = errors.New("client gone")
)

// Pump forwards prefix and then each read from src. An idle duration at or
// below zero disables the idle timer. The caller owns src and must close it
// or cancel the upstream request to release any blocked Read after Pump returns.
func Pump(ctx context.Context, w http.ResponseWriter, src io.Reader, prefix []byte, idle time.Duration, m *Meter) (int64, error) {
	if ctx.Err() != nil {
		return 0, ErrClientGone
	}
	if m != nil {
		defer func() {
			// Drop any incomplete frame when forwarding ends.
			m.pending = nil
		}()
	}

	var written int64
	controller := http.NewResponseController(w)
	defer controller.SetWriteDeadline(time.Time{})
	setDeadline := func() error {
		err := controller.SetWriteDeadline(time.Now().Add(downstreamWriteTimeout))
		if errors.Is(err, http.ErrNotSupported) {
			return nil
		}
		return err
	}
	forward := func(chunk []byte) error {
		if err := setDeadline(); err != nil {
			return ErrClientGone
		}
		n, err := w.Write(chunk)
		written += int64(n)
		if err == nil && n == len(chunk) {
			err = setDeadline()
			if err == nil {
				err = controller.Flush()
			}
			if errors.Is(err, http.ErrNotSupported) {
				err = nil
			}
		}
		_ = controller.SetWriteDeadline(time.Time{})
		if m != nil {
			m.Feed(chunk)
		}
		if err != nil || n != len(chunk) || ctx.Err() != nil {
			return ErrClientGone
		}
		return nil
	}

	if len(prefix) > 0 {
		if err := forward(prefix); err != nil {
			return written, err
		}
	}

	var timer *time.Timer
	var timeout <-chan time.Time
	if idle > 0 {
		timer = time.NewTimer(idle)
		defer timer.Stop()
		timeout = timer.C
	}

	type readResult struct {
		n   int
		err error
	}
	buf := make([]byte, 32<<10)
	next := make(chan struct{})
	reads := make(chan readResult)
	done := make(chan struct{})
	defer close(done)
	// Read only on request so the buffer can be reused after each write and flush.
	go func() {
		for {
			select {
			case <-done:
				return
			case <-next:
			}

			n, err := src.Read(buf)
			select {
			case <-done:
				return
			case reads <- readResult{n: n, err: err}:
			}
			if err != nil {
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return written, ErrClientGone
		case next <- struct{}{}:
		}
		select {
		case <-ctx.Done():
			return written, ErrClientGone
		case <-timeout:
			if ctx.Err() != nil {
				return written, ErrClientGone
			}
			return written, ErrIdleTimeout
		case read := <-reads:
			if ctx.Err() != nil {
				return written, ErrClientGone
			}
			if read.n > 0 {
				if err := forward(buf[:read.n]); err != nil {
					return written, err
				}
				if timer != nil {
					timer.Reset(idle)
				}
			}
			if errors.Is(read.err, io.EOF) {
				return written, nil
			}
			if read.err != nil {
				return written, read.err
			}
		}
	}
}

// WriteSSEError emits and flushes a terminal SSE error frame.
func WriteSSEError(w http.ResponseWriter, typ, msg string) {
	data, _ := json.Marshal(map[string]any{
		"type":  "error",
		"error": map[string]string{"type": typ, "message": msg},
	})
	if _, err := io.WriteString(w, "event: error\ndata: "+string(data)+"\n\n"); err == nil {
		_ = http.NewResponseController(w).Flush()
	}
}
