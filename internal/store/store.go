// Package store persists account metadata, encrypted credentials and usage counters.
// Callers must pass encrypted credentials and sanitized error and audit metadata.
package store

import (
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	_ "modernc.org/sqlite"
)

var (
	ErrLocked   = errors.New("store: data directory is locked")
	ErrNotFound = errors.New("store: row not found")
)

type Store struct {
	readDB *sql.DB
	path   string
	lock   *os.File

	writes  chan writeRequest
	async   chan func(*sql.Tx) error
	closing chan struct{}
	stop    chan struct{}
	done    chan struct{}

	mu        sync.RWMutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
	writerErr error

	asyncFailed  atomic.Uint64 // Async writes discarded after individual transaction failure.
	asyncDropped atomic.Uint64 // State and audit writes discarded during enqueue.
}

func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	lock, err := acquireLock(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "pool.db")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, errors.Join(err, releaseLock(lock))
	}
	permErr := file.Chmod(0o600)
	if err := errors.Join(permErr, file.Close()); err != nil {
		return nil, errors.Join(err, releaseLock(lock))
	}
	writeDB, err := sql.Open("sqlite", sqliteDSN(path, false))
	if err != nil {
		return nil, errors.Join(err, releaseLock(lock))
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)
	s := &Store{
		path:    path,
		lock:    lock,
		writes:  make(chan writeRequest),
		async:   make(chan func(*sql.Tx) error, 8192),
		closing: make(chan struct{}),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	ready := make(chan error, 1)
	go s.runWriter(writeDB, ready)
	if err := <-ready; err != nil {
		return nil, errors.Join(err, s.Close())
	}
	s.readDB, err = sql.Open("sqlite", sqliteDSN(path, true))
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	s.readDB.SetMaxOpenConns(4)
	s.readDB.SetMaxIdleConns(4)
	if err := s.readDB.Ping(); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

func sqliteDSN(path string, readOnly bool) string {
	u := url.URL{Scheme: "file", Path: path}
	q := url.Values{}
	for _, pragma := range []string{"journal_mode(WAL)", "synchronous(FULL)", "foreign_keys(ON)", "busy_timeout(5000)"} {
		q.Add("_pragma", pragma)
	}
	if readOnly {
		q.Set("mode", "ro")
		q.Add("_pragma", "query_only(ON)")
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		// Release producers waiting for queue capacity before waiting for their locks.
		close(s.closing)
		s.mu.Lock()
		s.closed = true
		close(s.stop)
		s.mu.Unlock()
		<-s.done
		var readErr error
		if s.readDB != nil {
			readErr = s.readDB.Close()
		}
		s.closeErr = errors.Join(s.writerErr, readErr, releaseLock(s.lock))
	})
	return s.closeErr
}

func requireRow(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
