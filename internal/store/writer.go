package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const (
	batchSize     = 256
	batchInterval = 200 * time.Millisecond
)

type writeRequest struct {
	ctx    context.Context
	run    func(*sql.DB) error
	result chan error
}

func (s *Store) runWriter(db *sql.DB, ready chan<- error) {
	defer func() {
		s.writerErr = errors.Join(s.writerErr, db.Close())
		close(s.done)
	}()
	_, err := db.Exec(schema)
	ready <- err
	if err != nil {
		return
	}
	s.writerErr = s.writeLoop(db)
}

func (s *Store) writeLoop(db *sql.DB) error {
	batch := make([]func(*sql.Tx) error, 0, batchSize)
	timer := time.NewTimer(batchInterval)
	timer.Stop()
	defer timer.Stop()
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := transaction(context.Background(), db, func(tx *sql.Tx) error {
			for _, write := range batch {
				if err := write(tx); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			// Retain the batch and retry without growing it beyond the limit.
			timer.Reset(batchInterval)
			return err
		}
		clear(batch)
		batch = batch[:0]
		timer.Stop()
		return nil
	}
	drain := func() error {
		// Snapshot the queue length so producers cannot starve synchronous work.
		queued := len(s.async)
		for range queued {
			if len(batch) == batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
			batch = append(batch, <-s.async)
		}
		return flush()
	}
	for {
		async := s.async
		if len(batch) == batchSize {
			async = nil
		}
		select {
		case <-s.stop:
			return drain()
		case request := <-s.writes:
			if err := request.ctx.Err(); err != nil {
				request.result <- err
				continue
			}
			if err := drain(); err != nil {
				request.result <- err
				continue
			}
			request.result <- request.run(db)
		case write := <-async:
			batch = append(batch, write)
			if len(batch) == 1 {
				timer.Reset(batchInterval)
			}
			if len(batch) == batchSize {
				flush()
			}
		case <-timer.C:
			flush()
		}
	}
}

func transaction(ctx context.Context, db *sql.DB, write func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := write(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) onWriter(ctx context.Context, run func(*sql.DB) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-s.stop:
		return sql.ErrConnDone
	default:
	}
	request := writeRequest{ctx: ctx, run: run, result: make(chan error, 1)}
	select {
	case s.writes <- request:
		// Once accepted, wait for the transaction's final result, including commit.
		return <-request.result
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stop:
		return sql.ErrConnDone
	}
}

func (s *Store) do(ctx context.Context, write func(*sql.Tx) error) error {
	return s.onWriter(ctx, func(db *sql.DB) error {
		return transaction(ctx, db, write)
	})
}

func (s *Store) enqueueAsync(write func(*sql.Tx) error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.closed {
		select {
		case s.async <- write:
		case <-s.closing:
		}
	}
}
