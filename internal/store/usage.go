package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type UsageRecord struct {
	At                                               int64
	MemberID, AccountID, Model, Status               string
	HTTPStatus                                       int
	Input, Output, CacheRead, CacheWrite, DurationMS int64
}

type UsageQuery struct {
	GroupBy  string
	From, To int64
}

type UsageAgg struct {
	Key                                                    string
	Requests, Errors, Input, Output, CacheRead, CacheWrite int64
}

func (s *Store) RecordUsage(record UsageRecord) bool {
	if !s.mu.TryRLock() {
		return false
	}
	defer s.mu.RUnlock()
	if s.closed {
		return false
	}
	select {
	case s.async <- func(tx *sql.Tx) error { return insertUsage(tx, record) }:
		return true
	default:
		return false
	}
}

func insertUsage(tx *sql.Tx, record UsageRecord) error {
	_, err := tx.Exec(`INSERT INTO usage
        (at, member_id, account_id, model, status, http_status, input, output, cache_read, cache_write, duration_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, record.At, record.MemberID, record.AccountID,
		record.Model, record.Status, record.HTTPStatus, record.Input, record.Output,
		record.CacheRead, record.CacheWrite, record.DurationMS)
	if err != nil {
		return err
	}
	errorCount := 0
	if record.Status != "ok" {
		errorCount = 1
	}
	_, err = tx.Exec(`INSERT INTO usage_daily
        (day, member_id, account_id, model, requests, errors, input, output, cache_read, cache_write)
        VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?)
        ON CONFLICT(day, member_id, account_id, model) DO UPDATE SET
            requests = requests + 1, errors = errors + excluded.errors,
            input = input + excluded.input, output = output + excluded.output,
            cache_read = cache_read + excluded.cache_read, cache_write = cache_write + excluded.cache_write`,
		time.Unix(record.At, 0).UTC().Format(time.DateOnly), record.MemberID, record.AccountID,
		record.Model, errorCount, record.Input, record.Output, record.CacheRead, record.CacheWrite)
	return err
}

// QueryUsage includes UTC days intersecting [From, To). A zero bound is unbounded.
func (s *Store) QueryUsage(ctx context.Context, query UsageQuery) ([]UsageAgg, error) {
	column, ok := map[string]string{"member": "member_id", "account": "account_id", "model": "model", "day": "day"}[query.GroupBy]
	if !ok {
		return nil, fmt.Errorf("store: invalid usage grouping")
	}
	if query.From != 0 && query.To != 0 && query.From >= query.To {
		return nil, fmt.Errorf("store: invalid usage time range")
	}
	rows, err := s.readDB.QueryContext(ctx, `SELECT `+column+`,
        SUM(requests), SUM(errors), SUM(input), SUM(output), SUM(cache_read), SUM(cache_write)
        FROM usage_daily WHERE (? = 0 OR day >= ?) AND (? = 0 OR day <= ?)
        GROUP BY `+column+` ORDER BY `+column,
		query.From, time.Unix(query.From, 0).UTC().Format(time.DateOnly),
		query.To, time.Unix(query.To-1, 0).UTC().Format(time.DateOnly))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	aggregates := make([]UsageAgg, 0)
	for rows.Next() {
		var row UsageAgg
		if err := rows.Scan(&row.Key, &row.Requests, &row.Errors, &row.Input,
			&row.Output, &row.CacheRead, &row.CacheWrite); err != nil {
			return nil, err
		}
		aggregates = append(aggregates, row)
	}
	return aggregates, rows.Err()
}

// PurgeUsage removes detail rows and retains long-lived daily aggregates.
func (s *Store) PurgeUsage(ctx context.Context, before int64) (int64, error) {
	var count int64
	err := s.do(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `DELETE FROM usage WHERE at < ?`, before)
		if err != nil {
			return err
		}
		count, err = result.RowsAffected()
		return err
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}
