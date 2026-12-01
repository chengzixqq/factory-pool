package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type ModelRow struct {
	Alias, Upstream string
	Listed          bool
}

type AuditRow struct {
	ID, At                int64
	Actor, Action, Target string
}

func (s *Store) LoadModels(ctx context.Context) ([]ModelRow, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT alias, upstream, listed FROM models ORDER BY alias`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	models := make([]ModelRow, 0)
	for rows.Next() {
		var row ModelRow
		if err := rows.Scan(&row.Alias, &row.Upstream, &row.Listed); err != nil {
			return nil, err
		}
		models = append(models, row)
	}
	return models, rows.Err()
}

func (s *Store) ReplaceModels(ctx context.Context, models []ModelRow) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM models`); err != nil {
			return err
		}
		for _, model := range models {
			if _, err := tx.ExecContext(ctx, `INSERT INTO models(alias, upstream, listed) VALUES (?, ?, ?)`,
				model.Alias, model.Upstream, model.Listed); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) GetSetting(ctx context.Context, k string) (string, error) {
	return s.getValue(ctx, "settings", k)
}

func (s *Store) PutSetting(ctx context.Context, k, v string) error {
	return s.putValue(ctx, "settings", k, v)
}

func (s *Store) GetMeta(ctx context.Context, k string) (string, error) {
	return s.getValue(ctx, "meta", k)
}

func (s *Store) SetMeta(ctx context.Context, k, v string) error {
	return s.putValue(ctx, "meta", k, v)
}

func (s *Store) getValue(ctx context.Context, table, k string) (string, error) {
	var value string
	err := s.readDB.QueryRowContext(ctx, `SELECT v FROM `+table+` WHERE k = ?`, k).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return value, err
}

func (s *Store) putValue(ctx context.Context, table, k, v string) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO `+table+`(k, v) VALUES (?, ?)
            ON CONFLICT(k) DO UPDATE SET v = excluded.v`, k, v)
		return err
	})
}

func (s *Store) Audit(actor, action, target string) {
	at := time.Now().Unix()
	s.enqueueAsync(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO audit(at, actor, action, target) VALUES (?, ?, ?, ?)`, at, actor, action, target)
		return err
	})
}

func (s *Store) ListAudit(ctx context.Context, limit int) ([]AuditRow, error) {
	if limit <= 0 {
		return []AuditRow{}, nil
	}
	rows, err := s.readDB.QueryContext(ctx, `SELECT id, at, actor, action, target FROM audit ORDER BY at DESC, id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	audit := make([]AuditRow, 0)
	for rows.Next() {
		var row AuditRow
		if err := rows.Scan(&row.ID, &row.At, &row.Actor, &row.Action, &row.Target); err != nil {
			return nil, err
		}
		audit = append(audit, row)
	}
	return audit, rows.Err()
}
