package store

import (
	"context"
	"database/sql"
)

type MemberRow struct {
	ID, Name, Digest, Prefix string
	RPM, Concurrency         int
	Enabled                  bool
	CreatedAt                int64
}

type MemberPatch struct {
	Name        *string
	RPM         *int
	Concurrency *int
	Enabled     *bool
}

func (s *Store) LoadMembers(ctx context.Context) ([]MemberRow, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT id, name, digest, prefix, rpm, concurrency, enabled, created_at
        FROM members ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	members := make([]MemberRow, 0)
	for rows.Next() {
		var row MemberRow
		if err := rows.Scan(&row.ID, &row.Name, &row.Digest, &row.Prefix, &row.RPM,
			&row.Concurrency, &row.Enabled, &row.CreatedAt); err != nil {
			return nil, err
		}
		members = append(members, row)
	}
	return members, rows.Err()
}

func (s *Store) InsertMember(ctx context.Context, row MemberRow) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO members
            (id, name, digest, prefix, rpm, concurrency, enabled, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, row.ID, row.Name, row.Digest, row.Prefix,
			row.RPM, row.Concurrency, row.Enabled, row.CreatedAt)
		return err
	})
}

func (s *Store) PatchMember(ctx context.Context, id string, p MemberPatch) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		return requireRow(tx.ExecContext(ctx, `UPDATE members SET
            name = COALESCE(?, name), rpm = COALESCE(?, rpm),
            concurrency = COALESCE(?, concurrency), enabled = COALESCE(?, enabled)
            WHERE id = ?`, p.Name, p.RPM, p.Concurrency, p.Enabled, id))
	})
}

func (s *Store) DeleteMember(ctx context.Context, id string) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		return requireRow(tx.ExecContext(ctx, `DELETE FROM members WHERE id = ?`, id))
	})
}
