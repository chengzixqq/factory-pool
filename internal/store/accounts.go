package store

import (
	"context"
	"database/sql"
	"errors"
)

type AccountRow struct {
	ID, Name, Identity, State, LastError                          string
	Concurrency                                                   int
	Cred                                                          []byte
	CredVersion, AccessExp, CooldownUntil, RefreshedAt, CreatedAt int64
}

type AccountPatch struct {
	Name        *string
	State       *string
	Concurrency *int
	LastError   *string
}

func (s *Store) LoadAccounts(ctx context.Context) ([]AccountRow, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT id, name, identity, state, last_error,
        concurrency, cred, cred_version, access_exp, cooldown_until, refreshed_at, created_at
        FROM accounts ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	accounts := make([]AccountRow, 0)
	for rows.Next() {
		var row AccountRow
		if err := rows.Scan(&row.ID, &row.Name, &row.Identity, &row.State, &row.LastError,
			&row.Concurrency, &row.Cred, &row.CredVersion, &row.AccessExp,
			&row.CooldownUntil, &row.RefreshedAt, &row.CreatedAt); err != nil {
			return nil, err
		}
		accounts = append(accounts, row)
	}
	return accounts, rows.Err()
}

// LoadAccount reads a single account, including its guarded credentials.
func (s *Store) LoadAccount(ctx context.Context, id string) (AccountRow, error) {
	var row AccountRow
	err := s.readDB.QueryRowContext(ctx, `SELECT id, name, identity, state, last_error,
        concurrency, cred, cred_version, access_exp, cooldown_until, refreshed_at, created_at
        FROM accounts WHERE id = ?`, id).Scan(
		&row.ID, &row.Name, &row.Identity, &row.State, &row.LastError,
		&row.Concurrency, &row.Cred, &row.CredVersion, &row.AccessExp,
		&row.CooldownUntil, &row.RefreshedAt, &row.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return AccountRow{}, ErrNotFound
	}
	return row, err
}

func (s *Store) InsertAccount(ctx context.Context, row AccountRow) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO accounts
            (id, name, identity, state, last_error, concurrency, cred, cred_version,
             access_exp, cooldown_until, refreshed_at, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			row.ID, row.Name, row.Identity, row.State, row.LastError, row.Concurrency,
			row.Cred, row.CredVersion, row.AccessExp, row.CooldownUntil, row.RefreshedAt, row.CreatedAt)
		return err
	})
}

func (s *Store) SaveCred(ctx context.Context, id string, cred []byte, version, accessExp, refreshedAt int64) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE accounts SET cred = ?, cred_version = ?,
            access_exp = ?, refreshed_at = ? WHERE id = ? AND cred_version < ?`,
			cred, version, accessExp, refreshedAt, id, version)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil || n > 0 {
			return err
		}
		var exists int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM accounts WHERE id = ?`, id).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	})
}

func (s *Store) PatchAccount(ctx context.Context, id string, p AccountPatch) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		return requireRow(tx.ExecContext(ctx, `UPDATE accounts SET
            name = COALESCE(?, name), state = COALESCE(?, state),
            concurrency = COALESCE(?, concurrency), last_error = COALESCE(?, last_error)
            WHERE id = ?`, p.Name, p.State, p.Concurrency, p.LastError, id))
	})
}

func (s *Store) SetAccountStateAsync(id, state, lastError string, cooldownUntil int64) {
	s.enqueueAsync(func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE accounts SET state = ?, last_error = ?, cooldown_until = ? WHERE id = ?`,
			state, lastError, cooldownUntil, id)
		return err
	})
}

func (s *Store) DeleteAccount(ctx context.Context, id string) error {
	return s.do(ctx, func(tx *sql.Tx) error {
		return requireRow(tx.ExecContext(ctx, `DELETE FROM accounts WHERE id = ?`, id))
	})
}

// RestoreRefreshLogin conditionally clears a refresh-origin login state.
func (s *Store) RestoreRefreshLogin(ctx context.Context, id string, version int64, expectedState, expectedReason, newState string) (bool, error) {
	var changed bool
	err := s.do(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE accounts SET state = ?, last_error = ''
			WHERE id = ? AND cred_version = ? AND (state = ? OR (state = 'disabled' AND ? = 'disabled_needs_login')) AND last_error = ?`,
			newState, id, version, expectedState, expectedState, expectedReason)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		changed = count > 0
		return err
	})
	return changed, err
}
