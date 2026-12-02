package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

func (s *Store) Backup(ctx context.Context, path string) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	return s.onWriter(ctx, func(db *sql.DB) error {
		tmp := path + ".tmp"
		if err := s.checkBackupPaths(path, tmp); err != nil {
			return err
		}
		if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		file, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		defer os.Remove(tmp)
		if err := file.Close(); err != nil {
			return err
		}
		if _, err := db.ExecContext(ctx, `VACUUM INTO ?`, tmp); err != nil {
			return err
		}
		if err := markSnapshot(ctx, tmp); err != nil {
			return err
		}
		file, err = os.OpenFile(tmp, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		syncErr := file.Sync()
		if err := errors.Join(syncErr, file.Close()); err != nil {
			return err
		}
		return os.Rename(tmp, path)
	})
}

func markSnapshot(ctx context.Context, path string) (err error) {
	db, err := sql.Open("sqlite", sqliteDSN(path, false))
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	defer func() { err = errors.Join(err, db.Close()) }()
	if _, err := db.ExecContext(ctx, `INSERT INTO meta(k, v) VALUES ('backup_snapshot', '1')
        ON CONFLICT(k) DO UPDATE SET v = excluded.v`); err != nil {
		return err
	}
	var busy, logPages, checkpointed int
	if err := db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logPages, &checkpointed); err != nil {
		return err
	}
	if busy != 0 {
		return fmt.Errorf("store: backup checkpoint is busy")
	}
	return nil
}

func (s *Store) checkBackupPaths(paths ...string) error {
	for _, protected := range []string{s.path, s.path + "-wal", s.path + "-shm", s.path + "-journal", filepath.Join(filepath.Dir(s.path), "LOCK")} {
		protectedInfo, _ := os.Stat(protected)
		for _, path := range paths {
			info, _ := os.Stat(path)
			if path == protected || (info != nil && protectedInfo != nil && os.SameFile(info, protectedInfo)) {
				return fmt.Errorf("store: backup destination overlaps live store files")
			}
		}
	}
	return nil
}
