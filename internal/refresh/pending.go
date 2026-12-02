package refresh

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// The recovery file contains only an already sealed credential and the
// metadata needed by startup replay. In particular, write.previous stays in memory.
type pendingRecord struct {
	Cred    []byte `json:"cred"`
	Version int64  `json:"version"`
	Exp     int64  `json:"exp"`
	At      int64  `json:"at"`
}

func (r *Refresher) pendingPath(id string) (string, error) {
	if !filepath.IsLocal(id) || filepath.Base(id) != id || id == "." {
		return "", errors.New("invalid pending account ID")
	}
	return filepath.Join(r.opt.DataDir, "pending-creds", id), nil
}

// spill writes before the first database attempt, so even a crash while a
// synchronous commit is blocked leaves the new encrypted generation available.
func (r *Refresher) spill(id string, w *write) error {
	path, err := r.pendingPath(id)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if err := syncDirectory(r.opt.DataDir); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".pending-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := json.NewEncoder(f).Encode(pendingRecord{Cred: w.blob, Version: w.version, Exp: w.exp.Unix(), At: w.at.Unix()}); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func (r *Refresher) removeSpill(id string) error {
	path, err := r.pendingPath(id)
	if err != nil {
		// An ID rejected by pendingPath could never have been spilled.
		return nil
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
