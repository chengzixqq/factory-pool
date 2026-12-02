package store

// AsyncFailed counts asynchronous writes discarded after transaction failure.
func (s *Store) AsyncFailed() uint64 { return s.asyncFailed.Load() }

// AsyncDropped counts state and audit writes rejected during enqueue.
// Usage enqueue rejection is reported to the caller by RecordUsage.
func (s *Store) AsyncDropped() uint64 { return s.asyncDropped.Load() }
