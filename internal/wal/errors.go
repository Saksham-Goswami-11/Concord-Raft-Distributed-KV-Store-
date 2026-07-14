package wal

import "errors"

var (
	// ErrCorruptRecord indicates a CRC mismatch during record decoding.
	ErrCorruptRecord = errors.New("wal: corrupt record (CRC mismatch)")

	// ErrIncompleteRecord indicates a truncated record, typically from a crash
	// during a write operation.
	ErrIncompleteRecord = errors.New("wal: incomplete record (truncated write)")

	// ErrClosed indicates the WAL has been closed.
	ErrClosed = errors.New("wal: closed")
)
