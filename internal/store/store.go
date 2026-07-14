// Package store implements the key-value state machine that sits on top of the
// Raft consensus layer. It provides the StateMachine interface that Raft uses to
// apply committed log entries, and to take/restore snapshots for log compaction.
//
// The current implementation uses BadgerDB as the backing store for its
// performance characteristics (LSM-tree based, optimized for SSDs).
package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"

	badger "github.com/dgraph-io/badger/v4"
	"go.uber.org/zap"

	"github.com/sakshamgoswami/concord/internal/shard"
)

// CommandType identifies the type of state machine command.
type CommandType uint8

const (
	CommandPut    CommandType = 0
	CommandDelete CommandType = 1
)

// Command represents a state machine command to be applied.
type Command struct {
	Type  CommandType
	Key   []byte
	Value []byte // Empty for Delete
}

// EncodeCommand serializes a command for storage in the Raft log.
// Format: [type (1B)] [key_len (4B)] [key] [value_len (4B)] [value]
func EncodeCommand(cmd *Command) []byte {
	keyLen := len(cmd.Key)
	valLen := len(cmd.Value)
	buf := make([]byte, 1+4+keyLen+4+valLen)

	buf[0] = byte(cmd.Type)
	binary.LittleEndian.PutUint32(buf[1:5], uint32(keyLen))
	copy(buf[5:5+keyLen], cmd.Key)
	binary.LittleEndian.PutUint32(buf[5+keyLen:9+keyLen], uint32(valLen))
	copy(buf[9+keyLen:], cmd.Value)

	return buf
}

// DecodeCommand deserializes a command from the Raft log.
func DecodeCommand(data []byte) (*Command, error) {
	if len(data) < 9 { // minimum: type(1) + keyLen(4) + valLen(4)
		return nil, fmt.Errorf("command data too short: %d bytes", len(data))
	}

	cmd := &Command{
		Type: CommandType(data[0]),
	}

	keyLen := binary.LittleEndian.Uint32(data[1:5])
	if uint32(len(data)) < 9+keyLen {
		return nil, fmt.Errorf("command data too short for key length %d", keyLen)
	}
	cmd.Key = make([]byte, keyLen)
	copy(cmd.Key, data[5:5+keyLen])

	valLen := binary.LittleEndian.Uint32(data[5+keyLen : 9+keyLen])
	if uint32(len(data)) < 9+keyLen+valLen {
		return nil, fmt.Errorf("command data too short for value length %d", valLen)
	}
	cmd.Value = make([]byte, valLen)
	copy(cmd.Value, data[9+keyLen:9+keyLen+valLen])

	return cmd, nil
}

// StateMachine is the interface for the replicated state machine.
// Raft calls Apply for committed entries, and Snapshot/Restore for log compaction.
type StateMachine interface {
	// Apply applies a committed command to the state machine.
	Apply(cmd *Command) error

	// Get retrieves the value for a key. Returns (value, found, error).
	Get(key []byte) ([]byte, bool, error)

	// Snapshot serializes the entire state machine into a reader.
	// The caller is responsible for closing the reader.
	Snapshot() (io.ReadCloser, error)

	// Restore replaces the state machine's state with data from the reader.
	Restore(reader io.ReadCloser) error

	// Close shuts down the state machine.
	Close() error
}

// BadgerStore implements StateMachine using BadgerDB.
type BadgerStore struct {
	db     *badger.DB
	dir    string
	logger *zap.Logger
}

// NewBadgerStore creates a new BadgerDB-backed state machine.
func NewBadgerStore(dir string, logger *zap.Logger) (*BadgerStore, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("creating store directory: %w", err)
	}

	opts := badger.DefaultOptions(dir).
		WithLogger(nil) // Suppress BadgerDB's own logging; we use zap

	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("opening BadgerDB: %w", err)
	}

	return &BadgerStore{
		db:     db,
		dir:    dir,
		logger: logger,
	}, nil
}

// Apply applies a committed command to the state machine.
func (s *BadgerStore) Apply(cmd *Command) error {
	switch cmd.Type {
	case CommandPut:
		return s.db.Update(func(txn *badger.Txn) error {
			return txn.Set(cmd.Key, cmd.Value)
		})
	case CommandDelete:
		return s.db.Update(func(txn *badger.Txn) error {
			return txn.Delete(cmd.Key)
		})
	default:
		return fmt.Errorf("unknown command type: %d", cmd.Type)
	}
}

// Get retrieves the value for a key.
func (s *BadgerStore) Get(key []byte) ([]byte, bool, error) {
	var val []byte
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		val, err = item.ValueCopy(nil)
		return err
	})
	if err != nil {
		if err == badger.ErrKeyNotFound {
			return nil, false, nil
		}
		return nil, false, err
	}
	return val, true, nil
}

// Snapshot serializes the entire state machine.
// Format: repeated [key_len (4B)] [key] [value_len (4B)] [value]
func (s *BadgerStore) Snapshot() (io.ReadCloser, error) {
	var buf bytes.Buffer

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchSize = 100
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := item.KeyCopy(nil)
			val, err := item.ValueCopy(nil)
			if err != nil {
				return fmt.Errorf("copying value: %w", err)
			}

			// Write key
			keyLen := make([]byte, 4)
			binary.LittleEndian.PutUint32(keyLen, uint32(len(key)))
			buf.Write(keyLen)
			buf.Write(key)

			// Write value
			valLen := make([]byte, 4)
			binary.LittleEndian.PutUint32(valLen, uint32(len(val)))
			buf.Write(valLen)
			buf.Write(val)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("creating snapshot: %w", err)
	}

	return io.NopCloser(bytes.NewReader(buf.Bytes())), nil
}

// Restore replaces the state machine's state with data from the reader.
func (s *BadgerStore) Restore(reader io.ReadCloser) error {
	defer reader.Close()

	// Drop all existing data
	if err := s.db.DropAll(); err != nil {
		return fmt.Errorf("dropping existing data: %w", err)
	}

	data, err := io.ReadAll(reader)
	if err != nil {
		return fmt.Errorf("reading snapshot data: %w", err)
	}

	if len(data) == 0 {
		return nil // Empty snapshot
	}

	// Parse and restore key-value pairs
	wb := s.db.NewWriteBatch()
	defer wb.Cancel()

	offset := 0
	for offset < len(data) {
		// Read key
		if offset+4 > len(data) {
			return fmt.Errorf("truncated snapshot at offset %d", offset)
		}
		keyLen := binary.LittleEndian.Uint32(data[offset : offset+4])
		offset += 4

		if offset+int(keyLen) > len(data) {
			return fmt.Errorf("truncated snapshot key at offset %d", offset)
		}
		key := make([]byte, keyLen)
		copy(key, data[offset:offset+int(keyLen)])
		offset += int(keyLen)

		// Read value
		if offset+4 > len(data) {
			return fmt.Errorf("truncated snapshot at offset %d", offset)
		}
		valLen := binary.LittleEndian.Uint32(data[offset : offset+4])
		offset += 4

		if offset+int(valLen) > len(data) {
			return fmt.Errorf("truncated snapshot value at offset %d", offset)
		}
		val := make([]byte, valLen)
		copy(val, data[offset:offset+int(valLen)])
		offset += int(valLen)

		if err := wb.Set(key, val); err != nil {
			return fmt.Errorf("restoring key: %w", err)
		}
	}

	return wb.Flush()
}

// Close closes the BadgerDB instance.
func (s *BadgerStore) Close() error {
	return s.db.Close()
}

// ShardKeyValuePair represents a single key-value pair for shard export/import.
type ShardKeyValuePair struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

// ExportShard serializes all key-value pairs belonging to the given shard.
func (s *BadgerStore) ExportShard(shardID uint32) ([]byte, error) {
	var pairs []ShardKeyValuePair

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchSize = 100
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := item.KeyCopy(nil)
			if shard.ShardID(key) == shardID {
				val, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				pairs = append(pairs, ShardKeyValuePair{Key: key, Value: val})
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return json.Marshal(pairs)
}

// ImportShard writes imported key-value pairs to BadgerStore.
func (s *BadgerStore) ImportShard(data []byte) error {
	var pairs []ShardKeyValuePair
	if err := json.Unmarshal(data, &pairs); err != nil {
		return err
	}

	wb := s.db.NewWriteBatch()
	defer wb.Cancel()

	for _, pair := range pairs {
		if err := wb.Set(pair.Key, pair.Value); err != nil {
			return err
		}
	}

	return wb.Flush()
}

// DeleteShard removes all keys belonging to the given shard.
func (s *BadgerStore) DeleteShard(shardID uint32) error {
	var keys [][]byte

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			key := it.Item().KeyCopy(nil)
			if shard.ShardID(key) == shardID {
				keys = append(keys, key)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	wb := s.db.NewWriteBatch()
	defer wb.Cancel()

	for _, key := range keys {
		if err := wb.Delete(key); err != nil {
			return err
		}
	}

	return wb.Flush()
}
