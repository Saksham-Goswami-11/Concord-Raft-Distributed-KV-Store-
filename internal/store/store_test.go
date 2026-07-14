package store

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func testStore(t *testing.T) *BadgerStore {
	t.Helper()
	dir := t.TempDir()
	logger := zap.NewNop()
	store, err := NewBadgerStore(dir, logger)
	require.NoError(t, err)
	t.Cleanup(func() { store.Close() })
	return store
}

func TestBadgerStore_PutAndGet(t *testing.T) {
	s := testStore(t)

	// Put a key
	err := s.Apply(&Command{
		Type:  CommandPut,
		Key:   []byte("hello"),
		Value: []byte("world"),
	})
	require.NoError(t, err)

	// Get it back
	val, found, err := s.Get([]byte("hello"))
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, []byte("world"), val)
}

func TestBadgerStore_GetMissing(t *testing.T) {
	s := testStore(t)

	val, found, err := s.Get([]byte("nonexistent"))
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, val)
}

func TestBadgerStore_Delete(t *testing.T) {
	s := testStore(t)

	// Put then delete
	require.NoError(t, s.Apply(&Command{Type: CommandPut, Key: []byte("key"), Value: []byte("val")}))

	val, found, err := s.Get([]byte("key"))
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, []byte("val"), val)

	require.NoError(t, s.Apply(&Command{Type: CommandDelete, Key: []byte("key")}))

	val, found, err = s.Get([]byte("key"))
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, val)
}

func TestBadgerStore_Overwrite(t *testing.T) {
	s := testStore(t)

	require.NoError(t, s.Apply(&Command{Type: CommandPut, Key: []byte("key"), Value: []byte("v1")}))
	require.NoError(t, s.Apply(&Command{Type: CommandPut, Key: []byte("key"), Value: []byte("v2")}))

	val, found, err := s.Get([]byte("key"))
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, []byte("v2"), val)
}

func TestBadgerStore_SnapshotAndRestore(t *testing.T) {
	s1 := testStore(t)

	// Put some data
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		val := []byte(fmt.Sprintf("value-%03d", i))
		require.NoError(t, s1.Apply(&Command{Type: CommandPut, Key: key, Value: val}))
	}

	// Take snapshot
	snap, err := s1.Snapshot()
	require.NoError(t, err)

	// Create a new store and restore
	s2 := testStore(t)
	err = s2.Restore(snap)
	require.NoError(t, err)

	// Verify all data
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		expectedVal := []byte(fmt.Sprintf("value-%03d", i))
		val, found, err := s2.Get(key)
		require.NoError(t, err)
		assert.True(t, found, "key %s should exist", key)
		assert.Equal(t, expectedVal, val, "value mismatch for key %s", key)
	}
}

func TestBadgerStore_RestoreOverwrites(t *testing.T) {
	s := testStore(t)

	// Put initial data
	require.NoError(t, s.Apply(&Command{Type: CommandPut, Key: []byte("old"), Value: []byte("data")}))

	// Create snapshot from another store
	s2 := testStore(t)
	require.NoError(t, s2.Apply(&Command{Type: CommandPut, Key: []byte("new"), Value: []byte("data")}))
	snap, err := s2.Snapshot()
	require.NoError(t, err)

	// Restore — old data should be gone
	err = s.Restore(snap)
	require.NoError(t, err)

	_, found, err := s.Get([]byte("old"))
	require.NoError(t, err)
	assert.False(t, found, "old key should be gone after restore")

	val, found, err := s.Get([]byte("new"))
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, []byte("data"), val)
}

func TestCommand_EncodeDecode(t *testing.T) {
	tests := []struct {
		name string
		cmd  *Command
	}{
		{
			name: "put command",
			cmd:  &Command{Type: CommandPut, Key: []byte("key"), Value: []byte("value")},
		},
		{
			name: "delete command",
			cmd:  &Command{Type: CommandDelete, Key: []byte("key"), Value: []byte{}},
		},
		{
			name: "empty key and value",
			cmd:  &Command{Type: CommandPut, Key: []byte{}, Value: []byte{}},
		},
		{
			name: "large value",
			cmd:  &Command{Type: CommandPut, Key: []byte("k"), Value: make([]byte, 1024*1024)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded := EncodeCommand(tt.cmd)
			decoded, err := DecodeCommand(encoded)
			require.NoError(t, err)
			assert.Equal(t, tt.cmd.Type, decoded.Type)
			assert.Equal(t, tt.cmd.Key, decoded.Key)
			assert.Equal(t, tt.cmd.Value, decoded.Value)
		})
	}
}

// Need fmt for Sprintf in tests
func init() {}
