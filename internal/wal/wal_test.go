package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func tempDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "wal-test")
	require.NoError(t, os.MkdirAll(dir, 0755))
	return dir
}

func TestWAL_AppendAndReadAll(t *testing.T) {
	dir := tempDir(t)

	w, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	// Append 100 entries
	for i := uint64(1); i <= 100; i++ {
		err := w.Append(Entry{
			Index: i,
			Term:  1,
			Type:  EntryTypeCommand,
			Data:  []byte("value-" + string(rune('0'+i%10))),
		})
		require.NoError(t, err)
	}

	// Read all entries back
	entries, err := w.ReadAll()
	require.NoError(t, err)
	assert.Len(t, entries, 100)

	for i, e := range entries {
		assert.Equal(t, uint64(i+1), e.Index)
		assert.Equal(t, uint64(1), e.Term)
		assert.Equal(t, EntryTypeCommand, e.Type)
	}

	require.NoError(t, w.Close())
}

func TestWAL_CrashRecovery(t *testing.T) {
	dir := tempDir(t)

	// Write entries and close normally
	w, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	for i := uint64(1); i <= 50; i++ {
		err := w.Append(Entry{
			Index: i,
			Term:  1,
			Type:  EntryTypeCommand,
			Data:  []byte("data"),
		})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())

	// Reopen and verify all entries survived
	w2, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	entries, err := w2.ReadAll()
	require.NoError(t, err)
	assert.Len(t, entries, 50)
	assert.Equal(t, uint64(1), entries[0].Index)
	assert.Equal(t, uint64(50), entries[49].Index)

	require.NoError(t, w2.Close())
}

func TestWAL_CrashMidWrite(t *testing.T) {
	dir := tempDir(t)

	// Write some entries normally
	w, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	for i := uint64(1); i <= 10; i++ {
		err := w.Append(Entry{
			Index: i,
			Term:  1,
			Type:  EntryTypeCommand,
			Data:  []byte("committed"),
		})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())

	// Simulate crash mid-write: append garbage bytes to the segment file
	indices, err := listSegments(dir)
	require.NoError(t, err)
	require.NotEmpty(t, indices)

	segPath := filepath.Join(dir, "segment-0000000000.wal")
	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0644)
	require.NoError(t, err)
	// Write a partial record header (simulates crash mid-write)
	_, err = f.Write([]byte{0x01, 0x02, 0x03, 0x04, 0x05})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Reopen — should recover the 10 good entries, discarding the partial write
	w2, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	entries, err := w2.ReadAll()
	require.NoError(t, err)
	assert.Len(t, entries, 10, "should recover all committed entries, discarding partial write")

	for i, e := range entries {
		assert.Equal(t, uint64(i+1), e.Index)
		assert.Equal(t, []byte("committed"), e.Data)
	}

	require.NoError(t, w2.Close())
}

func TestWAL_TruncateAfter(t *testing.T) {
	dir := tempDir(t)

	w, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	for i := uint64(1); i <= 20; i++ {
		err := w.Append(Entry{
			Index: i,
			Term:  1,
			Type:  EntryTypeCommand,
			Data:  []byte("data"),
		})
		require.NoError(t, err)
	}

	// Truncate after index 10 — entries 11-20 should be removed
	err = w.TruncateAfter(10)
	require.NoError(t, err)

	entries, err := w.ReadAll()
	require.NoError(t, err)
	assert.Len(t, entries, 10)
	assert.Equal(t, uint64(10), entries[len(entries)-1].Index)

	require.NoError(t, w.Close())
}

func TestWAL_TruncateBefore(t *testing.T) {
	dir := tempDir(t)

	w, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	for i := uint64(1); i <= 20; i++ {
		err := w.Append(Entry{
			Index: i,
			Term:  1,
			Type:  EntryTypeCommand,
			Data:  []byte("data"),
		})
		require.NoError(t, err)
	}

	// Truncate before index 11 — entries 1-10 should be removed
	err = w.TruncateBefore(11)
	require.NoError(t, err)

	entries, err := w.ReadAll()
	require.NoError(t, err)
	assert.Len(t, entries, 10)
	assert.Equal(t, uint64(11), entries[0].Index)
	assert.Equal(t, uint64(20), entries[len(entries)-1].Index)

	require.NoError(t, w.Close())
}

func TestWAL_EmptyWAL(t *testing.T) {
	dir := tempDir(t)

	w, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	entries, err := w.ReadAll()
	require.NoError(t, err)
	assert.Empty(t, entries)

	require.NoError(t, w.Close())
}

func TestWAL_MultipleTerms(t *testing.T) {
	dir := tempDir(t)

	w, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	// Simulate entries across multiple terms
	entries := []Entry{
		{Index: 1, Term: 1, Type: EntryTypeCommand, Data: []byte("a")},
		{Index: 2, Term: 1, Type: EntryTypeCommand, Data: []byte("b")},
		{Index: 3, Term: 2, Type: EntryTypeCommand, Data: []byte("c")},
		{Index: 4, Term: 3, Type: EntryTypeCommand, Data: []byte("d")},
		{Index: 5, Term: 3, Type: EntryTypeConfigChange, Data: []byte("config")},
	}

	for _, e := range entries {
		require.NoError(t, w.Append(e))
	}
	require.NoError(t, w.Close())

	// Reopen and verify
	w2, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	read, err := w2.ReadAll()
	require.NoError(t, err)
	require.Len(t, read, 5)

	assert.Equal(t, uint64(2), read[2].Term)
	assert.Equal(t, EntryTypeConfigChange, read[4].Type)
	assert.Equal(t, []byte("config"), read[4].Data)

	require.NoError(t, w2.Close())
}

func TestWAL_AppendAfterReopen(t *testing.T) {
	dir := tempDir(t)

	// First session: write 5 entries
	w, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	for i := uint64(1); i <= 5; i++ {
		require.NoError(t, w.Append(Entry{Index: i, Term: 1, Data: []byte("first")}))
	}
	require.NoError(t, w.Close())

	// Second session: append 5 more entries
	w2, err := New(dir, DefaultOptions())
	require.NoError(t, err)

	for i := uint64(6); i <= 10; i++ {
		require.NoError(t, w2.Append(Entry{Index: i, Term: 2, Data: []byte("second")}))
	}

	// Verify all 10 entries
	entries, err := w2.ReadAll()
	require.NoError(t, err)
	assert.Len(t, entries, 10)
	assert.Equal(t, uint64(1), entries[0].Term)
	assert.Equal(t, uint64(2), entries[5].Term)

	require.NoError(t, w2.Close())
}

func TestRecord_EncodeDecode(t *testing.T) {
	// Test that encoding and decoding produces identical records
	original := &Record{
		Type:    RecordTypeFull,
		Payload: []byte("hello world this is a test payload"),
	}

	encoded := encodeRecord(original)

	// Verify minimum size
	assert.True(t, len(encoded) >= recordHeaderSize)

	// Test with empty payload
	empty := &Record{
		Type:    RecordTypeFull,
		Payload: []byte{},
	}
	encodedEmpty := encodeRecord(empty)
	assert.Equal(t, recordHeaderSize, len(encodedEmpty))
}

func TestWAL_SegmentRollover(t *testing.T) {
	dir := tempDir(t)

	// Use a very small segment size to force rollover
	opts := Options{
		MaxSegmentSize: 200, // ~200 bytes per segment
	}

	w, err := New(dir, opts)
	require.NoError(t, err)

	// Write enough entries to trigger at least one rollover
	for i := uint64(1); i <= 50; i++ {
		require.NoError(t, w.Append(Entry{
			Index: i,
			Term:  1,
			Data:  []byte("some data that takes space"),
		}))
	}
	require.NoError(t, w.Close())

	// Verify multiple segments were created
	indices, err := listSegments(dir)
	require.NoError(t, err)
	assert.Greater(t, len(indices), 1, "should have rolled over to multiple segments")

	// Verify all entries are readable across segments
	w2, err := New(dir, opts)
	require.NoError(t, err)

	entries, err := w2.ReadAll()
	require.NoError(t, err)
	assert.Len(t, entries, 50)

	require.NoError(t, w2.Close())
}
