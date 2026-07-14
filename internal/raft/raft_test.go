package raft

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sakshamgoswami/concord/internal/wal"
)

func TestLog_AppendAndGet(t *testing.T) {
	dir := t.TempDir()
	w, err := wal.New(dir, wal.DefaultOptions())
	require.NoError(t, err)
	defer w.Close()

	l, err := NewLog(w)
	require.NoError(t, err)

	// Initially empty
	assert.Equal(t, uint64(0), l.LastIndex())
	assert.Equal(t, uint64(0), l.LastTerm())

	// Append entries
	entries := []LogEntry{
		{Index: 1, Term: 1, Type: EntryNormal, Data: []byte("cmd1")},
		{Index: 2, Term: 1, Type: EntryNormal, Data: []byte("cmd2")},
		{Index: 3, Term: 2, Type: EntryNormal, Data: []byte("cmd3")},
	}
	require.NoError(t, l.Append(entries...))

	assert.Equal(t, uint64(3), l.LastIndex())
	assert.Equal(t, uint64(2), l.LastTerm())
	assert.Equal(t, 3, l.Len())

	// Get individual entries
	e1, ok := l.GetEntry(1)
	require.True(t, ok)
	assert.Equal(t, uint64(1), e1.Index)
	assert.Equal(t, uint64(1), e1.Term)
	assert.Equal(t, []byte("cmd1"), e1.Data)

	e3, ok := l.GetEntry(3)
	require.True(t, ok)
	assert.Equal(t, uint64(2), e3.Term)

	// Get non-existent
	_, ok = l.GetEntry(4)
	assert.False(t, ok)
}

func TestLog_GetTerm(t *testing.T) {
	dir := t.TempDir()
	w, err := wal.New(dir, wal.DefaultOptions())
	require.NoError(t, err)
	defer w.Close()

	l, err := NewLog(w)
	require.NoError(t, err)

	require.NoError(t, l.Append(
		LogEntry{Index: 1, Term: 1},
		LogEntry{Index: 2, Term: 1},
		LogEntry{Index: 3, Term: 3},
	))

	assert.Equal(t, uint64(0), l.GetTerm(0))
	assert.Equal(t, uint64(1), l.GetTerm(1))
	assert.Equal(t, uint64(1), l.GetTerm(2))
	assert.Equal(t, uint64(3), l.GetTerm(3))
	assert.Equal(t, uint64(0), l.GetTerm(4)) // non-existent
}

func TestLog_Entries(t *testing.T) {
	dir := t.TempDir()
	w, err := wal.New(dir, wal.DefaultOptions())
	require.NoError(t, err)
	defer w.Close()

	l, err := NewLog(w)
	require.NoError(t, err)

	require.NoError(t, l.Append(
		LogEntry{Index: 1, Term: 1, Data: []byte("a")},
		LogEntry{Index: 2, Term: 1, Data: []byte("b")},
		LogEntry{Index: 3, Term: 2, Data: []byte("c")},
		LogEntry{Index: 4, Term: 2, Data: []byte("d")},
	))

	// Entries(2, 4) should return entries 2 and 3
	entries := l.Entries(2, 4)
	require.Len(t, entries, 2)
	assert.Equal(t, uint64(2), entries[0].Index)
	assert.Equal(t, uint64(3), entries[1].Index)

	// Full range
	all := l.Entries(1, 5)
	assert.Len(t, all, 4)

	// Empty range
	empty := l.Entries(5, 6)
	assert.Empty(t, empty)
}

func TestLog_DeleteFrom(t *testing.T) {
	dir := t.TempDir()
	w, err := wal.New(dir, wal.DefaultOptions())
	require.NoError(t, err)
	defer w.Close()

	l, err := NewLog(w)
	require.NoError(t, err)

	require.NoError(t, l.Append(
		LogEntry{Index: 1, Term: 1},
		LogEntry{Index: 2, Term: 1},
		LogEntry{Index: 3, Term: 2},
		LogEntry{Index: 4, Term: 2},
	))

	// Delete from index 3 — removes entries 3 and 4
	require.NoError(t, l.DeleteFrom(3))

	assert.Equal(t, uint64(2), l.LastIndex())
	assert.Equal(t, uint64(1), l.LastTerm())
	assert.Equal(t, 2, l.Len())

	_, ok := l.GetEntry(3)
	assert.False(t, ok)
}

func TestLog_Persistence(t *testing.T) {
	dir := t.TempDir()

	// Write entries
	w1, err := wal.New(dir, wal.DefaultOptions())
	require.NoError(t, err)

	l1, err := NewLog(w1)
	require.NoError(t, err)

	require.NoError(t, l1.Append(
		LogEntry{Index: 1, Term: 1, Data: []byte("x")},
		LogEntry{Index: 2, Term: 1, Data: []byte("y")},
	))
	require.NoError(t, w1.Close())

	// Reopen and verify
	w2, err := wal.New(dir, wal.DefaultOptions())
	require.NoError(t, err)
	defer w2.Close()

	l2, err := NewLog(w2)
	require.NoError(t, err)

	assert.Equal(t, uint64(2), l2.LastIndex())
	e, ok := l2.GetEntry(1)
	require.True(t, ok)
	assert.Equal(t, []byte("x"), e.Data)
}

func TestPersistentState_SetAndGet(t *testing.T) {
	dir := t.TempDir()

	ps, err := NewPersistentState(dir)
	require.NoError(t, err)

	assert.Equal(t, uint64(0), ps.GetCurrentTerm())
	assert.Equal(t, "", ps.GetVotedFor())

	// Set term and vote
	require.NoError(t, ps.SetTermAndVote(5, "node-2"))
	assert.Equal(t, uint64(5), ps.GetCurrentTerm())
	assert.Equal(t, "node-2", ps.GetVotedFor())

	// Set term only (clears vote)
	require.NoError(t, ps.SetTerm(6))
	assert.Equal(t, uint64(6), ps.GetCurrentTerm())
	assert.Equal(t, "", ps.GetVotedFor())
}

func TestPersistentState_Recovery(t *testing.T) {
	dir := t.TempDir()

	// First session
	ps1, err := NewPersistentState(dir)
	require.NoError(t, err)
	require.NoError(t, ps1.SetTermAndVote(10, "node-3"))

	// Second session — should recover
	ps2, err := NewPersistentState(dir)
	require.NoError(t, err)
	assert.Equal(t, uint64(10), ps2.GetCurrentTerm())
	assert.Equal(t, "node-3", ps2.GetVotedFor())
}
