package raft

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"time"

	"go.uber.org/zap"

	raftpb "github.com/sakshamgoswami/concord/proto/raftpb"
	"github.com/sakshamgoswami/concord/internal/transport"
)

// ApplyFunc is called when a committed log entry should be applied to the
// state machine. The Raft node calls this in order for each committed entry.
// StateMachine is the interface for the replicated state machine.
// Raft calls Apply for committed entries, and Snapshot/Restore for log compaction.
type StateMachine interface {
	Apply(entry LogEntry) error
	Snapshot() (io.ReadCloser, error)
	Restore(reader io.ReadCloser) error
}

// Raft implements the Raft consensus algorithm.
//
// The implementation follows the Raft paper closely:
//   - §5.1: Raft basics (roles, terms)
//   - §5.2: Leader election (RequestVote RPC)
//   - §5.3: Log replication (AppendEntries RPC) — Phase 2
//   - §5.4: Safety properties
//   - §6: Cluster membership changes — Phase 3
//   - §7: Log compaction / snapshots — Phase 4
type Raft struct {
	mu sync.Mutex

	// Configuration
	config Config
	logger *zap.Logger

	// Persistent state (persisted before responding to RPCs)
	state *PersistentState

	// Log
	log *Log

	// Volatile state on all servers
	role        Role
	commitIndex uint64 // Highest log entry known to be committed
	lastApplied uint64 // Highest log entry applied to state machine

	// Volatile state on leaders (reinitialized after election)
	nextIndex  map[string]uint64 // For each peer: index of next entry to send
	matchIndex map[string]uint64 // For each peer: highest entry known to be replicated

	// Leader tracking
	leaderID string // ID of current leader (for client redirect)

	// Transport
	transport *transport.Client

	// Replicated state machine
	fsm StateMachine

	// Channels for coordination
	stopCh      chan struct{}
	resetTimerC chan struct{} // Signal to reset election timer

	// Proposal handling
	proposalC         chan proposal            // Channel for client proposals (Phase 2)
	inflightProposals map[uint64]chan error    // Pending proposals awaiting commit
	replCh            map[string]chan struct{} // Replicator trigger channels
	replStopCh        map[string]chan struct{} // Per-peer replicator stop channels

	// Membership change tracking (§6)
	pendingConfigChange bool // True if a config change entry is uncommitted

	// Snapshot tracking (§7)
	snapshotting bool // True if an asynchronous snapshot is currently running

	// Running state
	running bool
}

// proposal represents a client request to append a command to the log.
type proposal struct {
	data   []byte
	result chan error
}

// NewRaft creates a new Raft node. Call Start() to begin participating in elections.
func NewRaft(cfg Config, state *PersistentState, log *Log, tc *transport.Client, sm StateMachine, logger *zap.Logger) (*Raft, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	r := &Raft{
		config:      cfg,
		logger:      logger.With(zap.String("nodeID", cfg.ID)),
		state:       state,
		log:         log,
		role:        Follower,
		commitIndex: 0,
		lastApplied: 0,
		nextIndex:   make(map[string]uint64),
		matchIndex:  make(map[string]uint64),
		transport:   tc,
		fsm:         sm,
		stopCh:            make(chan struct{}),
		resetTimerC:       make(chan struct{}, 1),
		proposalC:         make(chan proposal, 256),
		inflightProposals: make(map[uint64]chan error),
		replCh:            make(map[string]chan struct{}),
		replStopCh:        make(map[string]chan struct{}),
	}

	// Recover from snapshot if available
	meta, reader, err := ReadLatestSnapshot(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("reading latest snapshot: %w", err)
	}
	if meta != nil {
		defer reader.Close()
		if sm != nil {
			if err := sm.Restore(reader); err != nil {
				return nil, fmt.Errorf("restoring state machine from snapshot: %w", err)
			}
		}
		r.lastApplied = meta.LastIncludedIndex
		r.commitIndex = meta.LastIncludedIndex
		r.config.Peers = meta.Peers

		if err := log.CompactUpTo(meta.LastIncludedIndex, meta.LastIncludedTerm); err != nil {
			return nil, fmt.Errorf("compacting log on startup: %w", err)
		}
	}

	return r, nil
}

// Start begins the Raft event loop — election timers, heartbeats, etc.
func (r *Raft) Start() {
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return
	}
	r.running = true
	r.mu.Unlock()

	r.logger.Info("starting Raft node",
		zap.Uint64("term", r.state.GetCurrentTerm()),
		zap.String("role", r.role.String()),
		zap.Int("peers", len(r.config.Peers)),
	)

	go r.run()
}

// Stop halts the Raft event loop.
func (r *Raft) Stop() {
	r.mu.Lock()
	if !r.running {
		r.mu.Unlock()
		return
	}
	r.running = false
	r.mu.Unlock()

	close(r.stopCh)
}

// Role returns the current role of this node.
func (r *Raft) GetRole() Role {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.role
}

// LeaderID returns the ID of the current leader (may be empty during election).
func (r *Raft) LeaderID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leaderID
}

// IsLeader returns true if this node is the current leader.
func (r *Raft) IsLeader() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.role == Leader
}

// Propose submits a command to be replicated by the leader.
// Returns an error if this node is not the leader.
// Phase 2 implements the full flow; here we just have the channel wiring.
func (r *Raft) Propose(ctx context.Context, data []byte) error {
	r.mu.Lock()
	if r.role != Leader {
		r.mu.Unlock()
		return ErrNotLeader
	}
	r.mu.Unlock()

	p := proposal{
		data:   data,
		result: make(chan error, 1),
	}

	select {
	case r.proposalC <- p:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopCh:
		return ErrStopped
	}

	select {
	case err := <-p.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopCh:
		return ErrStopped
	}
}

// run is the main event loop for the Raft node.
func (r *Raft) run() {
	for {
		r.mu.Lock()
		role := r.role
		r.mu.Unlock()

		switch role {
		case Follower:
			r.runFollower()
		case Candidate:
			r.runCandidate()
		case Leader:
			r.runLeader()
		}

		// Check if stopped
		select {
		case <-r.stopCh:
			return
		default:
		}
	}
}

// runFollower runs the follower event loop.
// A follower waits for RPCs from leaders/candidates.
// If no communication is received before the election timeout, it becomes a candidate.
func (r *Raft) runFollower() {
	r.logger.Debug("entering follower state", zap.Uint64("term", r.state.GetCurrentTerm()))

	timeout := r.randomElectionTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		// Prioritize timer reset signal if present
		select {
		case <-r.resetTimerC:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(r.randomElectionTimeout())
			continue
		default:
		}

		select {
		case <-r.stopCh:
			return

		case <-timer.C:
			// Double check if a reset signal arrived in the meantime
			select {
			case <-r.resetTimerC:
				timer.Reset(r.randomElectionTimeout())
				continue
			default:
			}

			// Election timeout — become candidate
			r.logger.Info("election timeout, becoming candidate",
				zap.Uint64("term", r.state.GetCurrentTerm()),
			)
			r.mu.Lock()
			r.role = Candidate
			r.mu.Unlock()
			return

		case <-r.resetTimerC:
			// Received valid RPC — reset timer
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(r.randomElectionTimeout())
		}
	}
}

// runCandidate runs the candidate event loop.
// A candidate increments its term, votes for itself, and sends RequestVote to all peers.
func (r *Raft) runCandidate() {
	// Increment term and vote for self
	r.mu.Lock()
	newTerm := r.state.GetCurrentTerm() + 1
	r.mu.Unlock()

	if err := r.state.SetTermAndVote(newTerm, r.config.ID); err != nil {
		r.logger.Error("failed to persist term/vote", zap.Error(err))
		r.mu.Lock()
		r.role = Follower
		r.mu.Unlock()
		return
	}

	r.logger.Info("starting election",
		zap.Uint64("term", newTerm),
	)

	// Count votes (start with 1 — our own vote)
	votesReceived := 1
	votesNeeded := r.config.QuorumSize()

	// If we're the only node, we win immediately
	if len(r.config.Peers) == 0 {
		r.logger.Info("single-node cluster, becoming leader",
			zap.Uint64("term", newTerm),
		)
		r.mu.Lock()
		r.role = Leader
		r.leaderID = r.config.ID
		r.mu.Unlock()
		return
	}

	// Send RequestVote to all peers in parallel
	type voteResult struct {
		peerID string
		resp   *raftpb.RequestVoteResponse
		err    error
	}

	resultCh := make(chan voteResult, len(r.config.Peers))

	lastLogIndex := r.log.LastIndex()
	lastLogTerm := r.log.LastTerm()

	for peerID, peerAddr := range r.config.Peers {
		go func(id, addr string) {
			resp, err := r.transport.SendRequestVote(addr, &raftpb.RequestVoteRequest{
				Term:         newTerm,
				CandidateId:  r.config.ID,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			})
			resultCh <- voteResult{peerID: id, resp: resp, err: err}
		}(peerID, peerAddr)
	}

	// Wait for votes with election timeout
	timeout := r.randomElectionTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for i := 0; i < len(r.config.Peers); i++ {
		select {
		case <-r.resetTimerC:
			r.mu.Lock()
			r.role = Follower
			r.mu.Unlock()
			return
		default:
		}

		select {
		case <-r.stopCh:
			return

		case <-timer.C:
			// Double check
			select {
			case <-r.resetTimerC:
				r.mu.Lock()
				r.role = Follower
				r.mu.Unlock()
				return
			default:
			}
			// Election timeout — start new election
			r.logger.Info("election timeout during candidacy, retrying")
			return // Will loop back to runCandidate with new term

		case <-r.resetTimerC:
			// Received AppendEntries from a valid leader — step down
			r.mu.Lock()
			r.role = Follower
			r.mu.Unlock()
			return

		case result := <-resultCh:
			if result.err != nil {
				r.logger.Debug("RequestVote failed",
					zap.String("peer", result.peerID),
					zap.Error(result.err),
				)
				continue
			}

			resp := result.resp

			// If response term is higher, step down
			if resp.Term > newTerm {
				r.logger.Info("discovered higher term, stepping down to follower",
					zap.Uint64("ourTerm", newTerm),
					zap.Uint64("theirTerm", resp.Term),
				)
				r.state.SetTerm(resp.Term)
				r.mu.Lock()
				r.role = Follower
				r.leaderID = ""
				r.mu.Unlock()
				return
			}

			if resp.VoteGranted {
				votesReceived++
				r.logger.Debug("received vote",
					zap.String("from", result.peerID),
					zap.Int("total", votesReceived),
					zap.Int("needed", votesNeeded),
				)

				if votesReceived >= votesNeeded {
					r.logger.Info("won election, becoming leader",
						zap.Uint64("term", newTerm),
						zap.Int("votes", votesReceived),
					)
					r.mu.Lock()
					r.role = Leader
					r.leaderID = r.config.ID
					r.mu.Unlock()
					return
				}
			}
		}
	}

	// Didn't get enough votes — wait for election timeout to expire
	r.logger.Info("election failed, not enough votes, waiting for timeout",
		zap.Int("received", votesReceived),
		zap.Int("needed", votesNeeded),
	)

	for {
		select {
		case <-r.stopCh:
			return
		case <-timer.C:
			return // Will loop back to runCandidate and retry
		case <-r.resetTimerC:
			r.mu.Lock()
			r.role = Follower
			r.mu.Unlock()
			return
		case <-resultCh:
			// Ignore late vote results
		}
	}
}

// runLeader runs the leader event loop.
// The leader handles proposals and manages per-peer replicators.
func (r *Raft) runLeader() {
	r.logger.Info("entering leader state", zap.Uint64("term", r.state.GetCurrentTerm()))

	// Cleanup any pending proposals if we lose leadership
	defer func() {
		r.mu.Lock()
		for idx, ch := range r.inflightProposals {
			select {
			case ch <- ErrNotLeader:
			default:
			}
			delete(r.inflightProposals, idx)
		}
		r.mu.Unlock()
	}()

	// Reinitialize volatile leader state
	r.mu.Lock()
	term := r.state.GetCurrentTerm()
	lastLogIndex := r.log.LastIndex()
	for peerID := range r.config.Peers {
		r.nextIndex[peerID] = lastLogIndex + 1
		r.matchIndex[peerID] = 0
		r.replCh[peerID] = make(chan struct{}, 1)
	}
	// Clear any stale per-peer stop channels from a previous term
	r.replStopCh = make(map[string]chan struct{})
	r.mu.Unlock()

	// Start replicators — each gets the shared leaderStopCh
	leaderStopCh := make(chan struct{})
	defer func() {
		close(leaderStopCh)
		// Clean up per-peer stop channels
		r.mu.Lock()
		r.replStopCh = make(map[string]chan struct{})
		r.mu.Unlock()
	}()

	r.mu.Lock()
	for peerID, peerAddr := range r.config.Peers {
		// Don't store in replStopCh — the shared leaderStopCh manages these.
		// Only dynamically-added replicators (from membership changes) get
		// individual stop channels in replStopCh.
		go r.runReplicator(peerID, peerAddr, term, leaderStopCh)
	}
	r.mu.Unlock()

	// Trigger initial heartbeats
	r.mu.Lock()
	for peerID := range r.config.Peers {
		r.triggerReplicator(peerID)
	}
	r.mu.Unlock()

	for {
		select {
		case <-r.stopCh:
			return

		case p := <-r.proposalC:
			r.mu.Lock()
			if r.role != Leader {
				r.mu.Unlock()
				p.result <- ErrNotLeader
				continue
			}

			entry := LogEntry{
				Index: r.log.LastIndex() + 1,
				Term:  r.state.GetCurrentTerm(),
				Type:  EntryNormal,
				Data:  p.data,
			}

			if err := r.log.Append(entry); err != nil {
				r.logger.Error("failed to append proposal", zap.Error(err))
				p.result <- err
				r.mu.Unlock()
				continue
			}

			r.inflightProposals[entry.Index] = p.result

			// Notify replicators
			for peerID := range r.config.Peers {
				r.triggerReplicator(peerID)
			}

			// If single-node cluster, we can commit immediately
			if len(r.config.Peers) == 0 {
				r.updateCommitIndexLocked()
			}

			r.mu.Unlock()

		case <-r.resetTimerC:
			// If we get a resetTimer signal as leader, it means we received
			// an AppendEntries or RequestVote with a higher term.
			// The RPC handler already stepped us down to follower.
			r.mu.Lock()
			if r.role != Leader {
				r.mu.Unlock()
				return
			}
			r.mu.Unlock()
		}
	}
}


// HandleRequestVote processes an incoming RequestVote RPC.
// Implements §5.2 and §5.4.1 of the Raft paper.
func (r *Raft) HandleRequestVote(ctx context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	currentTerm := r.state.GetCurrentTerm()

	// §5.1: Reply false if term < currentTerm
	if req.Term < currentTerm {
		return &raftpb.RequestVoteResponse{
			Term:        currentTerm,
			VoteGranted: false,
		}, nil
	}

	// If RPC term > currentTerm, update term and revert to follower
	if req.Term > currentTerm {
		r.state.SetTerm(req.Term)
		currentTerm = req.Term
		r.role = Follower
		r.leaderID = ""
	}

	votedFor := r.state.GetVotedFor()

	// §5.2: Grant vote if:
	//   1. We haven't voted yet in this term (or already voted for this candidate)
	//   2. Candidate's log is at least as up-to-date as ours (§5.4.1)
	canVote := votedFor == "" || votedFor == req.CandidateId
	if !canVote {
		return &raftpb.RequestVoteResponse{
			Term:        currentTerm,
			VoteGranted: false,
		}, nil
	}

	// §5.4.1: Log up-to-date check
	// A candidate's log is "at least as up-to-date" if:
	//   - Its last log term is greater than ours, OR
	//   - Its last log term equals ours AND its last log index >= ours
	lastLogIndex := r.log.LastIndex()
	lastLogTerm := r.log.LastTerm()

	logIsUpToDate := req.LastLogTerm > lastLogTerm ||
		(req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex)

	if !logIsUpToDate {
		return &raftpb.RequestVoteResponse{
			Term:        currentTerm,
			VoteGranted: false,
		}, nil
	}

	// Grant vote
	if err := r.state.SetTermAndVote(currentTerm, req.CandidateId); err != nil {
		r.logger.Error("failed to persist vote", zap.Error(err))
		return &raftpb.RequestVoteResponse{
			Term:        currentTerm,
			VoteGranted: false,
		}, nil
	}

	r.logger.Debug("granting vote",
		zap.String("to", req.CandidateId),
		zap.Uint64("term", currentTerm),
	)

	// Reset election timer (we've heard from a valid candidate)
	r.signalResetTimerLocked()

	return &raftpb.RequestVoteResponse{
		Term:        currentTerm,
		VoteGranted: true,
	}, nil
}

// HandleAppendEntries processes an incoming AppendEntries RPC.
// In Phase 1, this only handles heartbeats (empty entries).
// Phase 2 adds log replication logic.
func (r *Raft) HandleAppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	currentTerm := r.state.GetCurrentTerm()

	// §5.1: Reply false if term < currentTerm
	if req.Term < currentTerm {
		return &raftpb.AppendEntriesResponse{
			Term:    currentTerm,
			Success: false,
		}, nil
	}

	// Valid leader RPC — reset election timer
	r.signalResetTimerLocked()

	// If RPC term >= currentTerm, recognize sender as leader
	if req.Term > currentTerm {
		r.state.SetTerm(req.Term)
		currentTerm = req.Term
	}

	// Step down to follower if we're a candidate or a stale leader
	if r.role != Follower {
		r.role = Follower
	}
	r.leaderID = req.LeaderId

	// §5.3: Log consistency check
	if req.PrevLogIndex > 0 {
		prevTerm := r.log.GetTerm(req.PrevLogIndex)
		if prevTerm == 0 {
			// We don't have this entry — log is too short
			return &raftpb.AppendEntriesResponse{
				Term:          currentTerm,
				Success:       false,
				ConflictIndex: r.log.LastIndex() + 1,
				ConflictTerm:  0,
			}, nil
		}
		if prevTerm != req.PrevLogTerm {
			// Conflict: we have a different entry at prevLogIndex
			// Find the first index of the conflicting term for fast backtrack
			conflictTerm := prevTerm
			conflictIndex := req.PrevLogIndex
			for conflictIndex > r.log.SnapshotIndex()+1 {
				if r.log.GetTerm(conflictIndex-1) != conflictTerm {
					break
				}
				conflictIndex--
			}

			return &raftpb.AppendEntriesResponse{
				Term:          currentTerm,
				Success:       false,
				ConflictTerm:  conflictTerm,
				ConflictIndex: conflictIndex,
			}, nil
		}
	}

	// §5.3: Append any new entries not already in the log
	if len(req.Entries) > 0 {
		newEntries := make([]LogEntry, 0, len(req.Entries))
		for _, pbEntry := range req.Entries {
			entry := LogEntry{
				Index: pbEntry.Index,
				Term:  pbEntry.Term,
				Type:  EntryType(pbEntry.Type),
				Data:  pbEntry.Data,
			}

			// Check if we already have this entry
			existing, found := r.log.GetEntry(entry.Index)
			if found {
				if existing.Term != entry.Term {
					// Conflict — delete this entry and all that follow
					r.log.DeleteFrom(entry.Index)
					newEntries = append(newEntries, entry)
				}
				// else: same term, already have it — skip
			} else {
				newEntries = append(newEntries, entry)
			}
		}

		if len(newEntries) > 0 {
			if err := r.log.Append(newEntries...); err != nil {
				r.logger.Error("failed to append entries", zap.Error(err))
				return &raftpb.AppendEntriesResponse{
					Term:    currentTerm,
					Success: false,
				}, nil
			}
		}
	}

	// §5.3: Update commit index
	if req.LeaderCommit > r.commitIndex {
		lastNewIndex := r.log.LastIndex()
		if req.LeaderCommit < lastNewIndex {
			r.commitIndex = req.LeaderCommit
		} else {
			r.commitIndex = lastNewIndex
		}

		// Apply committed entries
		r.applyCommittedLocked()
	}

	return &raftpb.AppendEntriesResponse{
		Term:    currentTerm,
		Success: true,
	}, nil
}

// HandleInstallSnapshot handles an InstallSnapshot RPC.
func (r *Raft) HandleInstallSnapshot(ctx context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	currentTerm := r.state.GetCurrentTerm()

	// §7.1: Reply immediately if term < currentTerm
	if req.Term < currentTerm {
		return &raftpb.InstallSnapshotResponse{Term: currentTerm}, nil
	}

	// Reset election timer
	r.signalResetTimerLocked()

	// Update term if needed and step down
	if req.Term > currentTerm {
		r.state.SetTerm(req.Term)
		currentTerm = req.Term
		r.role = Follower
		r.leaderID = ""
	} else if r.role != Follower {
		r.role = Follower
		r.leaderID = ""
	}

	r.logger.Info("received InstallSnapshot",
		zap.Uint64("term", req.Term),
		zap.String("leader", req.LeaderId),
		zap.Uint64("lastIndex", req.LastIncludedIndex),
		zap.Uint64("lastTerm", req.LastIncludedTerm),
	)

	// Save snapshot to disk
	meta := &SnapshotMetadata{
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		Peers:             r.getPeersCopyLocked(),
	}

	reader := io.NopCloser(bytes.NewReader(req.Data))
	if err := WriteSnapshot(r.config.DataDir, meta, reader); err != nil {
		r.logger.Error("failed to write received snapshot", zap.Error(err))
		return &raftpb.InstallSnapshotResponse{Term: currentTerm}, err
	}

	// Restore state machine
	if r.fsm != nil {
		if err := r.fsm.Restore(io.NopCloser(bytes.NewReader(req.Data))); err != nil {
			r.logger.Error("failed to restore state machine from snapshot", zap.Error(err))
			return &raftpb.InstallSnapshotResponse{Term: currentTerm}, err
		}
	}

	// Compact log
	if err := r.log.CompactUpTo(req.LastIncludedIndex, req.LastIncludedTerm); err != nil {
		r.logger.Error("failed to compact log after snapshot install", zap.Error(err))
		return &raftpb.InstallSnapshotResponse{Term: currentTerm}, err
	}

	// Update volatile state
	if req.LastIncludedIndex > r.commitIndex {
		r.commitIndex = req.LastIncludedIndex
	}
	if req.LastIncludedIndex > r.lastApplied {
		r.lastApplied = req.LastIncludedIndex
	}

	return &raftpb.InstallSnapshotResponse{Term: currentTerm}, nil
}

// applyCommittedLocked applies all committed but not-yet-applied entries.
// Caller must hold r.mu.
func (r *Raft) applyCommittedLocked() {
	appliedAny := false
	for r.lastApplied < r.commitIndex {
		r.lastApplied++
		appliedAny = true
		entry, found := r.log.GetEntry(r.lastApplied)
		if !found {
			r.logger.Error("missing log entry during apply",
				zap.Uint64("index", r.lastApplied),
			)
			break
		}

		// §6: Config change entries are handled specially
		if entry.Type == EntryConfigChange {
			r.applyConfigChangeLocked(entry)
		} else if r.fsm != nil {
			if err := r.fsm.Apply(entry); err != nil {
				r.logger.Error("failed to apply entry",
					zap.Uint64("index", entry.Index),
					zap.Error(err),
				)
			}
		}

		// Notify any waiting client proposal
		if ch, ok := r.inflightProposals[entry.Index]; ok {
			ch <- nil
			delete(r.inflightProposals, entry.Index)
		}
	}

	if appliedAny {
		// Trigger snapshot if threshold is exceeded
		if r.config.SnapshotThreshold > 0 && uint64(r.log.Len()) > r.config.SnapshotThreshold {
			r.takeSnapshotLocked()
		}
	}
}

// signalResetTimer sends a non-blocking signal to reset the election timer.
func (r *Raft) signalResetTimer() {
	select {
	case <-r.resetTimerC:
	default:
	}
	select {
	case r.resetTimerC <- struct{}{}:
	default:
	}
}

// signalResetTimerLocked is the same as signalResetTimer but the caller already holds the lock.
func (r *Raft) signalResetTimerLocked() {
	select {
	case <-r.resetTimerC:
	default:
	}
	select {
	case r.resetTimerC <- struct{}{}:
	default:
	}
}

// randomElectionTimeout returns a random duration between the configured min and max.
func (r *Raft) randomElectionTimeout() time.Duration {
	min := r.config.ElectionTimeoutMin
	max := r.config.ElectionTimeoutMax
	delta := max - min
	return min + time.Duration(rand.Int63n(int64(delta)))
}
