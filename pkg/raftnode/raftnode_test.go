package raftnode

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jathurchan/raft/raft"
	"github.com/jathurchan/raft/types"
	"github.com/mathusanm6/raftkv/pkg/cache"
	"github.com/mathusanm6/raftkv/pkg/eviction"
	raftkvv1 "github.com/mathusanm6/raftkv/proto/raftkv/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestApplierIdempotentReplayAndSnapshot(t *testing.T) {
	store := cache.NewStore()
	lru := eviction.NewLRU()
	applier := NewApplier(store, lru)

	ctx := context.Background()

	// Apply SET command at index 1
	setCmd := &raftkvv1.RaftCommand{
		CommandId: "cmd-1",
		Payload: &raftkvv1.RaftCommand_Set{
			Set: &raftkvv1.SetCommand{Key: "k1", Value: "v1", Version: 1},
		},
	}
	data, err := proto.Marshal(setCmd)
	require.NoError(t, err)

	_, err = applier.Apply(ctx, types.Index(1), data)
	require.NoError(t, err)
	require.Equal(t, uint64(1), store.LastApplied())

	val, ver, found := store.Get("k1")
	require.True(t, found)
	require.Equal(t, "v1", val)
	require.Equal(t, int64(1), ver)
	require.Equal(t, 1, lru.Len())

	// Reapply same index 1 with different value: MUST be skipped (idempotent)
	setCmd2 := &raftkvv1.RaftCommand{
		CommandId: "cmd-1-dup",
		Payload: &raftkvv1.RaftCommand_Set{
			Set: &raftkvv1.SetCommand{Key: "k1", Value: "v2-modified", Version: 2},
		},
	}
	data2, err := proto.Marshal(setCmd2)
	require.NoError(t, err)

	_, err = applier.Apply(ctx, types.Index(1), data2)
	require.NoError(t, err)

	val, ver, found = store.Get("k1")
	require.True(t, found)
	require.Equal(t, "v1", val, "Replayed index should be ignored")
	require.Equal(t, int64(1), ver)

	// Take snapshot
	idx, snapBytes, err := applier.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, types.Index(1), idx)

	// Restore into new store and applier
	newStore := cache.NewStore()
	newLRU := eviction.NewLRU()
	newApplier := NewApplier(newStore, newLRU)

	err = newApplier.RestoreSnapshot(ctx, types.Index(1), types.Term(1), snapBytes)
	require.NoError(t, err)

	require.Equal(t, uint64(1), newStore.LastApplied())
	val, ver, found = newStore.Get("k1")
	require.True(t, found)
	require.Equal(t, "v1", val)
	require.Equal(t, 1, newLRU.Len())
}

// Mock Raft implementation for unit testing ReadIndex and Proposals
type mockRaftNode struct {
	raft.RPCHandler

	mu           sync.Mutex
	isLeader     bool
	commitIndex  types.Index
	lastApplied  types.Index
	readIndexErr error
	proposeErr   error
	proposeCalls [][]byte
	proposeFn    func(ctx context.Context, cmd []byte) (types.Index, types.Term, bool, error)
	readIndexFn  func(ctx context.Context) (types.Index, error)
}

func (m *mockRaftNode) SetNetworkManager(nm raft.NetworkManager) {}
func (m *mockRaftNode) Start() error                             { return nil }
func (m *mockRaftNode) Stop(ctx context.Context) error           { return nil }
func (m *mockRaftNode) Tick(ctx context.Context)                 {}

func (m *mockRaftNode) Propose(ctx context.Context, cmd []byte) (types.Index, types.Term, bool, error) {
	m.mu.Lock()
	fn := m.proposeFn
	err := m.proposeErr
	isLeader := m.isLeader
	commitIndex := m.commitIndex
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, cmd)
	}
	if err != nil {
		return 0, 0, isLeader, err
	}
	m.mu.Lock()
	m.proposeCalls = append(m.proposeCalls, cmd)
	m.mu.Unlock()
	return commitIndex + 1, 1, isLeader, nil
}

func (m *mockRaftNode) ReadIndex(ctx context.Context) (types.Index, error) {
	m.mu.Lock()
	fn := m.readIndexFn
	err := m.readIndexErr
	commitIndex := m.commitIndex
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	if err != nil {
		return 0, err
	}
	return commitIndex, nil
}

func (m *mockRaftNode) Status() types.RaftStatus {
	role := types.RoleFollower
	if m.isLeader {
		role = types.RoleLeader
	}
	return types.RaftStatus{
		ID:          "mock-0",
		Role:        role,
		Term:        1,
		LeaderID:    "mock-0",
		CommitIndex: m.commitIndex,
		LastApplied: m.lastApplied,
	}
}

func (m *mockRaftNode) GetState() (types.Term, bool)          { return 1, m.isLeader }
func (m *mockRaftNode) GetLeaderID() types.NodeID             { return "mock-0" }
func (m *mockRaftNode) GetCommitIndex() types.Index           { return m.commitIndex }
func (m *mockRaftNode) ApplyChannel() <-chan types.ApplyMsg   { return nil }
func (m *mockRaftNode) LeaderChangeChannel() <-chan types.NodeID { return nil }

func TestReadIndexCoalescerNextRoundAndExecution(t *testing.T) {
	store := cache.NewStore()
	store.ApplySet("k1", "v1", 1, 10)
	lru := eviction.NewLRU()

	node := &mockRaftNode{
		isLeader:    true,
		commitIndex: 10,
		lastApplied: 10,
	}

	coalescer := NewReadIndexCoalescer(node, store, lru)
	defer coalescer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	val, ver, found, err := coalescer.Read(ctx, "k1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "v1", val)
	require.Equal(t, int64(1), ver)
}

func TestProposalManagerHardAndSoftLimits(t *testing.T) {
	store := cache.NewStore()
	lru := eviction.NewLRU()
	applier := NewApplier(store, lru)

	node := &mockRaftNode{
		isLeader:    true,
		commitIndex: 1,
		lastApplied: 1,
	}

	pm := NewProposalManager(node, store, applier, lru)

	// Fill store up to near hard limit
	// MaxMemoryBytes: 67,108,864
	// Set entryBytes to exceed hard limit
	store.MemoryTracker().Reset(cache.MaxMemoryBytes - cache.TombstoneReserveBytes)

	ctx := context.Background()
	err := pm.ProposeSet(ctx, "k1", "v1", 1)
	require.ErrorIs(t, err, ErrResourceExhausted, "Hard limit must reject SET proposals before consensus")
}

func TestApplierEvictVersionMismatchPreservesEvictionTracking(t *testing.T) {
	store := cache.NewStore()
	lru := eviction.NewLRU()
	applier := NewApplier(store, lru)
	ctx := context.Background()

	apply := func(idx types.Index, cmd *raftkvv1.RaftCommand) {
		data, err := proto.Marshal(cmd)
		require.NoError(t, err)
		_, err = applier.Apply(ctx, idx, data)
		require.NoError(t, err)
	}

	apply(1, &raftkvv1.RaftCommand{
		CommandId: "s1",
		Payload: &raftkvv1.RaftCommand_Set{
			Set: &raftkvv1.SetCommand{Key: "k1", Value: "v1", Version: 1},
		},
	})
	apply(2, &raftkvv1.RaftCommand{
		CommandId: "s2",
		Payload: &raftkvv1.RaftCommand_Set{
			Set: &raftkvv1.SetCommand{Key: "k1", Value: "v2", Version: 2},
		},
	})
	apply(3, &raftkvv1.RaftCommand{
		CommandId: "e1",
		Payload: &raftkvv1.RaftCommand_Evict{
			Evict: &raftkvv1.EvictBatchCommand{
				Items: []*raftkvv1.EvictItem{{Key: "k1", Version: 1}},
			},
		},
	})

	val, ver, found := store.Get("k1")
	require.True(t, found)
	require.Equal(t, "v2", val)
	require.Equal(t, int64(2), ver)
	require.Equal(t, 1, lru.Len(), "version-mismatched evict must keep k1 tracked in eviction policy")
}

func TestProposalManagerHardLimitStillTriggersEviction(t *testing.T) {
	store := cache.NewStore()
	lru := eviction.NewLRU()
	applier := NewApplier(store, lru)

	evictCh := make(chan struct{}, 1)
	node := &mockRaftNode{
		isLeader:    true,
		commitIndex: 1,
		lastApplied: 1,
		proposeFn: func(_ context.Context, data []byte) (types.Index, types.Term, bool, error) {
			var cmd raftkvv1.RaftCommand
			if err := proto.Unmarshal(data, &cmd); err == nil && cmd.GetEvict() != nil {
				select {
				case evictCh <- struct{}{}:
				default:
				}
			}
			return 2, 1, true, nil
		},
	}

	store.ApplySet("victim", "val", 1, 1)
	lru.Add("victim", 0)
	// Also add a stale key not in store to verify runEvictionBatch prunes it.
	lru.Add("stale", 0)

	entryBytes := cache.EntryAccountedBytes("victim", "val")
	maxMem := cache.TombstoneReserveBytes + entryBytes
	pm := NewProposalManagerWithLimit(node, store, applier, lru, maxMem)

	err := pm.ProposeSet(context.Background(), "newkey", "newval", 1)
	require.ErrorIs(t, err, ErrResourceExhausted)

	select {
	case <-evictCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected eviction batch to be proposed even when hard limit rejects SET")
	}

	require.Eventually(t, func() bool {
		victims := lru.SelectVictims(10)
		for _, v := range victims {
			if v == "stale" {
				return false
			}
		}
		return true
	}, 2*time.Second, 10*time.Millisecond, "stale key not in store must be purged from eviction policy")
}

func TestProposalManagerConcurrentHardLimitNoOversubscribe(t *testing.T) {
	store := cache.NewStore()
	lru := eviction.NewLRU()
	applier := NewApplier(store, lru)

	entryBytes := cache.EntryAccountedBytes("k0", "v")
	maxMem := cache.TombstoneReserveBytes + entryBytes // fits exactly 1 entry

	gate := make(chan struct{})
	var mu sync.Mutex
	setProposals := 0

	node := &mockRaftNode{
		isLeader:    true,
		commitIndex: 1,
		lastApplied: 1,
		proposeFn: func(ctx context.Context, data []byte) (types.Index, types.Term, bool, error) {
			var cmd raftkvv1.RaftCommand
			if err := proto.Unmarshal(data, &cmd); err == nil && cmd.GetSet() != nil {
				mu.Lock()
				setProposals++
				mu.Unlock()
			}
			<-gate
			return 2, 1, true, nil
		},
	}

	pm := NewProposalManagerWithLimit(node, store, applier, lru, maxMem)

	const callers = 16
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func(i int) {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			errs <- pm.ProposeSet(ctx, fmt.Sprintf("k%d", i), "v", 1)
		}(i)
	}

	time.Sleep(50 * time.Millisecond)
	close(gate)

	exhausted := 0
	for i := 0; i < callers; i++ {
		err := <-errs
		if err == ErrResourceExhausted {
			exhausted++
		}
	}

	mu.Lock()
	gotProposals := setProposals
	mu.Unlock()

	require.Equal(t, 1, gotProposals, "at most 1 concurrent SET should pass hard limit")
	require.Equal(t, callers-1, exhausted)
}

func TestReadIndexCoalescerCancelsPromptlyOnCallerDeadline(t *testing.T) {
	store := cache.NewStore()
	readCanceled := make(chan struct{}, 1)
	node := &mockRaftNode{
		isLeader:    true,
		commitIndex: 10,
		lastApplied: 10,
		readIndexFn: func(ctx context.Context) (types.Index, error) {
			<-ctx.Done()
			select {
			case readCanceled <- struct{}{}:
			default:
			}
			return 0, ctx.Err()
		},
	}

	coalescer := NewReadIndexCoalescer(node, store, nil)
	defer coalescer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, _, _, err := coalescer.Read(ctx, "k1")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	select {
	case <-readCanceled:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected ReadIndex batch context to cancel promptly with caller deadline")
	}
	require.Less(t, time.Since(start), 500*time.Millisecond)
}

func TestReadIndexCoalescerDoubleStopAndPostStopRead(t *testing.T) {
	store := cache.NewStore()
	readIndexCalled := make(chan struct{}, 1)
	node := &mockRaftNode{
		isLeader:    true,
		commitIndex: 1,
		lastApplied: 1,
		readIndexFn: func(ctx context.Context) (types.Index, error) {
			readIndexCalled <- struct{}{}
			return 1, nil
		},
	}

	coalescer := NewReadIndexCoalescer(node, store, nil)
	require.NotPanics(t, func() {
		coalescer.Stop()
		coalescer.Stop()
	})

	_, _, _, err := coalescer.Read(context.Background(), "k1")
	require.Error(t, err)

	select {
	case <-readIndexCalled:
		t.Fatal("Read after Stop must not call ReadIndex")
	default:
	}
}

func TestApplierSnapshotPreservesWTinyLFUSketch(t *testing.T) {
	store := cache.NewStore()
	w := eviction.NewWTinyLFU(100)
	applier := NewApplier(store, w)
	ctx := context.Background()

	applySet := func(idx uint64, key string) {
		data, err := proto.Marshal(&raftkvv1.RaftCommand{
			CommandId: fmt.Sprintf("s-%d", idx),
			Payload: &raftkvv1.RaftCommand_Set{
				Set: &raftkvv1.SetCommand{Key: key, Value: "v", Version: 1},
			},
		})
		require.NoError(t, err)
		_, err = applier.Apply(ctx, types.Index(idx), data)
		require.NoError(t, err)
	}

	applySet(1, "cold1")
	applySet(2, "cold2")
	applySet(3, "hot")
	for i := 0; i < 12; i++ {
		w.RecordAccess("hot")
	}

	snapIdx, snapBytes, err := applier.Snapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, types.Index(3), snapIdx)

	newStore := cache.NewStore()
	newW := eviction.NewWTinyLFU(100)
	newApplier := NewApplier(newStore, newW)
	require.NoError(t, newApplier.RestoreSnapshot(ctx, snapIdx, 1, snapBytes))

	// With the sketch preserved, "hot" (in window) beats "cold1" (in probation).
	require.Equal(t, []string{"cold1"}, newW.SelectVictims(1))

	// Legacy raw SnapshotData (without RKV2 framing) must still restore cleanly.
	rawSnap, err := store.Snapshot()
	require.NoError(t, err)
	rawBytes, err := proto.Marshal(rawSnap)
	require.NoError(t, err)
	legacyStore := cache.NewStore()
	legacyW := eviction.NewWTinyLFU(100)
	legacyApplier := NewApplier(legacyStore, legacyW)
	require.NoError(t, legacyApplier.RestoreSnapshot(ctx, snapIdx, 1, rawBytes))
	require.Equal(t, store.StateHash(), legacyStore.StateHash())
	require.Equal(t, 3, legacyW.Len())
	require.Equal(t, []string{"hot"}, legacyW.SelectVictims(1))
}
