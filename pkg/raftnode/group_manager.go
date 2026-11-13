package raftnode

import (
	"fmt"
	"sort"
	"sync"

	"github.com/jathurchan/raft/raft"
	"github.com/mathusanm6/raftkv/pkg/cache"
	"github.com/mathusanm6/raftkv/pkg/eviction"
)

// GroupContext encapsulates all per-shard state for a single Raft group.
type GroupContext struct {
	GroupID          string
	Node             raft.Raft
	Store            *cache.Store
	Applier          *Applier
	Eviction         eviction.Policy
	Coalescer        *ReadIndexCoalescer
	Proposer         *ProposalManager
	AccessReplicator *AccessReplicator
}

// GroupManager manages multiple Raft groups hosted on a single node.
type GroupManager struct {
	mu     sync.RWMutex
	groups map[string]*GroupContext
	order  []string
}

// NewGroupManager creates an empty GroupManager.
func NewGroupManager() *GroupManager {
	return &GroupManager{
		groups: make(map[string]*GroupContext),
	}
}

// Register adds a GroupContext to the manager. Returns an error if the GroupID
// is empty or already registered.
func (gm *GroupManager) Register(g *GroupContext) error {
	if g == nil || g.GroupID == "" {
		return fmt.Errorf("group_id must be non-empty")
	}

	gm.mu.Lock()
	defer gm.mu.Unlock()

	if _, exists := gm.groups[g.GroupID]; exists {
		return fmt.Errorf("group %q already registered", g.GroupID)
	}

	gm.groups[g.GroupID] = g
	gm.order = append(gm.order, g.GroupID)
	sort.Strings(gm.order)
	return nil
}

// Get returns the GroupContext for the given groupID.
// If groupID is empty and exactly one group is registered, it returns that group
// to preserve single-group compatibility.
func (gm *GroupManager) Get(groupID string) (*GroupContext, bool) {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	if groupID == "" && len(gm.order) == 1 {
		return gm.groups[gm.order[0]], true
	}

	g, ok := gm.groups[groupID]
	return g, ok
}

// Groups returns all registered GroupContexts in sorted GroupID order.
func (gm *GroupManager) Groups() []*GroupContext {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	res := make([]*GroupContext, 0, len(gm.order))
	for _, id := range gm.order {
		res = append(res, gm.groups[id])
	}
	return res
}

// GroupIDs returns all registered group IDs in sorted order.
func (gm *GroupManager) GroupIDs() []string {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	res := make([]string, len(gm.order))
	copy(res, gm.order)
	return res
}
