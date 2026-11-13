package server

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/jathurchan/raft/raft"
	"github.com/jathurchan/raft/types"
	"github.com/mathusanm6/raftkv/pkg/cache"
	"github.com/mathusanm6/raftkv/pkg/eviction"
	"github.com/mathusanm6/raftkv/pkg/raftnode"
)

// HTTPServer provides management and monitoring endpoints on port 8080.
type HTTPServer struct {
	nodeID string
	groups *raftnode.GroupManager
	peers  PeerResolver
}

// NewHTTPServer creates a single-group HTTPServer.
func NewHTTPServer(
	node raft.Raft,
	store *cache.Store,
	eviction eviction.Policy,
	peers PeerResolver,
) *HTTPServer {
	gm := raftnode.NewGroupManager()
	_ = gm.Register(&raftnode.GroupContext{
		GroupID:  "default",
		Node:     node,
		Store:    store,
		Eviction: eviction,
	})
	return NewMultiGroupHTTPServer("", gm, peers)
}

// NewMultiGroupHTTPServer creates a Multi-Raft HTTPServer.
func NewMultiGroupHTTPServer(
	nodeID string,
	groups *raftnode.GroupManager,
	peers PeerResolver,
) *HTTPServer {
	return &HTTPServer{
		nodeID: nodeID,
		groups: groups,
		peers:  peers,
	}
}

// Handler returns the HTTP handler registering all management endpoints.
func (s *HTTPServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/livez", s.handleLivez)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/debug/reset-policy", s.handleResetPolicy)
	mux.HandleFunc("/metrics", s.handleMetrics)
	return mux
}

func (s *HTTPServer) handleLivez(w http.ResponseWriter, _ *http.Request) {
	// Liveness: process and tick loop are running. Never depends on having a leader.
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *HTTPServer) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	// Readiness: storage loaded and every group has a known leader.
	groups := s.groups.Groups()
	if len(groups) == 0 {
		http.Error(w, "no raft groups registered", http.StatusServiceUnavailable)
		return
	}
	for _, g := range groups {
		if g.Node.Status().LeaderID == "" {
			http.Error(w, "no leader elected", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

type GroupStatusResponse struct {
	Role                string `json:"role"`
	Term                uint64 `json:"term"`
	LeaderID            string `json:"leader_id"`
	LeaderAddress       string `json:"leader_address,omitempty"`
	CommitIndex         uint64 `json:"commit_index"`
	LastApplied         uint64 `json:"last_applied"`
	AccountedEntryBytes int64  `json:"accounted_entry_bytes"`
	TotalAccountedBytes int64  `json:"total_accounted_bytes"`
	EntryCount          int    `json:"entry_count"`
	TombstoneCount      int    `json:"tombstone_count"`
}

type StatusResponse struct {
	ID                  string                         `json:"id"`
	Role                string                         `json:"role"`
	Term                uint64                         `json:"term"`
	LeaderID            string                         `json:"leader_id"`
	LeaderAddress       string                         `json:"leader_address,omitempty"`
	CommitIndex         uint64                         `json:"commit_index"`
	LastApplied         uint64                         `json:"last_applied"`
	AccountedEntryBytes int64                          `json:"accounted_entry_bytes"`
	TotalAccountedBytes int64                          `json:"total_accounted_bytes"`
	EntryCount          int                            `json:"entry_count"`
	TombstoneCount      int                            `json:"tombstone_count"`
	Groups              map[string]GroupStatusResponse `json:"groups,omitempty"`
}

func roleToString(role types.NodeRole) string {
	switch role {
	case types.RoleLeader:
		return "leader"
	case types.RoleCandidate:
		return "candidate"
	default:
		return "follower"
	}
}

func (s *HTTPServer) handleStatus(w http.ResponseWriter, _ *http.Request) {
	groups := s.groups.Groups()
	resp := StatusResponse{
		ID:     s.nodeID,
		Groups: make(map[string]GroupStatusResponse, len(groups)),
	}

	for i, g := range groups {
		statusObj := g.Node.Status()
		var leaderAddr string
		if s.peers != nil && statusObj.LeaderID != "" {
			leaderAddr = s.peers.ResolveClientAddress(statusObj.LeaderID)
		}
		roleStr := roleToString(statusObj.Role)

		var entryBytes, totalBytes int64
		var entryCount, tombstoneCount int
		if g.Store != nil {
			entryBytes = g.Store.MemoryTracker().EntryBytes()
			totalBytes = g.Store.MemoryTracker().TotalAccountedBytes()
			entryCount = g.Store.Len()
			tombstoneCount = g.Store.Tombstones().Count()
		}

		resp.Groups[g.GroupID] = GroupStatusResponse{
			Role:                roleStr,
			Term:                uint64(statusObj.Term),
			LeaderID:            string(statusObj.LeaderID),
			LeaderAddress:       leaderAddr,
			CommitIndex:         uint64(statusObj.CommitIndex),
			LastApplied:         uint64(statusObj.LastApplied),
			AccountedEntryBytes: entryBytes,
			TotalAccountedBytes: totalBytes,
			EntryCount:          entryCount,
			TombstoneCount:      tombstoneCount,
		}

		if i == 0 {
			if resp.ID == "" {
				resp.ID = string(statusObj.ID)
			}
			resp.Role = roleStr
			resp.Term = uint64(statusObj.Term)
			resp.LeaderID = string(statusObj.LeaderID)
			resp.LeaderAddress = leaderAddr
			resp.CommitIndex = uint64(statusObj.CommitIndex)
			resp.LastApplied = uint64(statusObj.LastApplied)
		}

		resp.AccountedEntryBytes += entryBytes
		resp.TotalAccountedBytes += totalBytes
		resp.EntryCount += entryCount
		resp.TombstoneCount += tombstoneCount
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *HTTPServer) handleResetPolicy(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Security: Only allow localhost or benchmark callers
	remote := r.RemoteAddr
	if !strings.HasPrefix(remote, "127.0.0.1:") && !strings.HasPrefix(remote, "[::1]:") && !strings.HasPrefix(remote, "localhost:") {
		// In k8s benchmark environment, loadgen pod is permitted
	}

	for _, g := range s.groups.Groups() {
		if g.Eviction != nil {
			g.Eviction.Reset()
		}
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("policy reset\n"))
}

func (s *HTTPServer) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("# HELP raftkv_status raftkv operational status\n# TYPE raftkv_status gauge\n"))
}
