package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/mathusanm6/raftkv/pkg/hashring"
	raftkvv1 "github.com/mathusanm6/raftkv/proto/raftkv/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var (
	ErrCacheUnavailable = errors.New("cache unavailable or no leader known")
)

const reconnectCooldown = 1 * time.Second

// CacheClient defines the uniform cache access interface for both System A and System B.
type CacheClient interface {
	Get(ctx context.Context, key string) (value string, version int64, found bool, err error)
	Set(ctx context.Context, key, value string, version int64) error
	Delete(ctx context.Context, key string, version int64) error
	Close() error
}

// RaftKVClient implements CacheClient for System A (single-group or Multi-Raft with follower redirection).
type RaftKVClient struct {
	mu sync.RWMutex

	nodeAddrs    []string
	httpAddrs    []string
	conns        map[string]*grpc.ClientConn
	clients      map[string]raftkvv1.RaftKVClient
	leaderAddr   string
	ring          *hashring.Ring
	groupLeaders  map[string]string
	lastReconnect map[string]time.Time
	closed        bool

	stopCh    chan struct{}
	closeOnce sync.Once
}

// NewRaftKVClient initializes a single-group client for System A.
func NewRaftKVClient(grpcAddrs []string, httpAddrs []string) (*RaftKVClient, error) {
	return NewMultiRaftKVClient(grpcAddrs, httpAddrs, nil)
}

// NewMultiRaftKVClient initializes a Multi-Raft client for System A using consistent hashing
// across groupIDs. If groupIDs is empty, it operates in single-group mode.
func NewMultiRaftKVClient(grpcAddrs []string, httpAddrs []string, groupIDs []string) (*RaftKVClient, error) {
	c := &RaftKVClient{
		nodeAddrs:     grpcAddrs,
		httpAddrs:     httpAddrs,
		conns:         make(map[string]*grpc.ClientConn),
		clients:       make(map[string]raftkvv1.RaftKVClient),
		groupLeaders:  make(map[string]string),
		lastReconnect: make(map[string]time.Time),
		stopCh:        make(chan struct{}),
	}

	if len(groupIDs) > 0 {
		c.ring = hashring.NewRing(groupIDs, hashring.DefaultVirtualNodes)
	}

	for _, addr := range grpcAddrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns[addr] = conn
		c.clients[addr] = raftkvv1.NewRaftKVClient(conn)
	}

	if len(grpcAddrs) > 0 {
		c.leaderAddr = grpcAddrs[0]
		for i, gid := range groupIDs {
			c.groupLeaders[gid] = grpcAddrs[i%len(grpcAddrs)]
		}
	}

	go c.leaderPollLoop()
	return c, nil
}

func (c *RaftKVClient) leaderPollLoop() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	httpClient := &http.Client{Timeout: 100 * time.Millisecond}

	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			for _, httpAddr := range c.httpAddrs {
				url := fmt.Sprintf("http://%s/status", httpAddr)
				resp, err := httpClient.Get(url)
				if err != nil {
					continue
				}
				if resp.StatusCode == http.StatusOK {
					var st struct {
						Role          string `json:"role"`
						LeaderAddress string `json:"leader_address"`
						Groups        map[string]struct {
							Role          string `json:"role"`
							LeaderAddress string `json:"leader_address"`
						} `json:"groups"`
					}
					if json.NewDecoder(resp.Body).Decode(&st) == nil {
						if len(st.Groups) > 0 {
							for gid, gst := range st.Groups {
								if gst.Role == "leader" && gst.LeaderAddress != "" {
									c.updateGroupLeader(gid, gst.LeaderAddress)
								}
							}
						} else if st.LeaderAddress != "" && st.Role == "leader" {
							c.updateLeader(st.LeaderAddress)
						}
					}
				}
				_ = resp.Body.Close()
			}
		}
	}
}

func (c *RaftKVClient) resolveGroup(key string) string {
	if c.ring == nil {
		return ""
	}
	return c.ring.GetShard(key)
}

func (c *RaftKVClient) getClient(groupID string) (raftkvv1.RaftKVClient, string) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if groupID != "" {
		if addr := c.groupLeaders[groupID]; addr != "" {
			if cl, ok := c.clients[addr]; ok {
				return cl, addr
			}
		}
	}
	if c.leaderAddr != "" {
		if cl, ok := c.clients[c.leaderAddr]; ok {
			return cl, c.leaderAddr
		}
	}
	if groupID == "" {
		if addr := c.groupLeaders["default"]; addr != "" {
			if cl, ok := c.clients[addr]; ok {
				return cl, addr
			}
		}
	}
	// Fallback to first available
	for addr, cl := range c.clients {
		return cl, addr
	}
	return nil, ""
}

func (c *RaftKVClient) getClientByAddr(addr string) raftkvv1.RaftKVClient {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.clients[addr]
}

// maybeReconnect replaces the gRPC client connection for addr at most once per
// reconnectCooldown so headless K8s DNS names re-resolve immediately when a pod
// is recreated with a new IP, without storming on repeated Unavailable errors.
func (c *RaftKVClient) maybeReconnect(addr string) bool {
	if addr == "" {
		return false
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	if last, ok := c.lastReconnect[addr]; ok && time.Since(last) < reconnectCooldown {
		c.mu.Unlock()
		return false
	}
	c.lastReconnect[addr] = time.Now()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.mu.Unlock()
		return false
	}
	oldConn := c.conns[addr]
	c.conns[addr] = conn
	c.clients[addr] = raftkvv1.NewRaftKVClient(conn)
	c.mu.Unlock()

	if oldConn != nil {
		_ = oldConn.Close()
	}
	return true
}

func (c *RaftKVClient) updateLeader(leaderAddr string) {
	c.updateGroupLeader("", leaderAddr)
}

func (c *RaftKVClient) updateGroupLeader(groupID, leaderAddr string) {
	if leaderAddr == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}

	if groupID != "" {
		c.groupLeaders[groupID] = leaderAddr
	}
	if c.ring == nil || groupID == "" {
		c.leaderAddr = leaderAddr
	}
	if _, ok := c.clients[leaderAddr]; !ok {
		// Connect to new leader address if not already in pool
		conn, err := grpc.NewClient(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			c.conns[leaderAddr] = conn
			c.clients[leaderAddr] = raftkvv1.NewRaftKVClient(conn)
		}
	}
}

func extractLeaderHint(err error) (string, string) {
	if st, ok := status.FromError(err); ok {
		if st.Code() == codes.FailedPrecondition {
			for _, detail := range st.Details() {
				if hint, ok := detail.(*raftkvv1.LeaderHint); ok {
					return hint.GroupId, hint.LeaderAddress
				}
			}
		}
	}
	return "", ""
}

func isTransportError(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return true
	}
	return st.Code() == codes.Unavailable
}

func (c *RaftKVClient) doWithRedirect(groupID string, fn func(raftkvv1.RaftKVClient) error) error {
	cl, addr := c.getClient(groupID)
	if cl == nil {
		return ErrCacheUnavailable
	}

	err := fn(cl)
	if err == nil {
		return nil
	}

	failedAddr := addr

	// 1. Follower redirection via LeaderHint
	if hintGroup, newLeader := extractLeaderHint(err); newLeader != "" {
		targetGroup := groupID
		if hintGroup != "" {
			targetGroup = hintGroup
		}
		c.updateGroupLeader(targetGroup, newLeader)
		if retryClient := c.getClientByAddr(newLeader); retryClient != nil {
			err = fn(retryClient)
			if err == nil {
				return nil
			}
			failedAddr = newLeader
		}
	}

	// 2. Transport error (strictly Unavailable): rate-limited reconnect to force
	// fresh headless DNS resolution, then fail over across alternative nodes.
	if isTransportError(err) {
		c.maybeReconnect(failedAddr)
		for _, altAddr := range c.nodeAddrs {
			if altAddr == failedAddr {
				continue
			}
			altClient := c.getClientByAddr(altAddr)
			if altClient == nil {
				continue
			}
			err2 := fn(altClient)
			if err2 == nil {
				c.updateGroupLeader(groupID, altAddr)
				return nil
			}
			if isTransportError(err2) {
				c.maybeReconnect(altAddr)
			}
			if hintGroup, altLeader := extractLeaderHint(err2); altLeader != "" {
				targetGroup := groupID
				if hintGroup != "" {
					targetGroup = hintGroup
				}
				c.updateGroupLeader(targetGroup, altLeader)
				if retryLeader := c.getClientByAddr(altLeader); retryLeader != nil {
					if err3 := fn(retryLeader); err3 == nil {
						return nil
					} else if isTransportError(err3) {
						c.maybeReconnect(altLeader)
					}
				}
			}
		}
	}

	return err
}

// Get performs a read request with follower redirection retry.
func (c *RaftKVClient) Get(ctx context.Context, key string) (string, int64, bool, error) {
	groupID := c.resolveGroup(key)
	var resp *raftkvv1.GetResponse
	err := c.doWithRedirect(groupID, func(cl raftkvv1.RaftKVClient) error {
		var callErr error
		resp, callErr = cl.Get(ctx, &raftkvv1.GetRequest{Key: key, GroupId: groupID})
		return callErr
	})
	if err != nil {
		return "", 0, false, err
	}
	return resp.Value, resp.Version, resp.Found, nil
}

// Set performs a write request with follower redirection retry.
func (c *RaftKVClient) Set(ctx context.Context, key, value string, version int64) error {
	groupID := c.resolveGroup(key)
	return c.doWithRedirect(groupID, func(cl raftkvv1.RaftKVClient) error {
		_, err := cl.Set(ctx, &raftkvv1.SetRequest{
			Key:     key,
			Value:   value,
			Version: version,
			GroupId: groupID,
		})
		return err
	})
}

// Delete performs an invalidation request with follower redirection retry.
func (c *RaftKVClient) Delete(ctx context.Context, key string, version int64) error {
	groupID := c.resolveGroup(key)
	return c.doWithRedirect(groupID, func(cl raftkvv1.RaftKVClient) error {
		_, err := cl.Delete(ctx, &raftkvv1.DeleteRequest{
			Key:     key,
			Version: version,
			GroupId: groupID,
		})
		return err
	})
}

// Close closes all client connections.
func (c *RaftKVClient) Close() error {
	c.closeOnce.Do(func() {
		close(c.stopCh)
		c.mu.Lock()
		defer c.mu.Unlock()

		c.closed = true
		for _, conn := range c.conns {
			_ = conn.Close()
		}
	})
	return nil
}

// ShardedKVClient implements CacheClient for System B (consistent-hash partitioned shards).
type ShardedKVClient struct {
	mu            sync.RWMutex
	ring          *hashring.Ring
	conns         map[string]*grpc.ClientConn
	clients       map[string]raftkvv1.RaftKVClient
	lastReconnect map[string]time.Time
	closed        bool
}

// NewShardedKVClient creates a new ShardedKVClient.
func NewShardedKVClient(shardAddrs []string) (*ShardedKVClient, error) {
	ring := hashring.NewRing(shardAddrs, hashring.DefaultVirtualNodes)
	c := &ShardedKVClient{
		ring:          ring,
		conns:         make(map[string]*grpc.ClientConn),
		clients:       make(map[string]raftkvv1.RaftKVClient),
		lastReconnect: make(map[string]time.Time),
	}

	for _, addr := range shardAddrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns[addr] = conn
		c.clients[addr] = raftkvv1.NewRaftKVClient(conn)
	}

	return c, nil
}

func (s *ShardedKVClient) getClientFor(key string) (raftkvv1.RaftKVClient, string) {
	shard := s.ring.GetShard(key)
	s.mu.RLock()
	cl := s.clients[shard]
	s.mu.RUnlock()
	return cl, shard
}

func (s *ShardedKVClient) maybeReconnect(addr string) bool {
	if addr == "" {
		return false
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	if last, ok := s.lastReconnect[addr]; ok && time.Since(last) < reconnectCooldown {
		s.mu.Unlock()
		return false
	}
	s.lastReconnect[addr] = time.Now()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		s.mu.Unlock()
		return false
	}
	oldConn := s.conns[addr]
	s.conns[addr] = conn
	s.clients[addr] = raftkvv1.NewRaftKVClient(conn)
	s.mu.Unlock()

	if oldConn != nil {
		_ = oldConn.Close()
	}
	return true
}

// Get routes to the target shard via the consistent hash ring.
func (s *ShardedKVClient) Get(ctx context.Context, key string) (string, int64, bool, error) {
	client, addr := s.getClientFor(key)
	if client == nil {
		return "", 0, false, ErrCacheUnavailable
	}

	resp, err := client.Get(ctx, &raftkvv1.GetRequest{Key: key})
	if err != nil {
		if isTransportError(err) {
			s.maybeReconnect(addr)
		}
		return "", 0, false, err
	}
	return resp.Value, resp.Version, resp.Found, nil
}

// Set routes to the target shard via the consistent hash ring.
func (s *ShardedKVClient) Set(ctx context.Context, key, value string, version int64) error {
	client, addr := s.getClientFor(key)
	if client == nil {
		return ErrCacheUnavailable
	}

	_, err := client.Set(ctx, &raftkvv1.SetRequest{
		Key:     key,
		Value:   value,
		Version: version,
	})
	if err != nil && isTransportError(err) {
		s.maybeReconnect(addr)
	}
	return err
}

// Delete routes to the target shard via the consistent hash ring.
func (s *ShardedKVClient) Delete(ctx context.Context, key string, version int64) error {
	client, addr := s.getClientFor(key)
	if client == nil {
		return ErrCacheUnavailable
	}

	_, err := client.Delete(ctx, &raftkvv1.DeleteRequest{
		Key:     key,
		Version: version,
	})
	if err != nil && isTransportError(err) {
		s.maybeReconnect(addr)
	}
	return err
}

// Close closes all shard connections.
func (s *ShardedKVClient) Close() error {
	s.mu.Lock()
	s.closed = true
	conns := make([]*grpc.ClientConn, 0, len(s.conns))
	for _, conn := range s.conns {
		conns = append(conns, conn)
	}
	s.conns = make(map[string]*grpc.ClientConn)
	s.clients = make(map[string]raftkvv1.RaftKVClient)
	s.mu.Unlock()

	for _, conn := range conns {
		_ = conn.Close()
	}
	return nil
}
