package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	raftkvv1 "github.com/mathusanm6/raftkv/proto/raftkv/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockCacheClient struct {
	mu           sync.Mutex
	data         map[string]mockCacheItem
	deleteErrors int
	deletes      []string
}

type mockCacheItem struct {
	val string
	ver int64
}

func newMockCacheClient() *mockCacheClient {
	return &mockCacheClient{
		data: make(map[string]mockCacheItem),
	}
}

func (m *mockCacheClient) Get(_ context.Context, key string) (string, int64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	item, ok := m.data[key]
	if !ok {
		return "", 0, false, nil
	}
	return item.val, item.ver, true, nil
}

func (m *mockCacheClient) Set(_ context.Context, key, value string, version int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.data[key] = mockCacheItem{val: value, ver: version}
	return nil
}

func (m *mockCacheClient) Delete(_ context.Context, key string, version int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.deleteErrors > 0 {
		m.deleteErrors--
		return errors.New("transient delete error")
	}

	delete(m.data, key)
	m.deletes = append(m.deletes, key)
	return nil
}

func (m *mockCacheClient) Close() error {
	return nil
}

func TestFormatKeyAndGenerateValue(t *testing.T) {
	key := FormatKey(42)
	require.Equal(t, 64, len(key), "Key must be exactly 64 bytes")

	val := GenerateValue(1)
	require.Equal(t, 512, len(val), "Value must be exactly 512 bytes")
}

func TestZipfGeneratorSkew(t *testing.T) {
	const n = 1000
	zipf := NewZipfGenerator(n, 0.9, 133742)

	counts := make(map[int64]int)
	const samples = 20000

	for i := 0; i < samples; i++ {
		idx := zipf.Next()
		require.GreaterOrEqual(t, idx, int64(0))
		require.Less(t, idx, int64(n))
		counts[idx]++
	}

	// In Zipf 0.9, the top 10% most popular keys should receive >50% of the traffic
	top10PercentCount := 0
	for i := int64(0); i < n/10; i++ {
		top10PercentCount += counts[i]
	}

	ratio := float64(top10PercentCount) / float64(samples)
	require.Greater(t, ratio, 0.50, "Top 10% keys should capture >50% of requests in Zipf 0.9")
}

func TestCacheAsideReadMissThenHit(t *testing.T) {
	cache := newMockCacheClient()
	db := NewMockDB()
	db.SetInitial("key-1", "val-1", 1)

	tracker := NewStaleTracker()
	client := NewCacheAsideClient(cache, db, tracker)
	defer client.Close()

	ctx := context.Background()

	// 1. First Read: Cache Miss -> fetches from DB -> async sets cache
	res1 := client.Read(ctx, "key-1")
	require.NoError(t, res1.Err)
	require.False(t, res1.IsHit)
	require.Equal(t, "val-1", res1.Value)
	require.Equal(t, int64(1), res1.Version)

	// Allow async goroutine to populate cache
	time.Sleep(50 * time.Millisecond)

	// 2. Second Read: Cache Hit!
	res2 := client.Read(ctx, "key-1")
	require.NoError(t, res2.Err)
	require.True(t, res2.IsHit)
	require.Equal(t, "val-1", res2.Value)
	require.Equal(t, int64(1), res2.Version)
	require.False(t, res2.IsStale)

	metrics := client.Metrics()
	require.Equal(t, int64(1), metrics.Hits)
	require.Equal(t, int64(1), metrics.Misses)
	require.Equal(t, int64(1), metrics.DBQueries)
}

func TestCacheAsideWriteAndStaleReadDetection(t *testing.T) {
	cache := newMockCacheClient()
	db := NewMockDB()
	db.SetInitial("key-1", "val-1", 1)

	tracker := NewStaleTracker()
	client := NewCacheAsideClient(cache, db, tracker)
	defer client.Close()

	ctx := context.Background()

	// Seed cache with version 1
	_ = cache.Set(ctx, "key-1", "val-1", 1)

	// 1. Write updates DB to version 2, and deletes from cache
	newVer, err := client.Write(ctx, "key-1", "val-2")
	require.NoError(t, err)
	require.Equal(t, int64(2), newVer)

	// Read should now miss from cache and get version 2 from DB
	res := client.Read(ctx, "key-1")
	require.NoError(t, res.Err)
	require.False(t, res.IsHit)
	require.Equal(t, "val-2", res.Value)
	require.Equal(t, int64(2), res.Version)

	// 2. Simulate stale cache return: re-inject version 1 into cache
	_ = cache.Set(ctx, "key-1", "val-1", 1)

	// Read gets version 1 from cache -> must be detected as STALE AFTER ACK!
	resStale := client.Read(ctx, "key-1")
	require.NoError(t, resStale.Err)
	require.True(t, resStale.IsHit)
	require.Equal(t, "val-1", resStale.Value)
	require.True(t, resStale.IsStale)
	require.True(t, resStale.IsStaleAfterAck)

	metrics := client.Metrics()
	require.Equal(t, int64(1), metrics.StaleReadsAfterAck)
}

func TestCacheAsideDeleteRetry(t *testing.T) {
	cache := newMockCacheClient()
	cache.deleteErrors = 2 // First 2 delete calls fail

	db := NewMockDB()
	db.SetInitial("k-retry", "v1", 1)

	tracker := NewStaleTracker()
	client := NewCacheAsideClient(cache, db, tracker)
	defer client.Close()

	ctx := context.Background()
	_ = cache.Set(ctx, "k-retry", "v1", 1)

	// Write triggers Delete, which fails initially and enqueues to retry loop
	newVer, err := client.Write(ctx, "k-retry", "v2")
	require.NoError(t, err)
	require.Equal(t, int64(2), newVer)

	// Wait for retry loop (DeleteRetryInterval = 200ms) to successfully delete
	require.Eventually(t, func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		_, exists := cache.data["k-retry"]
		return !exists
	}, 1*time.Second, 50*time.Millisecond)
}

type mockMultiRaftServer struct {
	raftkvv1.UnimplementedRaftKVServer
	mu      sync.Mutex
	addr    string
	leaders map[string]string // groupID -> leaderAddr
	data    map[string]map[string]string
}

func (m *mockMultiRaftServer) checkLeader(groupID string) error {
	leader := m.leaders[groupID]
	if leader == m.addr {
		return nil
	}
	st := status.New(codes.FailedPrecondition, "not leader")
	stWith, err := st.WithDetails(&raftkvv1.LeaderHint{
		GroupId:       groupID,
		LeaderId:      leader,
		LeaderAddress: leader,
	})
	if err == nil {
		return stWith.Err()
	}
	return st.Err()
}

func (m *mockMultiRaftServer) Set(_ context.Context, req *raftkvv1.SetRequest) (*raftkvv1.SetResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkLeader(req.GroupId); err != nil {
		return nil, err
	}
	if m.data[req.GroupId] == nil {
		m.data[req.GroupId] = make(map[string]string)
	}
	m.data[req.GroupId][req.Key] = req.Value
	return &raftkvv1.SetResponse{}, nil
}

func (m *mockMultiRaftServer) Get(_ context.Context, req *raftkvv1.GetRequest) (*raftkvv1.GetResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkLeader(req.GroupId); err != nil {
		return nil, err
	}
	val, ok := m.data[req.GroupId][req.Key]
	return &raftkvv1.GetResponse{Found: ok, Value: val, Version: 1}, nil
}

func (m *mockMultiRaftServer) Delete(_ context.Context, req *raftkvv1.DeleteRequest) (*raftkvv1.DeleteResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkLeader(req.GroupId); err != nil {
		return nil, err
	}
	delete(m.data[req.GroupId], req.Key)
	return &raftkvv1.DeleteResponse{}, nil
}

func TestMultiRaftKVClientRoutingAndRedirect(t *testing.T) {
	lis0, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	lis1, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr0 := lis0.Addr().String()
	addr1 := lis1.Addr().String()
	leaders := map[string]string{
		"shard-0": addr1, // Intentionally flipped from initial round-robin so redirect is exercised
		"shard-1": addr0,
		"shard-2": addr1,
	}

	srv0 := grpc.NewServer()
	raftkvv1.RegisterRaftKVServer(srv0, &mockMultiRaftServer{addr: addr0, leaders: leaders, data: make(map[string]map[string]string)})
	go func() { _ = srv0.Serve(lis0) }()
	defer srv0.Stop()

	srv1 := grpc.NewServer()
	raftkvv1.RegisterRaftKVServer(srv1, &mockMultiRaftServer{addr: addr1, leaders: leaders, data: make(map[string]map[string]string)})
	go func() { _ = srv1.Serve(lis1) }()
	defer srv1.Stop()

	cl, err := NewMultiRaftKVClient([]string{addr0, addr1}, nil, []string{"shard-0", "shard-1", "shard-2"})
	require.NoError(t, err)
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Write and read keys across all 3 shards
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("key-%d", i)
		v := fmt.Sprintf("val-%d", i)
		require.NoError(t, cl.Set(ctx, k, v, 1))
		got, _, found, err := cl.Get(ctx, k)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, v, got)
		require.NoError(t, cl.Delete(ctx, k, 2))
		_, _, found, err = cl.Get(ctx, k)
		require.NoError(t, err)
		require.False(t, found)
	}
}

func TestRaftKVClientSingleGroupLeaderTrackingAndCloseGuard(t *testing.T) {
	cl, err := NewRaftKVClient([]string{"127.0.0.1:1", "127.0.0.1:2"}, nil)
	require.NoError(t, err)

	// Single-group mode receives LeaderHint/status under groupID="default".
	cl.updateGroupLeader("default", "127.0.0.1:2")
	_, addr := cl.getClient("")
	require.Equal(t, "127.0.0.1:2", addr)

	// Close prevents subsequent updateGroupLeader calls from adding connections.
	require.NoError(t, cl.Close())
	cl.updateGroupLeader("default", "127.0.0.1:9999")
	cl.mu.RLock()
	_, added := cl.conns["127.0.0.1:9999"]
	cl.mu.RUnlock()
	require.False(t, added)
}

func TestRaftKVClientSingleGroupStatusPolling(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"role":"leader","leader_address":"127.0.0.1:2","groups":{"default":{"role":"leader","leader_address":"127.0.0.1:2"}}}`))
	}))
	defer srv.Close()

	httpAddr := strings.TrimPrefix(srv.URL, "http://")
	cl, err := NewRaftKVClient([]string{"127.0.0.1:1", "127.0.0.1:2"}, []string{httpAddr})
	require.NoError(t, err)
	defer cl.Close()

	require.Eventually(t, func() bool {
		_, addr := cl.getClient("")
		return addr == "127.0.0.1:2"
	}, 2*time.Second, 50*time.Millisecond)
}

func TestIsTransportError(t *testing.T) {
	require.False(t, isTransportError(nil))
	require.True(t, isTransportError(status.Error(codes.Unavailable, "down")))
	require.False(t, isTransportError(status.Error(codes.DeadlineExceeded, "slow")))
	require.False(t, isTransportError(status.Error(codes.Canceled, "canceled")))
	require.False(t, isTransportError(status.Error(codes.FailedPrecondition, "not leader")))
	require.True(t, isTransportError(errors.New("raw error")))
}

type hookCacheClient struct {
	getFn func(ctx context.Context, key string) (string, int64, bool, error)
	setFn func(ctx context.Context, key, value string, version int64) error
	delFn func(ctx context.Context, key string, version int64) error
}

func (h *hookCacheClient) Get(ctx context.Context, key string) (string, int64, bool, error) {
	if h.getFn != nil {
		return h.getFn(ctx, key)
	}
	return "", 0, false, nil
}
func (h *hookCacheClient) Set(ctx context.Context, key, value string, version int64) error {
	if h.setFn != nil {
		return h.setFn(ctx, key, value, version)
	}
	return nil
}
func (h *hookCacheClient) Delete(ctx context.Context, key string, version int64) error {
	if h.delFn != nil {
		return h.delFn(ctx, key, version)
	}
	return nil
}
func (h *hookCacheClient) Close() error { return nil }

func TestCacheAsideCountsGRPCDeadlineExceededAsTimeout(t *testing.T) {
	db := NewMockDB()
	db.SetInitial("k1", "v1", 1)
	cache := &hookCacheClient{
		getFn: func(ctx context.Context, key string) (string, int64, bool, error) {
			return "", 0, false, status.Error(codes.DeadlineExceeded, "timed out")
		},
	}

	c := NewCacheAsideClient(cache, db, NewStaleTracker())
	defer c.Close()

	res := c.Read(context.Background(), "k1")
	require.NoError(t, res.Err)
	require.False(t, res.IsHit)

	m := c.Metrics()
	require.Equal(t, int64(1), m.CacheTimeouts)
	require.Equal(t, int64(0), m.CacheErrors)
}

func TestStaleTrackerPreservesPriorAckAndBaseline(t *testing.T) {
	st := NewStaleTracker()
	st.RecordDBWrite("k1", 2)
	st.MarkDeleteAcknowledged("k1", 2)
	// Newer unacked write must NOT wipe v2 acknowledgement.
	st.RecordDBWrite("k1", 3)

	isStale, afterAck := st.CheckStale("k1", 1)
	require.True(t, isStale)
	require.True(t, afterAck, "v1 < acked v2 must remain stale after ack even when v3 is unacked")

	isStale, afterAck = st.CheckStale("k1", 2)
	require.True(t, isStale)
	require.False(t, afterAck, "v2 == acked v2 while v3 is unacked is stale in window")

	// Concurrent Read started before Write's delete ack must NOT be marked afterAck.
	tracker := NewStaleTracker()
	db := NewMockDB()
	db.SetInitial("k1", "v1", 1)
	cache := &hookCacheClient{
		getFn: func(ctx context.Context, key string) (string, int64, bool, error) {
			// Simulate write+delete ack completing during Get.
			tracker.RecordDBWrite(key, 2)
			tracker.MarkDeleteAcknowledged(key, 2)
			return "v1", 1, true, nil
		},
	}
	c := NewCacheAsideClient(cache, db, tracker)
	defer c.Close()

	res := c.Read(context.Background(), "k1")
	require.True(t, res.IsHit)
	require.True(t, res.IsStale)
	require.False(t, res.IsStaleAfterAck)
}

func TestCacheAsideBoundedBackfillAndShutdown(t *testing.T) {
	db := NewMockDB()
	db.SetInitial("k1", "v1", 1)
	canceled := make(chan struct{}, backfillWorkers)
	cache := &hookCacheClient{
		setFn: func(ctx context.Context, key, value string, version int64) error {
			<-ctx.Done()
			select {
			case canceled <- struct{}{}:
			default:
			}
			return ctx.Err()
		},
	}

	c := NewCacheAsideClient(cache, db, NewStaleTracker())
	// Saturate beyond backfillWorkers + backfillQueueSize without spawning unbounded goroutines or blocking.
	for i := 0; i < backfillWorkers+backfillQueueSize+50; i++ {
		_ = c.Read(context.Background(), "k1")
	}

	require.NoError(t, c.Close())
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("expected Close to cancel in-flight backfill Set context")
	}
}

func TestLoadGeneratorRateGuardAndSentMetric(t *testing.T) {
	db := NewMockDB()
	db.SetInitial(FormatKey(0), "v", 1)
	db.SetInitial(FormatKey(1), "v", 1)
	aside := NewCacheAsideClient(&hookCacheClient{}, db, NewStaleTracker())
	defer aside.Close()

	bad := NewLoadGenerator(aside, LoadGenConfig{TargetRate: 0, Duration: 100 * time.Millisecond, KeyCount: 2})
	require.Error(t, bad.Run(context.Background(), nil))

	lg := NewLoadGenerator(aside, LoadGenConfig{TargetRate: 20, Duration: 1100 * time.Millisecond, KeyCount: 2, Seed: 42})
	var stats []PerSecondStats
	require.NoError(t, lg.Run(context.Background(), func(s PerSecondStats) {
		stats = append(stats, s)
	}))
	require.NotEmpty(t, stats)
	require.Greater(t, stats[0].RequestsSent, int64(0))
}

func TestZipfGeneratorSmallN(t *testing.T) {
	z1 := NewZipfGenerator(1, 0.9, 1)
	for i := 0; i < 20; i++ {
		require.Equal(t, int64(0), z1.Next())
	}

	z2 := NewZipfGenerator(2, 0.9, 1)
	for i := 0; i < 50; i++ {
		idx := z2.Next()
		require.GreaterOrEqual(t, idx, int64(0))
		require.Less(t, idx, int64(2))
	}
}

func TestRaftKVClientMaybeReconnectCooldownAndClose(t *testing.T) {
	cl, err := NewRaftKVClient([]string{"127.0.0.1:1"}, nil)
	require.NoError(t, err)

	origConn := cl.conns["127.0.0.1:1"]
	require.True(t, cl.maybeReconnect("127.0.0.1:1"))
	newConn := cl.conns["127.0.0.1:1"]
	require.NotSame(t, origConn, newConn)

	// Immediate second reconnect is suppressed by reconnectCooldown.
	require.False(t, cl.maybeReconnect("127.0.0.1:1"))
	require.Same(t, newConn, cl.conns["127.0.0.1:1"])

	// After Close(), reconnect is a no-op even when cooldown has elapsed.
	require.NoError(t, cl.Close())
	cl.mu.Lock()
	delete(cl.lastReconnect, "127.0.0.1:1")
	cl.mu.Unlock()
	require.False(t, cl.maybeReconnect("127.0.0.1:1"))
}

func TestShardedKVClientMaybeReconnectCooldownAndClose(t *testing.T) {
	cl, err := NewShardedKVClient([]string{"127.0.0.1:1"})
	require.NoError(t, err)

	origConn := cl.conns["127.0.0.1:1"]
	require.True(t, cl.maybeReconnect("127.0.0.1:1"))
	newConn := cl.conns["127.0.0.1:1"]
	require.NotSame(t, origConn, newConn)

	require.False(t, cl.maybeReconnect("127.0.0.1:1"))
	require.Same(t, newConn, cl.conns["127.0.0.1:1"])

	require.NoError(t, cl.Close())
	cl.mu.Lock()
	delete(cl.lastReconnect, "127.0.0.1:1")
	cl.mu.Unlock()
	require.False(t, cl.maybeReconnect("127.0.0.1:1"))
}
