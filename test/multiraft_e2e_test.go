package test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jathurchan/raft/logger"
	"github.com/jathurchan/raft/raft"
	"github.com/jathurchan/raft/storage"
	"github.com/jathurchan/raft/types"
	"github.com/mathusanm6/raftkv/pkg/cache"
	"github.com/mathusanm6/raftkv/pkg/client"
	"github.com/mathusanm6/raftkv/pkg/eviction"
	"github.com/mathusanm6/raftkv/pkg/raftnode"
	"github.com/mathusanm6/raftkv/pkg/server"
	raftkvv1 "github.com/mathusanm6/raftkv/proto/raftkv/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type multiRaftTestNode struct {
	id         types.NodeID
	clientAddr string
	httpAddr   string
	gm         *raftnode.GroupManager
	grpcServer *grpc.Server
	httpServer *http.Server
	grpcLis    net.Listener
	stopTicker chan struct{}
	running    bool
}

func (n *multiRaftTestNode) Stop() {
	if !n.running {
		return
	}
	n.running = false
	close(n.stopTicker)
	if n.grpcServer != nil {
		n.grpcServer.Stop()
	}
	if n.grpcLis != nil {
		_ = n.grpcLis.Close()
	}
	if n.httpServer != nil {
		_ = n.httpServer.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, g := range n.gm.Groups() {
		if g.AccessReplicator != nil {
			g.AccessReplicator.Stop()
		}
		g.Coalescer.Stop()
		_ = g.Node.Stop(ctx)
	}
}

func startMultiRaftTestNode(
	t *testing.T,
	id types.NodeID,
	groupIDs []string,
	baseRaftPort int,
	clientPort int,
	httpPort int,
	basePeers map[types.NodeID]int, // nodeID -> baseRaftPort
	clientAddrs map[types.NodeID]string,
) *multiRaftTestNode {
	t.Helper()
	dataDir := t.TempDir()
	lg := logger.NewStdLogger("warn")
	gm := raftnode.NewGroupManager()

	perGroupMem := cache.MaxMemoryBytes / int64(len(groupIDs))

	for idx, gid := range groupIDs {
		storageOpts := storage.DefaultFileStorageOptions()
		storageOpts.SyncOnAppend = false

		st, err := storage.NewFileStorageWithOptions(storage.StorageConfig{
			Dir: filepath.Join(dataDir, gid),
		}, storageOpts, lg)
		require.NoError(t, err)

		store := cache.NewStore()
		policy := eviction.NewColdStartWrapper(eviction.NewWTinyLFU(102700/len(groupIDs)), nil)
		applier := raftnode.NewApplier(store, policy)

		groupPeers := make(map[types.NodeID]raft.PeerConfig, len(basePeers))
		for pid, pBasePort := range basePeers {
			groupPeers[pid] = raft.PeerConfig{
				ID:      pid,
				Address: fmt.Sprintf("127.0.0.1:%d", pBasePort+idx),
			}
		}

		cfg := raft.Config{
			ID:    id,
			Peers: groupPeers,
			Options: raft.Options{
				ElectionTickCount:           10,
				HeartbeatTickCount:          2,
				ElectionRandomizationFactor: 2.0,
				MaxLogEntriesPerRequest:     100,
				SnapshotThreshold:           10000,
				LogCompactionMinEntries:     50,
			},
		}

		node, err := raft.NewRaftBuilder().
			WithConfig(cfg).
			WithStorage(st).
			WithApplier(applier).
			WithLogger(lg).
			Build()
		require.NoError(t, err)

		nm, err := raft.NewGRPCNetworkManager(
			id,
			fmt.Sprintf("127.0.0.1:%d", baseRaftPort+idx),
			groupPeers,
			node,
			&atomic.Bool{},
			lg,
			raft.NewNoOpMetrics(),
			raft.NewStandardClock(),
			raft.DefaultGRPCNetworkManagerOptions(),
		)
		require.NoError(t, err)
		node.SetNetworkManager(nm)
		require.NoError(t, node.Start())

		go func(n raft.Raft) {
			for range n.ApplyChannel() {
			}
		}(node)

		ar := raftnode.NewAccessReplicator(node)
		go ar.Run()
		rc := raftnode.NewReadIndexCoalescer(node, store, ar)
		pm := raftnode.NewProposalManagerWithLimit(node, store, applier, policy, perGroupMem)

		require.NoError(t, gm.Register(&raftnode.GroupContext{
			GroupID:          gid,
			Node:             node,
			Store:            store,
			Applier:          applier,
			Eviction:         policy,
			Coalescer:        rc,
			Proposer:         pm,
			AccessReplicator: ar,
		}))
	}

	stopTicker := make(chan struct{})
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTicker:
				return
			case <-ticker.C:
				for _, g := range gm.Groups() {
					g.Node.Tick(context.Background())
				}
			}
		}
	}()

	resolver := &staticResolver{peers: clientAddrs}

	lis, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", clientPort))
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	raftkvv1.RegisterRaftKVServer(grpcServer, server.NewMultiGroupGRPCServer(gm, resolver))
	go func() { _ = grpcServer.Serve(lis) }()

	httpAddr := fmt.Sprintf("127.0.0.1:%d", httpPort)
	httpServer := &http.Server{
		Addr:    httpAddr,
		Handler: server.NewMultiGroupHTTPServer(string(id), gm, resolver).Handler(),
	}
	go func() { _ = httpServer.ListenAndServe() }()

	return &multiRaftTestNode{
		id:         id,
		clientAddr: fmt.Sprintf("127.0.0.1:%d", clientPort),
		httpAddr:   httpAddr,
		gm:         gm,
		grpcServer: grpcServer,
		httpServer: httpServer,
		grpcLis:    lis,
		stopTicker: stopTicker,
		running:    true,
	}
}

func TestMultiRaft3NodeFailoverE2E(t *testing.T) {
	groupIDs := []string{"shard-0", "shard-1", "shard-2"}
	nodeIDs := []types.NodeID{"node-0", "node-1", "node-2"}

	// Allocate non-overlapping port blocks for each node
	baseRaftPorts := map[types.NodeID]int{
		"node-0": 19100,
		"node-1": 19200,
		"node-2": 19300,
	}
	clientPorts := map[types.NodeID]int{
		"node-0": 19010,
		"node-1": 19020,
		"node-2": 19030,
	}
	httpPorts := map[types.NodeID]int{
		"node-0": 18010,
		"node-1": 18020,
		"node-2": 18030,
	}
	clientAddrs := map[types.NodeID]string{
		"node-0": "127.0.0.1:19010",
		"node-1": "127.0.0.1:19020",
		"node-2": "127.0.0.1:19030",
	}

	nodes := make(map[types.NodeID]*multiRaftTestNode)
	for _, nid := range nodeIDs {
		n := startMultiRaftTestNode(t, nid, groupIDs, baseRaftPorts[nid], clientPorts[nid], httpPorts[nid], baseRaftPorts, clientAddrs)
		nodes[nid] = n
		defer n.Stop()
	}

	// Wait for every group to elect a leader
	require.Eventually(t, func() bool {
		for _, gid := range groupIDs {
			hasLeader := false
			for _, n := range nodes {
				g, ok := n.gm.Get(gid)
				if ok && g.Node.Status().Role == types.RoleLeader {
					hasLeader = true
					break
				}
			}
			if !hasLeader {
				return false
			}
		}
		return true
	}, 10*time.Second, 50*time.Millisecond, "all 3 Raft groups must elect a leader")

	cl, err := client.NewMultiRaftKVClient(
		[]string{clientAddrs["node-0"], clientAddrs["node-1"], clientAddrs["node-2"]},
		[]string{nodes["node-0"].httpAddr, nodes["node-1"].httpAddr, nodes["node-2"].httpAddr},
		groupIDs,
	)
	require.NoError(t, err)
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Write 30 keys across the 3 Raft groups
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("mr-key-%d", i)
		v := fmt.Sprintf("mr-val-%d", i)
		require.NoError(t, cl.Set(ctx, k, v, 1))
	}

	// Verify reads before failover
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("mr-key-%d", i)
		v := fmt.Sprintf("mr-val-%d", i)
		got, ver, found, err := cl.Get(ctx, k)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, v, got)
		require.Equal(t, int64(1), ver)
	}

	// Kill node-0
	nodes["node-0"].Stop()

	// Wait for surviving nodes (node-1, node-2) to have leaders for all 3 groups
	require.Eventually(t, func() bool {
		for _, gid := range groupIDs {
			hasLeader := false
			for _, nid := range []types.NodeID{"node-1", "node-2"} {
				g, ok := nodes[nid].gm.Get(gid)
				if ok && g.Node.Status().Role == types.RoleLeader {
					hasLeader = true
					break
				}
			}
			if !hasLeader {
				return false
			}
		}
		return true
	}, 10*time.Second, 50*time.Millisecond, "surviving nodes must hold leaders for all 3 groups")

	// Verify all 30 keys remain readable after node-0 failure
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("mr-key-%d", i)
		v := fmt.Sprintf("mr-val-%d", i)
		var got string
		var found bool
		require.Eventually(t, func() bool {
			rCtx, rCancel := context.WithTimeout(context.Background(), time.Second)
			defer rCancel()
			var getErr error
			got, _, found, getErr = cl.Get(rCtx, k)
			return getErr == nil && found && got == v
		}, 5*time.Second, 100*time.Millisecond)
	}
}
