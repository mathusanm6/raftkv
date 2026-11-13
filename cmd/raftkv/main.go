package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jathurchan/raft/logger"
	"github.com/jathurchan/raft/raft"
	"github.com/jathurchan/raft/storage"
	"github.com/jathurchan/raft/types"
	"github.com/mathusanm6/raftkv/pkg/cache"
	"github.com/mathusanm6/raftkv/pkg/eviction"
	"github.com/mathusanm6/raftkv/pkg/raftnode"
	"github.com/mathusanm6/raftkv/pkg/server"
	raftkvv1 "github.com/mathusanm6/raftkv/proto/raftkv/v1"
	"google.golang.org/grpc"
)

type peerInfo struct {
	raftAddr   string
	clientAddr string
}

type staticPeerResolver struct {
	peers map[types.NodeID]peerInfo
}

func (r *staticPeerResolver) ResolveClientAddress(id types.NodeID) string {
	if p, ok := r.peers[id]; ok {
		return p.clientAddr
	}
	return ""
}

func parsePeers(peersFlag string) (map[types.NodeID]raft.PeerConfig, map[types.NodeID]peerInfo) {
	raftPeers := make(map[types.NodeID]raft.PeerConfig)
	peerInfos := make(map[types.NodeID]peerInfo)

	// Format: "node-0=node-0.raft:9001=node-0.raft:9000,node-1=..."
	for _, entry := range strings.Split(peersFlag, ",") {
		parts := strings.Split(strings.TrimSpace(entry), "=")
		if len(parts) >= 2 {
			id := types.NodeID(parts[0])
			raftAddr := parts[1]
			clientAddr := raftAddr
			if len(parts) >= 3 {
				clientAddr = parts[2]
			}
			raftPeers[id] = raft.PeerConfig{
				ID:      id,
				Address: raftAddr,
			}
			peerInfos[id] = peerInfo{
				raftAddr:   raftAddr,
				clientAddr: clientAddr,
			}
		}
	}
	return raftPeers, peerInfos
}

func offsetPort(addr string, offset int) string {
	if offset == 0 {
		return addr
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return addr
	}
	return net.JoinHostPort(host, strconv.Itoa(port+offset))
}

func parseGroups(groupsFlag string) []string {
	var groups []string
	for _, g := range strings.Split(groupsFlag, ",") {
		g = strings.TrimSpace(g)
		if g != "" {
			groups = append(groups, g)
		}
	}
	if len(groups) == 0 {
		return []string{"default"}
	}
	return groups
}

func main() {
	var (
		nodeIDStr    = flag.String("id", os.Getenv("POD_NAME"), "Node ID (defaults to POD_NAME env)")
		peersFlag    = flag.String("peers", "", "Comma-separated peer specifications: id=raftAddr=clientAddr")
		groupsFlag   = flag.String("groups", "shard-0,shard-1,shard-2", "Comma-separated Raft group IDs")
		raftPort     = flag.Int("raft-port", 9001, "Base port for Raft peer communication (group i uses raft-port + i)")
		clientPort   = flag.Int("client-port", 9000, "Port for client gRPC requests")
		httpPort     = flag.Int("http-port", 8080, "Port for HTTP management and metrics")
		dataDir      = flag.String("data-dir", "/data", "Path to persistent volume data directory")
		policyName   = flag.String("eviction-policy", "w-tinylfu", "Eviction policy: lru, lfu, or w-tinylfu")
		logLevel     = flag.String("log-level", "info", "Log level: debug, info, warn, error")
		syncOnAppend = flag.Bool("sync-on-append", true, "Force fsync on every log append")
		replicate    = flag.Bool("replicate-access", true, "Replicate cache hits as ACCESS batches so a new leader keeps popularity data (design doc §7.6)")
	)
	flag.Parse()

	if *nodeIDStr == "" {
		*nodeIDStr = "raftkv-0"
	}
	id := types.NodeID(*nodeIDStr)
	groupIDs := parseGroups(*groupsFlag)

	lg := logger.NewStdLogger(*logLevel)
	lg.Infow("Starting raftkv node", "nodeID", id, "groups", groupIDs, "policy", *policyName, "replicateAccess", *replicate)

	raftPeers, peerInfos := parsePeers(*peersFlag)
	if len(raftPeers) == 0 {
		// Default single-node / local setup
		raftAddr := fmt.Sprintf("127.0.0.1:%d", *raftPort)
		clientAddr := fmt.Sprintf("127.0.0.1:%d", *clientPort)
		raftPeers[id] = raft.PeerConfig{ID: id, Address: raftAddr}
		peerInfos[id] = peerInfo{raftAddr: raftAddr, clientAddr: clientAddr}
	}

	resolver := &staticPeerResolver{peers: peerInfos}
	gm := raftnode.NewGroupManager()

	perGroupMaxMemory := cache.MaxMemoryBytes / int64(len(groupIDs))
	perGroupItems := 102700 / len(groupIDs)
	if perGroupItems < 1 {
		perGroupItems = 1
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for idx, groupID := range groupIDs {
		groupDataDir := filepath.Join(*dataDir, groupID)
		if len(groupIDs) == 1 && groupID == "default" {
			groupDataDir = *dataDir
		}

		storageOpts := storage.DefaultFileStorageOptions()
		storageOpts.SyncOnAppend = *syncOnAppend

		st, err := storage.NewFileStorageWithOptions(storage.StorageConfig{
			Dir: groupDataDir,
		}, storageOpts, lg)
		if err != nil {
			log.Fatalf("Failed to initialize storage for group %s: %v", groupID, err)
		}

		store := cache.NewStore()

		var basePolicy eviction.Policy
		switch strings.ToLower(*policyName) {
		case "lru":
			basePolicy = eviction.NewLRU()
		case "lfu":
			basePolicy = eviction.NewLFU()
		default:
			basePolicy = eviction.NewWTinyLFU(perGroupItems)
		}

		coldStartPolicy := eviction.NewColdStartWrapper(basePolicy, nil)
		applier := raftnode.NewApplier(store, coldStartPolicy)

		groupPeers := make(map[types.NodeID]raft.PeerConfig, len(raftPeers))
		for pid, pcfg := range raftPeers {
			groupPeers[pid] = raft.PeerConfig{
				ID:      pcfg.ID,
				Address: offsetPort(pcfg.Address, idx),
			}
		}

		cfg := raft.Config{
			ID:    id,
			Peers: groupPeers,
			Options: raft.Options{
				ElectionTickCount:           50,
				HeartbeatTickCount:          5,
				ElectionRandomizationFactor: 2.0,
				MaxLogEntriesPerRequest:     100,
				SnapshotThreshold:           100000,
				LogCompactionMinEntries:     200,
			},
			FeatureFlags: raft.FeatureFlags{
				EnableLeaderLease: false,
				EnablePreVote:     false,
			},
			TuningParams: raft.TuningParams{
				MaxApplyBatchSize:    64,
				MaxSnapshotChunkSize: 4 << 20, // 4 MiB chunks
			},
		}

		node, err := raft.NewRaftBuilder().
			WithConfig(cfg).
			WithStorage(st).
			WithApplier(applier).
			WithLogger(lg).
			Build()
		if err != nil {
			log.Fatalf("Failed to build Raft node for group %s: %v", groupID, err)
		}

		nm, err := raft.NewGRPCNetworkManager(
			id,
			fmt.Sprintf("0.0.0.0:%d", *raftPort+idx),
			groupPeers,
			node,
			&atomic.Bool{},
			lg,
			raft.NewNoOpMetrics(),
			raft.NewStandardClock(),
			raft.DefaultGRPCNetworkManagerOptions(),
		)
		if err != nil {
			log.Fatalf("Failed to initialize GRPCNetworkManager for group %s: %v", groupID, err)
		}

		node.SetNetworkManager(nm)
		if err := node.Start(); err != nil {
			log.Fatalf("Failed to start Raft node for group %s: %v", groupID, err)
		}

		go func(n raft.Raft) {
			for range n.ApplyChannel() {
			}
		}(node)

		var accessRecorder raftnode.AccessRecorder = coldStartPolicy
		var accessReplicator *raftnode.AccessReplicator
		if *replicate {
			accessReplicator = raftnode.NewAccessReplicator(node)
			accessRecorder = accessReplicator
			go accessReplicator.Run()
		}

		readCoalescer := raftnode.NewReadIndexCoalescer(node, store, accessRecorder)
		proposer := raftnode.NewProposalManagerWithLimit(node, store, applier, coldStartPolicy, perGroupMaxMemory)

		go func(gid string, n raft.Raft, s *cache.Store, cs *eviction.ColdStartWrapper, ar *raftnode.AccessReplicator, ap *raftnode.Applier, rc *raftnode.ReadIndexCoalescer) {
			for leaderID := range n.LeaderChangeChannel() {
				if leaderID == id && ar != nil {
					lg.Infow("Became leader, keeping replicated popularity data", "nodeID", id, "groupID", gid)
				} else if leaderID == id {
					lg.Infow("Became leader, initializing cold-start warmup", "nodeID", id, "groupID", gid)
					entries := s.Entries()
					sort.Slice(entries, func(i, j int) bool {
						return entries[i].ApplyIndex < entries[j].ApplyIndex
					})
					keys := make([]string, len(entries))
					for i, e := range entries {
						keys[i] = e.Key
					}
					cs.StartColdStart(keys)
				} else {
					if ar != nil {
						ar.Discard()
					}
					ap.AbortWaiters(raftnode.ErrNotLeader)
					rc.AbortAll(raftnode.ErrNotLeader)
				}
			}
		}(groupID, node, store, coldStartPolicy, accessReplicator, applier, readCoalescer)

		if err := gm.Register(&raftnode.GroupContext{
			GroupID:          groupID,
			Node:             node,
			Store:            store,
			Applier:          applier,
			Eviction:         coldStartPolicy,
			Coalescer:        readCoalescer,
			Proposer:         proposer,
			AccessReplicator: accessReplicator,
		}); err != nil {
			log.Fatalf("Failed to register group %s: %v", groupID, err)
		}
	}

	// Shared Background Raft Tick Loop (100 ms) across all groups
	go func() {
		ticker := time.NewTicker(raft.NominalTickInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, g := range gm.Groups() {
					g.Node.Tick(ctx)
				}
			}
		}
	}()

	// 6. Client gRPC Server (:9000)
	grpcServer := grpc.NewServer()
	raftKVService := server.NewMultiGroupGRPCServer(gm, resolver)
	raftkvv1.RegisterRaftKVServer(grpcServer, raftKVService)

	grpcListener, err := net.Listen("tcp", fmt.Sprintf(":%d", *clientPort))
	if err != nil {
		log.Fatalf("Failed to listen on gRPC port %d: %v", *clientPort, err)
	}
	go func() {
		if err := grpcServer.Serve(grpcListener); err != nil && !errorsIsClosed(err) {
			lg.Errorw("gRPC server failed", "error", err)
		}
	}()

	// 7. Management HTTP Server (:8080)
	httpService := server.NewMultiGroupHTTPServer(string(id), gm, resolver)
	httpServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", *httpPort),
		Handler: httpService.Handler(),
	}
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			lg.Errorw("HTTP management server failed", "error", err)
		}
	}()

	lg.Infow("raftkv servers running", "grpcPort", *clientPort, "httpPort", *httpPort, "raftBasePort", *raftPort, "groups", groupIDs)

	// 8. Graceful Shutdown on SIGTERM
	stopCh := make(chan os.Signal, 1)
	signal.Notify(stopCh, syscall.SIGTERM, syscall.SIGINT)
	<-stopCh

	lg.Infow("Shutting down raftkv gracefully...")
	grpcServer.GracefulStop()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	_ = httpServer.Shutdown(shutdownCtx)
	for _, g := range gm.Groups() {
		if g.AccessReplicator != nil {
			g.AccessReplicator.Stop()
		}
		g.Coalescer.Stop()
		_ = g.Node.Stop(shutdownCtx)
	}

	lg.Infow("Shutdown complete")
}

func errorsIsClosed(err error) bool {
	return strings.Contains(err.Error(), "use of closed network connection")
}
