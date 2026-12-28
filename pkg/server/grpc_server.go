package server

import (
	"context"
	"errors"

	"github.com/jathurchan/raft/raft"
	"github.com/jathurchan/raft/types"
	"github.com/mathusanm6/raftkv/pkg/cache"
	"github.com/mathusanm6/raftkv/pkg/raftnode"
	raftkvv1 "github.com/mathusanm6/raftkv/proto/raftkv/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PeerResolver maps a NodeID to its client gRPC address.
type PeerResolver interface {
	ResolveClientAddress(id types.NodeID) string
}

// GRPCServer implements raftkvv1.RaftKVServer.
type GRPCServer struct {
	raftkvv1.UnimplementedRaftKVServer

	groups *raftnode.GroupManager
	peers  PeerResolver
}

// NewGRPCServer creates a single-group GRPCServer instance.
func NewGRPCServer(
	node raft.Raft,
	coalesce *raftnode.ReadIndexCoalescer,
	proposer *raftnode.ProposalManager,
	peers PeerResolver,
) *GRPCServer {
	gm := raftnode.NewGroupManager()
	_ = gm.Register(&raftnode.GroupContext{
		GroupID:   "default",
		Node:      node,
		Coalescer: coalesce,
		Proposer:  proposer,
	})
	return NewMultiGroupGRPCServer(gm, peers)
}

// NewMultiGroupGRPCServer creates a Multi-Raft GRPCServer dispatching by group_id.
func NewMultiGroupGRPCServer(groups *raftnode.GroupManager, peers PeerResolver) *GRPCServer {
	return &GRPCServer{
		groups: groups,
		peers:  peers,
	}
}

func (s *GRPCServer) resolveGroup(groupID string) (*raftnode.GroupContext, error) {
	g, ok := s.groups.Get(groupID)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "unknown or missing group_id: %q", groupID)
	}
	return g, nil
}

func (s *GRPCServer) checkLeader(g *raftnode.GroupContext) error {
	statusObj := g.Node.Status()
	if statusObj.Role != types.RoleLeader {
		return s.notLeaderError(g, statusObj)
	}
	return nil
}

func (s *GRPCServer) notLeaderError(g *raftnode.GroupContext, statusObj types.RaftStatus) error {
	st := status.New(codes.FailedPrecondition, "request sent to non-leader replica")
	hint := &raftkvv1.LeaderHint{
		GroupId: g.GroupID,
	}
	if statusObj.Role != types.RoleLeader && statusObj.LeaderID != "" {
		hint.LeaderId = string(statusObj.LeaderID)
		if s.peers != nil {
			hint.LeaderAddress = s.peers.ResolveClientAddress(statusObj.LeaderID)
		}
	}
	stWithDetails, err := st.WithDetails(hint)
	if err == nil {
		return stWithDetails.Err()
	}
	return st.Err()
}

// Get serves a linearizable read query.
func (s *GRPCServer) Get(ctx context.Context, req *raftkvv1.GetRequest) (*raftkvv1.GetResponse, error) {
	if len(req.Key) > cache.MaxKeyBytes {
		return nil, status.Error(codes.InvalidArgument, "key exceeds maximum size of 64 bytes")
	}

	g, err := s.resolveGroup(req.GroupId)
	if err != nil {
		return nil, err
	}

	if err := s.checkLeader(g); err != nil {
		return nil, err
	}

	val, ver, found, err := g.Coalescer.Read(ctx, req.Key)
	if err != nil {
		return nil, s.mapError(g, err)
	}

	return &raftkvv1.GetResponse{
		Found:   found,
		Value:   val,
		Version: ver,
	}, nil
}

// Set serves a client write request.
func (s *GRPCServer) Set(ctx context.Context, req *raftkvv1.SetRequest) (*raftkvv1.SetResponse, error) {
	if len(req.Key) > cache.MaxKeyBytes {
		return nil, status.Error(codes.InvalidArgument, "key exceeds maximum size of 64 bytes")
	}
	if len(req.Value) > cache.MaxValueBytes {
		return nil, status.Error(codes.InvalidArgument, "value exceeds maximum size of 512 bytes")
	}

	g, err := s.resolveGroup(req.GroupId)
	if err != nil {
		return nil, err
	}

	if err := s.checkLeader(g); err != nil {
		return nil, err
	}

	err = g.Proposer.ProposeSet(ctx, req.Key, req.Value, req.Version)
	if err != nil {
		return nil, s.mapError(g, err)
	}

	return &raftkvv1.SetResponse{}, nil
}

// Delete serves a client delete/invalidation request.
func (s *GRPCServer) Delete(ctx context.Context, req *raftkvv1.DeleteRequest) (*raftkvv1.DeleteResponse, error) {
	if len(req.Key) > cache.MaxKeyBytes {
		return nil, status.Error(codes.InvalidArgument, "key exceeds maximum size of 64 bytes")
	}

	g, err := s.resolveGroup(req.GroupId)
	if err != nil {
		return nil, err
	}

	if err := s.checkLeader(g); err != nil {
		return nil, err
	}

	err = g.Proposer.ProposeDelete(ctx, req.Key, req.Version)
	if err != nil {
		return nil, s.mapError(g, err)
	}

	return &raftkvv1.DeleteResponse{}, nil
}

func (s *GRPCServer) mapError(g *raftnode.GroupContext, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "request canceled")
	}
	if errors.Is(err, raftnode.ErrResourceExhausted) {
		return status.Error(codes.ResourceExhausted, "cache memory hard limit reached")
	}
	if errors.Is(err, raftnode.ErrNotLeader) || errors.Is(err, raft.ErrNotLeader) {
		return s.notLeaderError(g, g.Node.Status())
	}
	if errors.Is(err, raftnode.ErrUnavailable) || errors.Is(err, raft.ErrUnavailable) {
		return status.Error(codes.Unavailable, "leader election in progress or term not ready")
	}
	return status.Error(codes.Internal, err.Error())
}
