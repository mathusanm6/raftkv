package raftnode

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jathurchan/raft/raft"
	"github.com/mathusanm6/raftkv/pkg/cache"
)

const maxReadBatchTimeout = 2 * time.Second

// ReadRequest encapsulates a client read query awaiting linearizable verification.
type ReadRequest struct {
	Key     string
	Ctx     context.Context
	ReplyCh chan ReadResponse
}

// ReadResponse holds the result of a linearizable read.
type ReadResponse struct {
	Value   string
	Version int64
	Found   bool
	Err     error
}

// AccessRecorder receives cache hits served by the leader (via AccessReplicator).
type AccessRecorder interface {
	RecordAccess(key string)
}

// ReadIndexCoalescer groups concurrent reads into single ReadIndex rounds.
// If a round is in flight, new arrivals join the next round.
type ReadIndexCoalescer struct {
	mu sync.Mutex

	node     raft.Raft
	store    *cache.Store
	eviction AccessRecorder

	activeRound   []*ReadRequest
	nextRound     []*ReadRequest
	roundInFlight bool
	activeCancel  context.CancelFunc

	closed     bool
	stopOnce   sync.Once
	stopCh     chan struct{}
	stopCtx    context.Context
	stopCancel context.CancelFunc
}

// NewReadIndexCoalescer creates a new ReadIndexCoalescer.
func NewReadIndexCoalescer(node raft.Raft, store *cache.Store, policy AccessRecorder) *ReadIndexCoalescer {
	stopCtx, stopCancel := context.WithCancel(context.Background())
	return &ReadIndexCoalescer{
		node:       node,
		store:      store,
		eviction:   policy,
		stopCh:     make(chan struct{}),
		stopCtx:    stopCtx,
		stopCancel: stopCancel,
	}
}

func replyNonBlocking(ch chan ReadResponse, resp ReadResponse) {
	select {
	case ch <- resp:
	default:
	}
}

// Read processes a linearizable read request.
func (c *ReadIndexCoalescer) Read(ctx context.Context, key string) (string, int64, bool, error) {
	replyCh := make(chan ReadResponse, 1)
	req := &ReadRequest{
		Key:     key,
		Ctx:     ctx,
		ReplyCh: replyCh,
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", 0, false, errors.New("read coalescer shut down")
	}
	// Next-round joining: If a round is currently in flight, join nextRound.
	if c.roundInFlight {
		c.nextRound = append(c.nextRound, req)
		c.mu.Unlock()
	} else {
		// No round in flight: become the active round and launch it
		c.activeRound = append(c.activeRound, req)
		c.roundInFlight = true
		c.mu.Unlock()

		go c.executeRound()
	}

	select {
	case <-ctx.Done():
		return "", 0, false, ctx.Err()
	case <-c.stopCh:
		return "", 0, false, errors.New("read coalescer shut down")
	case resp := <-replyCh:
		return resp.Value, resp.Version, resp.Found, resp.Err
	}
}

// executeRound runs a single ReadIndex quorum round for all requests in activeRound.
func (c *ReadIndexCoalescer) executeRound() {
	for {
		c.mu.Lock()
		requests := c.activeRound
		c.activeRound = nil
		c.mu.Unlock()

		if len(requests) == 0 {
			c.mu.Lock()
			c.roundInFlight = false
			c.mu.Unlock()
			return
		}

		c.processBatch(requests)

		c.mu.Lock()
		if len(c.nextRound) > 0 {
			c.activeRound = c.nextRound
			c.nextRound = nil
			c.mu.Unlock()
			// Continue loop to process the next round
		} else {
			c.roundInFlight = false
			c.mu.Unlock()
			return
		}
	}
}

func (c *ReadIndexCoalescer) processBatch(requests []*ReadRequest) {
	active := make([]*ReadRequest, 0, len(requests))
	capDeadline := time.Now().Add(maxReadBatchTimeout)
	var maxDeadline time.Time
	hasAllDeadlines := true

	for _, req := range requests {
		if err := req.Ctx.Err(); err != nil {
			replyNonBlocking(req.ReplyCh, ReadResponse{Err: err})
			continue
		}
		active = append(active, req)
		if dl, ok := req.Ctx.Deadline(); ok {
			if maxDeadline.IsZero() || dl.After(maxDeadline) {
				maxDeadline = dl
			}
		} else {
			hasAllDeadlines = false
		}
	}

	if len(active) == 0 {
		return
	}

	batchDeadline := capDeadline
	if hasAllDeadlines && !maxDeadline.IsZero() && maxDeadline.Before(capDeadline) {
		batchDeadline = maxDeadline
	}

	ctx, cancel := context.WithDeadline(c.stopCtx, batchDeadline)
	c.mu.Lock()
	c.activeCancel = cancel
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.activeCancel = nil
		c.mu.Unlock()
		cancel()
	}()

	// Cancel the batch early if every active caller cancels while ReadIndex or
	// LastApplied polling is still waiting, avoiding head-of-line blocking.
	var remaining atomic.Int64
	remaining.Store(int64(len(active)))
	for _, req := range active {
		if req.Ctx.Done() == nil {
			continue
		}
		go func(done <-chan struct{}) {
			select {
			case <-ctx.Done():
			case <-done:
				if remaining.Add(-1) == 0 {
					cancel()
				}
			}
		}(req.Ctx.Done())
	}

	commitIndex, err := c.node.ReadIndex(ctx)
	if err != nil {
		for _, req := range active {
			replyNonBlocking(req.ReplyCh, ReadResponse{Err: err})
		}
		return
	}

	// Wait until local state reaches commitIndex: Status().LastApplied >= commitIndex
	targetIndex := uint64(commitIndex)
	if uint64(c.node.Status().LastApplied) < targetIndex {
		ticker := time.NewTicker(1 * time.Millisecond)
		defer ticker.Stop()

		for {
			if uint64(c.node.Status().LastApplied) >= targetIndex {
				break
			}

			select {
			case <-ctx.Done():
				for _, req := range active {
					replyNonBlocking(req.ReplyCh, ReadResponse{Err: ctx.Err()})
				}
				return
			case <-c.stopCh:
				for _, req := range active {
					replyNonBlocking(req.ReplyCh, ReadResponse{Err: errors.New("read coalescer stopped")})
				}
				return
			case <-ticker.C:
			}
		}
	}

	// Serve all requests from local cache store
	for _, req := range active {
		if req.Ctx.Err() != nil {
			replyNonBlocking(req.ReplyCh, ReadResponse{Err: req.Ctx.Err()})
			continue
		}

		val, ver, found := c.store.Get(req.Key)
		if found && c.eviction != nil {
			c.eviction.RecordAccess(req.Key)
		}

		replyNonBlocking(req.ReplyCh, ReadResponse{
			Value:   val,
			Version: ver,
			Found:   found,
			Err:     nil,
		})
	}
}

// AbortAll cancels any queued and in-flight requests.
func (c *ReadIndexCoalescer) AbortAll(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.activeCancel != nil {
		c.activeCancel()
	}

	for _, req := range c.activeRound {
		replyNonBlocking(req.ReplyCh, ReadResponse{Err: err})
	}
	c.activeRound = nil

	for _, req := range c.nextRound {
		replyNonBlocking(req.ReplyCh, ReadResponse{Err: err})
	}
	c.nextRound = nil
}

// Stop shuts down the coalescer.
func (c *ReadIndexCoalescer) Stop() {
	c.stopOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.stopCancel()
		close(c.stopCh)
		c.mu.Unlock()

		c.AbortAll(errors.New("coalescer stopped"))
	})
}
