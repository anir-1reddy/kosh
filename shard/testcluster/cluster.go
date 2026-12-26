// Package testcluster starts a controllable in-memory Raft cluster for tests.
package testcluster

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/anirvan/kosh/ledger"
	"github.com/anirvan/kosh/shard"
	"github.com/hashicorp/raft"
)

const applyStartTimeout = 250 * time.Millisecond

type node struct {
	id           raft.ServerID
	address      raft.ServerAddress
	config       *raft.Config
	store        *raft.InmemStore
	snapshots    *raft.InmemSnapshotStore
	transport    *raft.InmemTransport
	state        *shard.FSM
	raft         *raft.Raft
	disconnected bool
}

type Cluster struct {
	mu    sync.RWMutex
	nodes []*node
}

// New starts a bootstrapped N-node cluster using in-memory Raft stores and
// transports. Call Close when the test is finished.
func New(size int) (*Cluster, error) {
	if size < 1 {
		return nil, fmt.Errorf("cluster size must be at least 1")
	}
	c := &Cluster{nodes: make([]*node, size)}
	servers := make([]raft.Server, size)
	for i := 0; i < size; i++ {
		id := raft.ServerID(fmt.Sprintf("node-%d", i))
		address := raft.ServerAddress(id)
		_, transport := raft.NewInmemTransport(address)
		config := raft.DefaultConfig()
		config.LocalID = id
		config.LogOutput = io.Discard
		config.HeartbeatTimeout = 250 * time.Millisecond
		config.ElectionTimeout = 250 * time.Millisecond
		config.LeaderLeaseTimeout = 125 * time.Millisecond
		config.CommitTimeout = 10 * time.Millisecond
		config.SnapshotInterval = time.Hour
		config.SnapshotThreshold = 256
		config.TrailingLogs = 0
		c.nodes[i] = &node{
			id: id, address: address, config: config,
			store: raft.NewInmemStore(), snapshots: raft.NewInmemSnapshotStore(),
			transport: transport, state: shard.NewFSM(nil),
		}
		servers[i] = raft.Server{ID: id, Address: address, Suffrage: raft.Voter}
	}
	c.connectAllLocked()

	configuration := raft.Configuration{Servers: servers}
	first := c.nodes[0]
	if err := raft.BootstrapCluster(first.config, first.store, first.store, first.snapshots, first.transport, configuration); err != nil {
		c.Close()
		return nil, fmt.Errorf("bootstrap raft cluster: %w", err)
	}
	for i := range c.nodes {
		if err := c.startNodeLocked(i); err != nil {
			c.Close()
			return nil, fmt.Errorf("start node %d: %w", i, err)
		}
	}
	return c, nil
}

func (c *Cluster) startNodeLocked(index int) error {
	n := c.nodes[index]
	r, err := raft.NewRaft(n.config, n.state, n.store, n.store, n.snapshots, n.transport)
	if err != nil {
		return err
	}
	n.raft = r
	return nil
}

func (c *Cluster) connectAllLocked() {
	for i, left := range c.nodes {
		for j, right := range c.nodes {
			if i != j && !left.disconnected && !right.disconnected && left.transport != nil && right.transport != nil {
				left.transport.Connect(right.address, right.transport)
			}
		}
	}
}

func (c *Cluster) WaitForLeader(ctx context.Context) (int, error) {
	return c.waitForLeader(ctx, true)
}

func (c *Cluster) waitForLeader(ctx context.Context, verify bool) (int, error) {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		c.mu.RLock()
		candidates := make([]struct {
			index int
			raft  *raft.Raft
		}, 0, len(c.nodes))
		for i, n := range c.nodes {
			if n.raft != nil && n.raft.State() == raft.Leader {
				candidates = append(candidates, struct {
					index int
					raft  *raft.Raft
				}{i, n.raft})
			}
		}
		c.mu.RUnlock()
		for _, candidate := range candidates {
			if !verify || candidate.raft.VerifyLeader().Error() == nil {
				return candidate.index, nil
			}
		}
		select {
		case <-ctx.Done():
			return -1, ctx.Err()
		case <-ticker.C:
		}
	}
}

// Apply retries a command through the current leader. Reusing the same command
// is safe because writes carry their idempotency key.
func (c *Cluster) Apply(ctx context.Context, command shard.Command) (shard.CommandResponse, error) {
	data, err := shard.EncodeCommand(command)
	if err != nil {
		return shard.CommandResponse{}, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return shard.CommandResponse{}, err
		}
		leader, err := c.waitForLeader(ctx, false)
		if err != nil {
			return shard.CommandResponse{}, err
		}
		c.mu.RLock()
		var r *raft.Raft
		if c.nodes[leader].raft != nil {
			r = c.nodes[leader].raft
		}
		c.mu.RUnlock()
		if r == nil {
			continue
		}
		future := r.Apply(data, applyStartTimeout)
		type result struct {
			err      error
			response interface{}
		}
		completed := make(chan result, 1)
		go func() {
			err := future.Error()
			var response interface{}
			if err == nil {
				response = future.Response()
			}
			completed <- result{err: err, response: response}
		}()
		select {
		case <-ctx.Done():
			return shard.CommandResponse{}, ctx.Err()
		case applied := <-completed:
			if applied.err != nil {
				continue
			}
			response, ok := applied.response.(shard.CommandResponse)
			if !ok {
				return shard.CommandResponse{}, fmt.Errorf("unexpected raft response type %T", applied.response)
			}
			return response, nil
		}
	}
}

func (c *Cluster) StateHash(index int) (string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if index < 0 || index >= len(c.nodes) {
		return "", fmt.Errorf("node index out of range: %d", index)
	}
	return c.nodes[index].state.StateHash(), nil
}

// Snapshot asks a running node to persist its current FSM state and compact
// the log entries covered by that snapshot.
func (c *Cluster) Snapshot(index int) error {
	c.mu.RLock()
	if index < 0 || index >= len(c.nodes) || c.nodes[index].raft == nil {
		c.mu.RUnlock()
		return fmt.Errorf("node %d is not running", index)
	}
	r := c.nodes[index].raft
	c.mu.RUnlock()
	return r.Snapshot().Error()
}

func (c *Cluster) StateSnapshot(index int) (ledger.Snapshot, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if index < 0 || index >= len(c.nodes) {
		return ledger.Snapshot{}, fmt.Errorf("node index out of range: %d", index)
	}
	return c.nodes[index].state.LedgerSnapshot(context.Background())
}

func (c *Cluster) ReadBalance(ctx context.Context, index int, accountID string) (ledger.Balance, error) {
	c.mu.RLock()
	if index < 0 || index >= len(c.nodes) || c.nodes[index].raft == nil {
		c.mu.RUnlock()
		return ledger.Balance{}, fmt.Errorf("node %d is not running", index)
	}
	r, fsm := c.nodes[index].raft, c.nodes[index].state
	c.mu.RUnlock()
	return shard.ReadBalance(ctx, r, fsm, accountID)
}

func (c *Cluster) IsLeader(index int) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return index >= 0 && index < len(c.nodes) && c.nodes[index].raft != nil && c.nodes[index].raft.State() == raft.Leader
}

// Kill shuts down a node and disconnects it from peers while retaining its
// in-memory stores so Restart can replay missed entries.
func (c *Cluster) Kill(index int) error {
	c.mu.Lock()
	if index < 0 || index >= len(c.nodes) {
		c.mu.Unlock()
		return fmt.Errorf("node index out of range: %d", index)
	}
	n := c.nodes[index]
	r := n.raft
	t := n.transport
	n.raft = nil
	n.transport = nil
	c.mu.Unlock()
	if r != nil {
		if err := r.Shutdown().Error(); err != nil {
			return err
		}
	}
	if t != nil {
		_ = t.Close()
	}
	c.mu.Lock()
	for i, peer := range c.nodes {
		if i != index && peer.transport != nil {
			peer.transport.Disconnect(n.address)
		}
	}
	c.mu.Unlock()
	return nil
}

// Restart starts a stopped node with its previous log, stable, and snapshot stores.
func (c *Cluster) Restart(index int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if index < 0 || index >= len(c.nodes) {
		return fmt.Errorf("node index out of range: %d", index)
	}
	n := c.nodes[index]
	if n.raft != nil {
		return fmt.Errorf("node %d is already running", index)
	}
	_, n.transport = raft.NewInmemTransport(n.address)
	n.disconnected = false
	for i, peer := range c.nodes {
		if i != index && peer.transport != nil && !peer.disconnected {
			n.transport.Connect(peer.address, peer.transport)
			peer.transport.Connect(n.address, n.transport)
		}
	}
	return c.startNodeLocked(index)
}

// Disconnect isolates a running node from every peer.
func (c *Cluster) Disconnect(index int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if index < 0 || index >= len(c.nodes) {
		return fmt.Errorf("node index out of range: %d", index)
	}
	n := c.nodes[index]
	n.disconnected = true
	if n.transport != nil {
		n.transport.DisconnectAll()
	}
	for i, peer := range c.nodes {
		if i != index && peer.transport != nil {
			peer.transport.Disconnect(n.address)
		}
	}
	return nil
}

// Connect heals all links between a node and the other running, connected peers.
func (c *Cluster) Connect(index int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if index < 0 || index >= len(c.nodes) {
		return fmt.Errorf("node index out of range: %d", index)
	}
	n := c.nodes[index]
	n.disconnected = false
	if n.transport == nil {
		return fmt.Errorf("node %d is stopped", index)
	}
	for i, peer := range c.nodes {
		if i != index && peer.transport != nil && !peer.disconnected {
			n.transport.Connect(peer.address, peer.transport)
			peer.transport.Connect(n.address, n.transport)
		}
	}
	return nil
}

func (c *Cluster) Close() {
	c.mu.Lock()
	rafts := make([]*raft.Raft, 0, len(c.nodes))
	transports := make([]*raft.InmemTransport, 0, len(c.nodes))
	for _, n := range c.nodes {
		if n.raft != nil {
			rafts = append(rafts, n.raft)
			n.raft = nil
		}
		if n.transport != nil {
			transports = append(transports, n.transport)
			n.transport = nil
		}
	}
	c.mu.Unlock()
	for _, r := range rafts {
		_ = r.Shutdown().Error()
	}
	for _, transport := range transports {
		_ = transport.Close()
	}
}

// Service returns the shard RPC service for a running node.
func (c *Cluster) Service(index int, lookups ...shard.DecisionLookup) (*shard.Service, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if index < 0 || index >= len(c.nodes) || c.nodes[index].raft == nil {
		return nil, fmt.Errorf("node %d is not running", index)
	}
	n := c.nodes[index]
	return shard.NewService(n.raft, n.state, lookups...), nil
}
