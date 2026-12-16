package testcluster

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anirvan/kosh/internal/invariant"
	"github.com/anirvan/kosh/ledger"
	"github.com/anirvan/kosh/shard"
	"github.com/hashicorp/raft"
)

func TestThreeNodeClusterReplicatesWriteAndRejectsStaleRead(t *testing.T) {
	cluster, err := New(3)
	if err != nil {
		t.Fatalf("New(): %v", err)
	}
	defer cluster.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	applyAccount(t, ctx, cluster, "create-alice", "alice", 1_000)
	applyAccount(t, ctx, cluster, "create-bob", "bob", 0)
	if _, err := cluster.WaitForLeader(ctx); err != nil {
		t.Fatalf("WaitForLeader(): %v", err)
	}
	waitForConvergence(t, ctx, cluster, 0, 1, 2)
	for i := 0; i < 3; i++ {
		state, err := cluster.StateSnapshot(i)
		if err != nil {
			t.Fatalf("StateSnapshot(%d): %v", i, err)
		}
		if len(state.Accounts) != 2 || state.Accounts[0].ID != "alice" {
			t.Fatalf("node %d state = %+v", i, state)
		}
	}

	oldLeader, err := cluster.WaitForLeader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.ReadBalance(ctx, oldLeader, "alice"); err != nil {
		t.Fatalf("leader ReadBalance(): %v", err)
	}
	if err := cluster.Disconnect(oldLeader); err != nil {
		t.Fatalf("Disconnect(%d): %v", oldLeader, err)
	}
	newLeader, err := waitForDifferentLeader(ctx, cluster, oldLeader)
	if err != nil {
		t.Fatalf("waiting for a leader other than partitioned node %d: %v", oldLeader, err)
	}
	if newLeader == oldLeader {
		t.Fatalf("partitioned node %d remained leader", oldLeader)
	}
	response, err := cluster.Apply(ctx, shard.Command{
		Version: shard.CommandVersion, Type: shard.CommandTransfer,
		IdempotencyKey: "partition-transfer", FromAccountID: "alice", ToAccountID: "bob",
		AmountPaise: 125, CreatedAtUnixNanos: 30,
	})
	if err != nil || response.ErrorCode != "" {
		t.Fatalf("Apply on new leader = %+v, %v", response, err)
	}
	readCtx, readCancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer readCancel()
	if _, err := cluster.ReadBalance(readCtx, oldLeader, "alice"); !errors.Is(err, shard.ErrNotLeader) {
		t.Fatalf("partitioned old leader read error = %v, want ErrNotLeader", err)
	}
	if err := cluster.Connect(oldLeader); err != nil {
		t.Fatalf("Connect(%d): %v", oldLeader, err)
	}
	waitForConvergence(t, ctx, cluster, 0, 1, 2)
}

func TestRestartedNodeCatchesUpFromSnapshot(t *testing.T) {
	cluster, err := New(3)
	if err != nil {
		t.Fatalf("New(): %v", err)
	}
	defer cluster.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	applyAccount(t, ctx, cluster, "create-alice", "alice", 1_000)
	applyAccount(t, ctx, cluster, "create-bob", "bob", 0)
	leader, err := cluster.WaitForLeader(ctx)
	if err != nil {
		t.Fatalf("WaitForLeader(): %v", err)
	}
	follower := (leader + 1) % 3
	if err := cluster.Kill(follower); err != nil {
		t.Fatalf("Kill(%d): %v", follower, err)
	}

	for i := 0; i < 20; i++ {
		from, to := "alice", "bob"
		if i%2 == 1 {
			from, to = to, from
		}
		response, err := cluster.Apply(ctx, shard.Command{
			Version: shard.CommandVersion, Type: shard.CommandTransfer,
			IdempotencyKey: fmt.Sprintf("snapshot-transfer-%02d", i),
			FromAccountID:  from, ToAccountID: to, AmountPaise: 1,
			CreatedAtUnixNanos: int64(i + 10),
		})
		if err != nil || response.ErrorCode != "" {
			t.Fatalf("Apply transfer %d = %+v, %v", i, response, err)
		}
	}
	if err := cluster.Snapshot(leader); err != nil {
		t.Fatalf("Snapshot(%d): %v", leader, err)
	}
	if snapshots, err := cluster.nodes[leader].snapshots.List(); err != nil || len(snapshots) == 0 {
		t.Fatalf("leader snapshot list = %d snapshots, %v", len(snapshots), err)
	}
	if err := cluster.Restart(follower); err != nil {
		t.Fatalf("Restart(%d): %v", follower, err)
	}
	waitForConvergence(t, ctx, cluster, 0, 1, 2)
	if snapshots, err := cluster.nodes[follower].snapshots.List(); err != nil || len(snapshots) == 0 {
		t.Fatalf("restarted node snapshot list = %d snapshots, %v", len(snapshots), err)
	}
}

func TestLeaderFailoverDuringLoadKeepsAcknowledgedTransfers(t *testing.T) {
	cluster, err := New(3)
	if err != nil {
		t.Fatalf("New(): %v", err)
	}
	defer cluster.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		accountCount   = 50
		openingBalance = int64(10_000_000)
		operations     = 1_000
	)
	accountIDs := make([]string, accountCount)
	for i := 0; i < accountCount; i++ {
		id := fmt.Sprintf("account-%02d", i)
		accountIDs[i] = id
		applyAccount(t, ctx, cluster, "create-"+id, id, openingBalance)
	}
	if _, err := cluster.WaitForLeader(ctx); err != nil {
		t.Fatalf("WaitForLeader(): %v", err)
	}
	waitForConvergence(t, ctx, cluster, 0, 1, 2)

	client := &clusterLedger{
		cluster: cluster, firstCommitted: make(chan struct{}),
		releaseFirst: make(chan struct{}), firstAfterKill: make(chan struct{}),
		acknowledged: make(map[string]struct{}),
	}
	loadDone := make(chan struct {
		stats invariant.LoadStats
		err   error
	}, 1)
	go func() {
		stats, err := invariant.RunLoad(ctx, client, invariant.LoadConfig{
			Seed: 17, Operations: operations, AccountIDs: accountIDs,
			MaxAmountPaise: 1_000, DuplicateEvery: 1, Workers: 25,
		})
		loadDone <- struct {
			stats invariant.LoadStats
			err   error
		}{stats: stats, err: err}
	}()

	select {
	case <-client.firstCommitted:
	case <-ctx.Done():
		t.Fatalf("load never completed its first transfer: %v", ctx.Err())
	}
	oldLeader, err := cluster.WaitForLeader(ctx)
	if err != nil {
		t.Fatalf("WaitForLeader before kill: %v", err)
	}
	killStarted := time.Now()
	if err := cluster.Kill(oldLeader); err != nil {
		t.Fatalf("Kill(%d): %v", oldLeader, err)
	}
	client.killed.Store(true)
	newLeader, err := cluster.WaitForLeader(ctx)
	if err != nil {
		t.Fatalf("WaitForLeader after kill: %v", err)
	}
	if newLeader == oldLeader {
		t.Fatalf("killed node %d was still reported as leader", oldLeader)
	}
	close(client.releaseFirst)
	select {
	case <-client.firstAfterKill:
		t.Logf("time from leader kill to first successful transfer: %s", time.Since(killStarted))
	case <-ctx.Done():
		t.Fatalf("no transfer succeeded after failover: %v", ctx.Err())
	}

	result := <-loadDone
	if result.err != nil {
		t.Fatalf("RunLoad(): %v", result.err)
	}
	if result.stats.Attempts != 2*operations || result.stats.Succeeded != 2*operations || result.stats.Failed != 0 {
		t.Fatalf("load stats = %+v, want %d successful attempts", result.stats, 2*operations)
	}

	var survivors []int
	for i := 0; i < 3; i++ {
		if i != oldLeader {
			survivors = append(survivors, i)
		}
	}
	waitForConvergence(t, ctx, cluster, survivors...)
	if err := cluster.Restart(oldLeader); err != nil {
		t.Fatalf("Restart(%d): %v", oldLeader, err)
	}
	waitForConvergence(t, ctx, cluster, 0, 1, 2)

	snapshot, err := cluster.StateSnapshot(newLeader)
	if err != nil {
		t.Fatalf("StateSnapshot(%d): %v", newLeader, err)
	}
	var expectedTotal int64
	for range accountCount {
		expectedTotal += openingBalance
	}
	if err := invariant.Check(snapshot, expectedTotal, 0, 0); err != nil {
		t.Fatalf("invariant.Check(): %v", err)
	}

	client.mu.Lock()
	acknowledged := make([]string, 0, len(client.acknowledged))
	for key := range client.acknowledged {
		acknowledged = append(acknowledged, key)
	}
	client.mu.Unlock()
	entriesByTransfer := make(map[string]int)
	for _, entry := range snapshot.Entries {
		entriesByTransfer[entry.TransferID]++
	}
	for _, key := range acknowledged {
		if entriesByTransfer[key] != 2 {
			t.Errorf("acknowledged transfer %q has %d entries, want 2", key, entriesByTransfer[key])
		}
	}
}

func applyAccount(t *testing.T, ctx context.Context, cluster *Cluster, key, id string, balance int64) {
	t.Helper()
	response, err := cluster.Apply(ctx, shard.Command{
		Version: shard.CommandVersion, Type: shard.CommandCreateAccount,
		IdempotencyKey: key, AccountID: id, OwnerName: id,
		AccountType: ledger.AccountTypeUser, OpeningBalancePaise: balance,
		CreatedAtUnixNanos: 1,
	})
	if err != nil || response.ErrorCode != "" {
		t.Fatalf("CreateAccount(%s) = %+v, %v", id, response, err)
	}
}

func waitForConvergence(t *testing.T, ctx context.Context, cluster *Cluster, indexes ...int) {
	t.Helper()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		var expected string
		converged := true
		for _, index := range indexes {
			hash, err := cluster.StateHash(index)
			if err != nil {
				t.Fatalf("StateHash(%d): %v", index, err)
			}
			if expected == "" {
				expected = hash
			} else if hash != expected {
				converged = false
				break
			}
		}
		if converged {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("cluster did not converge before timeout: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func waitForDifferentLeader(ctx context.Context, cluster *Cluster, excluded int) (int, error) {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		cluster.mu.RLock()
		candidates := make([]struct {
			index int
			raft  *raft.Raft
		}, 0, len(cluster.nodes))
		for i, node := range cluster.nodes {
			if i != excluded && node.raft != nil && node.raft.State() == raft.Leader {
				candidates = append(candidates, struct {
					index int
					raft  *raft.Raft
				}{i, node.raft})
			}
		}
		cluster.mu.RUnlock()
		for _, candidate := range candidates {
			if candidate.raft.VerifyLeader().Error() == nil {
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

type clusterLedger struct {
	cluster        *Cluster
	firstCommitted chan struct{}
	releaseFirst   chan struct{}
	firstAfterKill chan struct{}
	firstOnce      sync.Once
	afterOnce      sync.Once
	killed         atomic.Bool
	mu             sync.Mutex
	acknowledged   map[string]struct{}
}

func (c *clusterLedger) Transfer(ctx context.Context, key, from, to string, amount int64) (ledger.TransferResult, error) {
	response, err := c.cluster.Apply(ctx, shard.Command{
		Version: shard.CommandVersion, Type: shard.CommandTransfer,
		IdempotencyKey: key, FromAccountID: from, ToAccountID: to,
		AmountPaise: amount, CreatedAtUnixNanos: 2,
	})
	if err != nil {
		return ledger.TransferResult{}, err
	}
	if response.ErrorCode != "" {
		return ledger.TransferResult{}, fmt.Errorf("transfer failed: %s", response.ErrorCode)
	}
	c.mu.Lock()
	c.acknowledged[key] = struct{}{}
	c.mu.Unlock()
	c.firstOnce.Do(func() {
		close(c.firstCommitted)
		<-c.releaseFirst
	})
	if c.killed.Load() {
		c.afterOnce.Do(func() { close(c.firstAfterKill) })
	}
	return response.Transfer, nil
}
