package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/anirvan/kosh/gateway"
	"github.com/anirvan/kosh/internal/invariant"
	"github.com/anirvan/kosh/ledger"
	pb "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/anirvan/kosh/shard/testcluster"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	shards                 = 2
	replicas               = 3
	accountsPerShard       = 2
	openingBalance   int64 = 10_000_000
	operations             = 60
)

type recovery struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type simulation struct {
	clusters [shards]*testcluster.Cluster
	workers  [shards][replicas]*recovery
	accounts [shards][accountsPerShard]string
	client   *gateway.ShardClient
	payments *gateway.Payments
}

func (s *simulation) startRecovery(ctx context.Context, group, node int) error {
	lookup := func(ctx context.Context, shard, id string) (ledger.TransferState, error) {
		return s.client.GetTransferDecision(ctx, shard, id)
	}
	service, err := s.clusters[group].Service(node, lookup)
	if err != nil {
		return err
	}
	run, cancel := context.WithCancel(ctx)
	w := &recovery{cancel: cancel, done: make(chan struct{})}
	s.workers[group][node] = w
	go func() {
		defer close(w.done)
		_ = service.RunRecovery(run, s.client, 50*time.Millisecond, 3*time.Second)
	}()
	return nil
}

func (s *simulation) stopRecovery(group, node int) {
	if w := s.workers[group][node]; w != nil {
		w.cancel()
		<-w.done
		s.workers[group][node] = nil
	}
}

func (s *simulation) close() {
	for g := range s.clusters {
		for n := 0; n < replicas; n++ {
			s.stopRecovery(g, n)
		}
		if s.clusters[g] != nil {
			s.clusters[g].Close()
		}
	}
}

func (s *simulation) setup(ctx context.Context) error {
	var clients [shards][]pb.ShardServiceClient
	lookup := func(ctx context.Context, group, id string) (ledger.TransferState, error) {
		return s.client.GetTransferDecision(ctx, group, id)
	}
	for g := range s.clusters {
		c, err := testcluster.New(replicas)
		if err != nil {
			return err
		}
		s.clusters[g] = c
		if _, err := c.WaitForLeader(ctx); err != nil {
			return err
		}
		for n := 0; n < replicas; n++ {
			clients[g] = append(clients[g], &localClient{cluster: c, index: n, lookup: lookup})
		}
	}
	var err error
	s.client, err = gateway.NewShardClient(clients[:])
	if err != nil {
		return err
	}
	s.payments, err = gateway.NewCrossShardPayments(s.client)
	if err != nil {
		return err
	}
	for g := range s.clusters {
		for n := 0; n < replicas; n++ {
			if err := s.startRecovery(ctx, g, n); err != nil {
				return err
			}
		}
	}
	router, _ := gateway.NewRouter(shards)
	var counts [shards]int
	for i := 0; counts[0] < accountsPerShard || counts[1] < accountsPerShard; i++ {
		id := fmt.Sprintf("chaos-account-%d", i)
		g, _ := router.ShardFor(id)
		if counts[g] == accountsPerShard {
			continue
		}
		s.accounts[g][counts[g]] = id
		counts[g]++
		_, err := s.payments.CreateAccount(ctx, &pb.CreateAccountRequest{
			IdempotencyKey: "create-" + id, AccountId: id, Type: pb.AccountType_ACCOUNT_TYPE_USER,
			OpeningBalancePaise: openingBalance, CreatedAtUnixNanos: 1,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *simulation) fault(ctx context.Context, rng *rand.Rand, events *[]string) error {
	for round := 0; round < 4; round++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
		g := rng.Intn(shards)
		leader, err := s.clusters[g].WaitForLeader(ctx)
		if err != nil {
			return err
		}
		if round%2 == 0 {
			*events = append(*events, fmt.Sprintf("kill shard=%d leader=%d", g, leader))
			s.stopRecovery(g, leader)
			if err := s.clusters[g].Kill(leader); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(350 * time.Millisecond):
			}
			if err := s.clusters[g].Restart(leader); err != nil {
				return err
			}
			if err := s.startRecovery(ctx, g, leader); err != nil {
				return err
			}
			*events = append(*events, fmt.Sprintf("restart shard=%d node=%d", g, leader))
		} else {
			n := leader
			if rng.Intn(2) == 0 {
				n = (leader + 1 + rng.Intn(replicas-1)) % replicas
			}
			*events = append(*events, fmt.Sprintf("partition shard=%d node=%d", g, n))
			if err := s.clusters[g].Disconnect(n); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(350 * time.Millisecond):
			}
			if err := s.clusters[g].Connect(n); err != nil {
				return err
			}
			*events = append(*events, fmt.Sprintf("heal shard=%d node=%d", g, n))
		}
	}
	return nil
}

type outcome struct {
	key, id string
	state   pb.TransferState
	err     error
}

func (s *simulation) load(ctx context.Context, seed int64) ([]outcome, func()) {
	rng := rand.New(rand.NewSource(seed))
	jobs := make([]*pb.TransferRequest, operations)
	for i := range jobs {
		g := rng.Intn(shards)
		dest := g
		if i%2 == 0 {
			dest = 1 - g
		}
		jobs[i] = &pb.TransferRequest{
			IdempotencyKey: fmt.Sprintf("seed-%d-payment-%d", seed, i),
			FromAccountId:  s.accounts[g][0], ToAccountId: s.accounts[dest][1],
			AmountPaise: int64(1 + rng.Intn(100)), CreatedAtUnixNanos: time.Now().UnixNano(),
		}
	}
	results := make([]outcome, operations)
	queue := make(chan int)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(queue)
		for i := range jobs {
			select {
			case <-ctx.Done():
				return
			case queue <- i:
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(25 * time.Millisecond):
			}
		}
	}()
	for worker := 0; worker < 3; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range queue {
				req := jobs[i]
				result := outcome{key: req.IdempotencyKey}
				for attempt := 0; attempt < 2; attempt++ {
					var resp *pb.TransferResponse
					for {
						var err error
						resp, err = s.payments.Transfer(ctx, req)
						if err == nil {
							break
						}
						code := status.Code(err)
						if ctx.Err() != nil || (code != codes.Unavailable && code != codes.DeadlineExceeded && !(code == codes.FailedPrecondition && status.Convert(err).Message() == "NOT_LEADER")) {
							result.err = fmt.Errorf("%s attempt %d: %w", req.IdempotencyKey, attempt+1, err)
							break
						}
					}
					if result.err != nil {
						break
					}
					if attempt == 0 {
						result.id, result.state = resp.GetTransferId(), resp.GetState()
					} else if result.id != resp.GetTransferId() || result.state != resp.GetState() {
						result.err = fmt.Errorf("%s retry changed result: %s/%s to %s/%s", req.IdempotencyKey, result.id, result.state, resp.GetTransferId(), resp.GetState())
					}
				}
				results[i] = result
			}
		}()
	}
	return results, wg.Wait
}

func (s *simulation) snapshot(ctx context.Context) (ledger.Snapshot, error) {
	var all ledger.Snapshot
	for _, c := range s.clusters {
		n, err := c.WaitForLeader(ctx)
		if err != nil {
			return all, err
		}
		part, err := c.StateSnapshot(n)
		if err != nil {
			return all, err
		}
		all.Accounts = append(all.Accounts, part.Accounts...)
		all.Holds = append(all.Holds, part.Holds...)
		all.Entries = append(all.Entries, part.Entries...)
		all.Transfers = append(all.Transfers, part.Transfers...)
	}
	return all, nil
}

func (s *simulation) verify(ctx context.Context, results []outcome) error {
	// Allow recovery to finish any transfer interrupted by a fault.
	var snap ledger.Snapshot
	for {
		var err error
		snap, err = s.snapshot(ctx)
		if err != nil {
			return err
		}
		pending := false
		for _, t := range snap.Transfers {
			if t.State == ledger.TransferStatePreparing || t.State == ledger.TransferStateCommitted {
				pending = true
			}
		}
		if !pending {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("stuck holds or transfers: %w", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := invariant.Check(snap, shards*accountsPerShard*openingBalance, time.Now().UnixNano(), 0); err != nil {
		return fmt.Errorf("conservation, negatives, duplicates or holds: %w", err)
	}
	for _, h := range snap.Holds {
		if h.State == ledger.TransferStatePreparing {
			return fmt.Errorf("stuck hold %s", h.TransferID)
		}
	}
	entries := make(map[string]int)
	for _, e := range snap.Entries {
		entries[e.TransferID]++
	}
	seen := make(map[string]string)
	for _, r := range results {
		if r.err != nil {
			for _, transfer := range snap.Transfers {
				if transfer.IdempotencyKey == r.key {
					return fmt.Errorf("%w; settled transfer: %+v", r.err, transfer)
				}
			}
			return r.err
		}
		if r.id == "" {
			return fmt.Errorf("missing result for %s", r.key)
		}
		if prior, ok := seen[r.id]; ok {
			return fmt.Errorf("duplicate transfer ID %s for %s and %s", r.id, prior, r.key)
		}
		seen[r.id] = r.key
		want := 0
		switch r.state {
		case pb.TransferState_TRANSFER_STATE_DONE:
			want = 2
		case pb.TransferState_TRANSFER_STATE_ABORTED:
		default:
			return fmt.Errorf("unexpected state %s for %s", r.state, r.key)
		}
		if entries[r.id] != want {
			return fmt.Errorf("duplicate or missing payment %s: %d entries, want %d", r.id, entries[r.id], want)
		}
	}
	// Compare gateway reads with the settled leader snapshots.
	for _, a := range snap.Accounts {
		r, err := s.payments.GetBalance(ctx, &pb.GetBalanceRequest{AccountId: a.ID})
		if err != nil {
			return fmt.Errorf("balance read %s: %w", a.ID, err)
		}
		if r.GetBalancePaise() != a.BalancePaise || r.GetHeldPaise() != a.HeldPaise {
			return fmt.Errorf("stale read %s: got %d/%d, want %d/%d", a.ID, r.GetBalancePaise(), r.GetHeldPaise(), a.BalancePaise, a.HeldPaise)
		}
	}
	return nil
}

func run(seed int64) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	s := &simulation{}
	defer s.close()
	defer cancel()
	if err := s.setup(ctx); err != nil {
		return nil, fmt.Errorf("setup: %w", err)
	}
	results, wait := s.load(ctx, seed)
	var events []string
	err := s.fault(ctx, rand.New(rand.NewSource(seed)), &events)
	if err != nil {
		cancel()
	}
	wait()
	if err != nil {
		return events, fmt.Errorf("fault schedule: %w", err)
	}
	if err := s.verify(ctx, results); err != nil {
		return events, err
	}
	return events, nil
}
