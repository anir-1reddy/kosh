package ledger_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/anirvan/kosh/internal/invariant"
	"github.com/anirvan/kosh/ledger"
)

func TestConcurrentRandomTransfersPreserveInvariant(t *testing.T) {
	const (
		accountCount      = 50
		openingBalance    = int64(10_000_000)
		operations        = 1_000
		initialTotalPaise = accountCount * openingBalance
	)

	ctx := context.Background()
	store := ledger.NewMemoryStore()
	accountIDs := make([]string, accountCount)
	for i := 0; i < accountCount; i++ {
		id := fmt.Sprintf("account-%02d", i)
		accountIDs[i] = id
		if err := store.CreateAccount(ctx, "create-"+id, id, id, ledger.AccountTypeUser, openingBalance); err != nil {
			t.Fatalf("CreateAccount(%s): %v", id, err)
		}
	}

	stats, err := invariant.RunLoad(ctx, store, invariant.LoadConfig{
		Seed: 42, Operations: operations, AccountIDs: accountIDs,
		MaxAmountPaise: 1_000, DuplicateEvery: 10, Workers: 100,
	})
	if err != nil {
		t.Fatalf("RunLoad(): %v", err)
	}
	if stats.Attempts != 1_100 || stats.Succeeded != 1_100 || stats.Failed != 0 || stats.DuplicateRetries != 100 {
		t.Fatalf("load stats = %+v, want 1100 successful attempts including 100 duplicates", stats)
	}

	snapshot, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot(): %v", err)
	}
	if err := invariant.Check(snapshot, initialTotalPaise, 0, 0); err != nil {
		t.Fatalf("invariant.Check(): %v", err)
	}
}
