package ledger

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestTransfer(t *testing.T) {
	tests := []struct {
		name        string
		from        string
		to          string
		amount      int64
		wantErr     error
		wantEntries int
	}{
		{name: "success", from: "alice", to: "bob", amount: 25, wantEntries: 2},
		{name: "insufficient funds", from: "alice", to: "bob", amount: 101, wantErr: ErrInsufficientFunds},
		{name: "unknown source account", from: "missing", to: "bob", amount: 1, wantErr: ErrUnknownAccount},
		{name: "unknown destination account", from: "alice", to: "missing", amount: 1, wantErr: ErrUnknownAccount},
		{name: "zero amount", from: "alice", to: "bob", amount: 0, wantErr: ErrInvalidAmount},
		{name: "negative amount", from: "alice", to: "bob", amount: -1, wantErr: ErrInvalidAmount},
		{name: "self-transfer", from: "alice", to: "alice", amount: 1, wantErr: ErrSelfTransfer},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			store := NewMemoryStore()
			createAccount(t, store, "create-alice", "alice", 100)
			createAccount(t, store, "create-bob", "bob", 20)
			before, err := store.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot() before: %v", err)
			}

			result, transferErr := store.Transfer(ctx, "transfer-1", tt.from, tt.to, tt.amount)
			if !errors.Is(transferErr, tt.wantErr) {
				t.Fatalf("Transfer() error = %v, want %v", transferErr, tt.wantErr)
			}
			after, err := store.Snapshot(ctx)
			if transferErr != nil {
				if !equalSnapshots(before, after) {
					t.Fatal("failed transfer changed the ledger")
				}
				return
			}
			if result.TransferID != "transfer-1" || result.State != TransferStateDone {
				t.Fatalf("Transfer() result = %+v, want completed transfer", result)
			}
			from, err := store.GetBalance(ctx, "alice")
			if err != nil {
				t.Fatalf("GetBalance(alice): %v", err)
			}
			to, err := store.GetBalance(ctx, "bob")
			if err != nil {
				t.Fatalf("GetBalance(bob): %v", err)
			}
			if from.BalancePaise != 75 || to.BalancePaise != 45 {
				t.Fatalf("balances = (%d, %d), want (75, 45)", from.BalancePaise, to.BalancePaise)
			}
			if len(after.Entries) != tt.wantEntries {
				t.Fatalf("entry count = %d, want %d", len(after.Entries), tt.wantEntries)
			}
		})
	}
}

func TestTransferIdempotency(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	createAccount(t, store, "create-alice", "alice", 100)
	createAccount(t, store, "create-bob", "bob", 20)

	first, err := store.Transfer(ctx, "transfer-1", "alice", "bob", 25)
	if err != nil {
		t.Fatalf("first Transfer(): %v", err)
	}
	beforeRetry, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot() before retry: %v", err)
	}
	second, err := store.Transfer(ctx, "transfer-1", "alice", "bob", 25)
	if err != nil {
		t.Fatalf("retry Transfer(): %v", err)
	}
	if second != first {
		t.Fatalf("retry result = %+v, want original result %+v", second, first)
	}
	afterRetry, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot() after retry: %v", err)
	}
	if !equalSnapshots(beforeRetry, afterRetry) {
		t.Fatal("retry wrote additional ledger entries or changed balances")
	}

	if _, err := store.Transfer(ctx, "transfer-1", "alice", "bob", 24); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("reused key with different parameters: error = %v, want %v", err, ErrIdempotencyConflict)
	}
}

func TestConcurrentDuplicateTransfer(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	createAccount(t, store, "create-alice", "alice", 1000)
	createAccount(t, store, "create-bob", "bob", 0)

	const requests = 100
	var wg sync.WaitGroup
	errs := make(chan error, requests)
	results := make(chan TransferResult, requests)
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := store.Transfer(ctx, "same-key", "alice", "bob", 25)
			if err != nil {
				errs <- err
				return
			}
			results <- result
		}()
	}
	wg.Wait()
	close(errs)
	close(results)
	for err := range errs {
		t.Errorf("concurrent Transfer(): %v", err)
	}
	var first TransferResult
	for result := range results {
		if first.TransferID == "" {
			first = result
		} else if result != first {
			t.Errorf("concurrent results differ: %+v vs %+v", result, first)
		}
	}
	if first.TransferID != "same-key" || first.State != TransferStateDone {
		t.Fatalf("result = %+v, want completed transfer with same-key ID", first)
	}

	snapshot, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot(): %v", err)
	}
	if len(snapshot.Entries) != 2 {
		t.Fatalf("entry count = %d, want exactly 2", len(snapshot.Entries))
	}
	from, err := store.GetBalance(ctx, "alice")
	if err != nil {
		t.Fatalf("GetBalance(alice): %v", err)
	}
	to, err := store.GetBalance(ctx, "bob")
	if err != nil {
		t.Fatalf("GetBalance(bob): %v", err)
	}
	if from.BalancePaise != 975 || to.BalancePaise != 25 {
		t.Fatalf("balances = (%d, %d), want (975, 25)", from.BalancePaise, to.BalancePaise)
	}
}

func createAccount(t *testing.T, store *MemoryStore, key, id string, balance int64) {
	t.Helper()
	if err := store.CreateAccount(context.Background(), key, id, id, AccountTypeUser, balance); err != nil {
		t.Fatalf("CreateAccount(%s): %v", id, err)
	}
}

func equalSnapshots(a, b Snapshot) bool {
	if len(a.Accounts) != len(b.Accounts) || len(a.Holds) != len(b.Holds) || len(a.Entries) != len(b.Entries) {
		return false
	}
	for i := range a.Accounts {
		if a.Accounts[i] != b.Accounts[i] {
			return false
		}
	}
	for i := range a.Entries {
		if a.Entries[i] != b.Entries[i] {
			return false
		}
	}
	return true
}
