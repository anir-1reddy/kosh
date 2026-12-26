package ledger

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestCrossShardTransitionsAndRestore(t *testing.T) {
	ctx := context.Background()
	debit, credit := NewMemoryStore(), NewMemoryStore()
	for _, item := range []struct {
		store   *MemoryStore
		id      string
		balance int64
	}{
		{debit, "alice", 100}, {credit, "bob", 0},
	} {
		if err := item.store.CreateAccount(ctx, "create-"+item.id, item.id, item.id, AccountTypeUser, item.balance); err != nil {
			t.Fatal(err)
		}
	}
	record := TransferRecord{ID: "0:one", IdempotencyKey: "one", FromAccountID: "alice", ToAccountID: "bob",
		FromShard: "0", ToShard: "1", AmountPaise: 25, Direction: DirectionDebit, CreatedAtNanos: 1}
	if state, err := debit.PrepareCross(record); err != nil || state != TransferStatePreparing {
		t.Fatalf("prepare debit: %s %v", state, err)
	}
	record.Direction = DirectionCredit
	if state, err := credit.PrepareCross(record); err != nil || state != TransferStatePreparing {
		t.Fatalf("prepare credit: %s %v", state, err)
	}
	if state, err := debit.DecideCross(record.ID, TransferStateCommitted, 2); err != nil || state != TransferStateCommitted {
		t.Fatalf("decide: %s %v", state, err)
	}

	snapshot, err := debit.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	restored := NewMemoryStore()
	if err := restored.Restore(snapshot); err != nil {
		t.Fatal(err)
	}
	record.Direction = DirectionDebit
	if state, err := restored.PrepareCross(record); err != nil || state != TransferStateCommitted {
		t.Fatalf("restored retry: %s %v", state, err)
	}
	changed := record
	changed.AmountPaise++
	if _, err := restored.PrepareCross(changed); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed retry: %v", err)
	}
	if _, err := restored.DecideCross(record.ID, TransferStateAborted, 3); !errors.Is(err, ErrCrossState) {
		t.Fatalf("abort after commit: %v", err)
	}
	for n := 0; n < 2; n++ {
		if state, err := credit.CommitCross(record.ID, 3); err != nil || state != TransferStateDone {
			t.Fatalf("credit commit: %s %v", state, err)
		}
		if state, err := restored.CommitCross(record.ID, 4); err != nil || state != TransferStateDone {
			t.Fatalf("debit finish: %s %v", state, err)
		}
	}
	a, _ := restored.GetBalance(ctx, "alice")
	b, _ := credit.GetBalance(ctx, "bob")
	if a.BalancePaise != 75 || a.HeldPaise != 0 || b.BalancePaise != 25 {
		t.Fatalf("balances: %+v %+v", a, b)
	}
	if _, err := credit.AbortCredit(record.ID); !errors.Is(err, ErrCrossState) {
		t.Fatalf("abort after credit: %v", err)
	}

	record.ID, record.IdempotencyKey = "0:two", "two"
	if _, err := restored.PrepareCross(record); err != nil {
		t.Fatal(err)
	}
	if state, err := restored.ResolveCross(record.ID, 5); err != nil || state != TransferStateAborted {
		t.Fatalf("resolve: %s %v", state, err)
	}
	if _, err := restored.DecideCross(record.ID, TransferStateCommitted, 6); !errors.Is(err, ErrCrossState) {
		t.Fatalf("commit after abort: %v", err)
	}
	a, _ = restored.GetBalance(ctx, "alice")
	if a.BalancePaise != 75 || a.HeldPaise != 0 {
		t.Fatalf("abort did not release hold: %+v", a)
	}
}

func TestPendingCreditReservesBalanceCapacity(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.CreateAccount(ctx, "a", "a", "", AccountTypeUser, math.MaxInt64-10); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateAccount(ctx, "b", "b", "", AccountTypeUser, 10); err != nil {
		t.Fatal(err)
	}
	record := TransferRecord{ID: "x", IdempotencyKey: "x", FromAccountID: "remote", ToAccountID: "a",
		FromShard: "0", ToShard: "1", AmountPaise: 10, Direction: DirectionCredit}
	if _, err := store.PrepareCross(record); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Transfer(ctx, "local", "b", "a", 1); !errors.Is(err, ErrBalanceOverflow) {
		t.Fatalf("credit reservation ignored: %v", err)
	}
	if _, err := store.AbortCredit(record.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Transfer(ctx, "local", "b", "a", 1); err != nil {
		t.Fatal(err)
	}
}
