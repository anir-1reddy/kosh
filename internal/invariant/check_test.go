package invariant

import (
	"context"
	"strings"
	"testing"

	"github.com/anirvan/kosh/ledger"
)

type brokenLedger struct {
	accounts map[string]int64
}

func (b *brokenLedger) Transfer(_ context.Context, key, _, to string, amount int64) (ledger.TransferResult, error) {
	b.accounts[to] += amount // Deliberately creates money by omitting the debit.
	return ledger.TransferResult{TransferID: key, State: ledger.TransferStateDone}, nil
}

func TestCheckRejectsBrokenFakeLedger(t *testing.T) {
	fake := &brokenLedger{accounts: map[string]int64{"alice": 100, "bob": 0}}
	if _, err := fake.Transfer(context.Background(), "key-1", "alice", "bob", 25); err != nil {
		t.Fatalf("fake transfer: %v", err)
	}

	snapshot := Snapshot{Accounts: []ledger.Account{
		{ID: "alice", BalancePaise: fake.accounts["alice"]},
		{ID: "bob", BalancePaise: fake.accounts["bob"]},
	}}
	err := Check(snapshot, 100, 0, 0)
	if err == nil || !strings.Contains(err.Error(), "money total is 125 paise; expected 100") {
		t.Fatalf("Check() error = %v, want conservation failure", err)
	}
}

func TestCheckAcceptsConservedSnapshotWithActiveDebitHold(t *testing.T) {
	snapshot := Snapshot{
		Accounts: []ledger.Account{
			{ID: "alice", BalancePaise: 75, HeldPaise: 25},
			{ID: "bob", BalancePaise: 0},
		},
		Holds: []ledger.Hold{{
			TransferID: "tx-1", AccountID: "alice", AmountPaise: 25,
			Direction: ledger.DirectionDebit, State: ledger.TransferStatePreparing, CreatedAtNanos: 10,
		}},
	}
	if err := Check(snapshot, 100, 20, 20); err != nil {
		t.Fatalf("Check() error = %v", err)
	}
}
