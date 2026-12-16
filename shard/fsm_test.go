package shard

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"testing"

	"github.com/anirvan/kosh/ledger"
	"github.com/hashicorp/raft"
)

func TestFSMApplyCommands(t *testing.T) {
	fsm := NewFSM(nil)
	commands := []Command{
		{
			Version: CommandVersion, Type: CommandCreateAccount,
			IdempotencyKey: "create-alice", AccountID: "alice", OwnerName: "Alice",
			AccountType: ledger.AccountTypeUser, OpeningBalancePaise: 1_000,
			CreatedAtUnixNanos: 100,
		},
		{
			Version: CommandVersion, Type: CommandCreateAccount,
			IdempotencyKey: "create-bob", AccountID: "bob", OwnerName: "Bob",
			AccountType: ledger.AccountTypeUser, OpeningBalancePaise: 100,
			CreatedAtUnixNanos: 101,
		},
		{
			Version: CommandVersion, Type: CommandTransfer,
			IdempotencyKey: "transfer-1", FromAccountID: "alice", ToAccountID: "bob",
			AmountPaise: 250, CreatedAtUnixNanos: 102,
		},
	}

	for _, command := range commands {
		data, err := EncodeCommand(command)
		if err != nil {
			t.Fatalf("EncodeCommand(%s): %v", command.Type, err)
		}
		response, ok := fsm.Apply(&raft.Log{Data: data}).(CommandResponse)
		if !ok {
			t.Fatalf("Apply(%s) response has type %T", command.Type, fsm.Apply(&raft.Log{Data: data}))
		}
		if response.ErrorCode != "" {
			t.Fatalf("Apply(%s) error code = %q", command.Type, response.ErrorCode)
		}
	}

	state, err := fsm.store.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot(): %v", err)
	}
	if len(state.Accounts) != 2 || len(state.Entries) != 2 || len(state.IdempotencyRecords) != 3 {
		t.Fatalf("state counts = accounts:%d entries:%d idempotency:%d", len(state.Accounts), len(state.Entries), len(state.IdempotencyRecords))
	}
	if state.Accounts[0].ID != "alice" || state.Accounts[0].CreatedAtNanos != 100 {
		t.Fatalf("account timestamp or ordering not applied: %+v", state.Accounts[0])
	}
	if state.Entries[0].CreatedAtNanos != 102 || state.Entries[1].CreatedAtNanos != 102 {
		t.Fatalf("transfer timestamps not applied: %+v", state.Entries)
	}
	if state.Accounts[0].BalancePaise != 750 || state.Accounts[1].BalancePaise != 350 {
		t.Fatalf("balances = (%d, %d), want (750, 350)", state.Accounts[0].BalancePaise, state.Accounts[1].BalancePaise)
	}
}

func TestFSMRejectsInvalidCommandWithoutChangingState(t *testing.T) {
	fsm := NewFSM(nil)
	before := fsm.StateHash()
	response, ok := fsm.Apply(&raft.Log{Data: []byte(`{"version":99,"type":"transfer"}`)}).(CommandResponse)
	if !ok || response.ErrorCode != "invalid_command" {
		t.Fatalf("Apply(invalid) = %#v, want invalid_command", response)
	}
	if after := fsm.StateHash(); after != before {
		t.Fatalf("invalid command changed state hash: %s -> %s", before, after)
	}
}

func TestFSMStateHashIsStable(t *testing.T) {
	first := NewFSM(nil)
	second := NewFSM(nil)
	commands := []Command{
		{Version: CommandVersion, Type: CommandCreateAccount, IdempotencyKey: "c-a", AccountID: "a", AccountType: ledger.AccountTypeUser, OpeningBalancePaise: 500, CreatedAtUnixNanos: 1},
		{Version: CommandVersion, Type: CommandCreateAccount, IdempotencyKey: "c-b", AccountID: "b", AccountType: ledger.AccountTypeUser, OpeningBalancePaise: 500, CreatedAtUnixNanos: 2},
		{Version: CommandVersion, Type: CommandTransfer, IdempotencyKey: "t-1", FromAccountID: "a", ToAccountID: "b", AmountPaise: 10, CreatedAtUnixNanos: 3},
	}
	for _, command := range commands {
		data, err := EncodeCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		first.Apply(&raft.Log{Data: data})
		second.Apply(&raft.Log{Data: append([]byte(nil), data...)})
	}
	if first.StateHash() != second.StateHash() {
		t.Fatalf("equal command sequences produced different hashes: %s != %s", first.StateHash(), second.StateHash())
	}
}

func TestFSMSnapshotRestorePreservesIdempotency(t *testing.T) {
	original := NewFSM(nil)
	applyTestCommand(t, original, Command{
		Version: CommandVersion, Type: CommandCreateAccount, IdempotencyKey: "c-a",
		AccountID: "a", AccountType: ledger.AccountTypeUser, OpeningBalancePaise: 100,
		CreatedAtUnixNanos: 1,
	})
	applyTestCommand(t, original, Command{
		Version: CommandVersion, Type: CommandCreateAccount, IdempotencyKey: "c-b",
		AccountID: "b", AccountType: ledger.AccountTypeUser, OpeningBalancePaise: 0,
		CreatedAtUnixNanos: 2,
	})
	applyTestCommand(t, original, Command{
		Version: CommandVersion, Type: CommandTransfer, IdempotencyKey: "t-1",
		FromAccountID: "a", ToAccountID: "b", AmountPaise: 25,
		CreatedAtUnixNanos: 3,
	})

	snapshot, err := original.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot(): %v", err)
	}
	sink := &memorySnapshotSink{}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("Persist(): %v", err)
	}
	snapshot.Release()

	restored := NewFSM(nil)
	if err := restored.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatalf("Restore(): %v", err)
	}
	if restored.StateHash() != original.StateHash() {
		t.Fatalf("restored hash %s differs from original %s", restored.StateHash(), original.StateHash())
	}

	before, err := restored.store.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	applyTestCommand(t, restored, Command{
		Version: CommandVersion, Type: CommandTransfer, IdempotencyKey: "t-1",
		FromAccountID: "a", ToAccountID: "b", AmountPaise: 25,
		CreatedAtUnixNanos: 3,
	})
	after, err := restored.store.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(before.Entries) != len(after.Entries) || before.Accounts[0].BalancePaise != after.Accounts[0].BalancePaise {
		t.Fatal("retry after restore applied the transfer again")
	}
}

func applyTestCommand(t *testing.T, fsm *FSM, command Command) CommandResponse {
	t.Helper()
	data, err := EncodeCommand(command)
	if err != nil {
		t.Fatalf("EncodeCommand(): %v", err)
	}
	value := fsm.Apply(&raft.Log{Data: data})
	response, ok := value.(CommandResponse)
	if !ok {
		t.Fatalf("Apply() response has type %T", value)
	}
	if response.ErrorCode != "" {
		t.Fatalf("Apply() error code = %q", response.ErrorCode)
	}
	return response
}

type memorySnapshotSink struct {
	bytes.Buffer
	closed bool
}

func (*memorySnapshotSink) ID() string { return "test-snapshot" }
func (s *memorySnapshotSink) Close() error {
	s.closed = true
	return nil
}
func (*memorySnapshotSink) Cancel() error { return nil }

var _ raft.SnapshotSink = (*memorySnapshotSink)(nil)

func TestCommandJSONIsStable(t *testing.T) {
	command := Command{
		Version: CommandVersion, Type: CommandCreateAccount, IdempotencyKey: "key",
		AccountID: "alice", AccountType: ledger.AccountTypeUser, OpeningBalancePaise: 1,
	}
	first, err := EncodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	second, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("command encoding is not stable: %s != %s", first, second)
	}
}
