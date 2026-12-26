package shard

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"sort"

	"github.com/anirvan/kosh/ledger"
	"github.com/hashicorp/raft"
)

const (
	CommandMerchant       CommandType = "merchant"
	CommandPaymentRequest CommandType = "payment_request"
	CommandVersion                    = 1
	snapshotVersion                   = 1
)

type CommandType string

const (
	CommandCreateAccount CommandType = "create_account"
	CommandTransfer      CommandType = "transfer"
)

// Command is the deterministic, serialized input to the shard FSM. Values
// such as IDs and timestamps are supplied by the caller before Raft Apply.
type Command struct {
	Merchant            *ledger.Merchant         `json:"merchant,omitempty"`
	PaymentRequest      *ledger.PaymentRequest   `json:"payment_request,omitempty"`
	RequestAction       string                   `json:"request_action,omitempty"`
	RequestTransferID   string                   `json:"request_transfer_id,omitempty"`
	TransferID          string                   `json:"transfer_id,omitempty"`
	FromShard           string                   `json:"from_shard,omitempty"`
	ToShard             string                   `json:"to_shard,omitempty"`
	Direction           ledger.TransferDirection `json:"direction,omitempty"`
	Decision            ledger.TransferState     `json:"decision,omitempty"`
	Version             int                      `json:"version"`
	Type                CommandType              `json:"type"`
	IdempotencyKey      string                   `json:"idempotency_key"`
	AccountID           string                   `json:"account_id,omitempty"`
	OwnerName           string                   `json:"owner_name,omitempty"`
	AccountType         ledger.AccountType       `json:"account_type,omitempty"`
	OpeningBalancePaise int64                    `json:"opening_balance_paise,omitempty"`
	FromAccountID       string                   `json:"from_account_id,omitempty"`
	ToAccountID         string                   `json:"to_account_id,omitempty"`
	AmountPaise         int64                    `json:"amount_paise,omitempty"`
	CreatedAtUnixNanos  int64                    `json:"created_at_unix_nanos"`
}

type CommandResponse struct {
	Merchant       ledger.Merchant
	PaymentRequest ledger.PaymentRequest
	State          ledger.TransferState
	VoteYes        bool
	AccountID      string                `json:"account_id,omitempty"`
	Transfer       ledger.TransferResult `json:"transfer,omitempty"`
	ErrorCode      string                `json:"error_code,omitempty"`
}

type FSM struct {
	store *ledger.MemoryStore
}

var _ raft.FSM = (*FSM)(nil)

func NewFSM(store *ledger.MemoryStore) *FSM {
	if store == nil {
		store = ledger.NewMemoryStore()
	}
	return &FSM{store: store}
}

func EncodeCommand(command Command) ([]byte, error) {
	if err := validateCommand(command); err != nil {
		return nil, err
	}
	return json.Marshal(command)
}

func (f *FSM) Apply(log *raft.Log) interface{} {
	var command Command
	if err := json.Unmarshal(log.Data, &command); err != nil || validateCommand(command) != nil {
		return CommandResponse{ErrorCode: "invalid_command"}
	}

	switch command.Type {
	case CommandMerchant:
		m, err := f.store.CreateMerchant(command.IdempotencyKey, *command.Merchant)
		if err != nil {
			return CommandResponse{ErrorCode: commandErrorCode(err)}
		}
		return CommandResponse{Merchant: m}
	case CommandPaymentRequest:
		r, err := f.store.ApplyPaymentRequest(command.IdempotencyKey, *command.PaymentRequest, command.RequestAction, command.RequestTransferID)
		if err != nil {
			return CommandResponse{ErrorCode: commandErrorCode(err)}
		}
		return CommandResponse{PaymentRequest: r}
	case CommandCreateAccount:
		err := f.store.CreateAccountAt(
			context.Background(), command.IdempotencyKey, command.AccountID,
			command.OwnerName, command.AccountType, command.OpeningBalancePaise,
			command.CreatedAtUnixNanos,
		)
		if err != nil {
			return CommandResponse{ErrorCode: commandErrorCode(err)}
		}
		return CommandResponse{AccountID: command.AccountID}
	case CommandPrepare, CommandDecide, CommandCommit, CommandAbort, CommandGetDecision:
		return f.applyCross(command)
	case CommandTransfer:
		result, err := f.store.TransferAt(
			context.Background(), command.IdempotencyKey, command.FromAccountID,
			command.ToAccountID, command.AmountPaise, command.CreatedAtUnixNanos,
		)
		if err != nil {
			return CommandResponse{ErrorCode: commandErrorCode(err)}
		}
		return CommandResponse{Transfer: result}
	default:
		return CommandResponse{ErrorCode: "invalid_command"}
	}
}

func validateCommand(command Command) error {
	if command.Version != CommandVersion || command.IdempotencyKey == "" || command.CreatedAtUnixNanos < 0 {
		return errors.New("invalid command envelope")
	}
	switch command.Type {
	case CommandMerchant:
		if command.Merchant == nil || command.Merchant.ID == "" || command.Merchant.AccountID == "" {
			return errors.New("invalid merchant command")
		}
	case CommandPaymentRequest:
		if command.PaymentRequest == nil || command.PaymentRequest.ID == "" || (command.RequestAction != "create" && command.RequestAction != "begin" && command.RequestAction != "approve" && command.RequestAction != "fail" && command.RequestAction != "decline") {
			return errors.New("invalid payment request command")
		}
	case CommandCreateAccount:
		if command.AccountID == "" || command.OpeningBalancePaise < 0 || (command.AccountType != ledger.AccountTypeUser && command.AccountType != ledger.AccountTypeMerchant) {
			return errors.New("invalid create-account command")
		}
	case CommandPrepare, CommandDecide, CommandCommit, CommandAbort, CommandGetDecision:
		return validateCrossCommand(command)
	case CommandTransfer:
		if command.FromAccountID == "" || command.ToAccountID == "" || command.AmountPaise <= 0 || command.FromAccountID == command.ToAccountID {
			return errors.New("invalid transfer command")
		}
	default:
		return errors.New("unknown command type")
	}
	return nil
}

func commandErrorCode(err error) string {
	switch {
	case errors.Is(err, ledger.ErrInvalidAmount):
		return "invalid_amount"
	case errors.Is(err, ledger.ErrInvalidIdempotency):
		return "invalid_idempotency_key"
	case errors.Is(err, ledger.ErrIdempotencyConflict):
		return "idempotency_conflict"
	case errors.Is(err, ledger.ErrInsufficientFunds):
		return "insufficient_funds"
	case errors.Is(err, ledger.ErrBalanceOverflow):
		return "balance_overflow"
	case errors.Is(err, ledger.ErrUnknownAccount):
		return "unknown_account"
	case errors.Is(err, ledger.ErrSelfTransfer):
		return "self_transfer"
	case errors.Is(err, ledger.ErrAccountExists):
		return "account_exists"
	case errors.Is(err, ledger.ErrInvalidAccount):
		return "invalid_account"
	case errors.Is(err, ledger.ErrInvalidRequestState):
		return "invalid_state"
	default:
		return "command_failed"
	}
}

func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	state, err := f.store.Snapshot(context.Background())
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{state: state}, nil
}

func (f *FSM) Restore(snapshot io.ReadCloser) error {
	defer snapshot.Close()
	decoder := json.NewDecoder(io.LimitReader(snapshot, 64<<20))
	var envelope snapshotEnvelope
	if err := decoder.Decode(&envelope); err != nil {
		return err
	}
	if envelope.Version != snapshotVersion {
		return errors.New("unsupported snapshot version")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("snapshot contains trailing data")
		}
		return err
	}
	return f.store.Restore(envelope.State)
}

func (f *FSM) StateHash() string {
	state, err := f.store.Snapshot(context.Background())
	if err != nil {
		return ""
	}
	sort.Slice(state.Entries, func(i, j int) bool { return state.Entries[i].ID < state.Entries[j].ID })
	sort.Slice(state.IdempotencyRecords, func(i, j int) bool {
		return state.IdempotencyRecords[i].Key < state.IdempotencyRecords[j].Key
	})
	encoded, err := json.Marshal(state)
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func (f *FSM) LedgerSnapshot(ctx context.Context) (ledger.Snapshot, error) {
	return f.store.Snapshot(ctx)
}

func (f *FSM) GetBalance(ctx context.Context, accountID string) (ledger.Balance, error) {
	return f.store.GetBalance(ctx, accountID)
}

type snapshotEnvelope struct {
	Version int             `json:"version"`
	State   ledger.Snapshot `json:"state"`
}

type fsmSnapshot struct {
	state ledger.Snapshot
}

var _ raft.FSMSnapshot = (*fsmSnapshot)(nil)

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	encoded, err := json.Marshal(snapshotEnvelope{Version: snapshotVersion, State: s.state})
	if err != nil {
		_ = sink.Cancel()
		return err
	}
	if _, err = io.Copy(sink, bytes.NewReader(encoded)); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (*fsmSnapshot) Release() {}
