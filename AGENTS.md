# Kosh agent rules

Kosh is a UPI-style payments ledger in Go: sharded Raft groups (hashicorp/raft),
two-phase commit across shards, stateless HTTP gateway, gRPC between services.

Rules:
- Money is int64 paise. Never floats.
- Raft FSM code must be deterministic: no time.Now, no math/rand, no map iteration
  order, no network calls. Pass timestamps and IDs in with the command.
- Every write takes an idempotency key. A repeated key returns the stored result.
- Use existing libraries (hashicorp/raft, raft-boltdb, gRPC, golang-jwt, a QR library).
  Do not hand-write consensus, JWT, or QR code.
- Make the smallest change that passes the tests. No dead code, no speculative features.
- Never edit or delete an existing test to make it pass. If a test looks wrong, stop and say why.
- Run `go test ./... -race` before saying a task is done. If the invariant test fails, the task is not done.
- Layout: proto/ ledger/ shard/ gateway/ web/ deploy/ chaos/ internal/invariant/ docs/
- Invariant: at rest sum(balance) is constant. In flight, sum(balance) + sum(debit holds) is constant.
