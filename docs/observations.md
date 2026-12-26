# Kosh observations

## Phase 0: foundation and referee

- Added the repo scaffold, Go module, agent rules, Makefile, and CI workflow.
- Defined the shard RPC schema in `proto/shard/v1/shard.proto` and generated the Go message and gRPC files with `protoc`.
- Added the initial ledger models and the invariant checker/load generator.
- The deliberately broken fake ledger increases the total by 25 paise; the checker catches the resulting 125 paise total against the expected 100 paise.
- A snapshot with 75 paise in balance and 25 paise in an active debit hold passes against an expected total of 100 paise.
- `go test ./... -race` passed on Windows after installing a 64-bit MinGW-w64 compiler. The gateway, ledger, shard, and generated proto packages have no direct unit tests yet; the invariant package tests pass.

## Phase 1: single-shard ledger

- Added a concurrency-safe in-memory ledger with account creation, balance reads, and atomic same-shard transfers.
- Transfers reject insufficient funds, missing accounts, zero or negative amounts, self-transfers, and destination balance overflow without changing ledger state.
- Repeating a transfer with the same idempotency key and parameters returns its original result and writes no extra entries. Reusing the key with different parameters returns an error.
- One hundred concurrent calls using the same key produced one debit and one credit.
- A seeded load of 1,000 transfers across 50 accounts, including 100 duplicate retries, passed the conservation and paired-entry checks.
- `go test ./... -race -count=20` passed on Windows.

## Phase 2: Raft-replicated shard

- Wrapped the ledger in a deterministic Raft FSM. Commands carry their version, idempotency key, IDs, and timestamps; `Apply` does not generate IDs or timestamps.
- Added versioned JSON snapshots and restore, including idempotency records so retries after recovery return the original result.
- Added stable state hashing over sorted ledger data and a three-node in-memory Raft test cluster with kill, restart, partition, and recovery controls.
- Verified writes replicate to all replicas, a partitioned former leader cannot serve a linearizable balance read, and a restarted replica installs a snapshot after its missed log entries are compacted.
- Killed the leader during a 1,000-operation seeded load (each operation also gets a duplicate retry). All 1,000 transfers were acknowledged once, represented by exactly two ledger entries each, and converged across replicas with the conservation invariant intact.
- In the observed failover run, the first successful transfer after killing the leader took about 401 ms; another run took about 641 ms. Election and recovery timing varies by run.
- `go test ./... -race` passed on Windows after the Phase 2 changes.

## Phase 4: cross-shard transfers

- Debit preparation reserves funds, and credit preparation records a pending credit.
- The debit shard records the decision in Raft. Recovery finishes committed credits or releases holds after an abort.
- The combined invariant includes committed funds in transit until the credit is applied.
- The crash matrix ran 20 times for each of seven interruption rows. The gateway and leader rows varied the interruption step.
- The full Go race suite passed with go test ./... -race -count=1.
- Recovery must run on each shard node before enabling cross-shard payments. See docs/crash-matrix.md for wiring.

## Phase 5: seeded chaos runner

- Added an in-process runner with two three-node shards. It submits same-shard and cross-shard payments with duplicate retries while killing and restarting leaders and partitioning and healing nodes.
- Seeds 1 through 50 passed all five settled checks: conservation, no duplicate payments, no negative balances, no stuck holds, and balance reads matching leader snapshots.
- Run one seed with `go run ./chaos --seed 1` or a batch with `go run ./chaos --seed 1 --seeds 50`. The runner prints the fault schedule on failure.
- Seeds reproduce the generated workload and fault choices. Raft elections and goroutine scheduling can vary between runs.
- Seed 1 passed with `go run -race ./chaos --seed 1`. The full `go test ./... -race -count=1` suite passed on its final run. Earlier runs timed out in the existing leader-failover load test, which passed in isolation and in the final suite.

## Phase 6: payment features

- Added replicated payment requests with incoming and outgoing lists, approval and decline. Approval reuses the existing transfer path with the request ID as its idempotency key.
- Added merchant records linked to accounts, QR payload responses, merchant payments, and cursor-paginated account history.
- Integration coverage includes duplicate approvals, leader failover, same-shard and cross-shard merchant payments, and history pagination.

- During the Phase 6 chaos rerun, seed 38 exposed a race between recovery aborting a debit and the gateway deciding to commit. The gateway now reads the durable decision on that conflict. A regression test forces the ordering, five replays passed, and the post-fix batch passed all 50 seeds.
- The new optional merchant and payment request command fields are pointers. This keeps unused fields out of ordinary transfer commands and avoids slowing the existing high volume Raft load test.
- `go test ./... -race -count=1 -p 1` and `go vet ./...` passed after the changes.

## Phase 7: frontend

- Added a responsive React, Vite, and Tailwind wallet interface with account creation, balance, transfers, requests, history, and merchant QR display and scanning.
- The layout uses the requested off-white, ink, and sage palette, serif display headings, asymmetric sections, fine borders, and reduced-motion support.
- The production web build and clean dependency install passed. Account ID entry is the current wallet access flow because JWT login is not implemented. Cluster monitoring shows the missing admin endpoint state because the gateway does not expose cluster or invariant admin routes yet.
