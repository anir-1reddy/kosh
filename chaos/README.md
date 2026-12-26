# Chaos runner

Run from the repository root.

```powershell
go run ./chaos --seed 1
go run ./chaos --seed 1 --seeds 50
```

Each seed generates transfers and fault choices for two in-memory Raft shards. The runner retries each payment with the same idempotency key, restores disconnected or stopped nodes, and checks the settled ledger. It stops at the first failure and prints the seed and fault schedule.

Raft election timing and goroutine scheduling can vary between runs. To investigate a failure, rerun its seed and compare the reported fault schedule.
