# Phase 4 crash matrix

The debit shard records the decision. A credit can be applied only after a
committed decision, and a pending credit can be dropped only after an abort.

| Interruption | Expected recovery |
| --- | --- |
| Before debit prepare | No state exists. Retrying the same key starts the transfer. |
| After debit prepare | The debit hold is released after the decision timeout. |
| After both prepares | The coordinator aborts the undecided transfer and the credit is released. |
| After the debit commits | Recovery retries the credit and marks the debit done. |
| After credit commit | Repeating the credit is harmless and the debit becomes done. |
| Gateway stops at any step | The same recovery rules apply without the gateway. |
| Debit leader stops at any step | The next leader recovers from the replicated records. |

Run the matrix with go test ./shard/testcluster -run TestCrossShardCrashMatrix.
Each row runs 20 times. The gateway and leader interruption rows vary the step.

## Hosting recovery

Create shard services with a read-only decision lookup, such as
ShardClient.GetTransferDecision. Start Service.RunRecovery on each node with
the shard client as its peer and a context tied to the node lifetime. It acts
only on the leader. Choose a positive polling interval and decision timeout.

Use gateway.NewCrossShardPayments to enable cross-shard HTTP transfers after
recovery is running. The original NewPayments continues to return 501 for
cross-shard requests.

The combined invariant counts committed debit funds in transit until the credit
is applied. Combine snapshots taken at a stable checkpoint when checking it.