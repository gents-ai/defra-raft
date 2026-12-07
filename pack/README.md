# `gents/defra_raft` Pack

Pure-WASM Afterburner (`.afb`) Gents pack delivering ad hoc Multi-Raft consensus clusters, `etcdctl`-style coordination primitives (`KV/CAS`, fenced leases, durable task queues for Amygdala, swarm barriers, quorum votes), and DAG-anchored checkpoint recovery — with zero native daemons and zero `tokio`.

## Architecture

Installing `gents/defra_raft` on any P2P-enabled Gents nodes starts the `raft_actor` background WASM actor automatically under `PackActorSupervisor`:
- **Crash-durable WAL/HardState KV**: atomic single-transaction `kv_batch` under `x/pack/gents/raft_actor/` on DefraDB's `RegolithStore` (`Immediate` durability).
- **DID-verified P2P RPCs**: multiplexed over `/gents/pack-stream/1` and `/gents/pack-stream-bulk/1` (`protocol: "raft/rpc/1"`) via Gents's `PackStreamRouter` (`resolve_peer_identity`).
- **Document views & intake**: projects `RaftPeer`, `RaftGroupStatus`, `RaftGroupConfig`, `RaftKvView`, `RaftLeaseView`, `RaftTaskView`, and `RaftCheckpoint`, and processes `RaftCommand` documents with `caller_did` stamped by Gents.

## Usage

Invoke via `{argv, options}` or Gents `script` JS API (`tools.raft.<noun>.<verb>(...)`). Every write requires a unique `options.request_id` for idempotent retries:

```js
await tools.raft.cluster.create("swarm-a", {
  request_id: "create-swarm-a",
});
await tools.raft.kv.cas("swarm-a", "release", "v1", {
  request_id: "cas-release-1",
  expected_version: 0,
});
await tools.raft.queue.enqueue("amygdala-jobs", "amygdala", "job-1", {
  request_id: "enq-job-1",
  payload: "{\"pipeline\":\"summarize\"}",
});
await tools.raft.recovery.inspect("amygdala-jobs");
```
