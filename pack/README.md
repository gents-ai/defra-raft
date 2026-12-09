# `gents/raft` Pack

Pure-WASM Afterburner (`.afb`) Gents pack delivering ad hoc Multi-Raft consensus clusters, `etcdctl`-style coordination primitives (`KV/CAS`, fenced leases, durable task queues, swarm barriers, quorum votes), and DAG-anchored checkpoint recovery — with zero native daemons and zero `tokio`.

## Install

Install into a running Gents node directly from the pack registry (`https://registry.dev.gents.xyz`):

```sh
gents config pack install raft --graphql http://127.0.0.1:9191/api/v0/graphql --grant-authority
```

## Architecture

Installing `gents/raft` on any P2P-enabled Gents nodes starts the `raft_actor` background WASM actor automatically under `PackActorSupervisor`:
- **Crash-durable WAL/HardState KV**: atomic single-transaction `kv_batch` under `x/pack/gents/raft_actor/` on DefraDB's `RegolithStore` (`Immediate` durability).
- **DID-verified P2P RPCs**: multiplexed over `/gents/pack-stream/1` and `/gents/pack-stream-bulk/1` (`protocol: "raft/rpc/1"`) via Gents's `PackStreamRouter` (`resolve_peer_identity`).
- **Sibling `actor_calls` RPC & document views**: foreground `raft` tool writes invoke `raft_actor` synchronously over Gents's pack-scoped `actor_calls` seam (carrying host-verified `caller_did`, zero `RaftCommand` documents in DefraDB), while `raft_actor` projects `RaftPeer`, `RaftGroupStatus`, `RaftGroupConfig`, `RaftKvView`, `RaftLeaseView`, `RaftTaskView`, and `RaftCheckpoint` for read queries.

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
