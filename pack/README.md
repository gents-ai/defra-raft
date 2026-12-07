# `gents/defra_raft` Pack

Pure document-driven Afterburner (`.afb`) pack exposing `etcdctl`-style Multi-Raft coordination (`KV/CAS`, fenced leases, durable task queues for Amygdala, swarm barriers, quorum votes, and DAG-anchored checkpoint lineage inspection) over native DefraDB documents.

## Configuration

Attach `RaftMount` and `MultiRaftHost::start_command_watcher` on your `defra-node` runtime, then install the `gents/defra_raft` pack. The `raft` plugin requires no network or filesystem grants — Gents stamps `RaftCommand.principal_did` with `caller_did` automatically on every insert, and empty actor DID fields default to that authenticated `caller_did`.

## Usage

Invoke via `{argv, options}` or Gents `script` JS API (`tools.raft.<noun>.<verb>(...)`). Every write requires a unique `options.request_id` for idempotent retries:

```js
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
