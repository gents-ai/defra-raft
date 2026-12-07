# `gents/defra_raft` Pack

Pure document-driven Afterburner (`.afb`) pack exposing `etcdctl`-style Multi-Raft coordination (`KV/CAS`, fenced leases, durable task queues for Amygdala, swarm barriers, and quorum votes) over native local non-`@branchable` DefraDB documents.

## Configuration

Attach `RaftMount` and `MultiRaftHost::start_command_watcher` on your `defra-node` runtime, then install the `gents/defra_raft` pack. The `raft` plugin requires no network or filesystem grants — Gents stamps `RaftCommand.principal_did` with `caller_did` automatically on every insert.

## Usage

Invoke via `{argv, options}` or Gents `script` JS API (`tools.raft.<noun>.<verb>(...)`). Every write requires a unique `options.request_id` for idempotent retries:

```js
await tools.raft.queue.enqueue("amygdala-jobs", "amygdala", "job-1", {
  request_id: "enq-job-1",
  payload: "{\"pipeline\":\"summarize\"}",
});
await tools.raft.queue.inspect("amygdala-jobs", "job-1");
```
