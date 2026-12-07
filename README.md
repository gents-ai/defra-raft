# `defra-raft`

Formally verified, stack-native **Multi-Raft consensus engine and coordination kit** mounted directly on DefraDB (`defra-node`, `RegolithStore`, and `defra-pinc`).

- **Zero sidecars, zero extra ports, zero `defradb.rs` patches**: rides DefraDB's own `defra-pinc` stream protocols (`/gents/raft-rpc/1`, `/gents/raft-snap/1`) with cryptographic `STREAM_IDENTITY` `PeerId <-> DID` verification on every inbound stream.
- **Native DefraDB documents & DAG-anchored checkpoints**: Raft owns replication, chunked SHA-256 `InstallSnapshot`, and WAL compaction under private `RegolithStore` prefix `x/raft/`. Local DefraDB views (`RaftGroupStatus`, `RaftKvView`, `RaftLeaseView`, `RaftTaskView`, `RaftCommand`) expose live cluster state to agents and Gents packs, while immutable content-addressed `RaftCheckpoint` documents anchor causal `(checkpoint_id -> parent_checkpoint_id)` lineage into DefraDB's Merkle-DAG so quorum-loss recovery surfaces exact fork heads and lowest common ancestors instead of blind etcd surgery.
- **Formal-model-first**: core Raft decision/log/reconfiguration/coordination/recovery transitions are proved in **Lean 4** (`v4.18.0`, zero Mathlib, zero `sorry`), checked under concurrent interleavings in **TLA+** (**20** non-vacuous Green/Red TLC configs), and replayed 1:1 against Rust via **27** Lean conformance tests.

## Formal Proof Architecture & External Premises

`defra-raft` proves its own consensus, reconfiguration, and coordination invariants and relies explicitly on the lower-layer products' guarantees at its boundaries (zero duplicated proofs):

| Layer | Verified Here (Lean 4 + TLA+ + 1:1 Rust Conformance) | External Premise Owned By |
| --- | --- | --- |
| **Consensus & Elections** | `Decisions.lean`, `Raft.lean` (`computeCommitIndex_safety`, `quorum_intersection`), `RaftSafety.tla` (incl. non-vacuous Ongaro Fig. 8 + PreVote + Crash-Safe HardState, 7 Green/Red configs) | `defradb.rs` / `RegolithStore` atomic durable KV/WAL writes & `Immediate` fsync under `x/raft/` |
| **Single-Server DID Reconfig** | `mayProposeConfChange` (`committedInCurrentTerm`, one pending conf, non-empty voters, `conf_change_voter_delta_le_one`), `RaftReconfig.tla` (5 Green/Red configs incl. 4-node Ongaro 2015 split-brain check up to 2 sequential reconfigs) | `defra-pinc` `STREAM_IDENTITY` cryptographic `PeerId <-> DID` verification on every inbound stream |
| **Coordination & Task Queue** | `Coordination.lean` (`advanceClock`, `nextToken`, KV CAS, fenced leases, durable task queue enqueue/claim/heartbeat/ack/nack/fail, expired-lease & stale-token rejection), `CoordinationSafety.tla` (4 Green/Red configs incl. `TaskLeaseMutualExclusion`, `TaskSingleWinner`, regressed leader clocks & zombie workers) | `gents` pack host `data.stamped: { principal_did: caller_did }` cryptographic caller stamping + ACP access policy over local DefraDB collections |
| **DAG-Anchored Checkpoint Recovery** | `Recovery/Checkpoints.lean` (`inspectCheckpoints`, `findLca_is_common_ancestor`, `reconcileForkedState`, `reconcile_strictly_raises_fencing_floor`, `reconcile_invalidates_all_pre_fork_leases`, `reconcile_no_active_claimed_tasks`), `RecoverySafety.tla` (4 Green/Red configs proving `NoSilentForkLoss` and `PostRejoinFenceSafety` across catastrophic quorum loss & accidental dual force-recovery) | DefraDB Merkle-DAG content-addressed document sync across surviving peers (`RaftCheckpoint`) |

## Workspace Layout

| Path | Role |
| --- | --- |
| `proofs/lean/DefraRaft/` | Lean 4 proofs (`Decisions`, `Raft`, `Coordination`, `Recovery/Checkpoints`) & `@[conformance_family]` contract emitter |
| `proofs/tla/` | `RaftSafety.tla`, `RaftReconfig.tla` (incl. Ongaro 2015 split-brain check), `CoordinationSafety.tla`, `RecoverySafety.tla` + 20 Green/Red TLC configs |
| `crates/defra-raft-core` | Pure, zero-IO Multi-Raft state machine, chunked SHA-256 snapshot transfer, bounded `AppendEntries` batching, `request_id` dedup, monotonic leader clocks, coordination SM (`KV/CAS`, fenced leases, durable task queue, barriers, quorum votes), and DAG checkpoint recovery (`inspect_checkpoints`, `reconcile_forked_state`) |
| `crates/defra-raft-conformance` | 1:1 Lean -> Rust conformance harness (27 tests) + schema/TLA freshness checks |
| `crates/defra-raft-node` | `RaftMount`, `MultiRaftHost`, `RegolithRaftStore`, bounded per-peer `defra-pinc` senders, local DefraDB view/command bridge, and DAG-anchored `RaftCheckpoint` recovery APIs |
| `crates/defra-raft-cli` | Embedded `defra-node` stdin/stdout JSON driver (`etcdctl` `{argv, options}` grammar) + 5 real multi-process OS e2e tests |
| `pack/` | Pure document-driven Gents Afterburner (`.afb`) pack (`gents/defra_raft`, `plugins/raft.afb`, WASM test suite in `plugins/raft/tests/`) with `caller_did`-stamped `principal_did` |
| `scripts/eval/` | Live-inference Gents eval (`run_gents_live_eval.py`) booting an isolated Gents node + real 3-node `defra-raft` cluster |

## 3-Line `NodeBuilder` Embed

```rust
let mount = RaftMount::new();
let builder = Node::builder().data_path(&db_dir).with_signing_key(key).with_pinc(pinc);
let node = Arc::new(mount.register_on(builder).build().await?);
let host = MultiRaftHost::start(Arc::clone(&node), mount, HostTiming::default()).await?;
host.start_command_watcher().await?;
```

## Durable Task Queue (Amygdala) & `script` JS API

Every CLI/pack command accepts `{argv, options}` in `etcdctl` `<noun> <verb>` (or `<verb> <noun>`) form, mapping directly to Gents's `script` JS API:

```js
// 1. Idempotent enqueue (snapshotted request_id dedup across leader failover & retries)
await tools.raft.queue.enqueue("amygdala-jobs", "amygdala", "job-001", {
  request_id: "enq-job-001",
  payload: JSON.stringify({ pipeline: "summarize", doc: "mem-42" }),
});

// 2. Worker claims next pending or lease-expired task -> strictly monotonic fencing_token
const claimed = await tools.raft.queue.claim("amygdala-jobs", "amygdala", {
  request_id: "claim-1",
  worker_did: selfDid,
  ttl_ticks: 30_000, // ms; stamped by leader's monotonic clock (never regresses)
});

// 3. Extend lease while working, then ack/nack/fail guarded by fencing_token
await tools.raft.queue.heartbeat("amygdala-jobs", "job-001", {
  request_id: "hb-1", worker_did: selfDid, fencing_token: token, ttl_ticks: 30_000,
});
await tools.raft.queue.ack("amygdala-jobs", "job-001", {
  request_id: "ack-1", worker_did: selfDid, fencing_token: token, result: "{\"ok\":true}",
});
```

Other primitives on the same API: `cluster status`, `recovery inspect|checkpoint|force|reconcile`, `kv get|put|cas|del`, `lock status|acquire|renew|release`, `barrier arrive`, `vote propose|cast`, `command status`.

## Verification

```bash
make verify      # Lean zero-sorry + lake build + 20 non-vacuous TLA+ Green/Red TLC configs + 27 Lean conformance tests + unit/sim tests + 5 real multi-process OS e2e tests (incl. 7-process Multi-Raft 4/7 + live migration & 3-process quorum-loss dual-fork DAG recovery)
make pack-build  # Compiles pack/plugins/raft/source/main.rs -> pack/plugins/raft.afb (wasm32-wasip1), packs gents.defra_raft-0.1.0.pack, runs `gents config pack check` + `gents config pack test`
make eval-gents  # Boots an isolated Gents node + real 3-process defra-raft cluster + installs gents/defra_raft pack and runs a live-inference Gents agent driving the full coordination & DAG fork-lineage lifecycle
make eval-ui     # Launches the live Mission-Control web visualizer (http://127.0.0.1:8787) streaming real-time 3-node Raft replication, Gents RaftCommands, KV/Lock/Task SM views, and the Merkle-DAG checkpoint graph over SSE
```
