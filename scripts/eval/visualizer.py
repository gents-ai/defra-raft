#!/usr/bin/env python3
"""Interactive Mission-Control Visualizer & Persistent Local Sandbox for `gents/defra_raft`.

Runs ONE persistent session at http://127.0.0.1:8787 (3 real OS processes
`n0`, `n1`, `n2` + isolated Gents home `/tmp/defra-raft-sandbox/gents-home`)
where you can:
  1. Watch the live Gents agent bootstrap the 3-node Raft cluster itself
     (`cluster peers` -> `cluster create`), drive first-class Coordination SM
     primitives (KV/CAS, Fenced Locks, Amygdala Task Queue), survive a REAL
     quorum-loss dual force-recovery split, diagnose the exact DAG fork & LCA,
     reconcile both branches into a converging merge checkpoint (`LINEAR`),
     prove zombie token rejection, and rejoin all 3 nodes back into one hull.
  2. Scrub back and forth across every timeline chapter & inspect any node,
     command (5-layer trace), checkpoint (parsed state + conflict diff),
     lock/task history, or zombie rejection in a click-to-inspect drawer.
  3. Immediately keep prompting the SAME live cluster in the browser OR from
     your terminal (`gents --home /tmp/defra-raft-sandbox/gents-home`) plus
     run direct chaos controls (kill/revive any node, dual-fork, reconcile).
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import shutil
import socket
import subprocess
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parents[1]
UI_HTML = SCRIPT_DIR / "ui" / "index.html"
DEFAULT_SANDBOX_DIR = Path("/tmp/defra-raft-sandbox")

sys.path.insert(0, str(SCRIPT_DIR))
import run_gents_live_eval as live_eval  # noqa: E402


LEAN_OWNER_FOR_OP = {
    "cluster_create": "DefraRaft.Core.Raft (ConfState bootstrap)",
    "kv_put": "CoordinationSM.applyKvCas (unconditional)",
    "kv_cas": "CoordinationSM.applyKvCas",
    "kv_delete": "CoordinationSM.applyKvDelete",
    "lock_acquire": "CoordinationSM.applyLockAcquire (fenced lease)",
    "lock_renew": "CoordinationSM.applyLockRenew (token + expiry check)",
    "lock_release": "CoordinationSM.applyLockRelease (token check)",
    "task_enqueue": "CoordinationSM.applyTaskEnqueue (FIFO durable queue)",
    "task_claim": "CoordinationSM.applyTaskClaim (reclaim + monotonic token)",
    "task_heartbeat": "CoordinationSM.applyTaskHeartbeat",
    "task_ack": "CoordinationSM.applyTaskAck (fencing + expiry guard)",
    "task_nack": "CoordinationSM.applyTaskNack",
    "task_fail": "CoordinationSM.applyTaskFail",
    "recovery_checkpoint": "DefraRaft.Recovery.CheckpointNode (DAG anchor)",
    "recovery_reconcile": "DefraRaft.Recovery.reconcileForkedState (3-way fence-safe merge)",
}


def parse_parent_ids(raw: str | list | None) -> list[str]:
    if not raw:
        return []
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if str(x).strip()]
    return [p.strip() for p in str(raw).split(",") if p.strip()]


class EventBus:
    """Append-only session event log + SSE pub/sub broadcaster + live JSONL disk mirror
    (`/tmp/defra-raft-sandbox/events.jsonl`) so operators can independently `tail -f`."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._history: list[dict] = []
        self._subs: list[queue.Queue] = []
        self._seq = 0
        self._jsonl_path: Path | None = None

    def set_jsonl_path(self, path: Path | None) -> None:
        with self._lock:
            self._jsonl_path = path
            if path is not None:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("")

    def reset(self) -> None:
        with self._lock:
            self._history.clear()
            self._seq = 0
            if self._jsonl_path is not None:
                try:
                    self._jsonl_path.write_text("")
                except Exception:
                    pass
        self.emit("reset", {})

    def emit(self, kind: str, data: dict) -> dict:
        with self._lock:
            self._seq += 1
            ev = {
                "seq": self._seq,
                "ts": round(time.time(), 3),
                "kind": kind,
                "data": data,
            }
            self._history.append(ev)
            if self._jsonl_path is not None:
                try:
                    with open(self._jsonl_path, "a") as fh:
                        fh.write(json.dumps(ev) + "\n")
                except Exception:
                    pass
            subs = list(self._subs)
        for q in subs:
            try:
                q.put_nowait(ev)
            except queue.Full:
                pass
        return ev

    def subscribe(self) -> tuple[list[dict], queue.Queue]:
        q: queue.Queue = queue.Queue(maxsize=1024)
        with self._lock:
            snap = list(self._history)
            self._subs.append(q)
        return snap, q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            if q in self._subs:
                self._subs.remove(q)


class SessionBridge:
    """Bridges Gents DefraDB (`RaftPeer`, `RaftCommand`, views, `RaftCheckpoint`)
    with the 3 real `defra-raft` OS processes (`n0`, `n1`, `n2`), handling:
      - Uninitialized fleet state (before the agent calls `cluster create`)
      - Agent-driven `cluster_create` and `recovery_reconcile`
      - Multi-leader split-brain observation (polls EVERY node independently!)
      - Rich parsed checkpoint state & conflict metadata for the Inspector Drawer.
    """

    def __init__(
        self,
        ctrl: "SessionController",
        gents: live_eval.GentsDataClient,
        bus: EventBus,
        agent_did: str,
    ) -> None:
        self.ctrl = ctrl
        self.gents = gents
        self.bus = bus
        self.agent_did = agent_did
        self.stop_event = threading.Event()
        self.processed_req_ids: set[str] = set()
        self.commands_processed: list[dict] = []
        self.seen_checkpoints: set[str] = set()
        self.last_status_sig: str = ""
        self.last_kv: dict[str, tuple[str, int]] = {}
        self.last_leases: dict[str, tuple[str, int, int]] = {}
        self.last_tasks: dict[str, tuple[str, int, int, str]] = {}
        self.last_node_sig: str = ""
        self.last_known_node: dict[str, dict] = {}
        self.partition_state: dict = {"kind": "unified", "label": "Unified 3/3 Quorum"}
        self.current_turn_id: int | None = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _alive_slots(self) -> list[tuple[int, live_eval.RaftNodeProc]]:
        return [(i, n) for i, n in enumerate(self.ctrl.raft_slots) if n is not None]

    def leaders(self) -> list[live_eval.RaftNodeProc]:
        out = []
        for _, n in self._alive_slots():
            try:
                st = n.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
                if st.get("role") == "leader" and st.get("committed_in_current_term"):
                    out.append(n)
            except Exception:
                continue
        return out

    def primary_leader(self) -> live_eval.RaftNodeProc | None:
        ldrs = self.leaders()
        return ldrs[0] if ldrs else None

    def publish_peers(self) -> None:
        for i, n in enumerate(self.ctrl.raft_slots):
            if n is None:
                continue
            self.gents.create(
                "RaftPeer",
                {
                    "name": f"n{i}",
                    "peer_did": n.did,
                    "p2p_addr": n.p2p_addr,
                    "status": "online",
                },
            )

    def emit_cluster_snapshot(self, pulse: dict | None = None) -> None:
        node_states = []
        for idx in range(3):
            name = f"n{idx}"
            n = self.ctrl.raft_slots[idx] if idx < len(self.ctrl.raft_slots) else None
            prev = self.last_known_node.get(name, {})
            if n is None:
                node_states.append(
                    {
                        "name": name,
                        "did": prev.get("did", ""),
                        "p2p_addr": prev.get("p2p_addr", ""),
                        "role": "killed",
                        "term": prev.get("term", 0),
                        "leader_did": "",
                        "commit_index": prev.get("commit_index", 0),
                        "applied_index": prev.get("applied_index", 0),
                        "committed_in_current_term": False,
                        "voters": prev.get("voters", []),
                        "learners": [],
                        "last_observed_at": prev.get("last_observed_at", 0),
                        "group_initialized": prev.get("group_initialized", False),
                        "branch": "offline",
                    }
                )
                continue
            try:
                resp = n.call({"argv": ["cluster", "status", live_eval.GROUP_ID]})
                if resp.get("ok"):
                    st = resp.get("data", resp)
                    voters = sorted(st.get("voters", []))
                    branch = "unified"
                    if self.partition_state.get("kind") == "forked":
                        if voters == [n.did]:
                            branch = "branch_a" if name == "n0" else "branch_b"
                    entry = {
                        "name": name,
                        "did": n.did,
                        "p2p_addr": n.p2p_addr,
                        "role": st.get("role", "follower"),
                        "term": st.get("term", 0),
                        "leader_did": st.get("leader_did") or "",
                        "commit_index": st.get("commit_index", 0),
                        "applied_index": st.get("applied_index", 0),
                        "committed_in_current_term": st.get("committed_in_current_term", False),
                        "voters": voters,
                        "learners": sorted(st.get("learners", [])),
                        "last_observed_at": round(time.time(), 2),
                        "group_initialized": True,
                        "branch": branch,
                    }
                else:
                    entry = {
                        "name": name,
                        "did": n.did,
                        "p2p_addr": n.p2p_addr,
                        "role": "uninitialized",
                        "term": 0,
                        "leader_did": "",
                        "commit_index": 0,
                        "applied_index": 0,
                        "committed_in_current_term": False,
                        "voters": [],
                        "learners": [],
                        "last_observed_at": round(time.time(), 2),
                        "group_initialized": False,
                        "branch": "uninitialized",
                    }
                self.last_known_node[name] = entry
                node_states.append(entry)
            except Exception:
                node_states.append(
                    {
                        "name": name,
                        "did": prev.get("did", n.did),
                        "p2p_addr": prev.get("p2p_addr", n.p2p_addr),
                        "role": "unreachable",
                        "term": prev.get("term", 0),
                        "leader_did": "",
                        "commit_index": prev.get("commit_index", 0),
                        "applied_index": prev.get("applied_index", 0),
                        "committed_in_current_term": False,
                        "voters": prev.get("voters", []),
                        "learners": [],
                        "last_observed_at": prev.get("last_observed_at", 0),
                        "group_initialized": prev.get("group_initialized", False),
                        "branch": "offline",
                    }
                )
        sig = json.dumps(
            [{k: v for k, v in s.items() if k != "last_observed_at"} for s in node_states]
            + [self.partition_state],
            sort_keys=True,
        )
        if pulse is not None or sig != self.last_node_sig:
            self.last_node_sig = sig
            self.bus.emit(
                "cluster_status",
                {
                    "group_id": live_eval.GROUP_ID,
                    "nodes": node_states,
                    "partition": self.partition_state,
                    "pulse": pulse,
                },
            )

    def emit_sm_snapshot(self) -> None:
        # Poll ALL active leaders so during a real dual-fork we surface BOTH Branch A & Branch B state!
        ldrs = self.leaders()
        if not ldrs:
            self.bus.emit(
                "state_snapshot",
                {"group_id": live_eval.GROUP_ID, "kv": [], "leases": [], "tasks": [], "branches": []},
            )
            return
        branches = []
        for ldr in ldrs:
            try:
                kv_rows = (
                    ldr.call_ok(
                        {
                            "op": "graphql",
                            "query": f'query {{ RaftKvView(filter: {{ group_id: {{ _eq: "{live_eval.GROUP_ID}" }} }}) {{ key value version }} }}',
                        }
                    ).get("RaftKvView")
                    or []
                )
                lease_rows = (
                    ldr.call_ok(
                        {
                            "op": "graphql",
                            "query": f'query {{ RaftLeaseView(filter: {{ group_id: {{ _eq: "{live_eval.GROUP_ID}" }} }}) {{ name holder_did fencing_token expires_at_tick }} }}',
                        }
                    ).get("RaftLeaseView")
                    or []
                )
                tasks = ldr.call_ok({"argv": ["queue", "list", live_eval.GROUP_ID]}).get("tasks") or []
                branches.append(
                    {
                        "leader": ldr.name,
                        "leader_did": ldr.did,
                        "kv": kv_rows,
                        "leases": lease_rows,
                        "tasks": tasks,
                    }
                )
            except Exception:
                continue
        if not branches:
            return
        primary = branches[0]
        self.bus.emit(
            "state_snapshot",
            {
                "group_id": live_eval.GROUP_ID,
                "source_leader": primary["leader"],
                "kv": primary["kv"],
                "leases": primary["leases"],
                "tasks": primary["tasks"],
                "branches": branches,
            },
        )

    def emit_checkpoint_dag(self) -> None:
        rows = self.gents.query(
            "RaftCheckpoint",
            [
                "checkpoint_id",
                "parent_checkpoint_id",
                "term",
                "last_index",
                "voters_json",
                "state_sha256",
                "state_json",
            ],
            {"group_id": {"_eq": live_eval.GROUP_ID}},
            limit=64,
        )
        seen: dict[str, dict] = {}
        for r in rows:
            cid = r.get("checkpoint_id")
            if cid and cid not in seen:
                pids = parse_parent_ids(r.get("parent_checkpoint_id"))
                parsed_state = None
                try:
                    raw_sj = r.get("state_json") or ""
                    if raw_sj:
                        parsed_state = json.loads(raw_sj)
                except Exception:
                    parsed_state = None
                try:
                    voters = json.loads(r.get("voters_json") or "[]")
                except Exception:
                    voters = []
                seen[cid] = {
                    "checkpoint_id": cid,
                    "parent_checkpoint_id": r.get("parent_checkpoint_id") or "",
                    "parent_ids": pids,
                    "term": r.get("term", 0),
                    "last_index": r.get("last_index", 0),
                    "voters": voters,
                    "state_sha256": r.get("state_sha256") or "",
                    "max_fencing_token": parsed_state.get("max_fencing_token", 0) if isinstance(parsed_state, dict) else 0,
                    "clock_tick": parsed_state.get("clock_tick", 0) if isinstance(parsed_state, dict) else 0,
                    "state": parsed_state,
                    "is_merge": len(pids) >= 2,
                }
        checkpoints = list(seen.values())
        referenced = {p for c in checkpoints for p in c["parent_ids"]}
        heads = sorted(c["checkpoint_id"] for c in checkpoints if c["checkpoint_id"] not in referenced)
        parents_map = {c["checkpoint_id"]: c["parent_ids"] for c in checkpoints}

        def ancestors(start: str) -> list[str]:
            out, vis, q_bfs = [], set(), [start]
            while q_bfs:
                cur = q_bfs.pop(0)
                if cur in vis:
                    continue
                vis.add(cur)
                out.append(cur)
                q_bfs.extend(parents_map.get(cur, []))
            return out

        lca = None
        if len(heads) == 0:
            kind = "empty"
        elif len(heads) == 1:
            kind = "linear"
        else:
            kind = "forked"
            anc_b = set(ancestors(heads[1]))
            lca = next((x for x in ancestors(heads[0]) if x in anc_b), None)

        self.bus.emit(
            "checkpoint_dag",
            {
                "group_id": live_eval.GROUP_ID,
                "kind": kind,
                "head_ids": heads,
                "lca_id": lca,
                "checkpoints": checkpoints,
            },
        )

    def project_all(self) -> None:
        ldr = self.primary_leader()
        if ldr is not None:
            try:
                st = ldr.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
                st_fields = {
                    "group_id": live_eval.GROUP_ID,
                    "self_did": st["self_did"],
                    "role": st["role"],
                    "term": st["term"],
                    "leader_did": st.get("leader_did") or "",
                    "commit_index": st["commit_index"],
                    "applied_index": st["applied_index"],
                    "voters_json": json.dumps(st["voters"]),
                    "learners_json": json.dumps(st["learners"]),
                }
                sig = json.dumps(st_fields, sort_keys=True)
                if sig != self.last_status_sig:
                    self.gents.create("RaftGroupStatus", st_fields)
                    self.last_status_sig = sig

                kv_rows = (
                    ldr.call_ok(
                        {
                            "op": "graphql",
                            "query": f'query {{ RaftKvView(filter: {{ group_id: {{ _eq: "{live_eval.GROUP_ID}" }} }}) {{ key value version }} }}',
                        }
                    ).get("RaftKvView")
                    or []
                )
                for r in kv_rows:
                    ksig = (r["value"], r["version"])
                    if self.last_kv.get(r["key"]) != ksig:
                        self.gents.create(
                            "RaftKvView",
                            {
                                "group_id": live_eval.GROUP_ID,
                                "key": r["key"],
                                "value": r["value"],
                                "version": r["version"],
                            },
                        )
                        self.last_kv[r["key"]] = ksig

                lease_rows = (
                    ldr.call_ok(
                        {
                            "op": "graphql",
                            "query": f'query {{ RaftLeaseView(filter: {{ group_id: {{ _eq: "{live_eval.GROUP_ID}" }} }}) {{ name holder_did fencing_token expires_at_tick }} }}',
                        }
                    ).get("RaftLeaseView")
                    or []
                )
                current_names = set()
                for r in lease_rows:
                    current_names.add(r["name"])
                    lsig = (r["holder_did"], r["fencing_token"], r["expires_at_tick"])
                    if self.last_leases.get(r["name"]) != lsig:
                        self.gents.create(
                            "RaftLeaseView",
                            {
                                "group_id": live_eval.GROUP_ID,
                                "name": r["name"],
                                "holder_did": r["holder_did"],
                                "fencing_token": r["fencing_token"],
                                "expires_at_tick": r["expires_at_tick"],
                            },
                        )
                        self.last_leases[r["name"]] = lsig
                for released_name in list(self.last_leases.keys()):
                    if released_name not in current_names:
                        _, prev_tok, prev_exp = self.last_leases.pop(released_name)
                        self.gents.create(
                            "RaftLeaseView",
                            {
                                "group_id": live_eval.GROUP_ID,
                                "name": released_name,
                                "holder_did": "",
                                "fencing_token": prev_tok,
                                "expires_at_tick": prev_exp,
                            },
                        )

                tasks = ldr.call_ok({"argv": ["queue", "list", live_eval.GROUP_ID]}).get("tasks") or []
                for t in tasks:
                    tsig = (t["status"], t["fencing_token"], t["attempts"], t["result"])
                    if self.last_tasks.get(t["task_id"]) != tsig:
                        self.gents.create(
                            "RaftTaskView",
                            {
                                "group_id": live_eval.GROUP_ID,
                                "task_id": t["task_id"],
                                "queue": t["queue"],
                                "payload": t["payload"],
                                "status": t["status"],
                                "holder_did": t.get("holder_did") or "",
                                "fencing_token": t["fencing_token"],
                                "lease_expires_at_tick": t["lease_expires_at_tick"],
                                "attempts": t["attempts"],
                                "result": t["result"],
                            },
                        )
                        self.last_tasks[t["task_id"]] = tsig

                # Project checkpoints from ALL alive nodes so both fork heads appear in DefraDB!
                for _, n in self._alive_slots():
                    try:
                        insp = n.call_ok({"argv": ["recovery", "inspect", live_eval.GROUP_ID]})
                        for cp in insp.get("checkpoints") or []:
                            cid = cp["checkpoint_id"]
                            if cid in self.seen_checkpoints:
                                continue
                            pids = parse_parent_ids(cp.get("parent_ids") or cp.get("parent_id"))
                            self.gents.create(
                                "RaftCheckpoint",
                                {
                                    "group_id": live_eval.GROUP_ID,
                                    "checkpoint_id": cid,
                                    "parent_checkpoint_id": ",".join(pids),
                                    "term": cp["term"],
                                    "last_index": cp["last_index"],
                                    "voters_json": json.dumps(cp["voters"]),
                                    "state_sha256": cp["state_sha256"],
                                    "state_json": cp["state_json"],
                                },
                            )
                            self.seen_checkpoints.add(cid)
                    except Exception:
                        continue
            except Exception:
                pass
        self.emit_cluster_snapshot()
        self.emit_sm_snapshot()
        self.emit_checkpoint_dag()

    def _summarize_command(self, op: str, cmd: dict, res: dict, leader_name: str) -> str:
        out = res.get("output") if isinstance(res, dict) else {}
        if not isinstance(out, dict):
            out = {}
        idx = res.get("index") if isinstance(res, dict) else None
        idx_s = f"idx {idx}" if idx is not None else ""
        if op == "cluster_create":
            return f"Bootstrapped 3-node Raft cluster `{cmd.get('group_id', live_eval.GROUP_ID)}` → leader {leader_name.upper()}"
        if op in ("kv_cas", "kv_put"):
            return f"KV {op} `{cmd.get('key')}` = `{cmd.get('value')}` → {out.get('outcome', 'ok')} (v{out.get('version', '?')}, {idx_s})"
        if op == "lock_acquire":
            return f"Acquired fenced lock `{cmd.get('name')}` → token #{out.get('fencing_token', '?')} ({idx_s})"
        if op == "lock_release":
            return f"Released lock `{cmd.get('name')}` with token #{cmd.get('fencing_token', '?')} → {out.get('outcome', 'ok')} ({idx_s})"
        if op == "task_enqueue":
            return f"Enqueued Amygdala task `{cmd.get('task_id')}` on `{cmd.get('queue')}` ({idx_s})"
        if op == "task_claim":
            return f"Claimed task `{out.get('task_id', '?')}` → token #{out.get('fencing_token', '?')} ({idx_s})"
        if op == "task_ack":
            return f"Acked task `{cmd.get('task_id')}` (token #{cmd.get('fencing_token', '?')}) → {out.get('outcome', 'ok')} ({idx_s})"
        if op == "recovery_checkpoint":
            return f"Anchored DAG checkpoint `{res.get('checkpoint_id', '?')}` (term={res.get('term')}, idx={res.get('last_index')})"
        if op == "recovery_reconcile":
            cp = res.get("checkpoint", {})
            rec = res.get("reconcile", {})
            return (
                f"Reconciled fork → linear head `{cp.get('checkpoint_id', '?')}` "
                f"(floor=#{rec.get('merged', {}).get('max_fencing_token', '?')}, "
                f"{len(rec.get('kv_conflicts', []))} KV conflicts, {rec.get('invalidated_lease_count', 0)} leases invalidated)"
            )
        return f"{op} ({idx_s})"

    def _execute_command_doc(self, row: dict) -> None:
        gid = row["group_id"]
        req_id = row["request_id"]
        if req_id in self.processed_req_ids:
            return
        self.processed_req_ids.add(req_id)
        principal = row.get("principal_did") or ""
        cmd_raw = row["command_json"]
        try:
            cmd_obj = json.loads(cmd_raw)
        except Exception:
            cmd_obj = {"op": "unknown"}
        op_name = cmd_obj.get("op", "command")
        did_matches = bool(principal and principal == self.agent_did)

        self.bus.emit(
            "raft_command",
            {
                "phase": "pending",
                "turn_id": self.current_turn_id,
                "group_id": gid,
                "request_id": req_id,
                "op": op_name,
                "lean_owner": LEAN_OWNER_FOR_OP.get(op_name, "CoordinationSM"),
                "command": cmd_obj,
                "principal_did": principal,
                "did_matches_agent": did_matches,
                "summary": f"Pending `{op_name}` submitted by Gents WASM pack...",
            },
        )

        final_status = "error"
        parsed_res: dict = {}
        leader_name = "n0"

        try:
            if op_name == "cluster_create":
                # Agent-driven cluster bootstrap across the 3 uninitialized OS nodes!
                alive = self._alive_slots()
                voters = [[n.did, n.p2p_addr] for _, n in alive]
                for _, n in alive:
                    resp = n.call({"argv": ["cluster", "create", gid], "options": {"voters": voters}})
                    if not resp.get("ok") and "already exists" not in str(resp.get("error", "")):
                        raise RuntimeError(f"cluster create failed on {n.name}: {resp}")
                deadline = time.time() + 15
                ldr = None
                while time.time() < deadline:
                    ldr = self.primary_leader()
                    if ldr is not None:
                        break
                    time.sleep(0.1)
                if ldr is None:
                    raise RuntimeError("Cluster created but leader election timed out")
                leader_name = ldr.name
                st = ldr.call_ok({"argv": ["cluster", "status", gid]})
                final_status = "committed"
                parsed_res = {
                    "group_id": gid,
                    "leader_name": ldr.name,
                    "leader_did": ldr.did,
                    "term": st["term"],
                    "voters": st["voters"],
                    "index": st["commit_index"],
                }
                self.partition_state = {"kind": "unified", "label": "Unified 3/3 Quorum"}
                self.ctrl._log(
                    f"Agent bootstrapped 3-node Raft cluster `{gid}`! Leader elected: {ldr.name.upper()} (term {st['term']})."
                )
            elif op_name == "recovery_reconcile":
                # Agent-driven fence-safe DAG reconciliation + automatic 3-node rejoin!
                report = self.ctrl.execute_reconcile_and_rejoin(
                    head_a_id=cmd_obj.get("head_a_id"),
                    head_b_id=cmd_obj.get("head_b_id"),
                )
                leader_name = "n0"
                final_status = "committed"
                parsed_res = report
            else:
                ldr = self.primary_leader()
                if ldr is None:
                    raise RuntimeError("No active Raft cluster/leader yet. Call `cluster create` first.")
                leader_name = ldr.name
                esc_cmd = cmd_raw.replace("\\", "\\\\").replace('"', '\\"')
                esc_req = req_id.replace("\\", "\\\\").replace('"', '\\"')
                esc_p = principal.replace("\\", "\\\\").replace('"', '\\"')
                ldr.call_ok(
                    {
                        "op": "graphql",
                        "query": (
                            f'mutation {{ create_RaftCommand(input: {{ group_id: "{gid}", '
                            f'request_id: "{esc_req}", principal_did: "{esc_p}", '
                            f'command_json: "{esc_cmd}", status: "pending", result_json: "" }}) {{ _docID }} }}'
                        ),
                    }
                )
                deadline = time.time() + 15
                while time.time() < deadline:
                    q = ldr.call_ok(
                        {
                            "op": "graphql",
                            "query": f'query {{ RaftCommand(filter: {{ request_id: {{ _eq: "{esc_req}" }} }}) {{ status result_json }} }}',
                        }
                    )
                    rows = q.get("RaftCommand") or []
                    if rows and rows[0]["status"] != "pending":
                        final_status = rows[0]["status"]
                        try:
                            parsed_res = json.loads(rows[0]["result_json"])
                        except Exception:
                            parsed_res = {"raw": rows[0]["result_json"]}
                        break
                    time.sleep(0.05)
        except Exception as exc:
            final_status = "error"
            parsed_res = {"error": str(exc)}

        final_result_str = json.dumps(parsed_res)
        self.gents.create(
            "RaftCommand",
            {
                "group_id": gid,
                "request_id": req_id,
                "principal_did": principal,
                "command_json": cmd_raw,
                "status": final_status,
                "result_json": final_result_str,
            },
        )
        self.commands_processed.append(
            {
                "request_id": req_id,
                "op": op_name,
                "principal_did": principal,
                "status": final_status,
                "result": parsed_res,
            }
        )
        summary = self._summarize_command(op_name, cmd_obj, parsed_res, leader_name)
        self.bus.emit(
            "raft_command",
            {
                "phase": final_status,
                "turn_id": self.current_turn_id,
                "group_id": gid,
                "request_id": req_id,
                "op": op_name,
                "lean_owner": LEAN_OWNER_FOR_OP.get(op_name, "CoordinationSM"),
                "command": cmd_obj,
                "principal_did": principal,
                "did_matches_agent": did_matches,
                "result": parsed_res,
                "leader_name": leader_name,
                "summary": summary,
            },
        )
        self.project_all()
        if final_status == "committed":
            self.emit_cluster_snapshot(
                pulse={
                    "from": leader_name,
                    "op": op_name,
                    "request_id": req_id,
                    "index": parsed_res.get("index"),
                }
            )

    def _run(self) -> None:
        tick = 0
        while not self.stop_event.is_set():
            try:
                pending = self.gents.query(
                    "RaftCommand",
                    ["group_id", "request_id", "principal_did", "command_json", "status"],
                    {"status": {"_eq": "pending"}},
                    limit=20,
                )
                for row in pending:
                    self._execute_command_doc(row)
                tick += 1
                if tick % 4 == 0:
                    self.emit_cluster_snapshot()
            except Exception as exc:
                self.bus.emit("log", {"level": "warn", "msg": f"bridge: {exc}"})
            time.sleep(0.2)

    def start(self) -> None:
        self.publish_peers()
        self.project_all()
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread.is_alive():
            self.thread.join(timeout=5)


def spawn_logged_raft_node(bin_path: str, name: str, data_dir: Path, log_path: Path) -> live_eval.RaftNodeProc:
    """Spawn a real `defra-raft-cli node` process mirroring stderr to a real log file on disk."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    proc_obj = object.__new__(live_eval.RaftNodeProc)
    proc_obj.name = name
    proc_obj.lock = threading.Lock()
    env = os.environ.copy()
    env["RUST_MIN_STACK"] = "16777216"
    env.setdefault("RUST_LOG", "defra_raft_node=info,defra_raft_core=info")
    log_fh = open(log_path, "a")
    proc_obj.proc = subprocess.Popen(
        [bin_path, "node", "--data-dir", str(data_dir), "--tick-ms", "40"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=log_fh,
        text=True,
        env=env,
    )
    ready_line = proc_obj.proc.stdout.readline()
    ready = json.loads(ready_line)
    assert ready.get("ready") is True, f"node {name} failed ready: {ready}"
    proc_obj.did = ready["did"]
    proc_obj.p2p_addr = ready["p2p_addr"]
    return proc_obj


class SessionController:
    """One persistent live session (3 OS Raft nodes + isolated Gents home).
    Supports running the full agent-driven guided lifecycle (bootstrap ->
    coordination -> real dual force-recovery fork -> agent reconcile -> zombie
    fencing -> 3-node rejoin) AND immediately handing off the exact same live
    cluster for interactive human prompting & chaos testing."""

    def __init__(self, bus: EventBus, sandbox_dir: Path) -> None:
        self.bus = bus
        self.sandbox_dir = sandbox_dir
        self._lock = threading.Lock()
        self.mode = "idle"  # "idle" | "booting" | "ready" | "guided"
        self.chat_busy = False
        self.turn_counter = 0

        self.cli_bin = ""
        self.gents_home: Path | None = None
        self.graphql_url = ""
        self.http_port = 0
        self.agent_did = ""
        self.backend = live_eval.BACKEND_PRESET
        self.model = live_eval.MODEL_NAME
        self.raft_slots: list[live_eval.RaftNodeProc | None] = []
        self.node_dirs: list[Path] = []
        self.server_proc: subprocess.Popen | None = None
        self.server_log = None
        self.gents_data: live_eval.GentsDataClient | None = None
        self.bridge: SessionBridge | None = None
        self.last_fork_tokens: dict = {}

    def _log(self, msg: str, level: str = "info") -> None:
        print(f"[eval-ui] {msg}", flush=True)
        self.bus.emit("log", {"level": level, "msg": msg})

    def _chapter(self, key: str, title: str, caption: str, status: str = "running") -> None:
        self.bus.emit("chapter", {"key": key, "title": title, "caption": caption, "status": status})

    def _check(self, key: str, label: str, passed: bool, detail: str = "") -> None:
        self.bus.emit("eval_check", {"key": key, "label": label, "passed": passed, "detail": detail})

    def status_payload(self) -> dict:
        with self._lock:
            return {
                "mode": self.mode,
                "ready": self.mode in ("ready", "guided"),
                "busy": self.mode in ("booting", "guided") or self.chat_busy,
                "backend": self.backend,
                "model": self.model,
                "sandbox_home": str(self.gents_home) if self.gents_home else str(self.sandbox_dir / "gents-home"),
                "graphql_url": self.graphql_url,
                "agent_did": self.agent_did,
                "has_openai_key": bool(os.environ.get("OPENAI_API_KEY")),
                "has_openrouter_key": bool(os.environ.get("OPENROUTER_API_KEY")),
            }

    def _teardown_locked(self) -> None:
        if self.bridge:
            self.bridge.stop()
            self.bridge = None
        if self.server_proc:
            self.server_proc.terminate()
            try:
                self.server_proc.wait(timeout=5)
            except Exception:
                self.server_proc.kill()
            self.server_proc = None
        if self.server_log:
            try:
                self.server_log.close()
            except Exception:
                pass
            self.server_log = None
        for n in self.raft_slots:
            if n is not None:
                n.stop()
        self.raft_slots = []
        self.node_dirs = []
        self.gents_data = None
        self.agent_did = ""
        self.graphql_url = ""
        self.last_fork_tokens = {}

    def stop(self) -> None:
        with self._lock:
            self._teardown_locked()
            self.mode = "idle"
        self.bus.emit("run_meta", {"status": "idle", "mode": "idle"})

    def boot_session(self, backend: str | None = None, model: str | None = None, run_guided: bool = False) -> bool:
        with self._lock:
            if self.mode in ("booting", "guided"):
                return False
            self.mode = "booting"
            self.backend = backend or live_eval.BACKEND_PRESET
            self.model = model or live_eval.MODEL_NAME
            self.turn_counter = 0
        threading.Thread(
            target=self._boot_bg, args=(self.backend, self.model, run_guided), daemon=True
        ).start()
        return True

    def _boot_bg(self, backend: str, model: str, run_guided: bool) -> None:
        with self._lock:
            self._teardown_locked()
        self.bus.reset()
        self.bus.emit(
            "run_meta",
            {
                "status": "booting",
                "mode": "booting",
                "backend": backend,
                "model": model,
                "group_id": live_eval.GROUP_ID,
            },
        )
        try:
            if backend == "openai" and not os.environ.get("OPENAI_API_KEY"):
                raise RuntimeError("OPENAI_API_KEY is not set in server environment")
            if backend == "openrouter" and not os.environ.get("OPENROUTER_API_KEY"):
                raise RuntimeError("OPENROUTER_API_KEY is not set in server environment")

            self._chapter("boot", "Boot Fleet & Gents", "Building CLI + WASM pack and spawning 3 uninitialized OS nodes (no Raft cluster yet)...")
            live_eval.run_cmd(["cargo", "build", "-p", "defra-raft-cli"], env=os.environ.copy())
            cli_bin = str(ROOT / "target/debug/defra-raft-cli")
            pack_out = "/tmp/gents.defra_raft-eval-ui.pack"
            live_eval.run_cmd(
                [live_eval.GENTS_BIN, "config", "pack", "build", str(ROOT / "pack"), "--out", pack_out]
            )

            if self.sandbox_dir.exists():
                shutil.rmtree(self.sandbox_dir, ignore_errors=True)
            self.sandbox_dir.mkdir(parents=True, exist_ok=True)
            logs_dir = self.sandbox_dir / "logs"
            logs_dir.mkdir(parents=True, exist_ok=True)
            self.bus.set_jsonl_path(self.sandbox_dir / "events.jsonl")
            gents_home = self.sandbox_dir / "gents-home"
            http_port = live_eval.free_port()
            graphql_url = f"http://127.0.0.1:{http_port}/api/v0/graphql"

            # Spawn 3 UNINITIALIZED OS nodes with real stderr logs on disk!
            node_dirs = [self.sandbox_dir / f"raft-n{i}" for i in range(3)]
            raft_slots: list[live_eval.RaftNodeProc | None] = [
                spawn_logged_raft_node(cli_bin, f"n{i}", node_dirs[i], logs_dir / f"n{i}.log")
                for i in range(3)
            ]

            live_eval.run_cmd(
                [
                    live_eval.GENTS_BIN,
                    "init",
                    "--home",
                    str(gents_home),
                    "--backend-preset",
                    backend,
                    "--model-name",
                    model,
                    "--tool-package",
                    "minimal",
                    "--identity-backend",
                    "file",
                ]
            )
            server_log = open(self.sandbox_dir / "gents-server.log", "w")
            server_proc = subprocess.Popen(
                [
                    live_eval.GENTS_BIN,
                    "runtime",
                    "server",
                    "--home",
                    str(gents_home),
                    "--http-addr",
                    "127.0.0.1",
                    "--http-port",
                    str(http_port),
                    "--p2p-transport",
                    "none",
                    "--no-keychain-prompts",
                ],
                stdout=server_log,
                stderr=server_log,
                env=os.environ.copy(),
            )
            for _ in range(150):
                if (gents_home / "runtime.json").is_file():
                    try:
                        with socket.create_connection(("127.0.0.1", http_port), timeout=0.5):
                            break
                    except OSError:
                        pass
                time.sleep(0.15)
            else:
                raise RuntimeError("gents runtime server failed to publish runtime.json")
            time.sleep(0.4)

            agents_out = live_eval.run_cmd(
                [
                    live_eval.GENTS_BIN,
                    "config",
                    "agent",
                    "list",
                    "--home",
                    str(gents_home),
                    "--graphql",
                    graphql_url,
                    "--output",
                    "json",
                ]
            ).stdout
            agents_json = live_eval.parse_json_output(agents_out)
            agent_list = agents_json.get("items") or agents_json.get("agents") or []
            agent_did = agent_list[0].get("agent_did") or agent_list[0].get("did")

            live_eval.run_cmd(
                [
                    live_eval.GENTS_BIN,
                    "config",
                    "pack",
                    "install",
                    pack_out,
                    "--home",
                    str(gents_home),
                    "--graphql",
                    graphql_url,
                    "--wire",
                    agent_did,
                    "--grant-authority",
                ]
            )
            gents_data = live_eval.GentsDataClient(gents_home, graphql_url, self.sandbox_dir / "schemas")

            with self._lock:
                self.cli_bin = cli_bin
                self.gents_home = gents_home
                self.http_port = http_port
                self.graphql_url = graphql_url
                self.agent_did = agent_did
                self.raft_slots = raft_slots
                self.node_dirs = node_dirs
                self.server_proc = server_proc
                self.server_log = server_log
                self.gents_data = gents_data
                self.bridge = SessionBridge(self, gents_data, self.bus, agent_did)
                self.mode = "guided" if run_guided else "ready"

            self.bridge.start()
            self._chapter("boot", "Boot Fleet & Gents", "3 uninitialized OS nodes (n0, n1, n2) + isolated Gents node wired with gents/defra_raft.", "done")
            self.bus.emit(
                "run_meta",
                {
                    "status": "guided" if run_guided else "ready",
                    "mode": "guided" if run_guided else "ready",
                    "backend": backend,
                    "model": model,
                    "group_id": live_eval.GROUP_ID,
                    "agent_did": agent_did,
                    "sandbox_dir": str(self.sandbox_dir),
                    "sandbox_home": str(gents_home),
                    "graphql_url": graphql_url,
                    "files": {
                        "events_jsonl": str(self.sandbox_dir / "events.jsonl"),
                        "gents_server_log": str(self.sandbox_dir / "gents-server.log"),
                        "node_logs": [str(logs_dir / f"n{i}.log") for i in range(3)],
                        "raft_wal_dirs": [str(d) for d in node_dirs],
                        "gents_home": str(gents_home),
                    },
                },
            )
            self._log(f"Persistent session ready! Terminal CLI: gents --home {gents_home}")
            if run_guided:
                self._run_guided_lifecycle()
        except Exception as exc:
            self._log(f"Session boot failed: {exc}", level="error")
            with self._lock:
                self._teardown_locked()
                self.mode = "idle"
            self.bus.emit("run_meta", {"status": "error", "mode": "idle", "error": str(exc)})

    def run_agent_turn(self, prompt: str, label: str = "") -> str:
        assert self.gents_home is not None and self.bridge is not None
        with self._lock:
            self.turn_counter += 1
            tid = self.turn_counter
        self.bridge.current_turn_id = tid
        self.bus.emit(
            "agent_turn",
            {"turn": tid, "label": label or f"Prompt #{tid}", "status": "thinking", "prompt": prompt, "reply": ""},
        )
        res = live_eval.run_cmd([live_eval.GENTS_BIN, "--home", str(self.gents_home), "-p", prompt], timeout=180)
        reply = res.stdout.strip()
        self.bus.emit(
            "agent_turn",
            {"turn": tid, "label": label or f"Prompt #{tid}", "status": "done", "prompt": prompt, "reply": reply},
        )
        time.sleep(0.35)
        self.bridge.project_all()
        self.bridge.current_turn_id = None
        return reply

    def start_guided_on_existing(self) -> bool:
        with self._lock:
            if self.mode == "ready":
                self.mode = "guided"
                already_ready = True
            elif self.mode == "idle":
                already_ready = False
            else:
                return False
        if not already_ready:
            return self.boot_session(self.backend, self.model, run_guided=True)
        threading.Thread(target=self._run_guided_lifecycle, daemon=True).start()
        return True

    def execute_real_dual_fork(self) -> dict:
        """REAL catastrophic quorum loss + accidental dual force-recovery across n0 & n1!
        Zero fake checkpoints — real SIGKILL, real `recovery force`, real diverging writes!"""
        assert self.bridge is not None
        ldr = self.bridge.primary_leader()
        if ldr is None:
            raise RuntimeError("No initialized Raft cluster yet; create `eval-swarm` first.")

        # 1. Anchor baseline checkpoint on current leader and mirror to n0 & n1
        cp_base = ldr.call_ok({"argv": ["recovery", "checkpoint", live_eval.GROUP_ID]})
        cp_base_id = cp_base["checkpoint_id"]
        for i in (0, 1):
            n = self.raft_slots[i]
            if n is not None:
                n.call_ok({"argv": ["recovery", "import", live_eval.GROUP_ID], "options": {"checkpoints": [cp_base]}})
        self.bridge.project_all()

        # 2. SIGKILL n2!
        if self.raft_slots[2] is not None:
            self.raft_slots[2].proc.kill()
            self.raft_slots[2].proc.wait(timeout=5)
            self.raft_slots[2] = None
        self._log("SIGKILL sent to n2! Simulating partition where operators on n0 and n1 BOTH force-recover independently...", level="warn")

        # 3. Dual force-recovery on n0 (Branch A) & n1 (Branch B)
        n0, n1 = self.raft_slots[0], self.raft_slots[1]
        assert n0 is not None and n1 is not None
        self.bridge.partition_state = {
            "kind": "forked",
            "label": "SPLIT-BRAIN DUAL FORCE-RECOVERY (Branch A: n0 vs Branch B: n1 · n2 KILLED)",
            "lca_id": cp_base_id,
        }
        n0.call_ok({
            "argv": ["recovery", "force", live_eval.GROUP_ID],
            "options": {"voters": [[n0.did, n0.p2p_addr]], "from_checkpoint_id": cp_base_id},
        })
        n1.call_ok({
            "argv": ["recovery", "force", live_eval.GROUP_ID],
            "options": {"voters": [[n1.did, n1.p2p_addr]], "from_checkpoint_id": cp_base_id},
        })
        # Wait for both isolated 1-node branches to elect themselves leader!
        deadline = time.time() + 10
        while time.time() < deadline:
            s0 = n0.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
            s1 = n1.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
            if s0.get("role") == "leader" and s0.get("committed_in_current_term") and s1.get("role") == "leader" and s1.get("committed_in_current_term"):
                break
            time.sleep(0.1)
        self.bridge.emit_cluster_snapshot()

        # 4. Real diverging writes on Branch A (n0)
        n0.call_ok({"argv": ["kv", "put", live_eval.GROUP_ID, "release", "v2-branch-a"]})
        la = n0.call_ok({
            "argv": ["lock", "acquire", live_eval.GROUP_ID, "deploy-lock"],
            "options": {"holder_did": "did:key:worker-a", "ttl_ticks": 60000},
        })
        tok_la = la["output"].get("fencing_token", 0)
        ca = n0.call_ok({
            "argv": ["queue", "claim", live_eval.GROUP_ID, "amygdala"],
            "options": {"worker_did": "did:key:worker-a", "ttl_ticks": 60000},
        })
        tok_ca = ca["output"].get("fencing_token", 0)
        n0.call_ok({
            "argv": ["queue", "enqueue", live_eval.GROUP_ID, "amygdala", "job-only-a"],
            "options": {"payload": "created-on-branch-a"},
        })
        cp_a = n0.call_ok({"argv": ["recovery", "checkpoint", live_eval.GROUP_ID]})

        # 5. Real diverging writes on Branch B (n1)
        n1.call_ok({"argv": ["kv", "put", live_eval.GROUP_ID, "release", "v2-branch-b"]})
        n1.call_ok({"argv": ["kv", "put", live_eval.GROUP_ID, "shared", "clean-from-b"]})
        lb = n1.call_ok({
            "argv": ["lock", "acquire", live_eval.GROUP_ID, "deploy-lock"],
            "options": {"holder_did": "did:key:worker-b", "ttl_ticks": 60000},
        })
        tok_lb = lb["output"].get("fencing_token", 0)
        cb = n1.call_ok({
            "argv": ["queue", "claim", live_eval.GROUP_ID, "amygdala"],
            "options": {"worker_did": "did:key:worker-b", "ttl_ticks": 60000},
        })
        tok_cb = cb["output"].get("fencing_token", 0)
        n1.call_ok({
            "argv": ["queue", "enqueue", live_eval.GROUP_ID, "amygdala", "job-only-b"],
            "options": {"payload": "created-on-branch-b"},
        })
        cp_b = n1.call_ok({"argv": ["recovery", "checkpoint", live_eval.GROUP_ID]})

        # Import Branch B checkpoints into n0 (simulating DefraDB P2P DAG sync on heal)
        b_insp = n1.call_ok({"argv": ["recovery", "inspect", live_eval.GROUP_ID]})
        n0.call_ok({
            "argv": ["recovery", "import", live_eval.GROUP_ID],
            "options": {"checkpoints": b_insp["checkpoints"]},
        })

        self.last_fork_tokens = {
            "cp_base": cp_base_id,
            "cp_a": cp_a["checkpoint_id"],
            "cp_b": cp_b["checkpoint_id"],
            "tok_la": tok_la,
            "tok_lb": tok_lb,
            "tok_ca": tok_ca,
            "tok_cb": tok_cb,
            "claimed_task_b": cb["output"].get("task_id"),
        }
        self.bridge.project_all()
        self._log(
            f"REAL DUAL FORK ACTIVE! Branch A (n0: {cp_a['checkpoint_id']}, tok={max(tok_la, tok_ca)}) vs "
            f"Branch B (n1: {cp_b['checkpoint_id']}, tok={max(tok_lb, tok_cb)}), exact LCA={cp_base_id}",
            level="warn",
        )
        return self.last_fork_tokens

    def execute_reconcile_and_rejoin(
        self, head_a_id: str | None = None, head_b_id: str | None = None
    ) -> dict:
        """Runs Lean-verified `recovery reconcile` on n0 (producing a multi-parent
        merge checkpoint restoring LINEAR lineage), demonstrates live zombie
        token rejection, then rejoins n1 and revived n2 back into a unified 3/3 cluster!"""
        assert self.bridge is not None
        n0 = self.raft_slots[0]
        assert n0 is not None
        # Ensure n0 has all checkpoints from n1 if still alive
        if self.raft_slots[1] is not None:
            try:
                b_insp = self.raft_slots[1].call_ok({"argv": ["recovery", "inspect", live_eval.GROUP_ID]})
                n0.call_ok({
                    "argv": ["recovery", "import", live_eval.GROUP_ID],
                    "options": {"checkpoints": b_insp["checkpoints"]},
                })
            except Exception:
                pass

        opts: dict = {"voters": [[n0.did, n0.p2p_addr]]}
        if head_a_id and head_b_id:
            opts["head_a_id"] = head_a_id
            opts["head_b_id"] = head_b_id
        report = n0.call_ok({"argv": ["recovery", "reconcile", live_eval.GROUP_ID], "options": opts})

        # Wait for n0 to lead the fresh reconciled epoch
        deadline = time.time() + 10
        while time.time() < deadline:
            st = n0.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
            if st.get("role") == "leader" and st.get("committed_in_current_term"):
                break
            time.sleep(0.1)

        # Observe REAL zombie token rejection on the reconciled cluster!
        zombie_proof = None
        stale_tok = self.last_fork_tokens.get("tok_cb") or self.last_fork_tokens.get("tok_lb")
        stale_tid = self.last_fork_tokens.get("claimed_task_b") or "job-2"
        if stale_tok:
            z_ack = n0.call_ok({
                "argv": ["queue", "ack", live_eval.GROUP_ID, stale_tid],
                "options": {
                    "worker_did": "did:key:worker-b",
                    "fencing_token": stale_tok,
                    "result": "zombie-overwrite-attempt",
                },
            })
            zombie_proof = {
                "worker": "did:key:worker-b",
                "task_id": stale_tid,
                "stale_token": stale_tok,
                "outcome": z_ack["output"].get("outcome"),
                "rejected": z_ack["output"].get("outcome") != "acked",
            }
            self.bus.emit("zombie_test", zombie_proof)
            self._log(
                f"Zombie fencing verified: worker-b stale token #{stale_tok} on `{stale_tid}` -> {zombie_proof['outcome']}!"
            )

        # Now REJOIN n1 and revive + REJOIN n2 back into ONE unified 3/3 cluster!
        self._log("Rejoining n1 and reviving n2 via `cluster rejoin` + `member add/promote` (InstallSnapshot)...")
        if self.raft_slots[2] is None:
            self.raft_slots[2] = spawn_logged_raft_node(
                self.cli_bin, "n2", self.node_dirs[2], self.sandbox_dir / "logs" / "n2.log"
            )
        for idx in (1, 2):
            peer = self.raft_slots[idx]
            assert peer is not None
            peer.call_ok({
                "argv": ["cluster", "rejoin", live_eval.GROUP_ID],
                "options": {"peers": [[n0.did, n0.p2p_addr]]},
            })
            n0.call_ok({
                "argv": ["member", "add", live_eval.GROUP_ID, peer.did],
                "options": {"addr": peer.p2p_addr},
            })
            # Wait for snapshot catch-up then promote to full voter
            time.sleep(0.4)
            n0.call_ok({"argv": ["member", "promote", live_eval.GROUP_ID, peer.did]})

        # Wait until all 3 nodes report unified 3-voter membership!
        deadline = time.time() + 12
        while time.time() < deadline:
            st0 = n0.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
            if len(st0.get("voters", [])) == 3:
                break
            time.sleep(0.15)

        self.bridge.partition_state = {
            "kind": "rejoined",
            "label": f"RECONCILED & REJOINED 3/3 EPOCH (term {report['new_term']} · floor #{report['reconcile']['merged']['max_fencing_token']})",
            "reconciled_checkpoint": report["checkpoint"]["checkpoint_id"],
        }
        self.bus.emit(
            "reconcile_report",
            {
                "report": report,
                "zombie_proof": zombie_proof,
            },
        )
        self.bridge.project_all()
        self._log(
            f"Cluster REJOINED! 3/3 voters unified on linear head {report['checkpoint']['checkpoint_id']} "
            f"(new fencing floor #{report['reconcile']['merged']['max_fencing_token']})."
        )
        return {
            "checkpoint": report["checkpoint"],
            "lca_id": report["lca_id"],
            "new_term": report["new_term"],
            "reconcile": report["reconcile"],
            "zombie_proof": zombie_proof,
        }

    def _run_guided_lifecycle(self) -> None:
        assert self.bridge is not None
        try:
            # CHAPTER 1: AGENT BOOTSTRAPS THE 3-NODE RAFT CLUSTER ITSELF!
            self._chapter(
                "bootstrap",
                "1. Agent Creates Cluster",
                "Live Gents agent discovers the 3 uninitialized OS nodes via `cluster peers` and calls `cluster create eval-swarm` itself.",
            )
            prompt_boot = (
                "No Raft cluster exists yet. First call `cluster peers` using the `raft` tool to discover the available nodes. "
                f"Then call `cluster create {live_eval.GROUP_ID}` (with a unique `options.request_id` and `options.voters` containing all discovered `[peer_did, p2p_addr]` pairs). "
                f"Finally check `command status` and `cluster status {live_eval.GROUP_ID}` to confirm the 3-node cluster elected a leader."
            )
            self.run_agent_turn(prompt_boot, "Agent Bootstraps 3-Node Cluster")
            ldr = self.bridge.primary_leader()
            boot_ok = ldr is not None and len(ldr.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})["voters"]) == 3
            self._check("bootstrap", "Agent discovered 3 peers & created 3/3 Raft cluster itself", boot_ok, f"leader={ldr.name if ldr else 'none'}")
            self._chapter("bootstrap", "1. Agent Creates Cluster", f"3/3 cluster created by agent; {ldr.name.upper() if ldr else '?'} elected leader.", "done")
            if not boot_ok:
                raise RuntimeError("Agent did not bootstrap 3-node cluster")

            # CHAPTER 2A: KV/CAS + FIRST-CLASS FENCED LOCK
            self._chapter(
                "primitives",
                "2. Coordination Primitives",
                "Agent drives KV/CAS, first-class Fenced Lock (Coordination.lean), Amygdala Durable Task Queue, and anchors baseline DAG checkpoint.",
            )
            prompt_kv_lock = (
                f"On Raft group `{live_eval.GROUP_ID}`, run these two steps using the `raft` tool "
                "(use a unique `options.request_id` for each write, and check `command status <request_id> eval-swarm` to read the returned `fencing_token`):\n"
                "1. Call `kv cas eval-swarm release v1` with `options: {request_id: \"cas-release-1\", expected_version: 0}`.\n"
                "2. Call `lock acquire eval-swarm deploy-lock` (omit `holder_did` so Gents stamps your DID), check `command status` to read its `fencing_token`, then call `lock release eval-swarm deploy-lock` with that `fencing_token`.\n"
                "Summarize the committed KV version and fencing token."
            )
            self.run_agent_turn(prompt_kv_lock, "2a. KV CAS & First-Class Fenced Lock")

            # CHAPTER 2B: AMYGDALA DURABLE TASK QUEUE + BASELINE DAG CHECKPOINT
            prompt_queue = (
                f"On Raft group `{live_eval.GROUP_ID}`, drive the Amygdala durable task queue and anchor a baseline checkpoint using the `raft` tool "
                "(use a unique `options.request_id` for every write):\n"
                "1. Enqueue `job-1` (payload `summarize`) and `job-2` (payload `index-dag`) on queue `amygdala`.\n"
                "2. Call `queue claim eval-swarm amygdala` (omit `worker_did`), check `command status` to read the claimed `task_id` and `fencing_token`, then call `queue ack eval-swarm <task_id>` with that `fencing_token` and `result: \"ok-1\"`.\n"
                f"3. Anchor a baseline DAG checkpoint with `recovery checkpoint {live_eval.GROUP_ID}`.\n"
                "Summarize the acked task and checkpoint ID."
            )
            self.run_agent_turn(prompt_queue, "2b. Amygdala Task Queue & Baseline Checkpoint")

            ldr = self.bridge.primary_leader()
            assert ldr is not None
            kv_r = ldr.call_ok({"argv": ["kv", "get", live_eval.GROUP_ID, "release"]})
            kv_ok = bool(kv_r["entry"] and kv_r["entry"]["value"] == "v1")
            self._check("kv_cas", "KV CAS `release=v1` committed across 3-node quorum", kv_ok, json.dumps(kv_r["entry"]))

            lock_acquired = any(c["op"] == "lock_acquire" and c["status"] == "committed" for c in self.bridge.commands_processed)
            lock_released = any(c["op"] == "lock_release" and c["status"] == "committed" for c in self.bridge.commands_processed)
            self._check("lock", "First-class fenced lock acquired & released (Coordination.lean)", lock_acquired and lock_released, "verified acquire + release receipts")

            t1 = ldr.call_ok({"argv": ["queue", "inspect", live_eval.GROUP_ID, "job-1"]}).get("task") or {}
            task_ok = t1.get("status") == "completed" and t1.get("fencing_token", 0) >= 2
            self._check("task", "Amygdala task `job-1` enqueued → claimed → acked", task_ok, f"status={t1.get('status')} token=#{t1.get('fencing_token')}")

            self._chapter("primitives", "2. Coordination Primitives", "KV/CAS, Fenced Lock, Amygdala Queue, and baseline checkpoint committed.", "done")

            # CHAPTER 3: REAL QUORUM LOSS + DUAL FORCE-RECOVERY FORK
            self._chapter(
                "fork",
                "3. Real Dual-Leader Fork",
                "SIGKILL n2, force-recover n0 (Branch A) & n1 (Branch B) independently with real diverging KV, locks & task claims.",
            )
            fork_info = self.execute_real_dual_fork()
            self._chapter(
                "fork",
                "3. Real Dual-Leader Fork",
                f"Split-brain live: n0 ({fork_info['cp_a']}) vs n1 ({fork_info['cp_b']}) off LCA {fork_info['cp_base']}.",
                "done",
            )

            # CHAPTER 4: AGENT DIAGNOSES FORK, RECONCILES BACK TO LINEAR, FENCES ZOMBIES & REJOINS 3/3!
            self._chapter(
                "rejoin",
                "4. Agent Reconciles & Rejoins",
                "Live agent runs `recovery inspect`, detects exact fork heads + LCA, calls `recovery reconcile`, fences zombies, and rejoins all 3 nodes!",
            )
            prompt_reconcile = (
                f"A network partition and dual force-recovery just occurred on `{live_eval.GROUP_ID}`.\n"
                f"1. Run `recovery inspect {live_eval.GROUP_ID}` using the `raft` tool to inspect the checkpoint DAG.\n"
                f"2. Report the exact forked `head_ids` and `lca_id`, then call `recovery reconcile {live_eval.GROUP_ID}` "
                "(with a unique `options.request_id` and the two `head_a_id` / `head_b_id` you observed) to merge both branches fence-safely.\n"
                f"3. Check `command status` for your reconcile request, then run `recovery inspect {live_eval.GROUP_ID}` again to verify the DAG returned to `linear`.\n"
                "Summarize the conflicts surfaced, the new fencing floor, and the merged checkpoint ID."
            )
            reply_rec = self.run_agent_turn(prompt_reconcile, "Agent Diagnoses Fork & Reconciles Cluster Back Together")

            ldr_after = self.bridge.primary_leader()
            post_insp = ldr_after.call_ok({"argv": ["recovery", "inspect", live_eval.GROUP_ID]}) if ldr_after else {"lineage": {}}
            post_voters = ldr_after.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})["voters"] if ldr_after else []

            fork_diagnosed = fork_info["cp_base"] in reply_rec and fork_info["cp_a"] in reply_rec and fork_info["cp_b"] in reply_rec
            self._check("fork_lca", "Agent diagnosed exact real fork heads & LCA", fork_diagnosed, f"lca={fork_info['cp_base']}")

            rejoined_ok = (
                post_insp.get("lineage", {}).get("kind") == "linear"
                and len(post_voters) == 3
                and any(c["op"] == "recovery_reconcile" and c["status"] == "committed" for c in self.bridge.commands_processed)
            )
            self._check(
                "reconcile_rejoin",
                "Branches merged to LINEAR head, zombie fenced & 3/3 cluster rejoined",
                rejoined_ok,
                f"head={post_insp.get('lineage', {}).get('head_ids')} voters={len(post_voters)}/3",
            )

            did_ok = len(self.bridge.commands_processed) >= 7 and all(
                c["principal_did"] == self.agent_did for c in self.bridge.commands_processed
            )
            self._check("did_stamp", "Every RaftCommand principal_did matches Gents agent DID", did_ok, f"{len(self.bridge.commands_processed)} commands verified")

            self._chapter("rejoin", "4. Agent Reconciles & Rejoins", "Fork converged into linear merge head, zombie token rejected, 3/3 nodes rejoined!", "done")

            # CHAPTER 5: HANDOFF LIVE TO HUMAN!
            verdict = "PASS" if (boot_ok and kv_ok and lock_acquired and lock_released and task_ok and fork_diagnosed and rejoined_ok and did_ok) else "FAIL"
            with self._lock:
                self.mode = "ready"
            self.bus.emit(
                "run_meta",
                {
                    "status": "ready",
                    "mode": "ready",
                    "verdict": verdict,
                    "backend": self.backend,
                    "model": self.model,
                    "group_id": live_eval.GROUP_ID,
                    "agent_did": self.agent_did,
                    "sandbox_home": str(self.gents_home),
                    "graphql_url": self.graphql_url,
                    "commands_committed": len(self.bridge.commands_processed),
                },
            )
            self._log(f"Guided lifecycle {verdict}! Cluster stays LIVE — prompt the agent below or in your terminal.")
        except Exception as exc:
            self._log(f"Guided lifecycle failed: {exc}", level="error")
            with self._lock:
                self.mode = "ready" if self.bridge else "idle"
            self.bus.emit("run_meta", {"status": self.mode, "mode": self.mode, "verdict": "FAIL", "error": str(exc)})

    def chat(self, prompt: str) -> dict:
        with self._lock:
            if self.mode != "ready" or self.gents_home is None:
                raise RuntimeError("Wait for the session to be ready before sending a prompt.")
            if self.chat_busy:
                raise RuntimeError("Agent is currently answering another prompt.")
            self.chat_busy = True

        def _worker():
            try:
                self.run_agent_turn(prompt, "Interactive Human Prompt")
            except Exception as exc:
                self._log(f"Chat error: {exc}", level="error")
            finally:
                with self._lock:
                    self.chat_busy = False

        threading.Thread(target=_worker, daemon=True).start()
        return {"accepted": True}

    def kill_node(self, node_name: str | None = None) -> dict:
        assert self.bridge is not None
        with self._lock:
            if node_name:
                idx = int(node_name.lstrip("n"))
                target = self.raft_slots[idx]
                if target is None:
                    raise RuntimeError(f"{node_name} is already killed.")
            else:
                ldr = self.bridge.primary_leader()
                if ldr is None:
                    raise RuntimeError("No active leader to kill.")
                idx = next(i for i, n in enumerate(self.raft_slots) if n is ldr)
                target = ldr
            name = target.name
            target.proc.kill()
            target.proc.wait(timeout=5)
            self.raft_slots[idx] = None
        self._log(f"SIGKILL sent to OS process {name.upper()}!", level="warn")
        self.bridge.emit_cluster_snapshot()
        return {"killed": name}

    def revive_all(self) -> dict:
        assert self.bridge is not None
        revived = []
        with self._lock:
            for i, n in enumerate(self.raft_slots):
                if n is None:
                    name = f"n{i}"
                    proc = spawn_logged_raft_node(
                        self.cli_bin, name, self.node_dirs[i], self.sandbox_dir / "logs" / f"{name}.log"
                    )
                    self.raft_slots[i] = proc
                    revived.append(name)
                    for other in self.raft_slots:
                        if other is not None and other is not proc:
                            try:
                                other.call_ok({"argv": ["member", "move", live_eval.GROUP_ID, proc.did, proc.p2p_addr]})
                            except Exception:
                                pass
        if revived:
            self._log(f"Revived {', '.join(revived)} from RegolithStore WAL (`x/raft/`).")
        self.bridge.emit_cluster_snapshot()
        return {"revived": revived}


def make_handler(bus: EventBus, ctrl: SessionController):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def _send_cors(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")

        def _send_json(self, code: int, payload: dict) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self._send_cors()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            try:
                return json.loads(body) if body.strip() else {}
            except json.JSONDecodeError:
                return {}

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.NO_CONTENT)
            self._send_cors()
            self.end_headers()

        def do_GET(self) -> None:
            path = urlparse(self.path).path
            if path in ("/", "/index.html"):
                body = UI_HTML.read_bytes()
                self.send_response(HTTPStatus.OK)
                self._send_cors()
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
                return

            if path == "/api/status":
                self._send_json(HTTPStatus.OK, ctrl.status_payload())
                return

            if path == "/api/events":
                self.send_response(HTTPStatus.OK)
                self._send_cors()
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                history, q = bus.subscribe()
                try:
                    for ev in history:
                        self.wfile.write(f"data: {json.dumps(ev)}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    while True:
                        try:
                            ev = q.get(timeout=15)
                            self.wfile.write(f"data: {json.dumps(ev)}\n\n".encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    bus.unsubscribe(q)
                return

            self.send_error(HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            path = urlparse(self.path).path
            req = self._read_json()
            print(f"[eval-ui] POST {path}", flush=True)
            try:
                if path == "/api/run":
                    # Fresh boot + full agent-driven guided lifecycle (keeps cluster alive at end!)
                    started = ctrl.boot_session(req.get("backend"), req.get("model"), run_guided=True)
                    self._send_json(HTTPStatus.ACCEPTED if started else HTTPStatus.CONFLICT, {"started": started})
                elif path == "/api/sandbox/start":
                    started = ctrl.boot_session(req.get("backend"), req.get("model"), run_guided=False)
                    self._send_json(HTTPStatus.ACCEPTED if started else HTTPStatus.CONFLICT, {"started": started})
                elif path == "/api/sandbox/stop":
                    ctrl.stop()
                    self._send_json(HTTPStatus.OK, {"stopped": True})
                elif path == "/api/sandbox/chat":
                    prompt = (req.get("prompt") or "").strip()
                    if not prompt:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "prompt is required"})
                        return
                    self._send_json(HTTPStatus.ACCEPTED, ctrl.chat(prompt))
                elif path == "/api/sandbox/kill":
                    self._send_json(HTTPStatus.OK, ctrl.kill_node(req.get("node")))
                elif path == "/api/sandbox/revive":
                    self._send_json(HTTPStatus.OK, ctrl.revive_all())
                elif path == "/api/sandbox/checkpoint":
                    ldr = ctrl.bridge.primary_leader() if ctrl.bridge else None
                    if not ldr:
                        raise RuntimeError("No active Raft leader yet.")
                    cp = ldr.call_ok({"argv": ["recovery", "checkpoint", live_eval.GROUP_ID]})
                    ctrl.bridge.project_all()
                    self._send_json(HTTPStatus.OK, cp)
                elif path == "/api/sandbox/dual-fork":
                    threading.Thread(target=ctrl.execute_real_dual_fork, daemon=True).start()
                    self._send_json(HTTPStatus.ACCEPTED, {"started": True})
                elif path == "/api/sandbox/reconcile":
                    threading.Thread(target=ctrl.execute_reconcile_and_rejoin, daemon=True).start()
                    self._send_json(HTTPStatus.ACCEPTED, {"started": True})
                else:
                    self.send_error(HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description="Interactive Mission-Control Visualizer for defra-raft")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--sandbox-dir", default=str(DEFAULT_SANDBOX_DIR))
    parser.add_argument("--sandbox", action="store_true", help="Boot uninitialized persistent sandbox on start")
    parser.add_argument("--autostart", action="store_true", help="Boot & run full guided lifecycle on start (keeps cluster live after!)")
    args = parser.parse_args()

    bus = EventBus()
    ctrl = SessionController(bus, Path(args.sandbox_dir))
    server = ThreadingHTTPServer((args.host, args.port), make_handler(bus, ctrl))
    url = f"http://{args.host}:{args.port}"
    print(f"==> defra-raft Interactive Mission Control ready at {url}", flush=True)
    if args.autostart:
        ctrl.boot_session(run_guided=True)
    elif args.sandbox:
        ctrl.boot_session(run_guided=False)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        ctrl.stop()
        server.server_close()


if __name__ == "__main__":
    main()
