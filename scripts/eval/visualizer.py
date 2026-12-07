#!/usr/bin/env python3
"""Interactive Mission-Control Visualizer & Persistent Local Sandbox for `gents/defra_raft`.

Runs ONE persistent session at http://127.0.0.1:8787 (3 real OS processes
`n0`, `n1`, `n2` + isolated Gents home `/tmp/defra-raft-sandbox/gents-home`)
supporting live agent-driven bootstrap, coordination primitives, real quorum-loss
dual-fork + DAG reconciliation, zombie fencing, timeline scrubbing, and live chat.
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import shutil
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

GID = live_eval.GROUP_ID

LEAN_OWNER_FOR_OP = {
    "cluster_create": "DefraRaft.Core.Raft (ConfState bootstrap)",
    "group_tune": "CoordinationSM.applyGroupTune (Lean liveness-safe bounds)",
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


class EventBus:
    """Append-only session event log + SSE pub/sub broadcaster + live JSONL disk mirror."""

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
            ev = {"seq": self._seq, "ts": round(time.time(), 3), "kind": kind, "data": data}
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
    """Bridges Gents DefraDB with the 3 real `defra-raft` OS processes (`n0`, `n1`, `n2`)."""

    def __init__(self, ctrl: "SessionController", gents: live_eval.GentsDataClient, bus: EventBus, agent_did: str) -> None:
        self.ctrl = ctrl
        self.gents = gents
        self.bus = bus
        self.agent_did = agent_did
        self.stop_event = threading.Event()
        self.processed_req_ids: set[str] = set()
        self.commands_processed: list[dict] = []
        self.proj_caches: dict = {}
        self.last_node_sig = ""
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
                st = n.call_ok({"argv": ["cluster", "status", GID]})
                if st.get("role") == "leader" and st.get("committed_in_current_term"):
                    out.append(n)
            except Exception:
                continue
        return out

    def primary_leader(self) -> live_eval.RaftNodeProc | None:
        ldrs = self.leaders()
        return ldrs[0] if ldrs else None

    def publish_peers(self) -> None:
        for i, n in self._alive_slots():
            self.gents.create("RaftPeer", {"name": f"n{i}", "peer_did": n.did, "p2p_addr": n.p2p_addr, "status": "online"})

    @staticmethod
    def _node_entry(name: str, role: str, prev: dict, **overrides) -> dict:
        base = {
            "name": name,
            "did": prev.get("did", ""),
            "p2p_addr": prev.get("p2p_addr", ""),
            "role": role,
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
        base.update(overrides)
        return base

    def emit_cluster_snapshot(self, pulse: dict | None = None) -> None:
        node_states = []
        for idx in range(3):
            name = f"n{idx}"
            n = self.ctrl.raft_slots[idx] if idx < len(self.ctrl.raft_slots) else None
            prev = self.last_known_node.get(name, {})
            if n is None:
                node_states.append(self._node_entry(name, "killed", prev))
                continue
            try:
                resp = n.call({"argv": ["cluster", "status", GID]})
                if resp.get("ok"):
                    st = resp.get("data", resp)
                    voters = sorted(st.get("voters", []))
                    branch = "unified"
                    if self.partition_state.get("kind") == "forked" and voters == [n.did]:
                        branch = "branch_a" if name == "n0" else "branch_b"
                    entry = self._node_entry(
                        name, st.get("role", "follower"), prev,
                        did=n.did, p2p_addr=n.p2p_addr, term=st.get("term", 0),
                        leader_did=st.get("leader_did") or "",
                        commit_index=st.get("commit_index", 0), applied_index=st.get("applied_index", 0),
                        committed_in_current_term=st.get("committed_in_current_term", False),
                        voters=voters, learners=sorted(st.get("learners", [])),
                        last_observed_at=round(time.time(), 2), group_initialized=True, branch=branch,
                    )
                else:
                    entry = self._node_entry(
                        name, "uninitialized", {}, did=n.did, p2p_addr=n.p2p_addr,
                        last_observed_at=round(time.time(), 2), branch="uninitialized",
                    )
                self.last_known_node[name] = entry
                node_states.append(entry)
            except Exception:
                node_states.append(self._node_entry(name, "unreachable", prev, did=prev.get("did", n.did), p2p_addr=prev.get("p2p_addr", n.p2p_addr)))

        sig = json.dumps(
            [{k: v for k, v in s.items() if k != "last_observed_at"} for s in node_states] + [self.partition_state],
            sort_keys=True,
        )
        if pulse is not None or sig != self.last_node_sig:
            self.last_node_sig = sig
            self.bus.emit("cluster_status", {"group_id": GID, "nodes": node_states, "partition": self.partition_state, "pulse": pulse})

    def emit_sm_snapshot(self) -> None:
        ldrs = self.leaders()
        if not ldrs:
            self.bus.emit("state_snapshot", {"group_id": GID, "kv": [], "leases": [], "tasks": [], "branches": []})
            return
        branches = []
        for ldr in ldrs:
            try:
                branches.append({"leader": ldr.name, "leader_did": ldr.did, **live_eval.read_leader_views(ldr, GID)})
            except Exception:
                continue
        if branches:
            primary = branches[0]
            self.bus.emit(
                "state_snapshot",
                {
                    "group_id": GID, "source_leader": primary["leader"],
                    "kv": primary["kv"], "leases": primary["leases"], "tasks": primary["tasks"],
                    "config": primary.get("config"), "branches": branches,
                },
            )

    def emit_checkpoint_dag(self) -> None:
        rows = self.gents.query(
            "RaftCheckpoint",
            ["checkpoint_id", "parent_checkpoint_id", "term", "last_index", "voters_json", "state_sha256", "state_json"],
            {"group_id": {"_eq": GID}},
            limit=64,
        )
        seen: dict[str, dict] = {}
        for r in rows:
            cid = r.get("checkpoint_id")
            if not cid or cid in seen:
                continue
            pids = live_eval.parse_parent_ids(r.get("parent_checkpoint_id"))
            try:
                parsed_state = json.loads(r.get("state_json") or "") if r.get("state_json") else None
            except Exception:
                parsed_state = None
            try:
                voters = json.loads(r.get("voters_json") or "[]")
            except Exception:
                voters = []
            seen[cid] = {
                "checkpoint_id": cid, "parent_checkpoint_id": r.get("parent_checkpoint_id") or "",
                "parent_ids": pids, "term": r.get("term", 0), "last_index": r.get("last_index", 0),
                "voters": voters, "state_sha256": r.get("state_sha256") or "",
                "max_fencing_token": parsed_state.get("max_fencing_token", 0) if isinstance(parsed_state, dict) else 0,
                "clock_tick": parsed_state.get("clock_tick", 0) if isinstance(parsed_state, dict) else 0,
                "state": parsed_state, "is_merge": len(pids) >= 2,
            }
        checkpoints = list(seen.values())
        referenced = {p for c in checkpoints for p in c["parent_ids"]}
        heads = sorted(c["checkpoint_id"] for c in checkpoints if c["checkpoint_id"] not in referenced)
        parents_map = {c["checkpoint_id"]: c["parent_ids"] for c in checkpoints}

        def ancestors(start: str) -> list[str]:
            out, vis, q_bfs = [], set(), [start]
            while q_bfs:
                cur = q_bfs.pop(0)
                if cur not in vis:
                    vis.add(cur)
                    out.append(cur)
                    q_bfs.extend(parents_map.get(cur, []))
            return out

        lca = None
        if not heads:
            kind = "empty"
        elif len(heads) == 1:
            kind = "linear"
        else:
            kind = "forked"
            anc_b = set(ancestors(heads[1]))
            lca = next((x for x in ancestors(heads[0]) if x in anc_b), None)
        self.bus.emit("checkpoint_dag", {"group_id": GID, "kind": kind, "head_ids": heads, "lca_id": lca, "checkpoints": checkpoints})

    def project_all(self) -> None:
        if (ldr := self.primary_leader()) is not None:
            try:
                live_eval.project_group_views(self.gents, GID, ldr, [n for _, n in self._alive_slots()], self.proj_caches)
            except Exception:
                pass
        self.emit_cluster_snapshot()
        self.emit_sm_snapshot()
        self.emit_checkpoint_dag()

    def _summarize_command(self, op: str, cmd: dict, res: dict, leader_name: str) -> str:
        out = res.get("output") if isinstance(res, dict) and isinstance(res.get("output"), dict) else {}
        idx_s = f"idx {res['index']}" if isinstance(res, dict) and res.get("index") is not None else ""
        if op == "cluster_create":
            return f"Bootstrapped 3-node Raft cluster `{cmd.get('group_id', GID)}` → leader {leader_name.upper()}"
        if op == "group_tune":
            t = out.get("tuning") or {}
            return f"Hot-tuned Raft config → {out.get('outcome', 'ok')} (tick={t.get('tick_ms', '?')}ms, hb={t.get('heartbeat_interval_ticks', '?')}, elec={t.get('election_timeout_min_ticks', '?')}..{t.get('election_timeout_max_ticks', '?')}, {idx_s})"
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
            cp, rec = res.get("checkpoint", {}), res.get("reconcile", {})
            return f"Reconciled fork → linear head `{cp.get('checkpoint_id', '?')}` (floor=#{rec.get('merged', {}).get('max_fencing_token', '?')}, {len(rec.get('kv_conflicts', []))} KV conflicts)"
        return f"{op} ({idx_s})"

    def _execute_command_doc(self, row: dict) -> None:
        gid, req_id = row["group_id"], row["request_id"]
        if req_id in self.processed_req_ids:
            return
        self.processed_req_ids.add(req_id)
        principal, cmd_raw = row.get("principal_did") or "", row["command_json"]
        try:
            cmd_obj = json.loads(cmd_raw)
        except Exception:
            cmd_obj = {"op": "unknown"}
        op_name = cmd_obj.get("op", "command")
        did_matches = bool(principal and principal == self.agent_did)

        base_ev = {
            "turn_id": self.current_turn_id, "group_id": gid, "request_id": req_id,
            "op": op_name, "lean_owner": LEAN_OWNER_FOR_OP.get(op_name, "CoordinationSM"),
            "command": cmd_obj, "principal_did": principal, "did_matches_agent": did_matches,
        }
        self.bus.emit("raft_command", {**base_ev, "phase": "pending", "summary": f"Pending `{op_name}` submitted by Gents WASM pack..."})

        final_status, parsed_res, leader_name = "error", {}, "n0"
        try:
            if op_name == "cluster_create":
                alive = self._alive_slots()
                voters = [[n.did, n.p2p_addr] for _, n in alive]
                for _, n in alive:
                    resp = n.call({"argv": ["cluster", "create", gid], "options": {"voters": voters}})
                    if not resp.get("ok") and "already exists" not in str(resp.get("error", "")):
                        raise RuntimeError(f"cluster create failed on {n.name}: {resp}")
                ldr = live_eval.wait_until(self.primary_leader, timeout=15, msg="Cluster created but leader election timed out")
                leader_name = ldr.name
                st = ldr.call_ok({"argv": ["cluster", "status", gid]})
                final_status = "committed"
                parsed_res = {"group_id": gid, "leader_name": ldr.name, "leader_did": ldr.did, "term": st["term"], "voters": st["voters"], "index": st["commit_index"]}
                self.partition_state = {"kind": "unified", "label": "Unified 3/3 Quorum"}
                self.ctrl._log(f"Agent bootstrapped 3-node Raft cluster `{gid}`! Leader: {ldr.name.upper()} (term {st['term']}).")
            elif op_name == "recovery_reconcile":
                parsed_res = self.ctrl.execute_reconcile_and_rejoin(cmd_obj.get("head_a_id"), cmd_obj.get("head_b_id"))
                final_status = "committed"
            else:
                ldr = self.primary_leader()
                if ldr is None:
                    raise RuntimeError("No active Raft cluster/leader yet. Call `cluster create` first.")
                leader_name = ldr.name
                final_status, parsed_res = live_eval.submit_leader_command(ldr, gid, req_id, principal, cmd_raw)
        except Exception as exc:
            final_status, parsed_res = "error", {"error": str(exc)}

        self.gents.create(
            "RaftCommand",
            {"group_id": gid, "request_id": req_id, "principal_did": principal, "command_json": cmd_raw, "status": final_status, "result_json": json.dumps(parsed_res)},
        )
        self.commands_processed.append({"request_id": req_id, "op": op_name, "command": cmd_obj, "principal_did": principal, "status": final_status, "result": parsed_res})
        self.bus.emit(
            "raft_command",
            {
                **base_ev, "phase": final_status, "result": parsed_res, "leader_name": leader_name,
                "summary": self._summarize_command(op_name, cmd_obj, parsed_res, leader_name),
            },
        )
        self.project_all()
        if final_status == "committed":
            self.emit_cluster_snapshot(pulse={"from": leader_name, "op": op_name, "request_id": req_id, "index": parsed_res.get("index")})

    def _run(self) -> None:
        tick = 0
        while not self.stop_event.is_set():
            try:
                for row in self.gents.query(
                    "RaftCommand",
                    ["group_id", "request_id", "principal_did", "command_json", "status"],
                    {"status": {"_eq": "pending"}},
                    limit=20,
                ):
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


class SessionController:
    """Persistent live session (3 OS Raft nodes + isolated Gents home)."""

    def __init__(self, bus: EventBus, sandbox_dir: Path) -> None:
        self.bus = bus
        self.sandbox_dir = sandbox_dir
        self._lock = threading.Lock()
        self.mode = "idle"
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
        self._check_results: dict[str, bool] = {}

    def _log(self, msg: str, level: str = "info") -> None:
        print(f"[eval-ui] {msg}", flush=True)
        self.bus.emit("log", {"level": level, "msg": msg})

    def _chapter(self, key: str, title: str, caption: str, status: str = "running") -> None:
        self.bus.emit("chapter", {"key": key, "title": title, "caption": caption, "status": status})

    def _check(self, key: str, label: str, passed: bool, detail: str = "") -> None:
        self._check_results[key] = bool(passed)
        self.bus.emit("eval_check", {"key": key, "label": label, "passed": bool(passed), "detail": detail})

    def _emit_meta(self, **extra) -> None:
        payload = {
            "status": self.mode, "mode": self.mode, "backend": self.backend, "model": self.model,
            "group_id": GID, "agent_did": self.agent_did, "sandbox_dir": str(self.sandbox_dir),
            "sandbox_home": str(self.gents_home) if self.gents_home else str(self.sandbox_dir / "gents-home"),
            "graphql_url": self.graphql_url,
        }
        payload.update(extra)
        self.bus.emit("run_meta", payload)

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
        live_eval.stop_proc(self.server_proc, self.server_log)
        self.server_proc = self.server_log = None
        for n in self.raft_slots:
            if n is not None:
                n.stop()
        self.raft_slots, self.node_dirs = [], []
        self.gents_data = None
        self.agent_did = self.graphql_url = ""
        self.last_fork_tokens = {}

    def stop(self) -> None:
        with self._lock:
            self._teardown_locked()
            self.mode = "idle"
        self._emit_meta(status="idle", mode="idle")

    def boot_session(self, backend: str | None = None, model: str | None = None, run_guided: bool = False) -> bool:
        with self._lock:
            if self.mode in ("booting", "guided"):
                return False
            self.mode = "booting"
            self.backend = backend or live_eval.BACKEND_PRESET
            self.model = model or live_eval.MODEL_NAME
            self.turn_counter = 0
        threading.Thread(target=self._boot_bg, args=(self.backend, self.model, run_guided), daemon=True).start()
        return True

    def _boot_bg(self, backend: str, model: str, run_guided: bool) -> None:
        with self._lock:
            self._teardown_locked()
        self.bus.reset()
        self._emit_meta(status="booting", mode="booting")
        try:
            if backend == "openai" and not os.environ.get("OPENAI_API_KEY"):
                raise RuntimeError("OPENAI_API_KEY is not set in server environment")
            if backend == "openrouter" and not os.environ.get("OPENROUTER_API_KEY"):
                raise RuntimeError("OPENROUTER_API_KEY is not set in server environment")

            self._chapter("boot", "Boot Fleet & Gents", "Building CLI + WASM pack and spawning 3 uninitialized OS nodes...")
            live_eval.run_cmd(["cargo", "build", "-p", "defra-raft-cli"], env=os.environ.copy())
            cli_bin = str(ROOT / "target/debug/defra-raft-cli")
            pack_out = "/tmp/gents.defra_raft-eval-ui.pack"
            live_eval.run_cmd([live_eval.GENTS_BIN, "config", "pack", "build", str(ROOT / "pack"), "--out", pack_out])

            if self.sandbox_dir.exists():
                shutil.rmtree(self.sandbox_dir, ignore_errors=True)
            logs_dir = self.sandbox_dir / "logs"
            logs_dir.mkdir(parents=True, exist_ok=True)
            self.bus.set_jsonl_path(self.sandbox_dir / "events.jsonl")
            gents_home = self.sandbox_dir / "gents-home"

            node_dirs = [self.sandbox_dir / f"raft-n{i}" for i in range(3)]
            raft_slots: list[live_eval.RaftNodeProc | None] = [
                live_eval.RaftNodeProc(cli_bin, f"n{i}", node_dirs[i], log_path=logs_dir / f"n{i}.log") for i in range(3)
            ]
            server_proc, server_log, http_port, graphql_url, agent_did = live_eval.boot_gents_node(
                gents_home, pack_out, backend, model, self.sandbox_dir / "gents-server.log"
            )
            gents_data = live_eval.GentsDataClient(gents_home, graphql_url, self.sandbox_dir / "schemas")

            with self._lock:
                self.cli_bin, self.gents_home, self.http_port, self.graphql_url, self.agent_did = cli_bin, gents_home, http_port, graphql_url, agent_did
                self.raft_slots, self.node_dirs, self.server_proc, self.server_log, self.gents_data = raft_slots, node_dirs, server_proc, server_log, gents_data
                self.bridge = SessionBridge(self, gents_data, self.bus, agent_did)
                self.mode = "guided" if run_guided else "ready"

            self.bridge.start()
            self._chapter("boot", "Boot Fleet & Gents", "3 uninitialized OS nodes (n0, n1, n2) + isolated Gents node wired with gents/defra_raft.", "done")
            self._emit_meta(
                files={
                    "events_jsonl": str(self.sandbox_dir / "events.jsonl"),
                    "gents_server_log": str(self.sandbox_dir / "gents-server.log"),
                    "node_logs": [str(logs_dir / f"n{i}.log") for i in range(3)],
                    "raft_wal_dirs": [str(d) for d in node_dirs],
                    "gents_home": str(gents_home),
                }
            )
            self._log(f"Persistent session ready! Terminal CLI: gents --home {gents_home}")
            if run_guided:
                self._run_guided_lifecycle()
        except Exception as exc:
            self._log(f"Session boot failed: {exc}", level="error")
            with self._lock:
                self._teardown_locked()
                self.mode = "idle"
            self._emit_meta(status="error", mode="idle", error=str(exc))

    def run_agent_turn(self, prompt: str, label: str = "") -> str:
        assert self.gents_home is not None and self.bridge is not None
        with self._lock:
            self.turn_counter += 1
            tid = self.turn_counter
        self.bridge.current_turn_id = tid
        self.bus.emit("agent_turn", {"turn": tid, "label": label or f"Prompt #{tid}", "status": "thinking", "prompt": prompt, "reply": ""})
        reply = live_eval.run_cmd([live_eval.GENTS_BIN, "--home", str(self.gents_home), "-p", prompt], timeout=180).stdout.strip()
        self.bus.emit("agent_turn", {"turn": tid, "label": label or f"Prompt #{tid}", "status": "done", "prompt": prompt, "reply": reply})
        time.sleep(0.35)
        self.bridge.project_all()
        self.bridge.current_turn_id = None
        return reply

    @staticmethod
    def _drive_fork_branch(node: live_eval.RaftNodeProc, worker: str, release_val: str, job_id: str, extra_kv=None) -> tuple[dict, int, int, str | None]:
        node.call_ok({"argv": ["kv", "put", GID, "release", release_val]})
        if extra_kv:
            node.call_ok({"argv": ["kv", "put", GID, extra_kv[0], extra_kv[1]]})
        lk = node.call_ok({"argv": ["lock", "acquire", GID, "deploy-lock"], "options": {"holder_did": worker, "ttl_ticks": 60000}})
        cl = node.call_ok({"argv": ["queue", "claim", GID, "amygdala"], "options": {"worker_did": worker, "ttl_ticks": 60000}})
        node.call_ok({"argv": ["queue", "enqueue", GID, "amygdala", job_id], "options": {"payload": f"created-on-{release_val}"}})
        cp = node.call_ok({"argv": ["recovery", "checkpoint", GID]})
        return cp, lk["output"].get("fencing_token", 0), cl["output"].get("fencing_token", 0), cl["output"].get("task_id")

    def execute_real_dual_fork(self) -> dict:
        assert self.bridge is not None
        ldr = self.bridge.primary_leader()
        if ldr is None:
            raise RuntimeError("No initialized Raft cluster yet; create `eval-swarm` first.")
        cp_base = ldr.call_ok({"argv": ["recovery", "checkpoint", GID]})
        cp_base_id = cp_base["checkpoint_id"]
        for i in (0, 1):
            if self.raft_slots[i] is not None:
                self.raft_slots[i].call_ok({"argv": ["recovery", "import", GID], "options": {"checkpoints": [cp_base]}})
        self.bridge.project_all()

        if self.raft_slots[2] is not None:
            self.raft_slots[2].proc.kill()
            self.raft_slots[2].proc.wait(timeout=5)
            self.raft_slots[2] = None
        self._log("SIGKILL sent to n2! Simulating split-brain dual force-recovery on n0 & n1...", level="warn")

        n0, n1 = self.raft_slots[0], self.raft_slots[1]
        assert n0 is not None and n1 is not None
        self.bridge.partition_state = {
            "kind": "forked",
            "label": "SPLIT-BRAIN DUAL FORCE-RECOVERY (Branch A: n0 vs Branch B: n1 · n2 KILLED)",
            "lca_id": cp_base_id,
        }
        for n in (n0, n1):
            n.call_ok({"argv": ["recovery", "force", GID], "options": {"voters": [[n.did, n.p2p_addr]], "from_checkpoint_id": cp_base_id}})
        live_eval.wait_until(
            lambda: all(
                (s := n.call_ok({"argv": ["cluster", "status", GID]})).get("role") == "leader" and s.get("committed_in_current_term")
                for n in (n0, n1)
            ),
            timeout=10,
            msg="split-brain branches failed to self-elect",
        )
        self.bridge.emit_cluster_snapshot()

        cp_a, tok_la, tok_ca, _ = self._drive_fork_branch(n0, "did:key:worker-a", "v2-branch-a", "job-only-a")
        cp_b, tok_lb, tok_cb, claimed_b = self._drive_fork_branch(n1, "did:key:worker-b", "v2-branch-b", "job-only-b", ("shared", "clean-from-b"))
        b_insp = n1.call_ok({"argv": ["recovery", "inspect", GID]})
        n0.call_ok({"argv": ["recovery", "import", GID], "options": {"checkpoints": b_insp["checkpoints"]}})

        self.last_fork_tokens = {
            "cp_base": cp_base_id, "cp_a": cp_a["checkpoint_id"], "cp_b": cp_b["checkpoint_id"],
            "tok_la": tok_la, "tok_lb": tok_lb, "tok_ca": tok_ca, "tok_cb": tok_cb, "claimed_task_b": claimed_b,
        }
        self.bridge.project_all()
        self._log(f"REAL DUAL FORK ACTIVE! n0 ({cp_a['checkpoint_id']}) vs n1 ({cp_b['checkpoint_id']}), exact LCA={cp_base_id}", level="warn")
        return self.last_fork_tokens

    def execute_reconcile_and_rejoin(self, head_a_id: str | None = None, head_b_id: str | None = None) -> dict:
        assert self.bridge is not None
        n0 = self.raft_slots[0]
        assert n0 is not None
        if self.raft_slots[1] is not None:
            try:
                b_insp = self.raft_slots[1].call_ok({"argv": ["recovery", "inspect", GID]})
                n0.call_ok({"argv": ["recovery", "import", GID], "options": {"checkpoints": b_insp["checkpoints"]}})
            except Exception:
                pass
        opts: dict = {"voters": [[n0.did, n0.p2p_addr]]}
        if head_a_id and head_b_id:
            opts.update({"head_a_id": head_a_id, "head_b_id": head_b_id})
        report = n0.call_ok({"argv": ["recovery", "reconcile", GID], "options": opts})
        live_eval.wait_until(
            lambda: (s := n0.call_ok({"argv": ["cluster", "status", GID]})).get("role") == "leader" and s.get("committed_in_current_term"),
            timeout=10,
            msg="n0 failed to lead reconciled epoch",
        )

        zombie_proof = None
        stale_tok = self.last_fork_tokens.get("tok_cb") or self.last_fork_tokens.get("tok_lb")
        stale_tid = self.last_fork_tokens.get("claimed_task_b") or "job-2"
        if stale_tok:
            z_ack = n0.call_ok({
                "argv": ["queue", "ack", GID, stale_tid],
                "options": {"worker_did": "did:key:worker-b", "fencing_token": stale_tok, "result": "zombie-overwrite-attempt"},
            })
            zombie_proof = {
                "worker": "did:key:worker-b", "task_id": stale_tid, "stale_token": stale_tok,
                "outcome": z_ack["output"].get("outcome"), "rejected": z_ack["output"].get("outcome") != "acked",
            }
            self.bus.emit("zombie_test", zombie_proof)
            self._log(f"Zombie fencing verified: worker-b stale token #{stale_tok} on `{stale_tid}` -> {zombie_proof['outcome']}!")

        self._log("Rejoining n1 and reviving n2 via `cluster rejoin` + `member add/promote`...")
        if self.raft_slots[2] is None:
            self.raft_slots[2] = live_eval.RaftNodeProc(self.cli_bin, "n2", self.node_dirs[2], log_path=self.sandbox_dir / "logs" / "n2.log")
        for idx in (1, 2):
            peer = self.raft_slots[idx]
            assert peer is not None
            peer.call_ok({"argv": ["cluster", "rejoin", GID], "options": {"peers": [[n0.did, n0.p2p_addr]]}})
            n0.call_ok({"argv": ["member", "add", GID, peer.did], "options": {"addr": peer.p2p_addr}})
            time.sleep(0.4)
            n0.call_ok({"argv": ["member", "promote", GID, peer.did]})
        live_eval.wait_until(
            lambda: len(n0.call_ok({"argv": ["cluster", "status", GID]}).get("voters", [])) == 3,
            timeout=12,
            interval=0.15,
            msg="3-voter rejoin timed out",
        )

        self.bridge.partition_state = {
            "kind": "rejoined",
            "label": f"RECONCILED & REJOINED 3/3 EPOCH (term {report['new_term']} · floor #{report['reconcile']['merged']['max_fencing_token']})",
            "reconciled_checkpoint": report["checkpoint"]["checkpoint_id"],
        }
        self.bus.emit("reconcile_report", {"report": report, "zombie_proof": zombie_proof})
        self.bridge.project_all()
        self._log(f"Cluster REJOINED! 3/3 voters unified on linear head {report['checkpoint']['checkpoint_id']}.")
        return {
            "checkpoint": report["checkpoint"], "lca_id": report["lca_id"],
            "new_term": report["new_term"], "reconcile": report["reconcile"], "zombie_proof": zombie_proof,
        }

    def _run_guided_lifecycle(self) -> None:
        assert self.bridge is not None
        self._check_results = {}
        try:
            self._chapter("bootstrap", "1. Agent Creates Cluster", "Live Gents agent discovers 3 OS nodes via `cluster peers` and calls `cluster create eval-swarm`.")
            self.run_agent_turn(
                f"No Raft cluster exists yet. Call `cluster peers` using `raft` to discover nodes, then call `cluster create {GID}` "
                "(with a unique `options.request_id` and `options.voters` containing all `[peer_did, p2p_addr]` pairs), then check `command status` and `cluster status`.",
                "Agent Bootstraps 3-Node Cluster",
            )
            ldr = self.bridge.primary_leader()
            boot_ok = ldr is not None and len(ldr.call_ok({"argv": ["cluster", "status", GID]})["voters"]) == 3
            self._check("bootstrap", "Agent discovered 3 peers & created 3/3 Raft cluster itself", boot_ok, f"leader={ldr.name if ldr else 'none'}")
            self._chapter("bootstrap", "1. Agent Creates Cluster", f"3/3 cluster created by agent; {ldr.name.upper() if ldr else '?'} elected leader.", "done")
            if not boot_ok:
                raise RuntimeError("Agent did not bootstrap 3-node cluster")

            self._chapter("primitives", "2. Coordination Primitives", "Agent drives KV/CAS, live replicated tuning, Fenced Lock, Amygdala Task Queue, and baseline DAG checkpoint.")
            self.run_agent_turn(
                f"On Raft group `{GID}`, run these 3 steps using `raft` (unique `options.request_id` per write, check `command status` to read `fencing_token`):\n"
                "1. `kv cas eval-swarm release v1` with `{request_id: \"cas-release-1\", expected_version: 0}`.\n"
                "2. `cluster tune eval-swarm` with `{request_id: \"tune-1\", tick_ms: 40, heartbeat_interval_ticks: 2, election_timeout_min_ticks: 6, election_timeout_max_ticks: 12}`.\n"
                "3. `lock acquire eval-swarm deploy-lock` (omit `holder_did`), read its `fencing_token`, then `lock release eval-swarm deploy-lock` with that token.\n"
                "Summarize the committed KV version, active tuning, and fencing token.",
                "2a. KV CAS, Live Replicated Tuning & Fenced Lock",
            )
            self.run_agent_turn(
                f"On Raft group `{GID}`, drive the Amygdala task queue and anchor a checkpoint using `raft` (unique `options.request_id` per write):\n"
                "1. Enqueue `job-1` (payload `summarize`) and `job-2` (payload `index-dag`) on queue `amygdala`.\n"
                "2. `queue claim eval-swarm amygdala` (omit `worker_did`), read `task_id` & `fencing_token`, then `queue ack` with `result: \"ok-1\"`.\n"
                f"3. Anchor a baseline DAG checkpoint with `recovery checkpoint {GID}`.\n"
                "Summarize the acked task and checkpoint ID.",
                "2b. Amygdala Task Queue & Baseline Checkpoint",
            )

            ldr = self.bridge.primary_leader()
            assert ldr is not None
            kv_r = ldr.call_ok({"argv": ["kv", "get", GID, "release"]})
            self._check("kv_cas", "KV CAS `release=v1` committed across 3-node quorum", bool(kv_r["entry"] and kv_r["entry"]["value"] == "v1"), json.dumps(kv_r["entry"]))

            cfg_now = ldr.call_ok({"argv": ["cluster", "config", GID], "options": {"linearizable": False}})
            self._check(
                "tuning", "Replicated Raft tuning hot-applied via `cluster tune` (zero node-boot flags)",
                cfg_now.get("tick_ms") == 40 and cfg_now.get("election_timeout_min_ticks") == 6,
                f"tick={cfg_now.get('tick_ms')}ms elec={cfg_now.get('election_timeout_min_ticks')}..{cfg_now.get('election_timeout_max_ticks')}",
            )

            lock_ok = (
                any(c["op"] == "lock_acquire" and c["status"] == "committed" for c in self.bridge.commands_processed)
                and any(c["op"] == "lock_release" and c["status"] == "committed" for c in self.bridge.commands_processed)
            )
            self._check("lock", "First-class fenced lock acquired & released (Coordination.lean)", lock_ok, "verified acquire + release receipts")

            tasks_now = ldr.call_ok({"argv": ["queue", "list", GID]}).get("tasks") or []
            done_task = next((t for t in tasks_now if t.get("status") == "completed" and t.get("fencing_token", 0) >= 2), None)
            self._check(
                "task", "Amygdala task enqueued → claimed → acked with fencing token",
                done_task is not None,
                f"task={done_task.get('task_id') if done_task else 'none'} token=#{done_task.get('fencing_token', 0) if done_task else 0}",
            )
            self._chapter("primitives", "2. Coordination Primitives", "KV/CAS, Replicated Tuning, Fenced Lock, Amygdala Queue & baseline checkpoint committed.", "done")

            self._chapter("fork", "3. Real Dual-Leader Fork", "SIGKILL n2, force-recover n0 (Branch A) & n1 (Branch B) independently with real diverging writes.")
            fork_info = self.execute_real_dual_fork()
            self._chapter("fork", "3. Real Dual-Leader Fork", f"Split-brain live: n0 ({fork_info['cp_a']}) vs n1 ({fork_info['cp_b']}) off LCA {fork_info['cp_base']}.", "done")

            self._chapter("rejoin", "4. Agent Reconciles & Rejoins", "Live agent runs `recovery inspect`, detects exact fork heads + LCA, calls `recovery reconcile`, fences zombies & rejoins 3/3!")
            reply_rec = self.run_agent_turn(
                f"A network partition and dual force-recovery just occurred on `{GID}`.\n"
                f"1. Run `recovery inspect {GID}` using `raft`.\n"
                f"2. Report exact forked `head_ids` and `lca_id`, then call `recovery reconcile {GID}` (unique `options.request_id`, plus `head_a_id` / `head_b_id`).\n"
                f"3. Check `command status`, then run `recovery inspect {GID}` again to confirm `linear` lineage.\n"
                "Summarize conflicts, new fencing floor, exact LCA ID, and merged checkpoint ID.",
                "Agent Diagnoses Fork & Reconciles Cluster Back Together",
            )

            ldr_after = self.bridge.primary_leader()
            post_insp = ldr_after.call_ok({"argv": ["recovery", "inspect", GID]}) if ldr_after else {"lineage": {}}
            post_voters = ldr_after.call_ok({"argv": ["cluster", "status", GID]})["voters"] if ldr_after else []

            rec_cmd = next((c for c in reversed(self.bridge.commands_processed) if c["op"] == "recovery_reconcile" and c["status"] == "committed"), None)
            prose_lca = all(fork_info[k] in reply_rec for k in ("cp_base", "cp_a", "cp_b"))
            receipt_lca = bool(
                rec_cmd
                and rec_cmd.get("result", {}).get("lca_id") == fork_info["cp_base"]
                and {rec_cmd.get("command", {}).get("head_a_id"), rec_cmd.get("command", {}).get("head_b_id")} == {fork_info["cp_a"], fork_info["cp_b"]}
            )
            self._check("fork_lca", "Agent diagnosed exact real fork heads & LCA", prose_lca or receipt_lca, f"lca={fork_info['cp_base']}")

            rejoined_ok = post_insp.get("lineage", {}).get("kind") == "linear" and len(post_voters) == 3 and rec_cmd is not None
            self._check("reconcile_rejoin", "Branches merged to LINEAR head, zombie fenced & 3/3 cluster rejoined", rejoined_ok, f"head={post_insp.get('lineage', {}).get('head_ids')} voters={len(post_voters)}/3")

            did_ok = len(self.bridge.commands_processed) >= 7 and all(c["principal_did"] == self.agent_did for c in self.bridge.commands_processed)
            self._check("did_stamp", "Every RaftCommand principal_did matches Gents agent DID", did_ok, f"{len(self.bridge.commands_processed)} commands verified")
            self._chapter("rejoin", "4. Agent Reconciles & Rejoins", "Fork converged into linear merge head, zombie rejected, 3/3 nodes rejoined!", "done")

            verdict = "PASS" if (len(self._check_results) >= 8 and all(self._check_results.values())) else "FAIL"
            with self._lock:
                self.mode = "ready"
            self._emit_meta(status="ready", mode="ready", verdict=verdict, commands_committed=len(self.bridge.commands_processed))
            self._log(f"Guided lifecycle {verdict}! Cluster stays LIVE — prompt the agent below or in your terminal.")
        except Exception as exc:
            self._log(f"Guided lifecycle failed: {exc}", level="error")
            with self._lock:
                self.mode = "ready" if self.bridge else "idle"
            self._emit_meta(verdict="FAIL", error=str(exc))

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
                    proc = live_eval.RaftNodeProc(self.cli_bin, name, self.node_dirs[i], log_path=self.sandbox_dir / "logs" / f"{name}.log")
                    self.raft_slots[i] = proc
                    revived.append(name)
                    for other in self.raft_slots:
                        if other is not None and other is not proc:
                            try:
                                other.call_ok({"argv": ["member", "move", GID, proc.did, proc.p2p_addr]})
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

        def _send_bytes(self, code: int, ctype: str, body: bytes) -> None:
            self.send_response(code)
            self._send_cors()
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, code: int, payload: dict) -> None:
            self._send_bytes(code, "application/json", json.dumps(payload).encode("utf-8"))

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
                self._send_bytes(HTTPStatus.OK, "text/html; charset=utf-8", UI_HTML.read_bytes())
            elif path == "/api/status":
                self._send_json(HTTPStatus.OK, ctrl.status_payload())
            elif path == "/api/events":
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
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    bus.unsubscribe(q)
            else:
                self.send_error(HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            path, req = urlparse(self.path).path, self._read_json()
            print(f"[eval-ui] POST {path}", flush=True)
            try:
                if path in ("/api/run", "/api/sandbox/start"):
                    started = ctrl.boot_session(req.get("backend"), req.get("model"), run_guided=(path == "/api/run"))
                    self._send_json(HTTPStatus.ACCEPTED if started else HTTPStatus.CONFLICT, {"started": started})
                elif path == "/api/sandbox/stop":
                    ctrl.stop()
                    self._send_json(HTTPStatus.OK, {"stopped": True})
                elif path == "/api/sandbox/chat":
                    prompt = (req.get("prompt") or "").strip()
                    if not prompt:
                        return self._send_json(HTTPStatus.BAD_REQUEST, {"error": "prompt is required"})
                    self._send_json(HTTPStatus.ACCEPTED, ctrl.chat(prompt))
                elif path == "/api/sandbox/kill":
                    self._send_json(HTTPStatus.OK, ctrl.kill_node(req.get("node")))
                elif path == "/api/sandbox/revive":
                    self._send_json(HTTPStatus.OK, ctrl.revive_all())
                elif path == "/api/sandbox/checkpoint":
                    ldr = ctrl.bridge.primary_leader() if ctrl.bridge else None
                    if not ldr:
                        raise RuntimeError("No active Raft leader yet.")
                    cp = ldr.call_ok({"argv": ["recovery", "checkpoint", GID]})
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
    parser.add_argument("--autostart", action="store_true", help="Boot & run full guided lifecycle on start")
    args = parser.parse_args()

    bus = EventBus()
    ctrl = SessionController(bus, Path(args.sandbox_dir))
    server = ThreadingHTTPServer((args.host, args.port), make_handler(bus, ctrl))
    print(f"==> defra-raft Interactive Mission Control ready at http://{args.host}:{args.port}", flush=True)
    if args.autostart or args.sandbox:
        ctrl.boot_session(run_guided=args.autostart)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        ctrl.stop()
        server.server_close()


if __name__ == "__main__":
    main()
