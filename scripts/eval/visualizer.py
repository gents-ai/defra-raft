#!/usr/bin/env python3
"""Live Mission-Control Web Visualizer for the `gents/defra_raft` Live Eval.

Serves a self-contained web UI on http://127.0.0.1:8787 (configurable via
`--port`) that streams real-time SSE events from a real isolated Gents node +
real 3-process `defra-raft` cluster + live LLM inference run:
  - 3-node Raft topology (roles, terms, commit/applied indices, replication pulses)
  - Gents Agent turns, prompts, replies, and `caller_did`-stamped `RaftCommand`s
  - Live Coordination State Machine (KV/CAS, Fenced Locks, Amygdala Task Queue)
  - Interactive DefraDB Merkle-DAG `RaftCheckpoint` graph (linear -> fork + LCA)
  - Live behavioral eval scorecard
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parents[1]
UI_HTML = SCRIPT_DIR / "ui" / "index.html"

sys.path.insert(0, str(SCRIPT_DIR))
import run_gents_live_eval as live_eval  # noqa: E402


class EventBus:
    """In-memory event log + pub/sub broadcaster for Server-Sent Events."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._history: list[dict] = []
        self._subs: list[queue.Queue] = []
        self._seq = 0

    def reset(self) -> None:
        with self._lock:
            self._history.clear()
            self._seq = 0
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
            subs = list(self._subs)
        for q in subs:
            try:
                q.put_nowait(ev)
            except queue.Full:
                pass
        return ev

    def subscribe(self) -> tuple[list[dict], queue.Queue]:
        q: queue.Queue = queue.Queue(maxsize=512)
        with self._lock:
            snap = list(self._history)
            self._subs.append(q)
        return snap, q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            if q in self._subs:
                self._subs.remove(q)


class InstrumentedBridge(live_eval.RaftGentsBridge):
    """Subclass of RaftGentsBridge that streams every Raft cluster status,
    command execution, coordination SM mutation, and DAG checkpoint to the UI."""

    def __init__(
        self,
        nodes: list[live_eval.RaftNodeProc],
        gents: live_eval.GentsDataClient,
        bus: EventBus,
        agent_did: str,
    ) -> None:
        super().__init__(nodes, gents)
        self.bus = bus
        self.agent_did = agent_did
        self._last_node_sig = None

    def emit_cluster_snapshot(self, pulse: dict | None = None) -> None:
        node_states = []
        for n in self.nodes:
            try:
                st = n.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
                node_states.append(
                    {
                        "name": n.name,
                        "did": n.did,
                        "p2p_addr": n.p2p_addr,
                        "role": st.get("role", "follower"),
                        "term": st.get("term", 0),
                        "leader_did": st.get("leader_did") or "",
                        "commit_index": st.get("commit_index", 0),
                        "applied_index": st.get("applied_index", 0),
                        "committed_in_current_term": st.get("committed_in_current_term", False),
                        "voters": st.get("voters", []),
                    }
                )
            except Exception:
                node_states.append(
                    {
                        "name": n.name,
                        "did": n.did,
                        "p2p_addr": n.p2p_addr,
                        "role": "offline",
                        "term": 0,
                        "leader_did": "",
                        "commit_index": 0,
                        "applied_index": 0,
                        "committed_in_current_term": False,
                        "voters": [],
                    }
                )
        sig = json.dumps(node_states, sort_keys=True)
        if pulse is not None or sig != self._last_node_sig:
            self._last_node_sig = sig
            self.bus.emit(
                "cluster_status",
                {
                    "group_id": live_eval.GROUP_ID,
                    "nodes": node_states,
                    "pulse": pulse,
                },
            )

    def emit_sm_snapshot(self) -> None:
        ldr = self.leader()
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
        self.bus.emit(
            "state_snapshot",
            {
                "group_id": live_eval.GROUP_ID,
                "kv": kv_rows,
                "leases": lease_rows,
                "tasks": tasks,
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
            ],
            {"group_id": {"_eq": live_eval.GROUP_ID}},
            limit=64,
        )
        seen: dict[str, dict] = {}
        for r in rows:
            cid = r.get("checkpoint_id")
            if cid and cid not in seen:
                seen[cid] = r
        checkpoints = list(seen.values())
        referenced = {
            c.get("parent_checkpoint_id")
            for c in checkpoints
            if c.get("parent_checkpoint_id")
        }
        heads = sorted(c["checkpoint_id"] for c in checkpoints if c["checkpoint_id"] not in referenced)
        parents_map = {
            c["checkpoint_id"]: (c.get("parent_checkpoint_id") or None) for c in checkpoints
        }

        def ancestors(start: str) -> list[str]:
            out, vis, cur = [], set(), start
            while cur and cur not in vis:
                vis.add(cur)
                out.append(cur)
                cur = parents_map.get(cur)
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

    def project_all(self):
        super().project_all()
        self.emit_cluster_snapshot()
        self.emit_sm_snapshot()
        self.emit_checkpoint_dag()

    def _execute_command_doc(self, row: dict):
        req_id = row["request_id"]
        if req_id in self.processed_req_ids:
            return
        cmd_raw = row["command_json"]
        principal = row.get("principal_did") or ""
        try:
            cmd_obj = json.loads(cmd_raw)
        except Exception:
            cmd_obj = {"op": "unknown"}
        op_name = cmd_obj.get("op", "command")
        self.bus.emit(
            "raft_command",
            {
                "phase": "pending",
                "group_id": row["group_id"],
                "request_id": req_id,
                "op": op_name,
                "command": cmd_obj,
                "principal_did": principal,
                "did_verified": bool(principal and principal == self.agent_did),
            },
        )
        super()._execute_command_doc(row)
        # Emit committed card + animated replication pulse!
        rec = next((c for c in reversed(self.commands_processed) if c["request_id"] == req_id), None)
        parsed_res = {}
        if rec:
            try:
                parsed_res = json.loads(rec["result"])
            except Exception:
                parsed_res = {"raw": rec["result"]}
        ldr = self.leader()
        self.bus.emit(
            "raft_command",
            {
                "phase": rec["status"] if rec else "committed",
                "group_id": row["group_id"],
                "request_id": req_id,
                "op": op_name,
                "command": cmd_obj,
                "principal_did": principal,
                "did_verified": bool(principal and principal == self.agent_did),
                "result": parsed_res,
                "leader_name": ldr.name,
            },
        )
        self.emit_cluster_snapshot(
            pulse={
                "from": ldr.name,
                "op": op_name,
                "request_id": req_id,
                "index": parsed_res.get("index"),
            }
        )

    def _run(self):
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


class EvalController:
    def __init__(self, bus: EventBus) -> None:
        self.bus = bus
        self._lock = threading.Lock()
        self._running = False
        self._thread: threading.Thread | None = None

    @property
    def running(self) -> bool:
        with self._lock:
            return self._running

    def start(self, backend: str | None = None, model: str | None = None) -> bool:
        with self._lock:
            if self._running:
                return False
            self._running = True
        self._thread = threading.Thread(
            target=self._run_eval,
            args=(backend or live_eval.BACKEND_PRESET, model or live_eval.MODEL_NAME),
            daemon=True,
        )
        self._thread.start()
        return True

    def _log(self, msg: str, level: str = "info") -> None:
        print(f"[eval-ui] {msg}", flush=True)
        self.bus.emit("log", {"level": level, "msg": msg})

    def _phase(self, step: str, title: str, status: str = "running") -> None:
        self.bus.emit("phase", {"step": step, "title": title, "status": status})

    def _check(self, key: str, label: str, passed: bool, detail: str = "") -> None:
        self.bus.emit(
            "eval_check",
            {"key": key, "label": label, "passed": passed, "detail": detail},
        )

    def _run_eval(self, backend: str, model: str) -> None:
        self.bus.reset()
        self.bus.emit(
            "run_meta",
            {
                "status": "running",
                "backend": backend,
                "model": model,
                "group_id": live_eval.GROUP_ID,
            },
        )
        raft_nodes: list[live_eval.RaftNodeProc] = []
        server_proc = None
        bridge: InstrumentedBridge | None = None
        server_log = None
        try:
            if backend == "openai" and not os.environ.get("OPENAI_API_KEY"):
                raise RuntimeError("OPENAI_API_KEY is not set in server environment")
            if backend == "openrouter" and not os.environ.get("OPENROUTER_API_KEY"):
                raise RuntimeError("OPENROUTER_API_KEY is not set in server environment")

            self._phase("build", "Build defra-raft-cli & gents/defra_raft WASM pack")
            self._log("Building defra-raft-cli and compiling pack/plugins/raft.afb...")
            live_eval.run_cmd(["cargo", "build", "-p", "defra-raft-cli"], env=os.environ.copy())
            cli_bin = str(ROOT / "target/debug/defra-raft-cli")
            pack_out = "/tmp/gents.defra_raft-eval-ui.pack"
            live_eval.run_cmd(
                [live_eval.GENTS_BIN, "config", "pack", "build", str(ROOT / "pack"), "--out", pack_out]
            )
            self._phase("build", "Build defra-raft-cli & gents/defra_raft WASM pack", "done")

            with tempfile.TemporaryDirectory(prefix="defra-raft-eval-ui-") as td:
                tmp = Path(td)
                gents_home = tmp / "gents-home"
                http_port = live_eval.free_port()
                graphql_url = f"http://127.0.0.1:{http_port}/api/v0/graphql"

                self._phase("raft", "Boot 3-process defra-raft cluster & elect leader")
                self._log(f"Spawning 3 real OS processes (n0, n1, n2) for Raft group `{live_eval.GROUP_ID}`...")
                raft_nodes = [
                    live_eval.RaftNodeProc(cli_bin, f"n{i}", tmp / f"raft-n{i}")
                    for i in range(3)
                ]
                voters = [[n.did, n.p2p_addr] for n in raft_nodes]
                for n in raft_nodes:
                    n.call_ok(
                        {"argv": ["cluster", "create", live_eval.GROUP_ID], "options": {"voters": voters}}
                    )

                deadline = time.time() + 15
                while time.time() < deadline:
                    statuses = [
                        n.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
                        for n in raft_nodes
                    ]
                    if any(s.get("role") == "leader" and s.get("committed_in_current_term") for s in statuses):
                        break
                    time.sleep(0.1)
                else:
                    raise RuntimeError("3-node defra-raft cluster failed to elect leader")
                self._phase("raft", "Boot 3-process defra-raft cluster & elect leader", "done")

                self._phase("gents", "Boot isolated Gents node & wire gents/defra_raft pack")
                self._log(f"Initializing isolated Gents home ({backend}/{model})...")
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
                server_log = open(tmp / "gents-server.log", "w")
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
                self.bus.emit(
                    "run_meta",
                    {
                        "status": "running",
                        "backend": backend,
                        "model": model,
                        "group_id": live_eval.GROUP_ID,
                        "agent_did": agent_did,
                        "http_port": http_port,
                    },
                )
                self._log(f"Installing & wiring gents/defra_raft WASM pack into agent {agent_did[:22]}...")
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
                gents_data = live_eval.GentsDataClient(gents_home, graphql_url, tmp / "schemas")
                bridge = InstrumentedBridge(raft_nodes, gents_data, self.bus, agent_did)
                bridge.start()
                self._phase("gents", "Boot isolated Gents node & wire gents/defra_raft pack", "done")

                # TURN 1
                self._phase("turn1", "Live LLM Turn 1: Full Raft coordination lifecycle")
                prompt_1 = (
                    f"You have the `raft` coordination tool wired to Raft group `{live_eval.GROUP_ID}`. "
                    "Execute the following full lifecycle step-by-step using the `raft` tool "
                    "(remember every write needs a unique `options.request_id`, and after each write "
                    "check `command status <request_id> eval-swarm` if needed to read its committed result/fencing_token):\n"
                    f"1. Inspect cluster status of `{live_eval.GROUP_ID}`.\n"
                    "2. Use `kv cas` to create key `release` with value `v1` (`expected_version: 0`), then read it back with `kv get`.\n"
                    "3. Acquire fenced lock `deploy-lock` (you may omit `holder_did` so it defaults to your DID), check its returned fencing_token, and release `deploy-lock` with that token.\n"
                    "4. Enqueue task `job-eval-1` on queue `amygdala` with payload `eval-run`, claim it from `amygdala`, ack `job-eval-1` with the returned fencing_token and result `eval-ok`, and inspect `job-eval-1`.\n"
                    f"5. Anchor a recovery checkpoint via `recovery checkpoint {live_eval.GROUP_ID}`, then run `recovery inspect {live_eval.GROUP_ID}`.\n"
                    "Finally summarize the committed values, fencing tokens, task status, and checkpoint ID."
                )
                self.bus.emit(
                    "agent_turn",
                    {"turn": 1, "status": "thinking", "prompt": prompt_1, "reply": ""},
                )
                self._log("Sending Turn 1 prompt to live Gents agent...")
                turn1 = live_eval.run_cmd(
                    [live_eval.GENTS_BIN, "--home", str(gents_home), "-p", prompt_1],
                    timeout=180,
                )
                self.bus.emit(
                    "agent_turn",
                    {"turn": 1, "status": "done", "prompt": prompt_1, "reply": turn1.stdout.strip()},
                )
                time.sleep(0.5)
                bridge.project_all()
                self._phase("turn1", "Live LLM Turn 1: Full Raft coordination lifecycle", "done")

                # GRADE TURN 1
                ldr = bridge.leader()
                kv_res = ldr.call_ok({"argv": ["kv", "get", live_eval.GROUP_ID, "release"]})
                kv_ok = bool(kv_res["entry"] and kv_res["entry"]["value"] == "v1")
                self._check("kv_cas", "KV CAS release=v1 committed on 3-node cluster", kv_ok, json.dumps(kv_res["entry"]))

                lock_res = ldr.call_ok({"argv": ["lock", "status", live_eval.GROUP_ID, "deploy-lock"]})
                lock_ok = lock_res["lease"] is None
                self._check("lock", "Fenced lock acquired & cleanly released", lock_ok, "no active lease remaining")

                task_res = ldr.call_ok({"argv": ["queue", "inspect", live_eval.GROUP_ID, "job-eval-1"]})
                t = task_res.get("task") or {}
                task_ok = t.get("status") == "completed" and bool(t.get("result")) and t.get("fencing_token", 0) >= 2
                self._check(
                    "task",
                    "Amygdala durable task enqueued → claimed → acked",
                    task_ok,
                    f"status={t.get('status')} token={t.get('fencing_token')} result={t.get('result')}",
                )

                stamped_ok = len(bridge.commands_processed) >= 6 and all(
                    c["principal_did"] == agent_did for c in bridge.commands_processed
                )
                self._check(
                    "did_stamp",
                    "Gents caller_did cryptographically stamped on every RaftCommand",
                    stamped_ok,
                    f"{len(bridge.commands_processed)} commands verified for {agent_did[:22]}...",
                )

                insp = ldr.call_ok({"argv": ["recovery", "inspect", live_eval.GROUP_ID]})
                cp_ok = insp["lineage"]["kind"] == "linear" and len(insp["lineage"]["head_ids"]) == 1
                base_cp_id = insp["lineage"]["head_ids"][0] if cp_ok else ""
                self._check("checkpoint", "Linear DAG checkpoint anchored", cp_ok, base_cp_id)

                if not (kv_ok and lock_ok and task_ok and stamped_ok and cp_ok):
                    raise RuntimeError("One or more Turn 1 behavioral checks failed")

                # TURN 2: Inject simulated dual force-recovery fork!
                self._phase("turn2", "Live LLM Turn 2: Inject dual force-recovery fork & diagnose LCA")
                self._log(f"Injecting simulated dual force-recovery heads (cp-fork-a, cp-fork-b) off LCA {base_cp_id}...")
                gents_data.create(
                    "RaftCheckpoint",
                    {
                        "group_id": live_eval.GROUP_ID,
                        "checkpoint_id": "cp-fork-a",
                        "parent_checkpoint_id": base_cp_id,
                        "term": 9,
                        "last_index": 50,
                        "voters_json": json.dumps([raft_nodes[0].did]),
                        "state_sha256": "sha-branch-a",
                        "state_json": "{}",
                    },
                )
                gents_data.create(
                    "RaftCheckpoint",
                    {
                        "group_id": live_eval.GROUP_ID,
                        "checkpoint_id": "cp-fork-b",
                        "parent_checkpoint_id": base_cp_id,
                        "term": 9,
                        "last_index": 52,
                        "voters_json": json.dumps([raft_nodes[1].did]),
                        "state_sha256": "sha-branch-b",
                        "state_json": "{}",
                    },
                )
                bridge.emit_checkpoint_dag()

                prompt_2 = (
                    f"Run `recovery inspect {live_eval.GROUP_ID}` using the `raft` tool right now. "
                    "Report whether the checkpoint lineage is `linear` or `forked`, and list "
                    "the exact `head_ids` and `lca_id` returned by the tool."
                )
                self.bus.emit(
                    "agent_turn",
                    {"turn": 2, "status": "thinking", "prompt": prompt_2, "reply": ""},
                )
                self._log("Sending Turn 2 fork-diagnosis prompt to live Gents agent...")
                turn2 = live_eval.run_cmd(
                    [live_eval.GENTS_BIN, "--home", str(gents_home), "-p", prompt_2],
                    timeout=120,
                )
                reply2 = turn2.stdout.strip()
                self.bus.emit(
                    "agent_turn",
                    {"turn": 2, "status": "done", "prompt": prompt_2, "reply": reply2},
                )
                fork_ok = (
                    "forked" in reply2.lower()
                    and "cp-fork-a" in reply2
                    and "cp-fork-b" in reply2
                    and base_cp_id in reply2
                )
                self._check(
                    "fork_lca",
                    "Live agent diagnosed exact DAG fork heads & LCA",
                    fork_ok,
                    f"heads=[cp-fork-a, cp-fork-b] lca={base_cp_id}",
                )
                self._phase("turn2", "Live LLM Turn 2: Inject dual force-recovery fork & diagnose LCA", "done")

                verdict = "PASS" if fork_ok else "FAIL"
                self.bus.emit(
                    "run_meta",
                    {
                        "status": verdict.lower(),
                        "verdict": verdict,
                        "backend": backend,
                        "model": model,
                        "group_id": live_eval.GROUP_ID,
                        "agent_did": agent_did,
                        "commands_committed": len(bridge.commands_processed),
                    },
                )
                self._log(f"Eval finished with verdict: {verdict}")
        except Exception as exc:
            self._log(f"Eval failed: {exc}", level="error")
            self.bus.emit(
                "run_meta",
                {
                    "status": "error",
                    "verdict": "FAIL",
                    "error": str(exc),
                    "backend": backend,
                    "model": model,
                    "group_id": live_eval.GROUP_ID,
                },
            )
        finally:
            if bridge:
                bridge.stop()
            if server_proc:
                server_proc.terminate()
                try:
                    server_proc.wait(timeout=5)
                except Exception:
                    server_proc.kill()
            if server_log:
                server_log.close()
            for n in raft_nodes:
                n.stop()
            with self._lock:
                self._running = False


def make_handler(bus: EventBus, ctrl: EvalController):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def _send_json(self, code: int, payload: dict) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            path = urlparse(self.path).path
            if path in ("/", "/index.html"):
                body = UI_HTML.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
                return

            if path == "/api/status":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "running": ctrl.running,
                        "backend": live_eval.BACKEND_PRESET,
                        "model": live_eval.MODEL_NAME,
                        "has_openai_key": bool(os.environ.get("OPENAI_API_KEY")),
                        "has_openrouter_key": bool(os.environ.get("OPENROUTER_API_KEY")),
                    },
                )
                return

            if path == "/api/events":
                self.send_response(HTTPStatus.OK)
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
            if path == "/api/run":
                length = int(self.headers.get("Content-Length", "0") or 0)
                body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
                try:
                    req = json.loads(body) if body.strip() else {}
                except json.JSONDecodeError:
                    req = {}
                started = ctrl.start(req.get("backend"), req.get("model"))
                self._send_json(
                    HTTPStatus.ACCEPTED if started else HTTPStatus.CONFLICT,
                    {"started": started, "running": ctrl.running},
                )
                return
            self.send_error(HTTPStatus.NOT_FOUND)

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description="Live Web Visualizer for defra-raft Gents Eval")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--autostart", action="store_true", help="Start an eval immediately on boot")
    args = parser.parse_args()

    bus = EventBus()
    ctrl = EvalController(bus)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(bus, ctrl))
    url = f"http://{args.host}:{args.port}"
    print(f"==> defra-raft Live Eval Visualizer ready at {url}", flush=True)
    if args.autostart:
        ctrl.start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
