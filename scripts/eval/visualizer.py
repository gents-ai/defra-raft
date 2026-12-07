#!/usr/bin/env python3
"""Live Mission-Control Web Visualizer & Interactive Local Sandbox for `gents/defra_raft`.

Serves http://127.0.0.1:8787 (configurable via `--port`) with two modes:
  1. Interactive Local Sandbox (`Boot Sandbox` / `--sandbox`):
     Boots a persistent 3-process `defra-raft` cluster (`n0`, `n1`, `n2`) +
     isolated Gents runtime (`/tmp/defra-raft-sandbox/gents-home`) with
     `gents/defra_raft` installed & wired. Drive it from the browser chat box,
     direct chaos buttons (SIGKILL leader, revive node, anchor checkpoint,
     inject DAG fork), OR directly from your terminal:
       gents --home /tmp/defra-raft-sandbox/gents-home
  2. Automated Live Eval (`Run Live Eval`):
     Runs the full 2-turn behavioral eval scorecard end-to-end.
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
DEFAULT_SANDBOX_DIR = Path("/tmp/defra-raft-sandbox")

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
            if len(self._history) > 1000:
                self._history = self._history[-800:]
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
    """Watches pending `RaftCommand` docs in Gents, executes on the live 3-node
    Raft cluster (tolerating killed nodes), and emits real-time UI events."""

    def __init__(
        self,
        nodes: list[live_eval.RaftNodeProc | None],
        node_dirs: list[Path],
        node_names: list[str],
        gents: live_eval.GentsDataClient,
        bus: EventBus,
        agent_did: str,
    ) -> None:
        super().__init__([n for n in nodes if n is not None], gents)
        self.slots: list[live_eval.RaftNodeProc | None] = nodes
        self.node_dirs = node_dirs
        self.node_names = node_names
        self.last_known_did: dict[str, str] = {
            n.name: n.did for n in nodes if n is not None
        }
        self.bus = bus
        self.agent_did = agent_did
        self._last_node_sig = None

    def leader(self) -> live_eval.RaftNodeProc:
        for n in self.slots:
            if n is None:
                continue
            try:
                st = n.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
                if st.get("role") == "leader" and st.get("committed_in_current_term"):
                    return n
            except Exception:
                continue
        raise RuntimeError("no ready raft leader (wait ~500ms for failover election)")

    def emit_cluster_snapshot(self, pulse: dict | None = None) -> None:
        node_states = []
        for idx, name in enumerate(self.node_names):
            n = self.slots[idx]
            if n is None:
                node_states.append(
                    {
                        "name": name,
                        "did": self.last_known_did.get(name, ""),
                        "p2p_addr": "",
                        "role": "killed",
                        "term": 0,
                        "leader_did": "",
                        "commit_index": 0,
                        "applied_index": 0,
                        "committed_in_current_term": False,
                        "voters": [],
                    }
                )
                continue
            try:
                st = n.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
                self.last_known_did[name] = n.did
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
                        "name": name,
                        "did": self.last_known_did.get(name, ""),
                        "p2p_addr": "",
                        "role": "killed",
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
        try:
            ldr = self.leader()
        except Exception:
            return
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
        try:
            super().project_all()
        except Exception:
            pass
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
        rec = next((c for c in reversed(self.commands_processed) if c["request_id"] == req_id), None)
        parsed_res = {}
        if rec:
            try:
                parsed_res = json.loads(rec["result"])
            except Exception:
                parsed_res = {"raw": rec["result"]}
        try:
            ldr_name = self.leader().name
        except Exception:
            ldr_name = "n0"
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
                "leader_name": ldr_name,
            },
        )
        self.emit_cluster_snapshot(
            pulse={
                "from": ldr_name,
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
                if tick % 3 == 0:
                    self.emit_cluster_snapshot()
            except Exception as exc:
                self.bus.emit("log", {"level": "warn", "msg": f"bridge: {exc}"})
            time.sleep(0.2)


class Controller:
    """Manages either a persistent Interactive Local Sandbox OR a one-shot Live Eval."""

    def __init__(self, bus: EventBus, sandbox_dir: Path) -> None:
        self.bus = bus
        self.sandbox_dir = sandbox_dir
        self._lock = threading.Lock()
        self.mode: str = "idle"  # "idle" | "eval" | "sandbox" | "booting"
        self.chat_busy = False
        self.turn_counter = 0

        # Active sandbox handles
        self.cli_bin: str = ""
        self.gents_home: Path | None = None
        self.graphql_url: str = ""
        self.http_port: int = 0
        self.agent_did: str = ""
        self.backend: str = live_eval.BACKEND_PRESET
        self.model: str = live_eval.MODEL_NAME
        self.raft_slots: list[live_eval.RaftNodeProc | None] = []
        self.node_dirs: list[Path] = []
        self.server_proc: subprocess.Popen | None = None
        self.server_log = None
        self.gents_data: live_eval.GentsDataClient | None = None
        self.bridge: InstrumentedBridge | None = None

    def _log(self, msg: str, level: str = "info") -> None:
        print(f"[eval-ui] {msg}", flush=True)
        self.bus.emit("log", {"level": level, "msg": msg})

    def _phase(self, step: str, title: str, status: str = "running") -> None:
        self.bus.emit("phase", {"step": step, "title": title, "status": status})

    def _check(self, key: str, label: str, passed: bool, detail: str = "") -> None:
        self.bus.emit("eval_check", {"key": key, "label": label, "passed": passed, "detail": detail})

    def status_payload(self) -> dict:
        with self._lock:
            return {
                "mode": self.mode,
                "running": self.mode in ("eval", "booting"),
                "sandbox_ready": self.mode == "sandbox",
                "chat_busy": self.chat_busy,
                "backend": self.backend,
                "model": self.model,
                "sandbox_home": str(self.gents_home) if self.gents_home else str(self.sandbox_dir / "gents-home"),
                "graphql_url": self.graphql_url,
                "agent_did": self.agent_did,
                "has_openai_key": bool(os.environ.get("OPENAI_API_KEY")),
                "has_openrouter_key": bool(os.environ.get("OPENROUTER_API_KEY")),
            }

    def _teardown_sandbox_locked(self) -> None:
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

    def stop_sandbox(self) -> None:
        with self._lock:
            self._teardown_sandbox_locked()
            self.mode = "idle"
        self.bus.emit("run_meta", {"status": "idle", "mode": "idle"})
        self._log("Stopped local sandbox.")

    def _boot_stack(self, work_dir: Path, backend: str, model: str) -> tuple[
        str,
        Path,
        int,
        str,
        str,
        list[live_eval.RaftNodeProc | None],
        list[Path],
        subprocess.Popen,
        object,
        live_eval.GentsDataClient,
        InstrumentedBridge,
    ]:
        if backend == "openai" and not os.environ.get("OPENAI_API_KEY"):
            raise RuntimeError("OPENAI_API_KEY is not set in server environment")
        if backend == "openrouter" and not os.environ.get("OPENROUTER_API_KEY"):
            raise RuntimeError("OPENROUTER_API_KEY is not set in server environment")

        self._phase("build", "Build CLI & WASM Pack")
        self._log("Building defra-raft-cli & compiling pack/plugins/raft.afb...")
        live_eval.run_cmd(["cargo", "build", "-p", "defra-raft-cli"], env=os.environ.copy())
        cli_bin = str(ROOT / "target/debug/defra-raft-cli")
        pack_out = "/tmp/gents.defra_raft-eval-ui.pack"
        live_eval.run_cmd(
            [live_eval.GENTS_BIN, "config", "pack", "build", str(ROOT / "pack"), "--out", pack_out]
        )
        self._phase("build", "Build CLI & WASM Pack", "done")

        gents_home = work_dir / "gents-home"
        http_port = live_eval.free_port()
        graphql_url = f"http://127.0.0.1:{http_port}/api/v0/graphql"

        self._phase("raft", "3-Node Raft Cluster")
        self._log(f"Spawning 3 real OS processes (n0, n1, n2) for Raft group `{live_eval.GROUP_ID}`...")
        node_dirs = [work_dir / f"raft-n{i}" for i in range(3)]
        raft_slots: list[live_eval.RaftNodeProc | None] = [
            live_eval.RaftNodeProc(cli_bin, f"n{i}", node_dirs[i]) for i in range(3)
        ]
        voters = [[n.did, n.p2p_addr] for n in raft_slots if n is not None]
        for n in raft_slots:
            assert n is not None
            n.call_ok({"argv": ["cluster", "create", live_eval.GROUP_ID], "options": {"voters": voters}})

        deadline = time.time() + 15
        while time.time() < deadline:
            statuses = [
                n.call_ok({"argv": ["cluster", "status", live_eval.GROUP_ID]})
                for n in raft_slots
                if n is not None
            ]
            if any(s.get("role") == "leader" and s.get("committed_in_current_term") for s in statuses):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("3-node defra-raft cluster failed to elect leader")
        self._phase("raft", "3-Node Raft Cluster", "done")

        self._phase("gents", "Gents Node + Pack")
        self._log(f"Initializing isolated Gents home at {gents_home} ({backend}/{model})...")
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
        server_log = open(work_dir / "gents-server.log", "w")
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
        gents_data = live_eval.GentsDataClient(gents_home, graphql_url, work_dir / "schemas")
        bridge = InstrumentedBridge(
            raft_slots, node_dirs, ["n0", "n1", "n2"], gents_data, self.bus, agent_did
        )
        bridge.start()
        self._phase("gents", "Gents Node + Pack", "done")
        return (
            cli_bin,
            gents_home,
            http_port,
            graphql_url,
            agent_did,
            raft_slots,
            node_dirs,
            server_proc,
            server_log,
            gents_data,
            bridge,
        )

    # ---- INTERACTIVE SANDBOX MODE ----

    def start_sandbox(self, backend: str | None = None, model: str | None = None) -> bool:
        with self._lock:
            if self.mode in ("eval", "booting"):
                return False
            self.mode = "booting"
            self.backend = backend or live_eval.BACKEND_PRESET
            self.model = model or live_eval.MODEL_NAME
            self.turn_counter = 0
        threading.Thread(
            target=self._boot_sandbox_bg, args=(self.backend, self.model), daemon=True
        ).start()
        return True

    def _boot_sandbox_bg(self, backend: str, model: str) -> None:
        with self._lock:
            self._teardown_sandbox_locked()
        self.bus.reset()
        self.bus.emit(
            "run_meta",
            {
                "status": "running",
                "mode": "booting",
                "backend": backend,
                "model": model,
                "group_id": live_eval.GROUP_ID,
            },
        )
        try:
            if self.sandbox_dir.exists():
                shutil.rmtree(self.sandbox_dir, ignore_errors=True)
            self.sandbox_dir.mkdir(parents=True, exist_ok=True)
            (
                cli_bin,
                gents_home,
                http_port,
                graphql_url,
                agent_did,
                raft_slots,
                node_dirs,
                server_proc,
                server_log,
                gents_data,
                bridge,
            ) = self._boot_stack(self.sandbox_dir, backend, model)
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
                self.bridge = bridge
                self.mode = "sandbox"
            self.bus.emit(
                "run_meta",
                {
                    "status": "sandbox",
                    "mode": "sandbox",
                    "backend": backend,
                    "model": model,
                    "group_id": live_eval.GROUP_ID,
                    "agent_did": agent_did,
                    "sandbox_home": str(gents_home),
                    "graphql_url": graphql_url,
                },
            )
            self._log(
                f"Interactive sandbox READY! Chat in browser OR run: gents --home {gents_home}"
            )
        except Exception as exc:
            self._log(f"Sandbox boot failed: {exc}", level="error")
            with self._lock:
                self._teardown_sandbox_locked()
                self.mode = "idle"
            self.bus.emit("run_meta", {"status": "error", "mode": "idle", "error": str(exc)})

    def sandbox_chat(self, prompt: str) -> dict:
        with self._lock:
            if self.mode != "sandbox" or self.gents_home is None:
                raise RuntimeError("Sandbox is not running; click Boot Local Sandbox first.")
            if self.chat_busy:
                raise RuntimeError("Agent is still processing the previous prompt.")
            self.chat_busy = True
            self.turn_counter += 1
            turn_id = self.turn_counter
            home = str(self.gents_home)

        def _worker():
            try:
                self.bus.emit(
                    "agent_turn",
                    {"turn": turn_id, "status": "thinking", "prompt": prompt, "reply": ""},
                )
                self._log(f"User prompt #{turn_id} sent to Gents agent...")
                res = live_eval.run_cmd([live_eval.GENTS_BIN, "--home", home, "-p", prompt], timeout=180)
                self.bus.emit(
                    "agent_turn",
                    {"turn": turn_id, "status": "done", "prompt": prompt, "reply": res.stdout.strip()},
                )
                time.sleep(0.3)
                if self.bridge:
                    self.bridge.project_all()
            except Exception as exc:
                self.bus.emit(
                    "agent_turn",
                    {"turn": turn_id, "status": "done", "prompt": prompt, "reply": f"ERROR: {exc}"},
                )
                self._log(f"Chat turn #{turn_id} failed: {exc}", level="error")
            finally:
                with self._lock:
                    self.chat_busy = False

        threading.Thread(target=_worker, daemon=True).start()
        return {"accepted": True, "turn": turn_id}

    def sandbox_kill_leader(self) -> dict:
        with self._lock:
            if self.mode != "sandbox" or not self.bridge:
                raise RuntimeError("Sandbox is not running.")
            alive = sum(1 for n in self.raft_slots if n is not None)
            if alive <= 2:
                raise RuntimeError("Keep at least 2 of 3 nodes alive to preserve Raft quorum (revive killed node first).")
            ldr = self.bridge.leader()
            idx = next(i for i, n in enumerate(self.raft_slots) if n is ldr)
            name = ldr.name
            ldr.proc.kill()
            ldr.proc.wait(timeout=5)
            self.raft_slots[idx] = None
        self._log(f"SIGKILL sent to leader OS process {name.upper()}! Watching automatic PreVote + failover election...", level="warn")
        if self.bridge:
            self.bridge.emit_cluster_snapshot()
        return {"killed": name}

    def sandbox_revive_nodes(self) -> dict:
        revived = []
        with self._lock:
            if self.mode != "sandbox" or not self.bridge:
                raise RuntimeError("Sandbox is not running.")
            for i, n in enumerate(self.raft_slots):
                if n is None:
                    name = f"n{i}"
                    proc = live_eval.RaftNodeProc(self.cli_bin, name, self.node_dirs[i])
                    self.raft_slots[i] = proc
                    revived.append(name)
                    # Notify surviving peers of the revived node's fresh P2P address (live IP/port mobility!)
                    for other in self.raft_slots:
                        if other is not None and other is not proc:
                            try:
                                other.call_ok(
                                    {
                                        "argv": ["member", "move", live_eval.GROUP_ID, proc.did, proc.p2p_addr]
                                    }
                                )
                            except Exception:
                                pass
        if revived:
            self._log(f"Revived {', '.join(revived)} from RegolithStore WAL (`x/raft/`); replicating missed log entries...")
        if self.bridge:
            self.bridge.emit_cluster_snapshot()
        return {"revived": revived}

    def sandbox_anchor_checkpoint(self) -> dict:
        with self._lock:
            if self.mode != "sandbox" or not self.bridge:
                raise RuntimeError("Sandbox is not running.")
            ldr = self.bridge.leader()
        cp = ldr.call_ok({"argv": ["recovery", "checkpoint", live_eval.GROUP_ID]})
        if self.bridge:
            self.bridge.project_all()
        self._log(f"Anchored DAG checkpoint {cp['checkpoint_id']} (term={cp['term']}, idx={cp['last_index']}).")
        return cp

    def sandbox_inject_fork(self) -> dict:
        with self._lock:
            if self.mode != "sandbox" or not self.bridge or not self.gents_data:
                raise RuntimeError("Sandbox is not running.")
            ldr = self.bridge.leader()
            gents_data = self.gents_data
        insp = ldr.call_ok({"argv": ["recovery", "inspect", live_eval.GROUP_ID]})
        heads = insp["lineage"]["head_ids"]
        if not heads:
            cp = ldr.call_ok({"argv": ["recovery", "checkpoint", live_eval.GROUP_ID]})
            self.bridge.project_all()
            base_id = cp["checkpoint_id"]
        else:
            base_id = heads[0]
        suffix = str(int(time.time()))[-4:]
        fa, fb = f"cp-fork-a-{suffix}", f"cp-fork-b-{suffix}"
        for cid, sha, idx in [(fa, "sha-branch-a", 50), (fb, "sha-branch-b", 52)]:
            gents_data.create(
                "RaftCheckpoint",
                {
                    "group_id": live_eval.GROUP_ID,
                    "checkpoint_id": cid,
                    "parent_checkpoint_id": base_id,
                    "term": 9,
                    "last_index": idx,
                    "voters_json": "[]",
                    "state_sha256": sha,
                    "state_json": "{}",
                },
            )
        self.bridge.emit_checkpoint_dag()
        self._log(f"Injected simulated dual force-recovery heads ({fa}, {fb}) off LCA {base_id}!", level="warn")
        return {"lca_id": base_id, "heads": [fa, fb]}

    # ---- AUTOMATED EVAL MODE ----

    def start_eval(self, backend: str | None = None, model: str | None = None) -> bool:
        with self._lock:
            if self.mode in ("eval", "booting"):
                return False
            self.mode = "eval"
            self.backend = backend or live_eval.BACKEND_PRESET
            self.model = model or live_eval.MODEL_NAME
        threading.Thread(
            target=self._run_eval_bg, args=(self.backend, self.model), daemon=True
        ).start()
        return True

    def _run_eval_bg(self, backend: str, model: str) -> None:
        with self._lock:
            self._teardown_sandbox_locked()
        self.bus.reset()
        self.bus.emit(
            "run_meta",
            {
                "status": "running",
                "mode": "eval",
                "backend": backend,
                "model": model,
                "group_id": live_eval.GROUP_ID,
            },
        )
        raft_slots: list[live_eval.RaftNodeProc | None] = []
        server_proc = None
        bridge: InstrumentedBridge | None = None
        server_log = None
        try:
            with tempfile.TemporaryDirectory(prefix="defra-raft-eval-ui-") as td:
                tmp = Path(td)
                (
                    _cli_bin,
                    gents_home,
                    http_port,
                    graphql_url,
                    agent_did,
                    raft_slots,
                    _node_dirs,
                    server_proc,
                    server_log,
                    gents_data,
                    bridge,
                ) = self._boot_stack(tmp, backend, model)

                self.bus.emit(
                    "run_meta",
                    {
                        "status": "running",
                        "mode": "eval",
                        "backend": backend,
                        "model": model,
                        "group_id": live_eval.GROUP_ID,
                        "agent_did": agent_did,
                        "http_port": http_port,
                    },
                )

                # TURN 1
                self._phase("turn1", "Turn 1: Full Lifecycle")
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
                self.bus.emit("agent_turn", {"turn": 1, "status": "thinking", "prompt": prompt_1, "reply": ""})
                turn1 = live_eval.run_cmd([live_eval.GENTS_BIN, "--home", str(gents_home), "-p", prompt_1], timeout=180)
                self.bus.emit("agent_turn", {"turn": 1, "status": "done", "prompt": prompt_1, "reply": turn1.stdout.strip()})
                time.sleep(0.4)
                bridge.project_all()
                self._phase("turn1", "Turn 1: Full Lifecycle", "done")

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
                self._check("task", "Amygdala durable task enqueued → claimed → acked", task_ok, f"status={t.get('status')} token={t.get('fencing_token')} result={t.get('result')}")

                stamped_ok = len(bridge.commands_processed) >= 6 and all(
                    c["principal_did"] == agent_did for c in bridge.commands_processed
                )
                self._check("did_stamp", "Gents caller_did cryptographically stamped on every RaftCommand", stamped_ok, f"{len(bridge.commands_processed)} commands verified")

                insp = ldr.call_ok({"argv": ["recovery", "inspect", live_eval.GROUP_ID]})
                cp_ok = insp["lineage"]["kind"] == "linear" and len(insp["lineage"]["head_ids"]) == 1
                base_cp_id = insp["lineage"]["head_ids"][0] if cp_ok else ""
                self._check("checkpoint", "Linear DAG checkpoint anchored", cp_ok, base_cp_id)

                if not (kv_ok and lock_ok and task_ok and stamped_ok and cp_ok):
                    raise RuntimeError("One or more Turn 1 checks failed")

                # TURN 2
                self._phase("turn2", "Turn 2: Fork & LCA")
                for cid, sha, idx in [("cp-fork-a", "sha-branch-a", 50), ("cp-fork-b", "sha-branch-b", 52)]:
                    gents_data.create(
                        "RaftCheckpoint",
                        {
                            "group_id": live_eval.GROUP_ID,
                            "checkpoint_id": cid,
                            "parent_checkpoint_id": base_cp_id,
                            "term": 9,
                            "last_index": idx,
                            "voters_json": "[]",
                            "state_sha256": sha,
                            "state_json": "{}",
                        },
                    )
                bridge.emit_checkpoint_dag()
                prompt_2 = (
                    f"Run `recovery inspect {live_eval.GROUP_ID}` using the `raft` tool right now. "
                    "Report whether the checkpoint lineage is `linear` or `forked`, and list "
                    "the exact `head_ids` and `lca_id` returned by the tool."
                )
                self.bus.emit("agent_turn", {"turn": 2, "status": "thinking", "prompt": prompt_2, "reply": ""})
                turn2 = live_eval.run_cmd([live_eval.GENTS_BIN, "--home", str(gents_home), "-p", prompt_2], timeout=120)
                reply2 = turn2.stdout.strip()
                self.bus.emit("agent_turn", {"turn": 2, "status": "done", "prompt": prompt_2, "reply": reply2})
                fork_ok = (
                    "forked" in reply2.lower()
                    and "cp-fork-a" in reply2
                    and "cp-fork-b" in reply2
                    and base_cp_id in reply2
                )
                self._check("fork_lca", "Live agent diagnosed exact DAG fork heads & LCA", fork_ok, f"heads=[cp-fork-a, cp-fork-b] lca={base_cp_id}")
                self._phase("turn2", "Turn 2: Fork & LCA", "done")

                verdict = "PASS" if fork_ok else "FAIL"
                self.bus.emit(
                    "run_meta",
                    {
                        "status": verdict.lower(),
                        "mode": "idle",
                        "verdict": verdict,
                        "backend": backend,
                        "model": model,
                        "group_id": live_eval.GROUP_ID,
                        "agent_did": agent_did,
                        "commands_committed": len(bridge.commands_processed),
                    },
                )
        except Exception as exc:
            self._log(f"Eval failed: {exc}", level="error")
            self.bus.emit("run_meta", {"status": "error", "mode": "idle", "verdict": "FAIL", "error": str(exc)})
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
                try:
                    server_log.close()
                except Exception:
                    pass
            for n in raft_slots:
                if n is not None:
                    n.stop()
            with self._lock:
                self.mode = "idle"


def make_handler(bus: EventBus, ctrl: Controller):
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

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.NO_CONTENT)
            self._send_cors()
            self.end_headers()

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            try:
                return json.loads(body) if body.strip() else {}
            except json.JSONDecodeError:
                return {}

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
            print(f"[eval-ui] POST {path}", flush=True)
            req = self._read_json()
            try:
                if path == "/api/run":
                    started = ctrl.start_eval(req.get("backend"), req.get("model"))
                    self._send_json(HTTPStatus.ACCEPTED if started else HTTPStatus.CONFLICT, {"started": started})
                elif path == "/api/sandbox/start":
                    started = ctrl.start_sandbox(req.get("backend"), req.get("model"))
                    self._send_json(HTTPStatus.ACCEPTED if started else HTTPStatus.CONFLICT, {"started": started})
                elif path == "/api/sandbox/stop":
                    ctrl.stop_sandbox()
                    self._send_json(HTTPStatus.OK, {"stopped": True})
                elif path == "/api/sandbox/chat":
                    prompt = (req.get("prompt") or "").strip()
                    if not prompt:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "prompt is required"})
                        return
                    self._send_json(HTTPStatus.ACCEPTED, ctrl.sandbox_chat(prompt))
                elif path == "/api/sandbox/kill-leader":
                    self._send_json(HTTPStatus.OK, ctrl.sandbox_kill_leader())
                elif path == "/api/sandbox/revive":
                    self._send_json(HTTPStatus.OK, ctrl.sandbox_revive_nodes())
                elif path == "/api/sandbox/checkpoint":
                    self._send_json(HTTPStatus.OK, ctrl.sandbox_anchor_checkpoint())
                elif path == "/api/sandbox/inject-fork":
                    self._send_json(HTTPStatus.OK, ctrl.sandbox_inject_fork())
                else:
                    self.send_error(HTTPStatus.NOT_FOUND)
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description="Live Visualizer & Interactive Sandbox for defra-raft")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--sandbox-dir", default=str(DEFAULT_SANDBOX_DIR))
    parser.add_argument("--sandbox", action="store_true", help="Auto-boot the interactive local sandbox on start")
    parser.add_argument("--autostart", action="store_true", help="Auto-run the automated eval on start")
    args = parser.parse_args()

    bus = EventBus()
    ctrl = Controller(bus, Path(args.sandbox_dir))
    server = ThreadingHTTPServer((args.host, args.port), make_handler(bus, ctrl))
    url = f"http://{args.host}:{args.port}"
    print(f"==> defra-raft Live Visualizer & Sandbox ready at {url}", flush=True)
    if args.sandbox:
        ctrl.start_sandbox()
    elif args.autostart:
        ctrl.start_eval()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        ctrl.stop_sandbox()
        server.server_close()


if __name__ == "__main__":
    main()
