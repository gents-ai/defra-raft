#!/usr/bin/env python3
"""Live-inference Gents eval driving the full `gents/defra_raft` lifecycle.

Boots:
  1. A real 3-process `defra-raft` Multi-Raft cluster (`N0`, `N1`, `N2`).
  2. A real isolated `gents` node (`gents init` + `gents runtime server` in a
     throwaway `--home`, never touching `~/.gents`) with our freshly built
     `gents/defra_raft` `.pack` installed and wired to the default agent.
  3. An authenticated DefraDB document bridge (`gents utils data query/write`)
     forwarding `RaftCommand` docs written by the live Gents agent into the real
     3-node Raft cluster and projecting `RaftGroupStatus`, `RaftKvView`,
     `RaftLeaseView`, `RaftTaskView`, and `RaftCheckpoint` back into Gents.
  4. Two live-inference turns (`gents -p ...`) grading real committed Raft
     state, Gents cryptographic `principal_did` stamping, and DAG fork-lineage
     diagnosis.
"""

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GENTS_BIN = os.environ.get("GENTS_BIN") or shutil.which("gents") or "/Users/johnzampolin/bin/gents"
BACKEND_PRESET = os.environ.get("GENTS_EVAL_BACKEND") or (
    "openai" if os.environ.get("OPENAI_API_KEY") else "openrouter"
)
MODEL_NAME = os.environ.get("GENTS_EVAL_MODEL") or (
    "gpt-4.1-mini" if BACKEND_PRESET == "openai" else "openai/gpt-4.1-mini"
)
GROUP_ID = "eval-swarm"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def run_cmd(cmd, env=None, check=True, timeout=180):
    proc = subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc


def parse_json_output(text: str):
    text = text.strip()
    if not text:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        # Some CLI commands print progress lines before the final JSON object.
        idx = text.rfind("\n{")
        if idx != -1:
            return json.loads(text[idx + 1 :])
        idx = text.find("{")
        if idx != -1:
            return json.loads(text[idx:])
        raise


class RaftNodeProc:
    def __init__(self, bin_path: str, name: str, data_dir: Path):
        self.name = name
        self.lock = threading.Lock()
        env = os.environ.copy()
        env["RUST_MIN_STACK"] = "16777216"
        self.proc = subprocess.Popen(
            [
                bin_path,
                "node",
                "--data-dir",
                str(data_dir),
                "--tick-ms",
                "40",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            env=env,
        )
        ready_line = self.proc.stdout.readline()
        ready = json.loads(ready_line)
        assert ready.get("ready") is True, f"node {name} failed ready: {ready}"
        self.did = ready["did"]
        self.p2p_addr = ready["p2p_addr"]

    def call(self, req: dict) -> dict:
        with self.lock:
            assert self.proc.stdin and self.proc.stdout
            self.proc.stdin.write(json.dumps(req) + "\n")
            self.proc.stdin.flush()
            line = self.proc.stdout.readline()
            if not line:
                raise RuntimeError(f"raft node {self.name} closed stdout")
            return json.loads(line)

    def call_ok(self, req: dict) -> dict:
        resp = self.call(req)
        if not resp.get("ok"):
            raise RuntimeError(f"raft node {self.name} error on {req}: {resp}")
        return resp.get("data", resp)

    def stop(self):
        try:
            if self.proc.stdin:
                self.proc.stdin.close()
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()


class GentsDataClient:
    """Authenticated Gents DefraDB read/write helper using `gents utils data query`
    and client-signed `gents utils data document create`."""

    def __init__(self, home: Path, graphql_url: str, schema_dir: Path):
        self.home = str(home)
        self.graphql_url = graphql_url
        self.per_collection_schema: dict[str, str] = {}
        schema_dir.mkdir(parents=True, exist_ok=True)
        raw = (ROOT / "pack/schemas/raft.graphql").read_text()
        for block in raw.split("\ntype "):
            block = block.strip()
            if not block:
                continue
            if not block.startswith("type "):
                block = "type " + block
            name = block.split()[1]
            p = schema_dir / f"{name}.graphql"
            p.write_text(block + "\n")
            self.per_collection_schema[name] = str(p)

    def query(self, collection: str, fields: list[str], filt: dict | None = None, limit: int = 100):
        cmd = [
            GENTS_BIN,
            "utils",
            "data",
            "query",
            "find",
            "--home",
            self.home,
            "--graphql",
            self.graphql_url,
            "--collection",
            collection,
            "--limit",
            str(limit),
        ]
        for f in fields:
            cmd.extend(["--field", f])
        if filt is not None:
            cmd.extend(["--filter", json.dumps(filt)])
        res = run_cmd(cmd, timeout=30)
        parsed = parse_json_output(res.stdout) or {}
        if isinstance(parsed, dict):
            if "results" in parsed:
                return parsed["results"]
            if "rows" in parsed:
                return parsed["rows"]
        if isinstance(parsed, list):
            return parsed
        return []

    def create(self, collection: str, inp: dict):
        cmd = [
            GENTS_BIN,
            "utils",
            "data",
            "document",
            "create",
            "--home",
            self.home,
            "--graphql",
            self.graphql_url,
            "--schema",
            self.per_collection_schema[collection],
            "--json",
            json.dumps(inp),
            collection,
        ]
        return parse_json_output(run_cmd(cmd, timeout=30).stdout)


class RaftGentsBridge:
    """Watches pending `RaftCommand` docs in the Gents node, executes them on
    the real 3-node `defra-raft` cluster, writes back results, and projects
    `RaftGroupStatus`, `RaftKvView`, `RaftLeaseView`, `RaftTaskView`, and
    `RaftCheckpoint` into the Gents node."""

    def __init__(self, nodes: list[RaftNodeProc], gents: GentsDataClient):
        self.nodes = nodes
        self.gents = gents
        self.stop_event = threading.Event()
        self.seen_checkpoints: set[str] = set()
        self.processed_req_ids: set[str] = set()
        self.last_status: dict | None = None
        self.last_kv: dict[str, tuple[str, int]] = {}
        self.last_leases: dict[str, tuple[str, int, int]] = {}
        self.last_tasks: dict[str, tuple[str, int, int, str]] = {}
        self.commands_processed: list[dict] = []
        self.thread = threading.Thread(target=self._run, daemon=True)

    def leader(self) -> RaftNodeProc:
        for n in self.nodes:
            st = n.call_ok({"argv": ["cluster", "status", GROUP_ID]})
            if st.get("role") == "leader" and st.get("committed_in_current_term"):
                return n
        raise RuntimeError("no ready raft leader")

    def project_all(self):
        ldr = self.leader()
        st = ldr.call_ok({"argv": ["cluster", "status", GROUP_ID]})
        st_fields = {
            "group_id": GROUP_ID,
            "self_did": st["self_did"],
            "role": st["role"],
            "term": st["term"],
            "leader_did": st.get("leader_did") or "",
            "commit_index": st["commit_index"],
            "applied_index": st["applied_index"],
            "voters_json": json.dumps(st["voters"]),
            "learners_json": json.dumps(st["learners"]),
        }
        if self.last_status != st_fields:
            self.gents.create("RaftGroupStatus", st_fields)
            self.last_status = st_fields

        # Project KV from leader's DefraDB RaftKvView -> Gents RaftKvView
        kv_rows = (
            ldr.call_ok(
                {
                    "op": "graphql",
                    "query": f'query {{ RaftKvView(filter: {{ group_id: {{ _eq: "{GROUP_ID}" }} }}) {{ key value version }} }}',
                }
            ).get("RaftKvView")
            or []
        )
        for r in kv_rows:
            sig = (r["value"], r["version"])
            if self.last_kv.get(r["key"]) != sig:
                self.gents.create(
                    "RaftKvView",
                    {
                        "group_id": GROUP_ID,
                        "key": r["key"],
                        "value": r["value"],
                        "version": r["version"],
                    },
                )
                self.last_kv[r["key"]] = sig

        # Project Leases (with empty holder_did tombstone when released)
        lease_rows = (
            ldr.call_ok(
                {
                    "op": "graphql",
                    "query": f'query {{ RaftLeaseView(filter: {{ group_id: {{ _eq: "{GROUP_ID}" }} }}) {{ name holder_did fencing_token expires_at_tick }} }}',
                }
            ).get("RaftLeaseView")
            or []
        )
        current_names = set()
        for r in lease_rows:
            current_names.add(r["name"])
            sig = (r["holder_did"], r["fencing_token"], r["expires_at_tick"])
            if self.last_leases.get(r["name"]) != sig:
                self.gents.create(
                    "RaftLeaseView",
                    {
                        "group_id": GROUP_ID,
                        "name": r["name"],
                        "holder_did": r["holder_did"],
                        "fencing_token": r["fencing_token"],
                        "expires_at_tick": r["expires_at_tick"],
                    },
                )
                self.last_leases[r["name"]] = sig
        for released_name in list(self.last_leases.keys()):
            if released_name not in current_names:
                _, prev_tok, prev_exp = self.last_leases.pop(released_name)
                self.gents.create(
                    "RaftLeaseView",
                    {
                        "group_id": GROUP_ID,
                        "name": released_name,
                        "holder_did": "",
                        "fencing_token": prev_tok,
                        "expires_at_tick": prev_exp,
                    },
                )

        # Project Durable Task Queue
        tasks = ldr.call_ok({"argv": ["queue", "list", GROUP_ID]}).get("tasks") or []
        for t in tasks:
            sig = (t["status"], t["fencing_token"], t["attempts"], t["result"])
            if self.last_tasks.get(t["task_id"]) != sig:
                self.gents.create(
                    "RaftTaskView",
                    {
                        "group_id": GROUP_ID,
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
                self.last_tasks[t["task_id"]] = sig

        # Project Checkpoints
        insp = ldr.call_ok({"argv": ["recovery", "inspect", GROUP_ID]})
        for cp in insp.get("checkpoints") or []:
            cid = cp["checkpoint_id"]
            if cid in self.seen_checkpoints:
                continue
            self.gents.create(
                "RaftCheckpoint",
                {
                    "group_id": GROUP_ID,
                    "checkpoint_id": cid,
                    "parent_checkpoint_id": cp.get("parent_id") or "",
                    "term": cp["term"],
                    "last_index": cp["last_index"],
                    "voters_json": json.dumps(cp["voters"]),
                    "state_sha256": cp["state_sha256"],
                    "state_json": cp["state_json"],
                },
            )
            self.seen_checkpoints.add(cid)

    def _execute_command_doc(self, row: dict):
        gid = row["group_id"]
        req_id = row["request_id"]
        if req_id in self.processed_req_ids:
            return
        self.processed_req_ids.add(req_id)
        principal = row.get("principal_did") or ""
        cmd_raw = row["command_json"]
        ldr = self.leader()
        # Submit via leader's GraphQL RaftCommand so we exercise the exact
        # production `process_pending_command_docs` path (including empty actor
        # DID defaulting to Gents-stamped `principal_did`!).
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
        final_status = "error"
        final_result = json.dumps({"error": "timed out waiting for raft leader commit"})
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
                final_result = rows[0]["result_json"]
                break
            time.sleep(0.05)

        self.gents.create(
            "RaftCommand",
            {
                "group_id": gid,
                "request_id": req_id,
                "principal_did": principal,
                "command_json": cmd_raw,
                "status": final_status,
                "result_json": final_result,
            },
        )
        self.commands_processed.append(
            {
                "request_id": req_id,
                "principal_did": principal,
                "status": final_status,
                "result": final_result,
            }
        )
        self.project_all()

    def _run(self):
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
            except Exception as exc:
                print(f"[bridge warn] {exc}", file=sys.stderr, flush=True)
            time.sleep(0.25)

    def start(self):
        self.project_all()
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread.is_alive():
            self.thread.join(timeout=5)


def main():
    if BACKEND_PRESET == "openai" and not os.environ.get("OPENAI_API_KEY"):
        sys.exit("OPENAI_API_KEY must be set (or set GENTS_EVAL_BACKEND=openrouter)")
    if BACKEND_PRESET == "openrouter" and not os.environ.get("OPENROUTER_API_KEY"):
        sys.exit("OPENROUTER_API_KEY must be set (or set GENTS_EVAL_BACKEND/GENTS_EVAL_MODEL)")

    print("==> Building defra-raft-cli & gents/defra_raft pack...", flush=True)
    run_cmd(["cargo", "build", "-p", "defra-raft-cli"], env=os.environ.copy())
    cli_bin = str(ROOT / "target/debug/defra-raft-cli")
    pack_out = "/tmp/gents.defra_raft-eval.pack"
    run_cmd([GENTS_BIN, "config", "pack", "build", str(ROOT / "pack"), "--out", pack_out])

    with tempfile.TemporaryDirectory(prefix="defra-raft-gents-eval-") as td:
        tmp = Path(td)
        gents_home = tmp / "gents-home"
        http_port = free_port()
        graphql_url = f"http://127.0.0.1:{http_port}/api/v0/graphql"

        print(f"==> Booting real 3-process defra-raft cluster ({GROUP_ID})...", flush=True)
        raft_nodes = [
            RaftNodeProc(cli_bin, f"n{i}", tmp / f"raft-n{i}") for i in range(3)
        ]
        voters = [[n.did, n.p2p_addr] for n in raft_nodes]
        for n in raft_nodes:
            n.call_ok({"argv": ["cluster", "create", GROUP_ID], "options": {"voters": voters}})

        deadline = time.time() + 15
        while time.time() < deadline:
            if any(
                n.call_ok({"argv": ["cluster", "status", GROUP_ID]}).get("committed_in_current_term")
                and n.call_ok({"argv": ["cluster", "status", GROUP_ID]}).get("role") == "leader"
                for n in raft_nodes
            ):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("3-node defra-raft cluster failed to elect leader")

        print(
            f"==> Initializing isolated Gents home ({BACKEND_PRESET}/{MODEL_NAME})...",
            flush=True,
        )
        run_cmd(
            [
                GENTS_BIN,
                "init",
                "--home",
                str(gents_home),
                "--backend-preset",
                BACKEND_PRESET,
                "--model-name",
                MODEL_NAME,
                "--tool-package",
                "minimal",
                "--identity-backend",
                "file",
            ]
        )

        # Boot Gents server in background
        server_log = open(tmp / "gents-server.log", "w")
        server_proc = subprocess.Popen(
            [
                GENTS_BIN,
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
        bridge = None
        try:
            # Wait for Gents HTTP server AND runtime.json readiness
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
            time.sleep(0.5)

            # Discover default agent DID
            agents_out = run_cmd(
                [
                    GENTS_BIN,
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
            agents_json = parse_json_output(agents_out)
            if isinstance(agents_json, dict) and "items" in agents_json:
                agent_list = agents_json["items"]
            elif isinstance(agents_json, dict) and "agents" in agents_json:
                agent_list = agents_json["agents"]
            elif isinstance(agents_json, list):
                agent_list = agents_json
            else:
                raise RuntimeError(f"unexpected agent list output: {agents_out}")
            agent_did = agent_list[0].get("agent_did") or agent_list[0].get("did") or agent_list[0].get("id")
            assert agent_did, f"could not extract agent_did from {agent_list}"
            print(f"==> Default Gents agent DID: {agent_did}", flush=True)

            # Install & wire `gents/defra_raft` pack into the default agent
            print("==> Installing & wiring gents/defra_raft pack...", flush=True)
            run_cmd(
                [
                    GENTS_BIN,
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

            gents_data = GentsDataClient(gents_home, graphql_url, tmp / "schemas")
            bridge = RaftGentsBridge(raft_nodes, gents_data)
            bridge.start()

            # TURN 1: Drive the full Raft coordination lifecycle with live inference!
            prompt_1 = (
                f"You have the `raft` coordination tool wired to Raft group `{GROUP_ID}`. "
                "Execute the following full lifecycle step-by-step using the `raft` tool "
                "(remember every write needs a unique `options.request_id`, and after each write "
                "check `command status <request_id> eval-swarm` if needed to read its committed result/fencing_token):\n"
                f"1. Inspect cluster status of `{GROUP_ID}`.\n"
                f"2. Use `kv cas` to create key `release` with value `v1` (`expected_version: 0`), then read it back with `kv get`.\n"
                f"3. Acquire fenced lock `deploy-lock` (you may omit `holder_did` so it defaults to your DID), check its returned fencing_token, and release `deploy-lock` with that token.\n"
                f"4. Enqueue task `job-eval-1` on queue `amygdala` with payload `eval-run`, claim it from `amygdala`, ack `job-eval-1` with the returned fencing_token and result `eval-ok`, and inspect `job-eval-1`.\n"
                f"5. Anchor a recovery checkpoint via `recovery checkpoint {GROUP_ID}`, then run `recovery inspect {GROUP_ID}`.\n"
                "Finally summarize the committed values, fencing tokens, task status, and checkpoint ID."
            )
            print("==> Running LIVE Gents inference Turn 1 (full Raft lifecycle)...", flush=True)
            turn1 = run_cmd(
                [GENTS_BIN, "--home", str(gents_home), "-p", prompt_1],
                timeout=180,
            )
            print("--- Turn 1 Agent Reply ---\n" + turn1.stdout.strip() + "\n--------------------------", flush=True)

            # Give bridge a moment to settle final projection
            time.sleep(0.5)
            bridge.project_all()

            # GRADE TURN 1 AGAINST REAL 3-NODE RAFT CLUSTER STATE!
            ldr = bridge.leader()
            kv_res = ldr.call_ok({"argv": ["kv", "get", GROUP_ID, "release"]})
            assert kv_res["entry"] and kv_res["entry"]["value"] == "v1", f"KV release check failed: {kv_res}"

            lock_res = ldr.call_ok({"argv": ["lock", "status", GROUP_ID, "deploy-lock"]})
            assert lock_res["lease"] is None, f"deploy-lock should be released: {lock_res}"

            task_res = ldr.call_ok({"argv": ["queue", "inspect", GROUP_ID, "job-eval-1"]})
            assert task_res["task"] is not None, f"job-eval-1 missing: {task_res}"
            assert task_res["task"]["status"] == "completed", f"job-eval-1 not completed: {task_res}"
            assert task_res["task"]["result"], f"job-eval-1 empty result: {task_res}"
            assert task_res["task"]["fencing_token"] >= 2, f"expected >=2 fencing tokens across lock+task: {task_res}"

            insp = ldr.call_ok({"argv": ["recovery", "inspect", GROUP_ID]})
            assert insp["lineage"]["kind"] == "linear", f"expected linear checkpoint DAG: {insp}"
            base_cp_id = insp["lineage"]["head_ids"][0]

            # Verify Gents cryptographically stamped principal_did == agent_did on every RaftCommand!
            assert len(bridge.commands_processed) >= 6, f"expected >=6 RaftCommands, got {len(bridge.commands_processed)}"
            for c in bridge.commands_processed:
                assert c["principal_did"] == agent_did, f"expected principal_did={agent_did}, got {c}"

            # TURN 2: Inject simulated dual force-recovery fork into Gents RaftCheckpoint DAG
            # and verify the live Gents agent detects the exact fork heads & LCA!
            print(f"==> Injecting simulated forked checkpoints off LCA `{base_cp_id}`...", flush=True)
            gents_data.create(
                "RaftCheckpoint",
                {
                    "group_id": GROUP_ID,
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
                    "group_id": GROUP_ID,
                    "checkpoint_id": "cp-fork-b",
                    "parent_checkpoint_id": base_cp_id,
                    "term": 9,
                    "last_index": 52,
                    "voters_json": json.dumps([raft_nodes[1].did]),
                    "state_sha256": "sha-branch-b",
                    "state_json": "{}",
                },
            )

            prompt_2 = (
                f"Run `recovery inspect {GROUP_ID}` using the `raft` tool right now. "
                "Report whether the checkpoint lineage is `linear` or `forked`, and list "
                "the exact `head_ids` and `lca_id` returned by the tool."
            )
            print("==> Running LIVE Gents inference Turn 2 (DAG fork-lineage diagnosis)...", flush=True)
            turn2 = run_cmd(
                [GENTS_BIN, "--home", str(gents_home), "-p", prompt_2],
                timeout=120,
            )
            print("--- Turn 2 Agent Reply ---\n" + turn2.stdout.strip() + "\n--------------------------", flush=True)

            reply2 = turn2.stdout
            assert "forked" in reply2.lower(), f"Turn 2 missed forked status: {reply2}"
            assert "cp-fork-a" in reply2 and "cp-fork-b" in reply2, f"Turn 2 missed fork heads: {reply2}"
            assert base_cp_id in reply2, f"Turn 2 missed exact LCA `{base_cp_id}`: {reply2}"

            print(
                json.dumps(
                    {
                        "eval": "gents_live_raft_lifecycle",
                        "verdict": "PASS",
                        "model": f"{BACKEND_PRESET}/{MODEL_NAME}",
                        "agent_did": agent_did,
                        "commands_committed": len(bridge.commands_processed),
                        "checks": {
                            "kv_cas_v1_committed": True,
                            "fenced_lock_acquired_and_released": True,
                            "amygdala_task_completed": True,
                            "principal_did_cryptographically_stamped": True,
                            "checkpoint_anchored_linear": base_cp_id,
                            "fork_lineage_lca_diagnosed": {
                                "heads": ["cp-fork-a", "cp-fork-b"],
                                "lca_id": base_cp_id,
                            },
                        },
                    },
                    indent=2,
                ),
                flush=True,
            )
        finally:
            if bridge:
                bridge.stop()
            server_proc.terminate()
            try:
                server_proc.wait(timeout=5)
            except Exception:
                server_proc.kill()
            server_log.close()
            for n in raft_nodes:
                n.stop()


if __name__ == "__main__":
    main()
