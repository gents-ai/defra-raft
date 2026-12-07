#!/usr/bin/env python3
"""Live-inference Gents eval driving the full `gents/defra_raft` lifecycle,
plus shared process/bridge/boot helpers reused by `visualizer.py`.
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
        idx = text.rfind("\n{")
        if idx != -1:
            return json.loads(text[idx + 1 :])
        idx = text.find("{")
        if idx != -1:
            return json.loads(text[idx:])
        raise


def parse_parent_ids(raw) -> list[str]:
    if not raw:
        return []
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if str(x).strip()]
    return [p.strip() for p in str(raw).split(",") if p.strip()]


class RaftNodeProc:
    """Real embedded `defra-raft-cli node` OS process (zero Raft protocol boot flags)."""

    def __init__(self, bin_path: str, name: str, data_dir: Path, log_path: Path | None = None):
        self.name = name
        self.lock = threading.Lock()
        self.log_fh = None
        env = os.environ.copy()
        env["RUST_MIN_STACK"] = "16777216"
        stderr_target = subprocess.DEVNULL
        if log_path is not None:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            env.setdefault("RUST_LOG", "defra_raft_node=info,defra_raft_core=info")
            self.log_fh = open(log_path, "a")
            stderr_target = self.log_fh
        self.proc = subprocess.Popen(
            [bin_path, "node", "--data-dir", str(data_dir)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr_target,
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
        finally:
            if self.log_fh is not None:
                try:
                    self.log_fh.close()
                except Exception:
                    pass
                self.log_fh = None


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
            return parsed.get("results") or parsed.get("rows") or []
        return parsed if isinstance(parsed, list) else []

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


def read_leader_views(ldr: RaftNodeProc, group_id: str) -> dict:
    """Read KV, Lease, Task, and replicated GroupConfig views from one Raft leader."""
    kv = (
        ldr.call_ok(
            {
                "op": "graphql",
                "query": f'query {{ RaftKvView(filter: {{ group_id: {{ _eq: "{group_id}" }} }}) {{ key value version }} }}',
            }
        ).get("RaftKvView")
        or []
    )
    leases = (
        ldr.call_ok(
            {
                "op": "graphql",
                "query": f'query {{ RaftLeaseView(filter: {{ group_id: {{ _eq: "{group_id}" }} }}) {{ name holder_did fencing_token expires_at_tick }} }}',
            }
        ).get("RaftLeaseView")
        or []
    )
    tasks = ldr.call_ok({"argv": ["queue", "list", group_id]}).get("tasks") or []
    config = ldr.call_ok({"argv": ["cluster", "config", group_id], "options": {"linearizable": False}})
    return {"kv": kv, "leases": leases, "tasks": tasks, "config": config}


def submit_leader_command(
    ldr: RaftNodeProc,
    group_id: str,
    request_id: str,
    principal: str,
    cmd_raw: str,
    timeout: float = 15.0,
) -> tuple[str, dict]:
    """Submit a pending `RaftCommand` into the leader's DefraDB and poll until committed/error."""
    esc = lambda s: s.replace("\\", "\\\\").replace('"', '\\"')
    ldr.call_ok(
        {
            "op": "graphql",
            "query": (
                f'mutation {{ create_RaftCommand(input: {{ group_id: "{group_id}", '
                f'request_id: "{esc(request_id)}", principal_did: "{esc(principal)}", '
                f'command_json: "{esc(cmd_raw)}", status: "pending", result_json: "" }}) {{ _docID }} }}'
            ),
        }
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        q = ldr.call_ok(
            {
                "op": "graphql",
                "query": f'query {{ RaftCommand(filter: {{ request_id: {{ _eq: "{esc(request_id)}" }} }}) {{ status result_json }} }}',
            }
        )
        rows = q.get("RaftCommand") or []
        if rows and rows[0]["status"] != "pending":
            raw_res = rows[0]["result_json"]
            try:
                parsed = json.loads(raw_res)
            except Exception:
                parsed = {"raw": raw_res}
            return rows[0]["status"], parsed
        time.sleep(0.05)
    return "error", {"error": "timed out waiting for raft leader commit"}


def project_group_views(
    gents: GentsDataClient,
    group_id: str,
    ldr: RaftNodeProc,
    all_nodes: list[RaftNodeProc],
    caches: dict,
) -> None:
    """Delta-project status, config, KV, leases, tasks, and multi-parent checkpoints into Gents."""
    st = ldr.call_ok({"argv": ["cluster", "status", group_id]})
    st_fields = {
        "group_id": group_id,
        "self_did": st["self_did"],
        "role": st["role"],
        "term": st["term"],
        "leader_did": st.get("leader_did") or "",
        "commit_index": st["commit_index"],
        "applied_index": st["applied_index"],
        "voters_json": json.dumps(st["voters"]),
        "learners_json": json.dumps(st["learners"]),
    }
    if caches.get("status") != st_fields:
        gents.create("RaftGroupStatus", st_fields)
        caches["status"] = st_fields

    views = read_leader_views(ldr, group_id)
    cfg_fields = {"group_id": group_id, **views["config"]}
    if caches.get("config") != cfg_fields:
        gents.create("RaftGroupConfig", cfg_fields)
        caches["config"] = cfg_fields

    last_kv = caches.setdefault("kv", {})
    for r in views["kv"]:
        sig = (r["value"], r["version"])
        if last_kv.get(r["key"]) != sig:
            gents.create("RaftKvView", {"group_id": group_id, "key": r["key"], "value": r["value"], "version": r["version"]})
            last_kv[r["key"]] = sig

    last_leases = caches.setdefault("leases", {})
    current_names = set()
    for r in views["leases"]:
        current_names.add(r["name"])
        sig = (r["holder_did"], r["fencing_token"], r["expires_at_tick"])
        if last_leases.get(r["name"]) != sig:
            gents.create(
                "RaftLeaseView",
                {
                    "group_id": group_id,
                    "name": r["name"],
                    "holder_did": r["holder_did"],
                    "fencing_token": r["fencing_token"],
                    "expires_at_tick": r["expires_at_tick"],
                },
            )
            last_leases[r["name"]] = sig
    for released_name in list(last_leases.keys()):
        if released_name not in current_names:
            _, prev_tok, prev_exp = last_leases.pop(released_name)
            gents.create(
                "RaftLeaseView",
                {
                    "group_id": group_id,
                    "name": released_name,
                    "holder_did": "",
                    "fencing_token": prev_tok,
                    "expires_at_tick": prev_exp,
                },
            )

    last_tasks = caches.setdefault("tasks", {})
    for t in views["tasks"]:
        sig = (t["status"], t["fencing_token"], t["attempts"], t["result"])
        if last_tasks.get(t["task_id"]) != sig:
            gents.create(
                "RaftTaskView",
                {
                    "group_id": group_id,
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
            last_tasks[t["task_id"]] = sig

    seen_cps = caches.setdefault("checkpoints", set())
    for n in all_nodes:
        try:
            insp = n.call_ok({"argv": ["recovery", "inspect", group_id]})
            for cp in insp.get("checkpoints") or []:
                cid = cp["checkpoint_id"]
                if cid in seen_cps:
                    continue
                pids = parse_parent_ids(cp.get("parent_ids") or cp.get("parent_id"))
                gents.create(
                    "RaftCheckpoint",
                    {
                        "group_id": group_id,
                        "checkpoint_id": cid,
                        "parent_checkpoint_id": ",".join(pids),
                        "term": cp["term"],
                        "last_index": cp["last_index"],
                        "voters_json": json.dumps(cp["voters"]),
                        "state_sha256": cp["state_sha256"],
                        "state_json": cp["state_json"],
                    },
                )
                seen_cps.add(cid)
        except Exception:
            continue


def boot_gents_node(
    gents_home: Path,
    pack_out: str,
    backend: str,
    model: str,
    log_path: Path,
) -> tuple[subprocess.Popen, object, int, str, str]:
    """Initialize an isolated Gents home, start `gents runtime server`, discover the default
    agent DID, and install/wire the built `gents/defra_raft` pack."""
    http_port = free_port()
    graphql_url = f"http://127.0.0.1:{http_port}/api/v0/graphql"
    run_cmd(
        [
            GENTS_BIN,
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
    server_log = open(log_path, "w")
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
    try:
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
        if isinstance(agents_json, dict):
            agent_list = agents_json.get("items") or agents_json.get("agents") or []
        elif isinstance(agents_json, list):
            agent_list = agents_json
        else:
            raise RuntimeError(f"unexpected agent list output: {agents_out}")
        agent_did = agent_list[0].get("agent_did") or agent_list[0].get("did") or agent_list[0].get("id")
        assert agent_did, f"could not extract agent_did from {agent_list}"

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
        return server_proc, server_log, http_port, graphql_url, agent_did
    except Exception:
        server_proc.terminate()
        try:
            server_proc.wait(timeout=5)
        except Exception:
            server_proc.kill()
        server_log.close()
        raise


class RaftGentsBridge:
    """Watches pending `RaftCommand` docs in Gents and executes them on the 3-node Raft cluster."""

    def __init__(self, nodes: list[RaftNodeProc], gents: GentsDataClient):
        self.nodes = nodes
        self.gents = gents
        self.stop_event = threading.Event()
        self.caches: dict = {}
        self.processed_req_ids: set[str] = set()
        self.commands_processed: list[dict] = []
        self.thread = threading.Thread(target=self._run, daemon=True)

    def leader(self) -> RaftNodeProc:
        for n in self.nodes:
            st = n.call_ok({"argv": ["cluster", "status", GROUP_ID]})
            if st.get("role") == "leader" and st.get("committed_in_current_term"):
                return n
        raise RuntimeError("no ready raft leader")

    def project_all(self):
        project_group_views(self.gents, GROUP_ID, self.leader(), self.nodes, self.caches)

    def _execute_command_doc(self, row: dict):
        gid, req_id = row["group_id"], row["request_id"]
        if req_id in self.processed_req_ids:
            return
        self.processed_req_ids.add(req_id)
        principal = row.get("principal_did") or ""
        cmd_raw = row["command_json"]
        final_status, parsed_res = submit_leader_command(self.leader(), gid, req_id, principal, cmd_raw)
        final_result = json.dumps(parsed_res)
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
            {"request_id": req_id, "principal_did": principal, "status": final_status, "result": final_result}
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

        print(f"==> Booting real 3-process defra-raft cluster ({GROUP_ID})...", flush=True)
        raft_nodes = [RaftNodeProc(cli_bin, f"n{i}", tmp / f"raft-n{i}") for i in range(3)]
        voters = [[n.did, n.p2p_addr] for n in raft_nodes]
        for n in raft_nodes:
            n.call_ok({"argv": ["cluster", "create", GROUP_ID], "options": {"voters": voters}})

        deadline = time.time() + 15
        while time.time() < deadline:
            if any(
                (st := n.call_ok({"argv": ["cluster", "status", GROUP_ID]})).get("committed_in_current_term")
                and st.get("role") == "leader"
                for n in raft_nodes
            ):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("3-node defra-raft cluster failed to elect leader")

        print(f"==> Initializing isolated Gents home ({BACKEND_PRESET}/{MODEL_NAME})...", flush=True)
        server_proc, server_log, _port, graphql_url, agent_did = boot_gents_node(
            gents_home, pack_out, BACKEND_PRESET, MODEL_NAME, tmp / "gents-server.log"
        )
        print(f"==> Default Gents agent DID: {agent_did}", flush=True)
        bridge = None
        try:
            gents_data = GentsDataClient(gents_home, graphql_url, tmp / "schemas")
            bridge = RaftGentsBridge(raft_nodes, gents_data)
            bridge.start()

            prompt_1 = (
                f"You have the `raft` coordination tool wired to Raft group `{GROUP_ID}`. "
                "Execute the following full lifecycle step-by-step using the `raft` tool "
                "(remember every write needs a unique `options.request_id`, and after each write "
                "check `command status <request_id> eval-swarm` if needed to read its committed result/fencing_token):\n"
                f"1. Inspect cluster status of `{GROUP_ID}` and tune `tick_ms: 40` via `cluster tune {GROUP_ID}`.\n"
                f"2. Use `kv cas` to create key `release` with value `v1` (`expected_version: 0`), then read it back with `kv get`.\n"
                f"3. Acquire fenced lock `deploy-lock` (you may omit `holder_did` so it defaults to your DID), check its returned fencing_token, and release `deploy-lock` with that token.\n"
                f"4. Enqueue task `job-eval-1` on queue `amygdala` with payload `eval-run`, claim it from `amygdala`, ack `job-eval-1` with the returned fencing_token and result `eval-ok`, and inspect `job-eval-1`.\n"
                f"5. Anchor a recovery checkpoint via `recovery checkpoint {GROUP_ID}`, then run `recovery inspect {GROUP_ID}`.\n"
                "Finally summarize the committed values, fencing tokens, task status, and checkpoint ID."
            )
            print("==> Running LIVE Gents inference Turn 1 (full Raft lifecycle)...", flush=True)
            turn1 = run_cmd([GENTS_BIN, "--home", str(gents_home), "-p", prompt_1], timeout=180)
            print("--- Turn 1 Agent Reply ---\n" + turn1.stdout.strip() + "\n--------------------------", flush=True)

            time.sleep(0.5)
            bridge.project_all()

            ldr = bridge.leader()
            kv_res = ldr.call_ok({"argv": ["kv", "get", GROUP_ID, "release"]})
            assert kv_res["entry"] and kv_res["entry"]["value"] == "v1", f"KV release check failed: {kv_res}"
            lock_res = ldr.call_ok({"argv": ["lock", "status", GROUP_ID, "deploy-lock"]})
            assert lock_res["lease"] is None, f"deploy-lock should be released: {lock_res}"
            task_res = ldr.call_ok({"argv": ["queue", "inspect", GROUP_ID, "job-eval-1"]})
            assert task_res["task"] and task_res["task"]["status"] == "completed", f"job-eval-1 failed: {task_res}"
            assert task_res["task"]["fencing_token"] >= 2, f"expected >=2 fencing tokens: {task_res}"

            insp = ldr.call_ok({"argv": ["recovery", "inspect", GROUP_ID]})
            assert insp["lineage"]["kind"] == "linear", f"expected linear checkpoint DAG: {insp}"
            base_cp_id = insp["lineage"]["head_ids"][0]

            assert len(bridge.commands_processed) >= 6
            for c in bridge.commands_processed:
                assert c["principal_did"] == agent_did, f"expected principal_did={agent_did}, got {c}"

            print(f"==> Injecting simulated forked checkpoints off LCA `{base_cp_id}`...", flush=True)
            for cid, did, idx, sha in [
                ("cp-fork-a", raft_nodes[0].did, 50, "sha-branch-a"),
                ("cp-fork-b", raft_nodes[1].did, 52, "sha-branch-b"),
            ]:
                gents_data.create(
                    "RaftCheckpoint",
                    {
                        "group_id": GROUP_ID,
                        "checkpoint_id": cid,
                        "parent_checkpoint_id": base_cp_id,
                        "term": 9,
                        "last_index": idx,
                        "voters_json": json.dumps([did]),
                        "state_sha256": sha,
                        "state_json": "{}",
                    },
                )

            prompt_2 = (
                f"Run `recovery inspect {GROUP_ID}` using the `raft` tool right now. "
                "Report whether the checkpoint lineage is `linear` or `forked`, and list "
                "the exact `head_ids` and `lca_id` returned by the tool."
            )
            print("==> Running LIVE Gents inference Turn 2 (DAG fork-lineage diagnosis)...", flush=True)
            turn2 = run_cmd([GENTS_BIN, "--home", str(gents_home), "-p", prompt_2], timeout=120)
            print("--- Turn 2 Agent Reply ---\n" + turn2.stdout.strip() + "\n--------------------------", flush=True)

            reply2 = turn2.stdout
            assert "forked" in reply2.lower() and "cp-fork-a" in reply2 and "cp-fork-b" in reply2 and base_cp_id in reply2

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
                            "fork_lineage_lca_diagnosed": {"heads": ["cp-fork-a", "cp-fork-b"], "lca_id": base_cp_id},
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
