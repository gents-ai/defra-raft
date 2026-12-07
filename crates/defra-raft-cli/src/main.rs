use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use crypto::{generate_ed25519, Key};
use defra_node::{Node, PincConfig, SigningKey};
use defra_raft_core::{ConfChangeAction, CoordCommand};
use defra_raft_node::{GroupTuningPatch, HostOptions, MultiRaftHost, RaftMount};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Parser)]
#[command(
    name = "defra-raft",
    about = "Embedded DefraDB + stack-native Multi-Raft CLI & multi-node test driver"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Boot an embedded defra-node with Multi-Raft mounted on defra-pinc and
    /// accept newline-delimited JSON commands on stdin (zero HTTP ports, zero
    /// Raft protocol boot flags — all per-group tuning lives in document state).
    Node {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:0")]
        bind: SocketAddr,
        /// Allow client-supplied logical `now_tick` values (for deterministic tests only;
        /// disabled by default in production so leaders own monotonic wall-ms lease clocks).
        #[arg(long, default_value_t = false)]
        allow_client_ticks: bool,
    },
}

fn load_or_create_ed25519_key(dir: &Path) -> Result<Vec<u8>> {
    use std::io::Write;
    std::fs::create_dir_all(dir)?;
    let key_path = dir.join("node.ed25519.key");
    if key_path.exists() {
        let bytes = std::fs::read(&key_path)?;
        if bytes.len() < 32 {
            bail!(
                "refusing to replace corrupt Ed25519 key at {} ({} bytes < 32)",
                key_path.display(),
                bytes.len()
            );
        }
        return Ok(bytes);
    }
    let key = generate_ed25519().map_err(|e| anyhow::anyhow!("generate ed25519: {e}"))?;
    let raw = key.raw().to_vec();
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(&key_path)?;
    file.write_all(&raw)?;
    file.sync_all()?;
    Ok(raw)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    match Cli::parse().cmd {
        Cmd::Node {
            data_dir,
            bind,
            allow_client_ticks,
        } => run_node(data_dir, bind, allow_client_ticks).await,
    }
}

async fn run_node(data_dir: PathBuf, bind: SocketAddr, allow_client_ticks: bool) -> Result<()> {
    let key_bytes = load_or_create_ed25519_key(&data_dir)?;
    let pinc = PincConfig {
        bind,
        secret_key_path: Some(data_dir.join("pinc.key")),
        ..PincConfig::default()
    };

    let mount = RaftMount::new();
    let builder = Node::builder()
        .data_path(data_dir.join("db"))
        .with_signing_key(SigningKey::Ed25519(key_bytes))
        .with_pinc(pinc);
    let node = Arc::new(mount.register_on(builder).build().await?);

    let host = MultiRaftHost::start(Arc::clone(&node), mount, HostOptions { allow_client_ticks }).await?;
    host.start_command_watcher().await?;

    let mut stdout = tokio::io::stdout();
    write_json(
        &mut stdout,
        json!({ "ready": true, "did": host.self_did(), "p2p_addr": host.listen_addr().await? }),
    )
    .await?;

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(err) => {
                write_json(&mut stdout, json!({ "ok": false, "error": err.to_string() })).await?;
                continue;
            }
        };
        if req.get("op").and_then(Value::as_str) == Some("shutdown") {
            host.shutdown().await;
            let _ = node.shutdown().await;
            write_json(&mut stdout, json!({ "ok": true, "shutdown": true })).await?;
            break;
        }
        let resp = match dispatch(&host, &req).await {
            Ok(data) => json!({ "ok": true, "data": data }),
            Err(err) => json!({ "ok": false, "error": err.to_string() }),
        };
        write_json(&mut stdout, resp).await?;
    }
    host.shutdown().await;
    let _ = node.shutdown().await;
    Ok(())
}

async fn write_json(stdout: &mut tokio::io::Stdout, val: Value) -> Result<()> {
    stdout.write_all(val.to_string().as_bytes()).await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await?;
    Ok(())
}

fn req_str<'a>(req: &'a Value, field: &str) -> Result<&'a str> {
    req.get(field)
        .and_then(Value::as_str)
        .with_context(|| format!("missing string field `{field}`"))
}

fn opt_str(req: &Value, field: &str) -> Option<String> {
    req.get(field)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn opt_bool(req: &Value, field: &str, default: bool) -> bool {
    req.get(field).and_then(Value::as_bool).unwrap_or(default)
}

fn parse_peer_pairs(req: &Value, field: &str) -> Result<Vec<(String, String)>> {
    let arr = req
        .get(field)
        .and_then(Value::as_array)
        .with_context(|| format!("missing array field `{field}`"))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let pair = item
            .as_array()
            .filter(|a| a.len() == 2)
            .context("each peer entry must be [did, p2p_addr]")?;
        out.push((
            pair[0].as_str().context("peer did must be string")?.to_owned(),
            pair[1].as_str().context("peer addr must be string")?.to_owned(),
        ));
    }
    Ok(out)
}

type Route = (&'static [(&'static str, &'static str)], &'static str, &'static [&'static str]);

const ARGV_ROUTES: &[Route] = &[
    (&[("cluster", "create"), ("create", "cluster")], "cluster_init", &["group_id"]),
    (&[("cluster", "join"), ("join", "cluster")], "cluster_join", &["group_id"]),
    (&[("cluster", "rejoin"), ("rejoin", "cluster")], "cluster_rejoin", &["group_id"]),
    (&[("cluster", "status"), ("cluster", "inspect"), ("inspect", "cluster")], "status", &["group_id"]),
    (&[("cluster", "config"), ("config", "cluster")], "cluster_config", &["group_id"]),
    (&[("cluster", "tune"), ("tune", "cluster")], "group_tune", &["group_id"]),
    (&[("member", "add"), ("add", "member")], "member_add_learner", &["group_id", "target_did"]),
    (&[("member", "promote"), ("promote", "member")], "member_promote", &["group_id", "target_did"]),
    (&[("member", "remove"), ("remove", "member")], "member_remove", &["group_id", "target_did"]),
    (&[("member", "move"), ("move", "member")], "update_peer_addr", &["group_id", "did", "addr"]),
    (&[("leader", "transfer"), ("transfer", "leader")], "transfer_leader", &["group_id", "target_did"]),
    (&[("log", "compact"), ("compact", "log")], "compact", &["group_id"]),
    (&[("kv", "put"), ("put", "kv")], "kv_put", &["group_id", "key", "value"]),
    (&[("kv", "cas"), ("cas", "kv")], "kv_cas", &["group_id", "key", "value"]),
    (&[("kv", "get"), ("get", "kv")], "kv_get", &["group_id", "key"]),
    (&[("kv", "del"), ("kv", "delete"), ("delete", "kv"), ("del", "kv")], "kv_delete", &["group_id", "key"]),
    (&[("lock", "acquire"), ("acquire", "lock")], "lock_acquire", &["group_id", "name"]),
    (&[("lock", "renew"), ("renew", "lock")], "lock_renew", &["group_id", "name"]),
    (&[("lock", "release"), ("release", "lock")], "lock_release", &["group_id", "name"]),
    (&[("lock", "status"), ("lock", "inspect"), ("inspect", "lock")], "lock_status", &["group_id", "name"]),
    (&[("barrier", "arrive"), ("arrive", "barrier")], "barrier_arrive", &["group_id", "name"]),
    (&[("vote", "propose"), ("propose", "vote")], "vote_propose", &["group_id", "proposal_id"]),
    (&[("vote", "cast"), ("cast", "vote")], "vote_cast", &["group_id", "proposal_id"]),
    (&[("queue", "enqueue"), ("enqueue", "task")], "queue_enqueue", &["group_id", "queue", "task_id"]),
    (&[("queue", "claim"), ("claim", "task")], "queue_claim", &["group_id", "queue"]),
    (&[("queue", "heartbeat"), ("heartbeat", "task")], "queue_heartbeat", &["group_id", "task_id"]),
    (&[("queue", "ack"), ("ack", "task")], "queue_ack", &["group_id", "task_id"]),
    (&[("queue", "nack"), ("nack", "task")], "queue_nack", &["group_id", "task_id"]),
    (&[("queue", "fail"), ("fail", "task")], "queue_fail", &["group_id", "task_id"]),
    (&[("queue", "inspect"), ("queue", "status"), ("inspect", "task")], "queue_inspect", &["group_id", "task_id"]),
    (&[("queue", "list"), ("list", "tasks")], "queue_list", &["group_id", "queue"]),
    (&[("recovery", "checkpoint"), ("checkpoint", "recovery"), ("anchor", "checkpoint")], "recovery_checkpoint", &["group_id"]),
    (&[("recovery", "inspect"), ("inspect", "recovery")], "recovery_inspect", &["group_id"]),
    (&[("recovery", "import"), ("import", "checkpoints")], "recovery_import", &["group_id"]),
    (&[("recovery", "force"), ("force", "recovery")], "recovery_force", &["group_id"]),
    (&[("recovery", "reconcile"), ("reconcile", "recovery")], "recovery_reconcile", &["group_id"]),
];

/// Normalize an `etcdctl`-style `{argv, options}` request into the internal flat request format.
fn normalize_argv_request(req: &Value) -> Result<Value> {
    let Some(argv_val) = req.get("argv").and_then(Value::as_array) else {
        return Ok(req.clone());
    };
    let argv: Vec<&str> = argv_val.iter().filter_map(Value::as_str).collect();
    let mut out = req
        .get("options")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let a0 = argv.first().copied().unwrap_or("help");
    let a1 = argv.get(1).copied().unwrap_or("");
    let args = argv.get(2..).unwrap_or(&[]);

    let Some(&(_, op, pos_fields)) = ARGV_ROUTES
        .iter()
        .find(|(aliases, _, _)| aliases.contains(&(a0, a1)))
    else {
        bail!("unknown argv command `{}`", argv.join(" "));
    };
    for (idx, field) in pos_fields.iter().enumerate() {
        if !out.contains_key(*field) {
            if let Some(v) = args.get(idx) {
                out.insert((*field).to_owned(), Value::String((*v).to_owned()));
            }
        }
    }
    if op == "member_add_learner" {
        if let Some(addr) = out.remove("addr") {
            out.entry("target_addr".to_owned()).or_insert(addr);
        }
    }
    out.insert("op".to_owned(), Value::String(op.to_owned()));
    Ok(Value::Object(out))
}

fn decode_coord_command(host: &MultiRaftHost, op: &str, req: &Value) -> Result<CoordCommand> {
    let mut obj = req.as_object().cloned().unwrap_or_default();
    let mapped_op = match op.strip_prefix("queue_") {
        Some(rest) => format!("task_{rest}"),
        None => op.to_owned(),
    };
    obj.insert("op".to_owned(), Value::String(mapped_op.clone()));
    if matches!(
        mapped_op.as_str(),
        "task_claim" | "task_heartbeat" | "task_ack" | "task_nack" | "task_fail"
    ) {
        let missing = obj
            .get("worker_did")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty);
        if missing {
            obj.insert("worker_did".to_owned(), Value::String(host.self_did().to_owned()));
        }
    }
    if matches!(mapped_op.as_str(), "task_claim" | "task_heartbeat") && !obj.contains_key("ttl_ticks") {
        obj.insert("ttl_ticks".to_owned(), json!(30_000u64));
    }
    for field in ["payload", "result", "error"] {
        if let Some(val) = obj.get(field).cloned() {
            if !val.is_string() {
                obj.insert(field.to_owned(), Value::String(val.to_string()));
            }
        } else if mapped_op == "task_enqueue" && field == "payload" {
            obj.insert("payload".to_owned(), Value::String(String::new()));
        }
    }
    serde_json::from_value(Value::Object(obj)).with_context(|| format!("invalid `{op}` command"))
}

async fn dispatch(host: &Arc<MultiRaftHost>, req: &Value) -> Result<Value> {
    let normalized = normalize_argv_request(req)?;
    let req = &normalized;
    let req_id = opt_str(req, "request_id");
    let principal = opt_str(req, "principal_did");
    let op = req_str(req, "op")?;
    match op {
        "cluster_init" => {
            let group_id = req_str(req, "group_id")?;
            host.create_group(group_id, parse_peer_pairs(req, "voters")?).await?;
            Ok(json!({ "group_id": group_id, "created": true }))
        }
        "cluster_join" => {
            let group_id = req_str(req, "group_id")?;
            host.join_group(group_id, parse_peer_pairs(req, "peers")?).await?;
            Ok(json!({ "group_id": group_id, "joined": true }))
        }
        "cluster_rejoin" => {
            let group_id = req_str(req, "group_id")?;
            host.rejoin_group(group_id, parse_peer_pairs(req, "peers")?).await?;
            Ok(json!({ "group_id": group_id, "rejoined": true }))
        }
        "status" => Ok(serde_json::to_value(host.status(req_str(req, "group_id")?).await?)?),
        "cluster_config" => {
            let cfg = host
                .group_config(req_str(req, "group_id")?, opt_bool(req, "linearizable", true))
                .await?;
            Ok(serde_json::to_value(cfg)?)
        }
        "group_tune" => {
            let group_id = req_str(req, "group_id")?;
            let patch: GroupTuningPatch =
                serde_json::from_value(req.clone()).context("invalid group_tune fields")?;
            let (idx, out) = host.tune_group(group_id, req_id, principal, patch).await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "member_add_learner" => {
            let idx = host
                .propose_conf_change(
                    req_str(req, "group_id")?,
                    ConfChangeAction::AddLearner,
                    req_str(req, "target_did")?,
                    opt_str(req, "target_addr"),
                )
                .await?;
            Ok(json!({ "committed_index": idx }))
        }
        "member_promote" => {
            let idx = host
                .propose_conf_change(
                    req_str(req, "group_id")?,
                    ConfChangeAction::PromoteVoter,
                    req_str(req, "target_did")?,
                    None,
                )
                .await?;
            Ok(json!({ "committed_index": idx }))
        }
        "member_remove" => {
            let idx = host
                .propose_conf_change(
                    req_str(req, "group_id")?,
                    ConfChangeAction::RemoveMember,
                    req_str(req, "target_did")?,
                    None,
                )
                .await?;
            Ok(json!({ "committed_index": idx }))
        }
        "update_peer_addr" => {
            host.update_peer_addr(req_str(req, "group_id")?, req_str(req, "did")?, req_str(req, "addr")?)
                .await?;
            Ok(json!({ "updated": true }))
        }
        "transfer_leader" => {
            host.transfer_leader(req_str(req, "group_id")?, req_str(req, "target_did")?)
                .await?;
            Ok(json!({ "transferred": true }))
        }
        "compact" => Ok(json!({ "snapshot_index": host.compact_now(req_str(req, "group_id")?).await? })),
        "kv_get" => {
            let entry = host
                .kv_get(
                    req_str(req, "group_id")?,
                    req_str(req, "key")?,
                    opt_bool(req, "linearizable", true),
                )
                .await?;
            Ok(json!({ "entry": entry }))
        }
        "lock_status" => {
            let lease = host
                .lease_get(
                    req_str(req, "group_id")?,
                    req_str(req, "name")?,
                    opt_bool(req, "linearizable", true),
                )
                .await?;
            Ok(json!({ "lease": lease }))
        }
        "queue_inspect" => {
            let task = host
                .task_get(
                    req_str(req, "group_id")?,
                    req_str(req, "task_id")?,
                    opt_bool(req, "linearizable", true),
                )
                .await?;
            Ok(json!({ "task": task }))
        }
        "queue_list" => {
            let tasks = host
                .task_list(
                    req_str(req, "group_id")?,
                    opt_str(req, "queue").as_deref(),
                    opt_bool(req, "linearizable", true),
                )
                .await?;
            Ok(json!({ "tasks": tasks }))
        }
        "kv_put" | "kv_cas" | "kv_delete" | "lock_acquire" | "lock_renew" | "lock_release"
        | "queue_enqueue" | "queue_claim" | "queue_heartbeat" | "queue_ack" | "queue_nack"
        | "queue_fail" | "barrier_arrive" | "vote_propose" | "vote_cast" => {
            let group_id = req_str(req, "group_id")?;
            let cmd = decode_coord_command(host, op, req)?;
            let (idx, out) = host
                .propose_idempotent(group_id, req_id, principal, cmd)
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "recovery_checkpoint" => {
            Ok(serde_json::to_value(host.anchor_checkpoint(req_str(req, "group_id")?).await?)?)
        }
        "recovery_inspect" => {
            Ok(serde_json::to_value(host.inspect_recovery(req_str(req, "group_id")?).await?)?)
        }
        "recovery_import" => {
            let cps_val = req
                .get("checkpoints")
                .context("missing array field `checkpoints`")?;
            let cps: Vec<defra_raft_node::StoredCheckpoint> =
                serde_json::from_value(cps_val.clone())?;
            Ok(json!({ "imported": host.import_checkpoints(&cps).await? }))
        }
        "recovery_force" => {
            let cp = host
                .force_recover_group(
                    req_str(req, "group_id")?,
                    parse_peer_pairs(req, "voters")?,
                    opt_str(req, "from_checkpoint_id"),
                )
                .await?;
            Ok(serde_json::to_value(cp)?)
        }
        "recovery_reconcile" => {
            let report = host
                .reconcile_forked_recovery(
                    req_str(req, "group_id")?,
                    parse_peer_pairs(req, "voters")?,
                    opt_str(req, "head_a_id"),
                    opt_str(req, "head_b_id"),
                )
                .await?;
            Ok(serde_json::to_value(report)?)
        }
        "graphql" => {
            let resp = host.node().execute(req_str(req, "query")?).await;
            if resp.has_errors() {
                bail!("graphql errors: {:?}", resp.errors);
            }
            Ok(resp.data.unwrap_or(Value::Null))
        }
        other => bail!("unknown op `{other}`"),
    }
}
