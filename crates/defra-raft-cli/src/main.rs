use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use crypto::{generate_ed25519, Key};
use defra_node::{Node, PincConfig, SigningKey};
use defra_raft_core::{ConfChangeAction, CoordCommand, DEFAULT_SNAPSHOT_CHUNK_BYTES};
use defra_raft_node::{HostTiming, MultiRaftHost, RaftMount};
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
    /// accept newline-delimited JSON commands on stdin (zero HTTP ports).
    Node {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value = "127.0.0.1:0")]
        bind: SocketAddr,
        #[arg(long, default_value_t = 40)]
        tick_ms: u64,
        #[arg(long, default_value_t = 64)]
        snapshot_threshold: u64,
        #[arg(long, default_value_t = DEFAULT_SNAPSHOT_CHUNK_BYTES)]
        snapshot_chunk_bytes: usize,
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

    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Node {
            data_dir,
            bind,
            tick_ms,
            snapshot_threshold,
            snapshot_chunk_bytes,
            allow_client_ticks,
        } => {
            run_node(
                data_dir,
                bind,
                tick_ms,
                snapshot_threshold,
                snapshot_chunk_bytes,
                allow_client_ticks,
            )
            .await
        }
    }
}

async fn run_node(
    data_dir: PathBuf,
    bind: SocketAddr,
    tick_ms: u64,
    snapshot_threshold: u64,
    snapshot_chunk_bytes: usize,
    allow_client_ticks: bool,
) -> Result<()> {
    let key_bytes = load_or_create_ed25519_key(&data_dir)?;
    let db_dir = data_dir.join("db");
    let pinc_key = data_dir.join("pinc.key");

    let mut pinc = PincConfig::default();
    pinc.bind = bind;
    pinc.secret_key_path = Some(pinc_key);

    let mount = RaftMount::new();
    let builder = Node::builder()
        .data_path(&db_dir)
        .with_signing_key(SigningKey::Ed25519(key_bytes))
        .with_pinc(pinc);
    let node = Arc::new(mount.register_on(builder).build().await?);

    let timing = HostTiming {
        tick_interval: Duration::from_millis(tick_ms),
        snapshot_threshold_entries: snapshot_threshold,
        snapshot_chunk_bytes,
        allow_client_ticks,
        ..HostTiming::default()
    };
    let host = MultiRaftHost::start(Arc::clone(&node), mount, timing).await?;
    host.start_command_watcher().await?;

    let p2p_addr = host.listen_addr().await?;
    let ready = json!({
        "ready": true,
        "did": host.self_did(),
        "p2p_addr": p2p_addr,
    });
    let mut stdout = tokio::io::stdout();
    stdout.write_all(ready.to_string().as_bytes()).await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await?;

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

fn opt_u64(req: &Value, field: &str, default: u64) -> u64 {
    req.get(field).and_then(Value::as_u64).unwrap_or(default)
}

fn req_u64(req: &Value, field: &str) -> Result<u64> {
    req.get(field)
        .and_then(Value::as_u64)
        .with_context(|| format!("missing u64 field `{field}`"))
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
        let did = pair[0].as_str().context("peer did must be string")?.to_owned();
        let addr = pair[1]
            .as_str()
            .context("peer addr must be string")?
            .to_owned();
        out.push((did, addr));
    }
    Ok(out)
}

/// Normalize an `etcdctl`-style `{argv, options}` request (supporting both `<noun> <verb>`
/// and `<verb> <noun>`, matching Gents `script` JS API `tools.raft.<noun>.<verb>(...)`)
/// into the internal flat request format.
fn normalize_argv_request(req: &Value) -> Result<Value> {
    let Some(argv_val) = req.get("argv").and_then(Value::as_array) else {
        return Ok(req.clone());
    };
    let argv: Vec<&str> = argv_val.iter().filter_map(Value::as_str).collect();
    let opts = req
        .get("options")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let a0 = argv.first().copied().unwrap_or("help");
    let a1 = argv.get(1).copied().unwrap_or("");
    let args = if argv.len() >= 2 { &argv[2..] } else { &[] };

    let mut out = opts;
    let mut set_pos = |idx: usize, field: &str| {
        if !out.contains_key(field) {
            if let Some(v) = args.get(idx) {
                out.insert(field.to_owned(), Value::String((*v).to_owned()));
            }
        }
    };

    let op = match (a0, a1) {
        ("cluster", "create") | ("create", "cluster") => {
            set_pos(0, "group_id");
            "cluster_init"
        }
        ("cluster", "join") | ("join", "cluster") => {
            set_pos(0, "group_id");
            "cluster_join"
        }
        ("cluster", "rejoin") | ("rejoin", "cluster") => {
            set_pos(0, "group_id");
            "cluster_rejoin"
        }
        ("cluster", "status") | ("cluster", "inspect") | ("inspect", "cluster") => {
            set_pos(0, "group_id");
            "status"
        }
        ("member", "add") | ("add", "member") => {
            set_pos(0, "group_id");
            set_pos(1, "target_did");
            if let Some(addr) = out.remove("addr") {
                out.entry("target_addr".to_owned()).or_insert(addr);
            }
            "member_add_learner"
        }
        ("member", "promote") | ("promote", "member") => {
            set_pos(0, "group_id");
            set_pos(1, "target_did");
            "member_promote"
        }
        ("member", "remove") | ("remove", "member") => {
            set_pos(0, "group_id");
            set_pos(1, "target_did");
            "member_remove"
        }
        ("member", "move") | ("move", "member") => {
            set_pos(0, "group_id");
            set_pos(1, "did");
            set_pos(2, "addr");
            "update_peer_addr"
        }
        ("leader", "transfer") | ("transfer", "leader") => {
            set_pos(0, "group_id");
            set_pos(1, "target_did");
            "transfer_leader"
        }
        ("log", "compact") | ("compact", "log") => {
            set_pos(0, "group_id");
            "compact"
        }
        ("kv", "put") | ("put", "kv") => {
            set_pos(0, "group_id");
            set_pos(1, "key");
            set_pos(2, "value");
            "kv_put"
        }
        ("kv", "cas") | ("cas", "kv") => {
            set_pos(0, "group_id");
            set_pos(1, "key");
            set_pos(2, "value");
            "kv_cas"
        }
        ("kv", "get") | ("get", "kv") => {
            set_pos(0, "group_id");
            set_pos(1, "key");
            "kv_get"
        }
        ("kv", "del") | ("kv", "delete") | ("delete", "kv") | ("del", "kv") => {
            set_pos(0, "group_id");
            set_pos(1, "key");
            "kv_delete"
        }
        ("lock", "acquire") | ("acquire", "lock") => {
            set_pos(0, "group_id");
            set_pos(1, "name");
            "lock_acquire"
        }
        ("lock", "renew") | ("renew", "lock") => {
            set_pos(0, "group_id");
            set_pos(1, "name");
            "lock_renew"
        }
        ("lock", "release") | ("release", "lock") => {
            set_pos(0, "group_id");
            set_pos(1, "name");
            "lock_release"
        }
        ("lock", "status") | ("lock", "inspect") | ("inspect", "lock") => {
            set_pos(0, "group_id");
            set_pos(1, "name");
            "lock_status"
        }
        ("barrier", "arrive") | ("arrive", "barrier") => {
            set_pos(0, "group_id");
            set_pos(1, "name");
            "barrier_arrive"
        }
        ("vote", "propose") | ("propose", "vote") => {
            set_pos(0, "group_id");
            set_pos(1, "proposal_id");
            "vote_propose"
        }
        ("vote", "cast") | ("cast", "vote") => {
            set_pos(0, "group_id");
            set_pos(1, "proposal_id");
            "vote_cast"
        }
        ("queue", "enqueue") | ("enqueue", "task") => {
            set_pos(0, "group_id");
            set_pos(1, "queue");
            set_pos(2, "task_id");
            "queue_enqueue"
        }
        ("queue", "claim") | ("claim", "task") => {
            set_pos(0, "group_id");
            set_pos(1, "queue");
            "queue_claim"
        }
        ("queue", "heartbeat") | ("heartbeat", "task") => {
            set_pos(0, "group_id");
            set_pos(1, "task_id");
            "queue_heartbeat"
        }
        ("queue", "ack") | ("ack", "task") => {
            set_pos(0, "group_id");
            set_pos(1, "task_id");
            "queue_ack"
        }
        ("queue", "nack") | ("nack", "task") => {
            set_pos(0, "group_id");
            set_pos(1, "task_id");
            "queue_nack"
        }
        ("queue", "fail") | ("fail", "task") => {
            set_pos(0, "group_id");
            set_pos(1, "task_id");
            "queue_fail"
        }
        ("queue", "inspect") | ("queue", "status") | ("inspect", "task") => {
            set_pos(0, "group_id");
            set_pos(1, "task_id");
            "queue_inspect"
        }
        ("queue", "list") | ("list", "tasks") => {
            set_pos(0, "group_id");
            set_pos(1, "queue");
            "queue_list"
        }
        ("recovery", "checkpoint") | ("checkpoint", "recovery") | ("anchor", "checkpoint") => {
            set_pos(0, "group_id");
            "recovery_checkpoint"
        }
        ("recovery", "inspect") | ("inspect", "recovery") => {
            set_pos(0, "group_id");
            "recovery_inspect"
        }
        ("recovery", "import") | ("import", "checkpoints") => {
            set_pos(0, "group_id");
            "recovery_import"
        }
        ("recovery", "force") | ("force", "recovery") => {
            set_pos(0, "group_id");
            "recovery_force"
        }
        ("recovery", "reconcile") | ("reconcile", "recovery") => {
            set_pos(0, "group_id");
            "recovery_reconcile"
        }
        _ => bail!("unknown argv command `{}`", argv.join(" ")),
    };
    out.insert("op".to_owned(), Value::String(op.to_owned()));
    Ok(Value::Object(out))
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
            let voters = parse_peer_pairs(req, "voters")?;
            host.create_group(group_id, voters).await?;
            Ok(json!({ "group_id": group_id, "created": true }))
        }
        "cluster_join" => {
            let group_id = req_str(req, "group_id")?;
            let peers = parse_peer_pairs(req, "peers")?;
            host.join_group(group_id, peers).await?;
            Ok(json!({ "group_id": group_id, "joined": true }))
        }
        "cluster_rejoin" => {
            let group_id = req_str(req, "group_id")?;
            let peers = parse_peer_pairs(req, "peers")?;
            host.rejoin_group(group_id, peers).await?;
            Ok(json!({ "group_id": group_id, "rejoined": true }))
        }
        "status" => {
            let group_id = req_str(req, "group_id")?;
            let st = host.status(group_id).await?;
            Ok(serde_json::to_value(st)?)
        }
        "member_add_learner" => {
            let group_id = req_str(req, "group_id")?;
            let target_did = req_str(req, "target_did")?;
            let target_addr = req
                .get("target_addr")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let idx = host
                .propose_conf_change(group_id, ConfChangeAction::AddLearner, target_did, target_addr)
                .await?;
            Ok(json!({ "committed_index": idx }))
        }
        "member_promote" => {
            let group_id = req_str(req, "group_id")?;
            let target_did = req_str(req, "target_did")?;
            let idx = host
                .propose_conf_change(group_id, ConfChangeAction::PromoteVoter, target_did, None)
                .await?;
            Ok(json!({ "committed_index": idx }))
        }
        "member_remove" => {
            let group_id = req_str(req, "group_id")?;
            let target_did = req_str(req, "target_did")?;
            let idx = host
                .propose_conf_change(group_id, ConfChangeAction::RemoveMember, target_did, None)
                .await?;
            Ok(json!({ "committed_index": idx }))
        }
        "update_peer_addr" => {
            let group_id = req_str(req, "group_id")?;
            let did = req_str(req, "did")?;
            let addr = req_str(req, "addr")?;
            host.update_peer_addr(group_id, did, addr).await?;
            Ok(json!({ "updated": true }))
        }
        "transfer_leader" => {
            let group_id = req_str(req, "group_id")?;
            let target_did = req_str(req, "target_did")?;
            host.transfer_leader(group_id, target_did).await?;
            Ok(json!({ "transferred": true }))
        }
        "compact" => {
            let group_id = req_str(req, "group_id")?;
            let snap_idx = host.compact_now(group_id).await?;
            Ok(json!({ "snapshot_index": snap_idx }))
        }
        "kv_put" => {
            let group_id = req_str(req, "group_id")?;
            let key = req_str(req, "key")?.to_owned();
            let value = req_str(req, "value")?.to_owned();
            let (idx, out) = host
                .propose_idempotent(group_id, req_id, principal, CoordCommand::KvPut { key, value })
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "kv_cas" => {
            let group_id = req_str(req, "group_id")?;
            let key = req_str(req, "key")?.to_owned();
            let value = req_str(req, "value")?.to_owned();
            let expected_version = req_u64(req, "expected_version")?;
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::KvCas {
                        key,
                        value,
                        expected_version,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "kv_get" => {
            let group_id = req_str(req, "group_id")?;
            let key = req_str(req, "key")?;
            let linearizable = req
                .get("linearizable")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let entry = host.kv_get(group_id, key, linearizable).await?;
            Ok(json!({ "entry": entry }))
        }
        "kv_delete" => {
            let group_id = req_str(req, "group_id")?;
            let key = req_str(req, "key")?.to_owned();
            let expected_version = match req.get("expected_version") {
                None | Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_u64()
                        .context("`expected_version` must be a non-negative integer")?,
                ),
            };
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::KvDelete {
                        key,
                        expected_version,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "lock_acquire" => {
            let group_id = req_str(req, "group_id")?;
            let name = req_str(req, "name")?.to_owned();
            let holder_did = req_str(req, "holder_did")?.to_owned();
            let ttl_ticks = req_u64(req, "ttl_ticks")?;
            let now_tick = opt_u64(req, "now_tick", 0);
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::LockAcquire {
                        name,
                        holder_did,
                        ttl_ticks,
                        now_tick,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "lock_renew" => {
            let group_id = req_str(req, "group_id")?;
            let name = req_str(req, "name")?.to_owned();
            let holder_did = req_str(req, "holder_did")?.to_owned();
            let fencing_token = req_u64(req, "fencing_token")?;
            let ttl_ticks = req_u64(req, "ttl_ticks")?;
            let now_tick = opt_u64(req, "now_tick", 0);
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::LockRenew {
                        name,
                        holder_did,
                        fencing_token,
                        ttl_ticks,
                        now_tick,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "lock_release" => {
            let group_id = req_str(req, "group_id")?;
            let name = req_str(req, "name")?.to_owned();
            let holder_did = req_str(req, "holder_did")?.to_owned();
            let fencing_token = req_u64(req, "fencing_token")?;
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::LockRelease {
                        name,
                        holder_did,
                        fencing_token,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "lock_status" => {
            let group_id = req_str(req, "group_id")?;
            let name = req_str(req, "name")?;
            let linearizable = req
                .get("linearizable")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let lease = host.lease_get(group_id, name, linearizable).await?;
            Ok(json!({ "lease": lease }))
        }
        "queue_enqueue" => {
            let group_id = req_str(req, "group_id")?;
            let queue = req_str(req, "queue")?.to_owned();
            let task_id = req_str(req, "task_id")?.to_owned();
            let payload = req
                .get("payload")
                .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
                .unwrap_or_default();
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::TaskEnqueue {
                        task_id,
                        queue,
                        payload,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "queue_claim" => {
            let group_id = req_str(req, "group_id")?;
            let queue = req_str(req, "queue")?.to_owned();
            let worker_did = opt_str(req, "worker_did").unwrap_or_else(|| host.self_did().to_owned());
            let ttl_ticks = opt_u64(req, "ttl_ticks", 30_000);
            let now_tick = opt_u64(req, "now_tick", 0);
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::TaskClaim {
                        queue,
                        worker_did,
                        ttl_ticks,
                        now_tick,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "queue_heartbeat" => {
            let group_id = req_str(req, "group_id")?;
            let task_id = req_str(req, "task_id")?.to_owned();
            let worker_did = opt_str(req, "worker_did").unwrap_or_else(|| host.self_did().to_owned());
            let fencing_token = req_u64(req, "fencing_token")?;
            let ttl_ticks = opt_u64(req, "ttl_ticks", 30_000);
            let now_tick = opt_u64(req, "now_tick", 0);
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::TaskHeartbeat {
                        task_id,
                        worker_did,
                        fencing_token,
                        ttl_ticks,
                        now_tick,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "queue_ack" => {
            let group_id = req_str(req, "group_id")?;
            let task_id = req_str(req, "task_id")?.to_owned();
            let worker_did = opt_str(req, "worker_did").unwrap_or_else(|| host.self_did().to_owned());
            let fencing_token = req_u64(req, "fencing_token")?;
            let now_tick = opt_u64(req, "now_tick", 0);
            let result = req
                .get("result")
                .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
                .unwrap_or_default();
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::TaskAck {
                        task_id,
                        worker_did,
                        fencing_token,
                        now_tick,
                        result,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "queue_nack" => {
            let group_id = req_str(req, "group_id")?;
            let task_id = req_str(req, "task_id")?.to_owned();
            let worker_did = opt_str(req, "worker_did").unwrap_or_else(|| host.self_did().to_owned());
            let fencing_token = req_u64(req, "fencing_token")?;
            let now_tick = opt_u64(req, "now_tick", 0);
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::TaskNack {
                        task_id,
                        worker_did,
                        fencing_token,
                        now_tick,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "queue_fail" => {
            let group_id = req_str(req, "group_id")?;
            let task_id = req_str(req, "task_id")?.to_owned();
            let worker_did = opt_str(req, "worker_did").unwrap_or_else(|| host.self_did().to_owned());
            let fencing_token = req_u64(req, "fencing_token")?;
            let now_tick = opt_u64(req, "now_tick", 0);
            let error = req
                .get("error")
                .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
                .unwrap_or_default();
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::TaskFail {
                        task_id,
                        worker_did,
                        fencing_token,
                        now_tick,
                        error,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "queue_inspect" => {
            let group_id = req_str(req, "group_id")?;
            let task_id = req_str(req, "task_id")?;
            let linearizable = req
                .get("linearizable")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let task = host.task_get(group_id, task_id, linearizable).await?;
            Ok(json!({ "task": task }))
        }
        "queue_list" => {
            let group_id = req_str(req, "group_id")?;
            let queue = opt_str(req, "queue");
            let linearizable = req
                .get("linearizable")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let tasks = host
                .task_list(group_id, queue.as_deref(), linearizable)
                .await?;
            Ok(json!({ "tasks": tasks }))
        }
        "barrier_arrive" => {
            let group_id = req_str(req, "group_id")?;
            let name = req_str(req, "name")?.to_owned();
            let participant_did = req_str(req, "participant_did")?.to_owned();
            let payload = req_str(req, "payload")?.to_owned();
            let required_count = req_u64(req, "required_count")?;
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::BarrierArrive {
                        name,
                        participant_did,
                        payload,
                        required_count,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "vote_propose" => {
            let group_id = req_str(req, "group_id")?;
            let proposal_id = req_str(req, "proposal_id")?.to_owned();
            let proposer_did = req_str(req, "proposer_did")?.to_owned();
            let threshold = req_u64(req, "threshold")?;
            let payload = req_str(req, "payload")?.to_owned();
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::VotePropose {
                        proposal_id,
                        proposer_did,
                        threshold,
                        payload,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "vote_cast" => {
            let group_id = req_str(req, "group_id")?;
            let proposal_id = req_str(req, "proposal_id")?.to_owned();
            let voter_did = req_str(req, "voter_did")?.to_owned();
            let approve = req
                .get("approve")
                .and_then(Value::as_bool)
                .context("missing bool field `approve`")?;
            let (idx, out) = host
                .propose_idempotent(
                    group_id,
                    req_id,
                    principal,
                    CoordCommand::VoteCast {
                        proposal_id,
                        voter_did,
                        approve,
                    },
                )
                .await?;
            Ok(json!({ "index": idx, "output": out }))
        }
        "recovery_checkpoint" => {
            let group_id = req_str(req, "group_id")?;
            let cp = host.anchor_checkpoint(group_id).await?;
            Ok(serde_json::to_value(cp)?)
        }
        "recovery_inspect" => {
            let group_id = req_str(req, "group_id")?;
            let inspection = host.inspect_recovery(group_id).await?;
            Ok(serde_json::to_value(inspection)?)
        }
        "recovery_import" => {
            let cps_val = req
                .get("checkpoints")
                .context("missing array field `checkpoints`")?;
            let cps: Vec<defra_raft_node::StoredCheckpoint> =
                serde_json::from_value(cps_val.clone())?;
            let imported = host.import_checkpoints(&cps).await?;
            Ok(json!({ "imported": imported }))
        }
        "recovery_force" => {
            let group_id = req_str(req, "group_id")?;
            let voters = parse_peer_pairs(req, "voters")?;
            let from_cp = opt_str(req, "from_checkpoint_id");
            let cp = host.force_recover_group(group_id, voters, from_cp).await?;
            Ok(serde_json::to_value(cp)?)
        }
        "recovery_reconcile" => {
            let group_id = req_str(req, "group_id")?;
            let voters = parse_peer_pairs(req, "voters")?;
            let head_a = opt_str(req, "head_a_id");
            let head_b = opt_str(req, "head_b_id");
            let report = host
                .reconcile_forked_recovery(group_id, voters, head_a, head_b)
                .await?;
            Ok(serde_json::to_value(report)?)
        }
        "graphql" => {
            let query = req_str(req, "query")?;
            let resp = host.node().execute(query).await;
            if resp.has_errors() {
                bail!("graphql errors: {:?}", resp.errors);
            }
            Ok(resp.data.unwrap_or(Value::Null))
        }
        other => bail!("unknown op `{other}`"),
    }
}
