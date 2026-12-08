//! Reproducible performance benchmark for `defra-raft-core` (zero-IO 3-node cluster
//! commit throughput, log growth scaling, and `CoordinationStateMachine` throughput).
//!
//! Run with: `cargo run --release -p defra-raft-core --example bench_raft`

use std::collections::{BTreeMap, VecDeque};
use std::time::Instant;

use defra_raft_core::{
    ConfState, CoordCommand, CoordinationStateMachine, EntryPayload, HardState, RaftAction,
    RaftConfig, RaftMessage, RaftNode, ReplicatedCommand, Role, StateMachine,
};

fn make_3node_cluster() -> (BTreeMap<String, RaftNode>, String) {
    let dids = ["n1", "n2", "n3"];
    let conf = ConfState::with_voters(dids.iter().map(|s| (*s).to_owned()).collect());
    let mut nodes = BTreeMap::new();
    for (i, d) in dids.iter().enumerate() {
        let mut cfg = RaftConfig::new(*d);
        cfg.election_timeout_ticks = 4 + (i as u64) * 3;
        cfg.heartbeat_interval_ticks = 2;
        nodes.insert(
            (*d).to_owned(),
            RaftNode::new(cfg, HardState::default(), None, Vec::new(), conf.clone()),
        );
    }
    let mut q: VecDeque<(String, RaftMessage)> = VecDeque::new();
    for _ in 0..10 {
        for d in dids {
            for a in nodes.get_mut(d).unwrap().tick() {
                if let RaftAction::Send { to_did, msg } = a {
                    q.push_back((to_did, msg));
                }
            }
            while let Some((to, m)) = q.pop_front() {
                for a in nodes.get_mut(&to).unwrap().step_message(m) {
                    if let RaftAction::Send { to_did, msg } = a {
                        q.push_back((to_did, msg));
                    }
                }
            }
        }
        if let Some(l) = dids.iter().find(|d| nodes[**d].role() == Role::Leader) {
            return (nodes, (*l).to_owned());
        }
    }
    panic!("no leader");
}

fn bench_single_propose(num_cmds: usize, compact_every: usize) -> (f64, usize) {
    let (mut nodes, leader) = make_3node_cluster();
    let mut q: VecDeque<(String, RaftMessage)> = VecDeque::new();
    let mut rpcs = 0usize;
    let payload = vec![b'x'; 64];

    let start = Instant::now();
    for i in 0..num_cmds {
        let (_, actions) = nodes
            .get_mut(&leader)
            .unwrap()
            .propose_command(payload.clone())
            .expect("propose");
        for a in actions {
            if let RaftAction::Send { to_did, msg } = a {
                rpcs += 1;
                q.push_back((to_did, msg));
            }
        }
        while let Some((to, m)) = q.pop_front() {
            for a in nodes.get_mut(&to).unwrap().step_message(m) {
                if let RaftAction::Send { to_did, msg } = a {
                    rpcs += 1;
                    q.push_back((to_did, msg));
                }
            }
        }
        if compact_every > 0 && (i + 1) % compact_every == 0 {
            for n in nodes.values_mut() {
                let ci = n.commit_index();
                if ci > n.snapshot_index() + 8 {
                    let _ = n.compact_log(ci, b"{}".to_vec());
                }
            }
        }
    }
    let secs = start.elapsed().as_secs_f64();
    assert!(nodes[&leader].commit_index() >= num_cmds as u64);
    (secs, rpcs)
}

fn bench_coord_sm(num_ops: usize) -> f64 {
    let mut sm = CoordinationStateMachine::new();
    let start = Instant::now();
    for i in 1..=(num_ops as u64) {
        let env = ReplicatedCommand {
            request_id: Some(format!("req-{i}")),
            leader_tick: Some(i * 10),
            principal_did: Some("did:key:w1".into()),
            cmd: match i % 3 {
                0 => CoordCommand::KvPut {
                    key: format!("k-{}", i % 256),
                    value: format!("val-{i}"),
                },
                1 => CoordCommand::LockAcquire {
                    name: format!("lock-{}", i % 32),
                    holder_did: "did:key:w1".into(),
                    ttl_ticks: 5,
                    now_tick: 0,
                },
                _ => CoordCommand::TaskEnqueue {
                    task_id: format!("t-{i}"),
                    queue: "q1".into(),
                    payload: "{}".into(),
                },
            },
        };
        let _ = sm.apply_replicated(i, 1, env);
    }
    assert_eq!(sm.last_applied(), num_ops as u64);
    start.elapsed().as_secs_f64()
}

fn main() {
    let (s_comp, rpcs_comp) = bench_single_propose(2_000, 64);
    println!(
        "3-node Raft (2,000 cmds, compact/64):   {:.1} ms ({:.0} commits/s, {} RPCs)",
        s_comp * 1000.0,
        2000.0 / s_comp,
        rpcs_comp
    );

    let (s_deep, rpcs_deep) = bench_single_propose(2_000, 0);
    println!(
        "3-node Raft (2,000 cmds, no compact):   {:.1} ms ({:.0} commits/s, {} RPCs)",
        s_deep * 1000.0,
        2000.0 / s_deep,
        rpcs_deep
    );

    let s_sm = bench_coord_sm(3_000);
    println!(
        "CoordSM apply_replicated (3,000 ops):   {:.1} ms ({:.0} ops/s)",
        s_sm * 1000.0,
        3000.0 / s_sm
    );

    // Quick sanity check on wire size for a typical AppendEntriesReq with 8 entries.
    let entries: Vec<_> = (1..=8u64)
        .map(|i| defra_raft_core::RaftEntry {
            index: i,
            term: 3,
            payload: EntryPayload::Command { data: vec![b'a'; 64] },
        })
        .collect();
    let msg = RaftMessage::AppendEntriesReq(defra_raft_core::AppendReq {
        term: 3,
        leader_did: "did:key:z6MkiTBz1ymuepAQ4HEHYSF1H8quG5GLVVQR3djdX3mDooWp".into(),
        prev_log_index: 0,
        prev_log_term: 0,
        entries,
        leader_commit: 0,
        read_ctx: None,
    });
    let json_bytes = serde_json::to_vec(&msg).unwrap();
    let mut cbor_bytes = Vec::new();
    ciborium::into_writer(&msg, &mut cbor_bytes).unwrap();
    println!(
        "Wire size (8x64B AppendEntriesReq): JSON={} B vs CBOR={} B ({:.2}x smaller)",
        json_bytes.len(),
        cbor_bytes.len(),
        json_bytes.len() as f64 / cbor_bytes.len() as f64
    );

    // Also measure batched proposals (batch size 32) across 2,048 commands!
    let (mut nodes, leader) = make_3node_cluster();
    let mut q: VecDeque<(String, RaftMessage)> = VecDeque::new();
    let mut rpcs = 0usize;
    let payload = vec![b'x'; 64];
    let start = Instant::now();
    for _ in 0..64 {
        let batch = vec![payload.clone(); 32];
        let (_, actions) = nodes
            .get_mut(&leader)
            .unwrap()
            .propose_commands_batch(batch)
            .expect("batch");
        for a in actions {
            if let RaftAction::Send { to_did, msg } = a {
                rpcs += 1;
                q.push_back((to_did, msg));
            }
        }
        while let Some((to, m)) = q.pop_front() {
            for a in nodes.get_mut(&to).unwrap().step_message(m) {
                if let RaftAction::Send { to_did, msg } = a {
                    rpcs += 1;
                    q.push_back((to_did, msg));
                }
            }
        }
    }
    let b_secs = start.elapsed().as_secs_f64();
    println!(
        "3-node Raft batched/32 (2,048 cmds):    {:.1} ms ({:.0} commits/s, {} RPCs)",
        b_secs * 1000.0,
        2048.0 / b_secs,
        rpcs
    );

    // Pipelined window test: 32 sequential proposals emitted BEFORE any RTT ack arrives.
    let (mut nodes, leader) = make_3node_cluster();
    let mut q: VecDeque<(String, RaftMessage)> = VecDeque::new();
    // Deliver initial Noop so followers enter pipelined Replicate state.
    let mut entries_on_wire = 0usize;
    let start = Instant::now();
    for _round in 0..64 {
        for _ in 0..32 {
            let (_, actions) = nodes
                .get_mut(&leader)
                .unwrap()
                .propose_command(payload.clone())
                .expect("propose");
            for a in actions {
                if let RaftAction::Send { to_did, msg } = a {
                    if let RaftMessage::AppendEntriesReq(ref r) = msg {
                        entries_on_wire += r.entries.len();
                    }
                    q.push_back((to_did, msg));
                }
            }
        }
        while let Some((to, m)) = q.pop_front() {
            for a in nodes.get_mut(&to).unwrap().step_message(m) {
                if let RaftAction::Send { to_did, msg } = a {
                    if let RaftMessage::AppendEntriesReq(ref r) = msg {
                        entries_on_wire += r.entries.len();
                    }
                    q.push_back((to_did, msg));
                }
            }
        }
    }
    let p_secs = start.elapsed().as_secs_f64();
    println!(
        "3-node Raft pipelined/32 (2,048 cmds):  {:.1} ms ({:.0} commits/s, {} entries on wire vs 67584 unpipelined)",
        p_secs * 1000.0,
        2048.0 / p_secs,
        entries_on_wire
    );
}
