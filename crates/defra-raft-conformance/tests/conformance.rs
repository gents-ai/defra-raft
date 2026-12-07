use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use defra_raft_conformance::families;
use defra_raft_conformance::family::{checked_in_schema_text, live_schema_text};
use defra_raft_conformance::{load_raw_snapshot_json, tla_dir, tla_generated_dir};
use gents_lean_vocab::tla::render_modules_from_snapshots;
use defra_raft_core::{
    append_decision, apply_barrier_arrive, apply_group_tune, apply_kv_cas, apply_lock_acquire,
    apply_lock_release, apply_lock_renew, apply_task_ack, apply_task_claim, apply_task_enqueue,
    apply_task_fail, apply_task_heartbeat, apply_task_nack, compare_log, compute_commit_index,
    compute_next_index_on_conflict, inspect_checkpoints, may_advance_commit,
    may_propose_conf_change, may_serve_read_index,
    reconcile_forked_state, term_action, vote_decision, AppendVerdict, CheckpointNode,
    ConfChangeAction, ConfState, CoordState, GroupTuneOutcome, GroupTuning, KvCasOutcome,
    LeaseOutcome, LineageKind, LogEntry, LogOrder, LogState, MemberKind, Ord, Role, TaskOutcome,
    TaskStatus, TermAction, VoteGrant, VoteState,
};
use serde::{de::DeserializeOwned, Serialize};

fn recode<A, B>(v: &A) -> B
where
    A: Serialize,
    B: DeserializeOwned,
{
    serde_json::from_value(serde_json::to_value(v).expect("encode")).expect("decode")
}

fn walk_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk_rs_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn family_schema_is_current() {
    assert_eq!(
        live_schema_text(),
        checked_in_schema_text(),
        "families.schema.json is stale; run `make lean-regen`"
    );
}

#[test]
fn generated_tla_modules_are_current() {
    let raw = load_raw_snapshot_json().expect("load raw DefraRaft Lean snapshot");
    let live = render_modules_from_snapshots(&[&raw], &tla_dir()).expect("render TLA modules");
    let gen_dir = tla_generated_dir();
    let mut checked_in = BTreeMap::new();
    if let Ok(entries) = fs::read_dir(&gen_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "tla") {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    checked_in.insert(
                        name.to_owned(),
                        fs::read_to_string(&path).expect("read generated TLA module"),
                    );
                }
            }
        }
    }
    assert_eq!(
        live, checked_in,
        "generated TLA+ LeanDecision modules are stale; run `make lean-regen`"
    );
}

/// Gents/PINC-style source-level consumer scan: every Lean `@[conformance_function]`
/// and `@[conformance_family]` must be replayed in exactly one Rust test (no hand-maintained list).
#[test]
fn every_emitted_family_has_exactly_one_consumer() {
    let snapshot = defra_raft_conformance::lean_contract_snapshot();
    let mut files = Vec::new();
    for entry in fs::read_dir(defra_raft_conformance::repo_root().join("crates"))
        .expect("crates dir")
        .flatten()
    {
        walk_rs_files(&entry.path().join("tests"), &mut files);
    }
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for path in files {
        let src = fs::read_to_string(&path).expect("read test source");
        let mut rest = src.as_str();
        while let Some(pos) = rest.find("families::") {
            rest = &rest[pos + "families::".len()..];
            let end = rest
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(rest.len());
            let key = &rest[..end];
            let after = &rest[end..];
            if !key.is_empty() && (after.starts_with("::replay") || after.starts_with("::cases")) {
                *counts.entry(key.to_owned()).or_default() += 1;
            }
        }
    }
    let mut violations = Vec::new();
    for key in snapshot.families.keys() {
        let n = counts.get(key).copied().unwrap_or(0);
        if n != 1 {
            violations.push(format!("{key}: expected 1 consumer, found {n}"));
        }
    }
    for key in counts.keys() {
        if !snapshot.families.contains_key(key) {
            violations.push(format!("{key}: consumer references unknown Lean family"));
        }
    }
    assert!(
        violations.is_empty(),
        "Lean conformance consumer drift:\n{}",
        violations.join("\n")
    );
}

/// Gents-style structural rule: every `.rs` file under `crates/*/src` is compiled
/// by its crate (no orphaned/dead Rust source files left behind after refactors).
#[test]
fn every_rust_source_is_compiled() {
    let crates_dir = defra_raft_conformance::repo_root().join("crates");
    let mut dead = Vec::new();
    for entry in fs::read_dir(&crates_dir).expect("crates dir").flatten() {
        let src_dir = entry.path().join("src");
        if !src_dir.is_dir() {
            continue;
        }
        let mut files = Vec::new();
        walk_rs_files(&src_dir, &mut files);
        let mut reachable = BTreeSet::new();
        let mut queue = Vec::new();
        for root in ["lib.rs", "main.rs"] {
            let p = src_dir.join(root);
            if p.is_file() {
                reachable.insert(p.clone());
                queue.push(p);
            }
        }
        while let Some(file) = queue.pop() {
            let text = fs::read_to_string(&file).expect("read rs");
            let parent = file.parent().expect("parent");
            let stem = file.file_stem().and_then(|s| s.to_str()).unwrap_or("");
            let sub_dir = if matches!(stem, "lib" | "main" | "mod") {
                parent.to_path_buf()
            } else {
                parent.join(stem)
            };
            for line in text.lines() {
                let trimmed = line.trim();
                let mod_rest = trimmed
                    .strip_prefix("pub mod ")
                    .or_else(|| trimmed.strip_prefix("pub(crate) mod "))
                    .or_else(|| trimmed.strip_prefix("mod "));
                let Some(rest) = mod_rest else { continue };
                let Some(name) = rest.strip_suffix(';') else {
                    continue;
                };
                let name = name.trim();
                for candidate in [
                    sub_dir.join(format!("{name}.rs")),
                    sub_dir.join(name).join("mod.rs"),
                ] {
                    if candidate.is_file() && reachable.insert(candidate.clone()) {
                        queue.push(candidate);
                    }
                }
            }
        }
        for file in files {
            if !reachable.contains(&file) {
                dead.push(file.display().to_string());
            }
        }
    }
    assert!(dead.is_empty(), "dead/uncompiled Rust files:\n{}", dead.join("\n"));
}

/// Gents-style layer boundary rule: `defra-raft-core` stays pure/WASM-ready (zero IO/tokio/defra),
/// higher crates only depend downward, and the WASM pack stays standalone (`serde_json` only).
#[test]
fn crate_dependencies_follow_the_layers() {
    let root = defra_raft_conformance::repo_root();
    let parse_deps = |rel: &str| -> BTreeSet<String> {
        let text = fs::read_to_string(root.join(rel)).expect("read Cargo.toml");
        let mut in_deps = false;
        let mut deps = BTreeSet::new();
        for line in text.lines() {
            let t = line.trim();
            if t.starts_with('[') {
                in_deps = t == "[dependencies]";
                continue;
            }
            if in_deps {
                if let Some((k, _)) = t.split_once('=') {
                    let k = k.trim();
                    if !k.is_empty() && !k.starts_with('#') {
                        deps.insert(k.to_owned());
                    }
                }
            }
        }
        deps
    };

    let core_deps = parse_deps("crates/defra-raft-core/Cargo.toml");
    let actor_deps = parse_deps("crates/raft-actor/Cargo.toml");
    for (label, deps) in [("defra-raft-core", &core_deps), ("raft_actor", &actor_deps)] {
        for forbidden in [
            "tokio",
            "defra-node",
            "defra-raft-node",
            "defra-raft-cli",
            "libp2p",
            "defra-pinc",
            "reqwest",
        ] {
            assert!(
                !deps.contains(forbidden),
                "{label} must stay pure/WASM-ready with zero tokio or native runtime deps (found `{forbidden}`)"
            );
        }
    }

    let pack_deps = parse_deps("pack/plugins/raft/Cargo.toml");
    assert_eq!(
        pack_deps,
        BTreeSet::from(["serde_json".to_owned()]),
        "WASM raft tool plugin must stay standalone with only serde_json"
    );
}

#[test]
fn raft_decisions_term_action_conforms_to_lean() {
    families::raft_decisions_term_action::replay::<Ord, Role, TermAction>(|i| {
        term_action(i.msg_term_cmp, i.role)
    });
}

#[test]
fn raft_decisions_vote_decision_conforms_to_lean() {
    families::raft_decisions_vote_decision::replay::<LogOrder, Ord, VoteGrant, VoteState>(|i| {
        vote_decision(
            i.msg_term_cmp,
            i.vote_state,
            i.log_cmp,
            i.is_pre_vote,
            i.leader_fresh,
            i.is_forced,
        )
    });
}

#[test]
fn raft_decisions_append_decision_conforms_to_lean() {
    families::raft_decisions_append_decision::replay::<AppendVerdict, Ord, Role>(|i| {
        append_decision(i.msg_term_cmp, i.role, i.prev_log_matches)
    });
}

#[test]
fn raft_decisions_may_advance_commit_conforms_to_lean() {
    families::raft_decisions_may_advance_commit::replay(|i| {
        may_advance_commit(i.entry_term_is_current, i.has_quorum, i.index_greater)
    });
}

#[test]
fn raft_decisions_may_propose_conf_change_conforms_to_lean() {
    families::raft_decisions_may_propose_conf_change::replay::<ConfChangeAction, MemberKind, Role>(
        |i| {
            may_propose_conf_change(
                i.role,
                i.committed_in_current_term,
                i.has_pending_conf,
                i.action,
                i.target_kind,
                i.is_sole_voter,
            )
        },
    );
}

#[test]
fn raft_decisions_may_serve_read_index_conforms_to_lean() {
    families::raft_decisions_may_serve_read_index::replay::<Role>(|i| {
        may_serve_read_index(i.role, i.committed_in_current_term, i.heartbeat_quorum_confirmed)
    });
}

#[test]
fn raft_core_append_log_conforms_to_lean() {
    families::raft_core_append_log_family::replay(|i| {
        let log: LogState = recode(&i.log);
        let incoming: Vec<LogEntry> = recode(&i.incoming);
        let matched = log.prev_log_matches(i.prev_index, i.prev_term);
        let resulting = if matched { log.apply_append(&incoming) } else { log };
        families::raft_core_append_log_family::AppendLogOutput {
            matched,
            resulting_log: recode(&resulting),
        }
    });
}

#[test]
fn raft_core_commit_index_conforms_to_lean() {
    families::raft_core_commit_index_family::replay(|i| {
        compute_commit_index(i.current_term, i.commit_index, &recode(&i.log), &i.voter_match_indices)
    });
}

#[test]
fn raft_core_conf_change_conforms_to_lean() {
    families::raft_core_conf_change_family::replay::<ConfChangeAction>(|i| {
        let conf: ConfState = recode(&i.conf);
        recode(&conf.apply_change(i.action, &i.did))
    });
}

#[test]
fn raft_core_install_snapshot_conforms_to_lean() {
    families::raft_core_install_snapshot_family::replay(|i| {
        let log: LogState = recode(&i.log);
        recode(&log.install_snapshot(i.snap_index, i.snap_term))
    });
}

#[test]
fn raft_core_compare_log_conforms_to_lean() {
    families::raft_core_compare_log_family::replay::<LogOrder>(|i| {
        compare_log(i.cand_term, i.cand_index, i.voter_term, i.voter_index)
    });
}

#[test]
fn raft_core_next_index_conflict_conforms_to_lean() {
    families::raft_core_next_index_conflict_family::replay(|i| {
        compute_next_index_on_conflict(
            &recode(&i.log),
            i.prev_match,
            i.current_next,
            i.conflict_term,
            i.conflict_index,
        )
    });
}

#[test]
fn coordination_kv_cas_conforms_to_lean() {
    families::coordination_sm_kv_cas_family::replay::<KvCasOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let outcome = apply_kv_cas(&mut s, i.commit_index, &i.key, &i.value, i.expected_version);
        families::coordination_sm_kv_cas_family::KvCasResult { outcome, new_state: recode(&s) }
    });
}

#[test]
fn coordination_lock_acquire_conforms_to_lean() {
    families::coordination_sm_lock_acquire_family::replay::<LeaseOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let (outcome, fencing_token) =
            apply_lock_acquire(&mut s, i.commit_index, &i.name, &i.holder_did, i.ttl_ticks, i.now_tick);
        families::coordination_sm_lock_acquire_family::LockAcquireResult {
            outcome,
            fencing_token,
            new_state: recode(&s),
        }
    });
}

#[test]
fn coordination_lock_renew_conforms_to_lean() {
    families::coordination_sm_lock_renew_family::replay::<LeaseOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let outcome = apply_lock_renew(
            &mut s,
            i.commit_index,
            &i.name,
            &i.holder_did,
            i.fencing_token,
            i.ttl_ticks,
            i.stamped_tick,
        );
        families::coordination_sm_lock_renew_family::LockSimpleResult { outcome, new_state: recode(&s) }
    });
}

#[test]
fn coordination_lock_release_conforms_to_lean() {
    families::coordination_sm_lock_release_family::replay::<LeaseOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let outcome = apply_lock_release(&mut s, i.commit_index, &i.name, &i.holder_did, i.fencing_token);
        families::coordination_sm_lock_release_family::LockSimpleResult { outcome, new_state: recode(&s) }
    });
}

#[test]
fn coordination_task_enqueue_conforms_to_lean() {
    families::coordination_sm_task_enqueue_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let outcome = apply_task_enqueue(&mut s, i.commit_index, &i.task_id, &i.queue, &i.payload);
        families::coordination_sm_task_enqueue_family::TaskSimpleResult { outcome, new_state: recode(&s) }
    });
}

#[test]
fn coordination_task_claim_conforms_to_lean() {
    families::coordination_sm_task_claim_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let (outcome, task_id, fencing_token) =
            apply_task_claim(&mut s, i.commit_index, &i.queue, &i.worker_did, i.ttl_ticks, i.stamped_tick);
        families::coordination_sm_task_claim_family::TaskClaimResult {
            outcome,
            task_id,
            fencing_token,
            new_state: recode(&s),
        }
    });
}

#[test]
fn coordination_task_ack_conforms_to_lean() {
    families::coordination_sm_task_ack_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let outcome = apply_task_ack(
            &mut s,
            i.commit_index,
            &i.task_id,
            &i.worker_did,
            i.fencing_token,
            i.stamped_tick,
            &i.result,
        );
        families::coordination_sm_task_ack_family::TaskSimpleResult { outcome, new_state: recode(&s) }
    });
}

#[test]
fn coordination_task_nack_conforms_to_lean() {
    families::coordination_sm_task_nack_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let outcome =
            apply_task_nack(&mut s, i.commit_index, &i.task_id, &i.worker_did, i.fencing_token, i.stamped_tick);
        families::coordination_sm_task_nack_family::TaskSimpleResult { outcome, new_state: recode(&s) }
    });
}

#[test]
fn coordination_task_heartbeat_conforms_to_lean() {
    families::coordination_sm_task_heartbeat_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let (outcome, expires_at_tick) = apply_task_heartbeat(
            &mut s,
            i.commit_index,
            &i.task_id,
            &i.worker_did,
            i.fencing_token,
            i.ttl_ticks,
            i.stamped_tick,
        );
        families::coordination_sm_task_heartbeat_family::TaskHeartbeatResult {
            outcome,
            expires_at_tick,
            new_state: recode(&s),
        }
    });
}

#[test]
fn coordination_task_fail_conforms_to_lean() {
    families::coordination_sm_task_fail_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let outcome = apply_task_fail(
            &mut s,
            i.commit_index,
            &i.task_id,
            &i.worker_did,
            i.fencing_token,
            i.stamped_tick,
            &i.error,
        );
        families::coordination_sm_task_fail_family::TaskSimpleResult { outcome, new_state: recode(&s) }
    });
}

#[test]
fn coordination_barrier_arrive_conforms_to_lean() {
    families::coordination_sm_barrier_arrive_family::replay::<TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let released = apply_barrier_arrive(
            &mut s,
            i.commit_index,
            &i.name,
            &i.participant_did,
            &i.payload,
            i.required_count,
        );
        families::coordination_sm_barrier_arrive_family::BarrierArriveResult {
            released,
            new_state: recode(&s),
        }
    });
}

#[test]
fn coordination_group_tune_conforms_to_lean() {
    families::coordination_sm_group_tune_family::replay::<GroupTuneOutcome, TaskStatus>(|i| {
        let mut s: CoordState = recode(&i.state);
        let tuning: GroupTuning = recode(&i.tuning);
        let outcome = apply_group_tune(&mut s, i.commit_index, &tuning);
        families::coordination_sm_group_tune_family::GroupTuneResult { outcome, new_state: recode(&s) }
    });
}

#[test]
fn recovery_inspect_checkpoints_conforms_to_lean() {
    families::defra_raft_recovery_recovery_inspect_checkpoints_family::replay::<LineageKind>(|i| {
        let nodes: Vec<CheckpointNode> = recode(&i.nodes);
        recode(&inspect_checkpoints(&nodes))
    });
}

#[test]
fn recovery_reconcile_forked_state_conforms_to_lean() {
    families::defra_raft_recovery_recovery_reconcile_forked_state_family::replay::<TaskStatus>(|i| {
        let lca: Option<CoordState> = i.lca.as_ref().map(recode);
        recode(&reconcile_forked_state(lca.as_ref(), &recode(&i.branch_a), &recode(&i.branch_b)))
    });
}
