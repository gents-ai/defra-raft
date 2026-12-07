use std::collections::BTreeSet;

use defra_raft_conformance::families;
use defra_raft_conformance::family::{checked_in_schema_text, live_schema_text};
use defra_raft_conformance::tla::{
    checked_in_modules, generated_dir, named_owners, render_modules, tla_dir, FamilyView,
};
use defra_raft_core::{
    append_decision, apply_barrier_arrive, apply_kv_cas, apply_lock_acquire, apply_lock_release,
    apply_lock_renew, apply_task_ack, apply_task_claim, apply_task_enqueue, apply_task_fail,
    apply_task_heartbeat, apply_task_nack, compare_log, compute_commit_index, inspect_checkpoints,
    may_advance_commit, may_propose_conf_change, may_serve_read_index, reconcile_forked_state,
    term_action, vote_decision, AppendVerdict, BarrierArrival, BarrierEntry, CheckpointNode,
    ConfChangeAction, ConfState, CoordState, DedupEntry, KvCasOutcome, KvEntry, LeaseEntry,
    LeaseOutcome, LineageKind, LogEntry, LogOrder, LogState, MemberKind, Ord, Role, TaskEntry,
    TaskOutcome, TaskStatus, TermAction, VoteBallot, VoteGrant, VoteProposal, VoteState,
};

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
    let snapshot = defra_raft_conformance::lean_contract_snapshot();
    let owners = named_owners(&tla_dir()).expect("named TLA owners");
    let live = render_modules(&owners, |key| {
        let family = snapshot.families.get(key)?;
        Some(FamilyView {
            input: &family.input,
            output: &family.output,
            cases: family
                .cases
                .iter()
                .map(|c| (&c.input, &c.expected))
                .collect(),
        })
    })
    .expect("render TLA modules");
    assert_eq!(
        live,
        checked_in_modules(&generated_dir()),
        "generated TLA+ LeanDecision modules are stale; run `make lean-regen`"
    );
}

#[test]
fn every_emitted_family_has_a_conformance_test() {
    let snapshot = defra_raft_conformance::lean_contract_snapshot();
    let expected: BTreeSet<&str> = [
        "raft_decisions_term_action",
        "raft_decisions_vote_decision",
        "raft_decisions_append_decision",
        "raft_decisions_may_advance_commit",
        "raft_decisions_may_propose_conf_change",
        "raft_decisions_may_serve_read_index",
        "raft_core_append_log_family",
        "raft_core_commit_index_family",
        "raft_core_compare_log_family",
        "raft_core_conf_change_family",
        "raft_core_install_snapshot_family",
        "coordination_sm_barrier_arrive_family",
        "coordination_sm_kv_cas_family",
        "coordination_sm_lock_acquire_family",
        "coordination_sm_lock_release_family",
        "coordination_sm_lock_renew_family",
        "coordination_sm_task_ack_family",
        "coordination_sm_task_claim_family",
        "coordination_sm_task_enqueue_family",
        "coordination_sm_task_fail_family",
        "coordination_sm_task_heartbeat_family",
        "coordination_sm_task_nack_family",
        "defra_raft_recovery_recovery_inspect_checkpoints_family",
        "defra_raft_recovery_recovery_reconcile_forked_state_family",
    ]
    .into_iter()
    .collect();
    let actual: BTreeSet<&str> = snapshot.families.keys().map(String::as_str).collect();
    assert_eq!(
        actual, expected,
        "every Lean family must have a matching Rust conformance test"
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
        may_serve_read_index(
            i.role,
            i.committed_in_current_term,
            i.heartbeat_quorum_confirmed,
        )
    });
}

fn to_core_log(
    snap_idx: u64,
    snap_term: u64,
    entries: impl IntoIterator<Item = (u64, u64, String)>,
) -> LogState {
    LogState {
        snapshot_index: snap_idx,
        snapshot_term: snap_term,
        entries: entries
            .into_iter()
            .map(|(index, term, command)| LogEntry {
                index,
                term,
                command,
            })
            .collect(),
    }
}

#[test]
fn raft_core_append_log_conforms_to_lean() {
    use families::raft_core_append_log_family::{AppendLogOutput, LogEntry as FEntry, LogState as FLog};
    families::raft_core_append_log_family::replay(|i| {
        let log = to_core_log(
            i.log.snapshot_index,
            i.log.snapshot_term,
            i.log
                .entries
                .iter()
                .map(|e| (e.index, e.term, e.command.clone())),
        );
        let incoming: Vec<LogEntry> = i
            .incoming
            .iter()
            .map(|e| LogEntry {
                index: e.index,
                term: e.term,
                command: e.command.clone(),
            })
            .collect();
        let matched = log.prev_log_matches(i.prev_index, i.prev_term);
        let resulting = if matched {
            log.apply_append(&incoming)
        } else {
            log
        };
        AppendLogOutput {
            matched,
            resulting_log: FLog {
                snapshot_index: resulting.snapshot_index,
                snapshot_term: resulting.snapshot_term,
                entries: resulting
                    .entries
                    .into_iter()
                    .map(|e| FEntry {
                        index: e.index,
                        term: e.term,
                        command: e.command,
                    })
                    .collect(),
            },
        }
    });
}

#[test]
fn raft_core_commit_index_conforms_to_lean() {
    families::raft_core_commit_index_family::replay(|i| {
        let log = to_core_log(
            i.log.snapshot_index,
            i.log.snapshot_term,
            i.log
                .entries
                .iter()
                .map(|e| (e.index, e.term, e.command.clone())),
        );
        compute_commit_index(i.current_term, i.commit_index, &log, &i.voter_match_indices)
    });
}

#[test]
fn raft_core_conf_change_conforms_to_lean() {
    use families::raft_core_conf_change_family::ConfState as FConf;
    families::raft_core_conf_change_family::replay::<ConfChangeAction>(|i| {
        let conf = ConfState {
            voters: i.conf.voters.clone(),
            learners: i.conf.learners.clone(),
        };
        let next = conf.apply_change(i.action, &i.did);
        FConf {
            voters: next.voters,
            learners: next.learners,
        }
    });
}

#[test]
fn raft_core_install_snapshot_conforms_to_lean() {
    use families::raft_core_install_snapshot_family::{LogEntry as FEntry, LogState as FLog};
    families::raft_core_install_snapshot_family::replay(|i| {
        let log = to_core_log(
            i.log.snapshot_index,
            i.log.snapshot_term,
            i.log
                .entries
                .iter()
                .map(|e| (e.index, e.term, e.command.clone())),
        );
        let next = log.install_snapshot(i.snap_index, i.snap_term);
        FLog {
            snapshot_index: next.snapshot_index,
            snapshot_term: next.snapshot_term,
            entries: next
                .entries
                .into_iter()
                .map(|e| FEntry {
                    index: e.index,
                    term: e.term,
                    command: e.command,
                })
                .collect(),
        }
    });
}

fn decode_coord_state(val: &serde_json::Value) -> CoordState {
    serde_json::from_value(val.clone()).expect("decode CoordState")
}

fn encode_coord_state<T: serde::de::DeserializeOwned>(state: &CoordState) -> T {
    let val = serde_json::to_value(state).expect("encode CoordState");
    serde_json::from_value(val).expect("recode CoordState")
}

#[test]
fn coordination_kv_cas_conforms_to_lean() {
    use families::coordination_sm_kv_cas_family::KvCasResult;
    families::coordination_sm_kv_cas_family::replay::<KvCasOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome) =
            apply_kv_cas(&state, i.commit_index, &i.key, &i.value, i.expected_version);
        KvCasResult {
            outcome,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_lock_acquire_conforms_to_lean() {
    use families::coordination_sm_lock_acquire_family::LockAcquireResult;
    families::coordination_sm_lock_acquire_family::replay::<LeaseOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome, fencing_token) = apply_lock_acquire(
            &state,
            i.commit_index,
            &i.name,
            &i.holder_did,
            i.ttl_ticks,
            i.now_tick,
        );
        LockAcquireResult {
            outcome,
            fencing_token,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_task_claim_conforms_to_lean() {
    use families::coordination_sm_task_claim_family::TaskClaimResult;
    families::coordination_sm_task_claim_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome, task_id, fencing_token) = apply_task_claim(
            &state,
            i.commit_index,
            &i.queue,
            &i.worker_did,
            i.ttl_ticks,
            i.stamped_tick,
        );
        TaskClaimResult {
            outcome,
            task_id,
            fencing_token,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn raft_core_compare_log_conforms_to_lean() {
    families::raft_core_compare_log_family::replay::<LogOrder>(|i| {
        compare_log(i.cand_term, i.cand_index, i.voter_term, i.voter_index)
    });
}

#[test]
fn coordination_lock_renew_conforms_to_lean() {
    use families::coordination_sm_lock_renew_family::LockSimpleResult;
    families::coordination_sm_lock_renew_family::replay::<LeaseOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome) = apply_lock_renew(
            &state,
            i.commit_index,
            &i.name,
            &i.holder_did,
            i.fencing_token,
            i.ttl_ticks,
            i.stamped_tick,
        );
        LockSimpleResult {
            outcome,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_lock_release_conforms_to_lean() {
    use families::coordination_sm_lock_release_family::LockSimpleResult;
    families::coordination_sm_lock_release_family::replay::<LeaseOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome) =
            apply_lock_release(&state, i.commit_index, &i.name, &i.holder_did, i.fencing_token);
        LockSimpleResult {
            outcome,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_task_enqueue_conforms_to_lean() {
    use families::coordination_sm_task_enqueue_family::TaskSimpleResult;
    families::coordination_sm_task_enqueue_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome) =
            apply_task_enqueue(&state, i.commit_index, &i.task_id, &i.queue, &i.payload);
        TaskSimpleResult {
            outcome,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_task_ack_conforms_to_lean() {
    use families::coordination_sm_task_ack_family::TaskSimpleResult;
    families::coordination_sm_task_ack_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome) = apply_task_ack(
            &state,
            i.commit_index,
            &i.task_id,
            &i.worker_did,
            i.fencing_token,
            i.stamped_tick,
            &i.result,
        );
        TaskSimpleResult {
            outcome,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_task_nack_conforms_to_lean() {
    use families::coordination_sm_task_nack_family::TaskSimpleResult;
    families::coordination_sm_task_nack_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome) = apply_task_nack(
            &state,
            i.commit_index,
            &i.task_id,
            &i.worker_did,
            i.fencing_token,
            i.stamped_tick,
        );
        TaskSimpleResult {
            outcome,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_task_heartbeat_conforms_to_lean() {
    use families::coordination_sm_task_heartbeat_family::TaskHeartbeatResult;
    families::coordination_sm_task_heartbeat_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome, expires_at_tick) = apply_task_heartbeat(
            &state,
            i.commit_index,
            &i.task_id,
            &i.worker_did,
            i.fencing_token,
            i.ttl_ticks,
            i.stamped_tick,
        );
        TaskHeartbeatResult {
            outcome,
            expires_at_tick,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_task_fail_conforms_to_lean() {
    use families::coordination_sm_task_fail_family::TaskSimpleResult;
    families::coordination_sm_task_fail_family::replay::<TaskOutcome, TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, outcome) = apply_task_fail(
            &state,
            i.commit_index,
            &i.task_id,
            &i.worker_did,
            i.fencing_token,
            i.stamped_tick,
            &i.error,
        );
        TaskSimpleResult {
            outcome,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn coordination_barrier_arrive_conforms_to_lean() {
    use families::coordination_sm_barrier_arrive_family::BarrierArriveResult;
    families::coordination_sm_barrier_arrive_family::replay::<TaskStatus>(|i| {
        let state = decode_coord_state(&serde_json::to_value(&i.state).unwrap());
        let (next, released) = apply_barrier_arrive(
            &state,
            i.commit_index,
            &i.name,
            &i.participant_did,
            &i.payload,
            i.required_count,
        );
        BarrierArriveResult {
            released,
            new_state: encode_coord_state(&next),
        }
    });
}

#[test]
fn recovery_inspect_checkpoints_conforms_to_lean() {
    use families::defra_raft_recovery_recovery_inspect_checkpoints_family::LineageReport;
    families::defra_raft_recovery_recovery_inspect_checkpoints_family::replay::<LineageKind>(|i| {
        let nodes: Vec<CheckpointNode> = i
            .nodes
            .iter()
            .map(|n| CheckpointNode {
                checkpoint_id: n.checkpoint_id.clone(),
                parent_ids: n.parent_ids.clone(),
                term: n.term,
                last_index: n.last_index,
                state_sha256: n.state_sha256.clone(),
            })
            .collect();
        let report = inspect_checkpoints(&nodes);
        LineageReport {
            kind: report.kind,
            head_ids: report.head_ids,
            lca_id: report.lca_id,
        }
    });
}

#[test]
fn recovery_reconcile_forked_state_conforms_to_lean() {
    use families::defra_raft_recovery_recovery_reconcile_forked_state_family::{
        KvConflict, ReconcileResult, TaskConflict,
    };
    families::defra_raft_recovery_recovery_reconcile_forked_state_family::replay::<TaskStatus>(|i| {
        let lca = i
            .lca
            .as_ref()
            .map(|s| decode_coord_state(&serde_json::to_value(s).unwrap()));
        let branch_a = decode_coord_state(&serde_json::to_value(&i.branch_a).unwrap());
        let branch_b = decode_coord_state(&serde_json::to_value(&i.branch_b).unwrap());
        let res = reconcile_forked_state(lca.as_ref(), &branch_a, &branch_b);
        ReconcileResult {
            merged: encode_coord_state(&res.merged),
            kv_conflicts: res
                .kv_conflicts
                .into_iter()
                .map(|c| KvConflict {
                    key: c.key,
                    value_a: c.value_a,
                    version_a: c.version_a,
                    value_b: c.value_b,
                    version_b: c.version_b,
                })
                .collect(),
            task_conflicts: res
                .task_conflicts
                .into_iter()
                .map(|c| TaskConflict {
                    task_id: c.task_id,
                    status_a: c.status_a,
                    result_a: c.result_a,
                    status_b: c.status_b,
                    result_b: c.result_b,
                })
                .collect(),
            invalidated_lease_count: res.invalidated_lease_count as u64,
        }
    });
}

// Keep unused imports checked when CoordState evolves
#[allow(dead_code)]
fn _assert_coord_types(
    _: (
        BarrierArrival,
        BarrierEntry,
        DedupEntry,
        KvEntry,
        LeaseEntry,
        TaskEntry,
        TaskStatus,
        VoteBallot,
        VoteProposal,
    ),
) {
}
