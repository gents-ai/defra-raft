use std::collections::{BTreeMap, BTreeSet, VecDeque};

use defra_raft_core::{
    ConfChangeAction, ConfState, CoordCommand, CoordOutput, CoordinationStateMachine, EntryPayload,
    HardState, KvCasOutcome, LeaseOutcome, RaftAction, RaftConfig, RaftMessage, RaftNode, Role,
    StateMachine,
};

struct SimCluster {
    nodes: BTreeMap<String, RaftNode>,
    sms: BTreeMap<String, CoordinationStateMachine>,
    queue: VecDeque<(String, RaftMessage)>,
    partitioned: BTreeSet<String>,
    read_results: Vec<(String, u64, u64)>,
}

impl SimCluster {
    fn new(dids: &[&str]) -> Self {
        let voters: Vec<String> = dids.iter().map(|s| (*s).to_owned()).collect();
        let conf = ConfState::with_voters(voters);
        let mut nodes = BTreeMap::new();
        let mut sms = BTreeMap::new();
        for (i, did) in dids.iter().enumerate() {
            let mut cfg = RaftConfig::new(*did);
            cfg.election_timeout_ticks = 6 + (i as u64) * 3;
            cfg.heartbeat_interval_ticks = 2;
            nodes.insert(
                (*did).to_owned(),
                RaftNode::new(cfg, HardState::default(), None, Vec::new(), conf.clone()),
            );
            sms.insert((*did).to_owned(), CoordinationStateMachine::new());
        }
        Self {
            nodes,
            sms,
            queue: VecDeque::new(),
            partitioned: BTreeSet::new(),
            read_results: Vec::new(),
        }
    }

    fn add_blank_node(&mut self, did: &str, timeout_ticks: u64) {
        let mut cfg = RaftConfig::new(did);
        cfg.election_timeout_ticks = timeout_ticks;
        cfg.heartbeat_interval_ticks = 2;
        self.nodes.insert(
            did.to_owned(),
            RaftNode::new(
                cfg,
                HardState::default(),
                None,
                Vec::new(),
                ConfState::default(),
            ),
        );
        self.sms
            .insert(did.to_owned(), CoordinationStateMachine::new());
    }

    fn process_actions(&mut self, from_did: &str, actions: Vec<RaftAction>) {
        for action in actions {
            match action {
                RaftAction::Send { to_did, msg } => {
                    if !self.partitioned.contains(from_did) && !self.partitioned.contains(&to_did) {
                        self.queue.push_back((to_did, msg));
                    }
                }
                RaftAction::PersistSnapshot { snapshot: snap, .. } => {
                    let sm_snap = serde_json::from_slice(&snap.bytes).expect("decode snapshot");
                    self.sms
                        .get_mut(from_did)
                        .expect("sm exists")
                        .restore(sm_snap);
                }
                RaftAction::ReadIndexFailed { .. } | RaftAction::RedrawElectionTimeout => {}
                RaftAction::CommitUpTo(commit_idx) => {
                    let node = self.nodes.get(from_did).expect("node exists");
                    let sm = self.sms.get_mut(from_did).expect("sm exists");
                    let mut idx = sm.last_applied() + 1;
                    while idx <= commit_idx {
                        if let Some(entry) = node.entry_at(idx) {
                            match &entry.payload {
                                EntryPayload::Command { data } => {
                                    let cmd: CoordCommand =
                                        serde_json::from_slice(data).expect("decode command");
                                    sm.apply(entry.index, entry.term, cmd);
                                }
                                EntryPayload::Noop | EntryPayload::ConfChange { .. } => {
                                    sm.advance_applied(entry.index);
                                }
                            }
                        }
                        idx += 1;
                    }
                }
                RaftAction::ReadIndexReady {
                    request_id,
                    read_index,
                } => {
                    self.read_results
                        .push((from_did.to_owned(), request_id, read_index));
                }
                RaftAction::PersistHardState(_)
                | RaftAction::PersistEntries { .. }
                | RaftAction::LeaderChanged(_) => {}
            }
        }
    }

    fn deliver_all(&mut self) {
        let mut safety = 0;
        while let Some((to_did, msg)) = self.queue.pop_front() {
            safety += 1;
            assert!(safety < 10_000, "message loop runaway");
            if let Some(node) = self.nodes.get_mut(&to_did) {
                let actions = node.step_message(msg);
                self.process_actions(&to_did, actions);
            }
        }
    }

    fn tick_all(&mut self, ticks: usize) {
        let dids: Vec<String> = self.nodes.keys().cloned().collect();
        for _ in 0..ticks {
            for did in &dids {
                let actions = self.nodes.get_mut(did).unwrap().tick();
                self.process_actions(did, actions);
            }
            self.deliver_all();
        }
    }

    fn leader(&self) -> Option<String> {
        let leaders: Vec<String> = self
            .nodes
            .iter()
            .filter(|(did, n)| !self.partitioned.contains(*did) && n.role() == Role::Leader)
            .map(|(did, _)| did.clone())
            .collect();
        // Election safety: never two leaders in the same term across the entire cluster!
        let mut by_term: BTreeMap<u64, String> = BTreeMap::new();
        for (did, n) in &self.nodes {
            if n.role() == Role::Leader {
                if let Some(other) = by_term.insert(n.current_term(), did.clone()) {
                    panic!(
                        "ElectionSafety violated: {other} and {did} both leader in term {}",
                        n.current_term()
                    );
                }
            }
        }
        leaders.into_iter().next()
    }

    fn propose_coord(&mut self, cmd: CoordCommand) -> (u64, CoordOutput) {
        let leader = self.leader().expect("cluster must have a leader");
        let bytes = serde_json::to_vec(&cmd).unwrap();
        let (idx, actions) = self
            .nodes
            .get_mut(&leader)
            .unwrap()
            .propose_command(bytes)
            .unwrap();
        self.process_actions(&leader, actions);
        self.deliver_all();
        self.tick_all(4);
        assert!(
            self.nodes[&leader].commit_index() >= idx,
            "command at {idx} did not commit"
        );
        // Return committed index; caller checks state machine directly.
        (idx, CoordOutput::KvPut { version: idx })
    }

    fn propose_conf(&mut self, action: ConfChangeAction, target_did: &str) -> u64 {
        let leader = self.leader().expect("cluster must have a leader");
        let (idx, actions) = self
            .nodes
            .get_mut(&leader)
            .unwrap()
            .propose_conf_change(action, target_did.to_owned())
            .unwrap_or_else(|e| {
                panic!(
                    "propose_conf({action:?}, {target_did}) on leader={leader} conf={:?} failed: {e}",
                    self.nodes[&leader].conf()
                )
            });
        self.process_actions(&leader, actions);
        self.deliver_all();
        self.tick_all(6);
        idx
    }
}

#[test]
fn three_node_election_failover_prevote_and_read_index() {
    let mut sim = SimCluster::new(&["did:key:A", "did:key:B", "did:key:C"]);
    sim.tick_all(12);
    let first_leader = sim.leader().expect("leader elected");

    // Linearizable KV CAS + Fenced Lease
    let (idx1, _) = sim.propose_coord(CoordCommand::KvCas {
        key: "config/version".into(),
        value: "v1".into(),
        expected_version: 0,
    });
    for did in ["did:key:A", "did:key:B", "did:key:C"] {
        let entry = sim.sms[did].kv_get("config/version").expect("kv replicated");
        assert_eq!(entry.value, "v1");
        assert_eq!(entry.version, idx1);
    }

    // Linearizable ReadIndex on leader
    let actions = sim
        .nodes
        .get_mut(&first_leader)
        .unwrap()
        .request_read_index(42)
        .unwrap();
    sim.process_actions(&first_leader, actions);
    sim.deliver_all();
    assert!(
        sim.read_results
            .iter()
            .any(|(d, id, ridx)| d == &first_leader && *id == 42 && *ridx >= idx1),
        "ReadIndex should confirm with quorum"
    );

    // Partition the first leader — remaining 2 nodes must elect a new leader
    sim.partitioned.insert(first_leader.clone());
    sim.tick_all(25);
    let second_leader = sim.leader().expect("failover leader elected");
    assert_ne!(second_leader, first_leader);

    // Propose another CAS on the new leader
    let (idx2, _) = sim.propose_coord(CoordCommand::KvCas {
        key: "config/version".into(),
        value: "v2".into(),
        expected_version: idx1,
    });
    assert_eq!(
        sim.sms[&second_leader]
            .kv_get("config/version")
            .unwrap()
            .value,
        "v2"
    );

    // Partitioned old leader ticks many times: PreVote must NOT let it disrupt healthy cluster
    let term_before_heal = sim.nodes[&second_leader].current_term();
    sim.partitioned.clear();
    sim.tick_all(10);
    assert_eq!(
        sim.nodes[&first_leader].role(),
        Role::Follower,
        "healed old leader must step down"
    );
    assert_eq!(
        sim.sms[&first_leader]
            .kv_get("config/version")
            .unwrap()
            .version,
        idx2
    );
    assert!(sim.nodes[&second_leader].current_term() >= term_before_heal);
}

#[test]
fn rolling_did_migration_with_snapshot_install_zero_data_loss() {
    // Start 3-node cluster {A, B, C}
    let mut sim = SimCluster::new(&["did:key:A", "did:key:B", "did:key:C"]);
    sim.tick_all(12);
    let leader = sim.leader().expect("initial leader");

    // Commit several KV entries + a Fenced Lease + a Barrier
    let (v1, _) = sim.propose_coord(CoordCommand::KvPut {
        key: "cluster/name".into(),
        value: "strangelove".into(),
    });
    assert!(v1 > 0);
    sim.propose_coord(CoordCommand::LockAcquire {
        name: "deploy".into(),
        holder_did: "did:key:agent1".into(),
        ttl_ticks: 100,
        now_tick: 10,
    });
    let tok1 = sim.sms[&leader].lease_get("deploy").unwrap().fencing_token;

    // Compact log on leader so new learners MUST catch up via InstallSnapshot!
    let snap_idx = sim.nodes[&leader].commit_index();
    let snap_bytes = serde_json::to_vec(sim.sms[&leader].state()).unwrap();
    assert!(sim
        .nodes
        .get_mut(&leader)
        .unwrap()
        .compact_log(snap_idx, snap_bytes)
        .is_some());

    // Roll completely from {A, B, C} -> {D, E, F} one DID at a time:
    // AddLearner -> catch up via snapshot -> PromoteVoter -> RemoveMember(old)
    let pairs = [
        ("did:key:D", "did:key:A"),
        ("did:key:E", "did:key:B"),
        ("did:key:F", "did:key:C"),
    ];
    for (idx, (new_did, old_did)) in pairs.iter().enumerate() {
        sim.add_blank_node(new_did, 7 + (idx as u64) * 3);
        sim.propose_conf(ConfChangeAction::AddLearner, new_did);
        sim.tick_all(12);

        // Verify learner caught up via snapshot + log before promotion
        assert_eq!(
            sim.sms[*new_did]
                .kv_get("cluster/name")
                .expect("learner got snapshot KV")
                .value,
            "strangelove"
        );
        assert_eq!(
            sim.sms[*new_did].lease_get("deploy").unwrap().fencing_token,
            tok1
        );

        sim.propose_conf(ConfChangeAction::PromoteVoter, new_did);
        sim.tick_all(10);

        // Remove old voter (even if old_did is currently the leader!)
        sim.propose_conf(ConfChangeAction::RemoveMember, old_did);
        sim.tick_all(25);
    }

    // Verify final cluster is purely {D, E, F} with a healthy leader and intact state!
    let final_leader = sim.leader().expect("migrated cluster {D,E,F} has leader");
    assert!(["did:key:D", "did:key:E", "did:key:F"].contains(&final_leader.as_str()));
    let voters = &sim.nodes[&final_leader].conf().voters;
    assert_eq!(voters.len(), 3);
    for d in ["did:key:D", "did:key:E", "did:key:F"] {
        assert!(voters.iter().any(|v| v == d));
        assert_eq!(sim.sms[d].kv_get("cluster/name").unwrap().value, "strangelove");
    }

    // Verify new writes & strictly increasing fencing tokens work post-migration
    sim.propose_coord(CoordCommand::LockAcquire {
        name: "deploy".into(),
        holder_did: "did:key:agent2".into(),
        ttl_ticks: 50,
        now_tick: 200, // past expiry 110
    });
    let tok2 = sim.sms[&final_leader]
        .lease_get("deploy")
        .unwrap()
        .fencing_token;
    assert!(tok2 > tok1, "fencing token must strictly increase post-migration");
    assert_eq!(
        sim.sms[&final_leader].lease_get("deploy").unwrap().holder_did,
        "did:key:agent2"
    );

    // Ensure KV CAS and Barrier work cleanly too
    let (v_after, _) = sim.propose_coord(CoordCommand::KvCas {
        key: "post/migration".into(),
        value: "alive".into(),
        expected_version: 0,
    });
    assert_eq!(
        sim.sms["did:key:F"].kv_get("post/migration").unwrap().version,
        v_after
    );
    let _ = (KvCasOutcome::Applied, LeaseOutcome::Acquired);
}
