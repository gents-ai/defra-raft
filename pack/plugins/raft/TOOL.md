`etcdctl`-style Multi-Raft coordination over native DefraDB documents (`{argv, options}`; in `script`: `await tools.raft.<noun>.<verb>(...)` or `await tools.raft.<verb>.<noun>(...)`).

- Cluster: `cluster status <group>` (`tools.raft.cluster.status(g)`), `command status <request_id>`
- KV/CAS: `kv get <group> <key>`, `kv put <group> <key> <value>`, `kv cas <group> <key> <value>` `{expected_version}` (`0` = create-only), `kv del <group> <key>` `{expected_version?}`
- Fenced Locks: `lock status <group> <name>`, `lock acquire <group> <name>` `{holder_did, ttl_ticks, now_tick}`, `lock renew <group> <name>` `{holder_did, fencing_token, ttl_ticks, now_tick}`, `lock release <group> <name>` `{holder_did, fencing_token}`
- Swarm Barriers & Quorum Votes: `barrier arrive <group> <name>` `{participant_did, required_count, payload?}`, `vote propose <group> <proposal_id>` `{proposer_did, threshold, payload}`, `vote cast <group> <proposal_id>` `{voter_did, approve}`
- Verb-first aliases also work (`get kv`, `put kv`, `cas kv`, `acquire lock`, `renew lock`, `release lock`, `inspect cluster`, `arrive barrier`, `propose vote`, `cast vote`). Help: `{"argv":["help"]}`.
