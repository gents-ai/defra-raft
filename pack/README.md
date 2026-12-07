# `gents/defra_raft` Pack

Pure document-driven Afterburner (`.afb`) pack exposing `etcdctl`-style Multi-Raft coordination (`KV/CAS`, fenced leases, durable task queues for Amygdala, swarm barriers, and quorum votes) over native local non-`@branchable` DefraDB documents.

Zero HTTP sidecars, zero extra ports: reads local DefraDB views (`RaftGroupStatus`, `RaftKvView`, `RaftLeaseView`, `RaftTaskView`, `RaftCommand`) via `data_calls` and submits authenticated commands (`principal_did` stamped with `caller_did`) via `RaftCommand` writes.
