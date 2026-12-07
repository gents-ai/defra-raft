import Lake
open Lake DSL

package defra_raft_proofs where
  leanOptions := #[
    ⟨`autoImplicit, false⟩
  ]

require proofs from git
  "https://github.com/gents-ai/gents" @ "676489426d6dcd81d6235c7199eac925025602e1" / "crates/gents/proofs"

@[default_target]
lean_lib DefraRaft where
  srcDir := "."
  roots := #[`DefraRaft, `DefraRaft.Conformance.Contracts]

lean_exe contracts where
  root := `DefraRaft.Conformance.Contracts
