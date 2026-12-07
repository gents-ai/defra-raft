import Lake
open Lake DSL

package «defra-raft-proofs» where
  leanOptions := #[
    ⟨`autoImplicit, false⟩
  ]

@[default_target]
lean_lib «DefraRaft» where

lean_exe «contracts» where
  root := `DefraRaft.Conformance.Contracts
