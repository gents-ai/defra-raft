import Lean
import DefraRaft.Conformance.Family
import DefraRaft.Core.Decisions
import DefraRaft.Core.Raft
import DefraRaft.StateMachine.Coordination
import DefraRaft.Recovery.Checkpoints

namespace DefraRaft.Conformance.Contracts

open Lean

def contractJsonBegin : String :=
  "---BEGIN DEFRA RAFT LEAN CONTRACT JSON---"

def contractJsonEnd : String :=
  "---END DEFRA RAFT LEAN CONTRACT JSON---"

def snapshotJson : String :=
  let functions : List (String × Json) := conformance_function_entries%
  let families : List (String × Json) := conformance_family_entries%
  let vocabularies : Json := conformance_vocabularies%
  let root := Json.mkObj
    [ ("families", Json.mkObj (functions ++ families))
    , ("family_vocabularies", vocabularies) ]
  root.compress

def main : IO Unit := do
  IO.println contractJsonBegin
  IO.println snapshotJson
  IO.println contractJsonEnd

end DefraRaft.Conformance.Contracts

def main : IO Unit :=
  DefraRaft.Conformance.Contracts.main
