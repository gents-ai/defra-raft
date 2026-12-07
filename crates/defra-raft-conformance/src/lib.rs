use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::OnceLock;

use gents_lean_contract::{
    load_contract_json_for, load_contract_snapshot_for, proofs_dir, ContractProject,
};
use serde::Deserialize;
use serde_json::Value;

pub mod family;

pub mod families {
    include!(concat!(env!("OUT_DIR"), "/families.rs"));
}

pub fn required_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

#[derive(Debug, Deserialize)]
pub struct FamilySnapshot {
    pub input: Value,
    pub output: Value,
    pub cases: Vec<FamilyCase>,
}

#[derive(Debug, Deserialize)]
pub struct FamilyCase {
    pub input: Value,
    pub expected: Value,
}

#[derive(Debug, Deserialize)]
pub struct LeanContractSnapshot {
    pub families: BTreeMap<String, FamilySnapshot>,
    pub family_vocabularies: BTreeMap<String, Value>,
}

pub fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

pub fn contract_project() -> ContractProject {
    let dir = proofs_dir().expect("discover proofs/lakefile.lean");
    ContractProject::for_root(dir, "DefraRaft")
}

pub fn tla_dir() -> PathBuf {
    repo_root().join("proofs/tla")
}

pub fn tla_generated_dir() -> PathBuf {
    tla_dir().join("generated")
}

pub fn load_raw_snapshot_json() -> Result<Value, String> {
    let json = load_contract_json_for(&contract_project())
        .map_err(|err| format!("load DefraRaft Lean contract JSON: {err:#}"))?;
    serde_json::from_str(&json).map_err(|err| format!("parse Lean contract JSON: {err}"))
}

static SNAPSHOT: OnceLock<Result<LeanContractSnapshot, String>> = OnceLock::new();

pub fn lean_contract_snapshot() -> &'static LeanContractSnapshot {
    match SNAPSHOT.get_or_init(|| {
        load_contract_snapshot_for(&contract_project())
            .map_err(|err| format!("load DefraRaft Lean contract snapshot: {err:#}"))
    }) {
        Ok(snap) => snap,
        Err(err) => panic!("failed to load Lean contract snapshot: {err}"),
    }
}
