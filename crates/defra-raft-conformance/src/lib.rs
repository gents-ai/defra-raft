use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;

use serde::Deserialize;
use serde_json::Value;

pub mod family;
pub mod tla;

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

const BEGIN_MARKER: &str = "---BEGIN DEFRA RAFT LEAN CONTRACT JSON---";
const END_MARKER: &str = "---END DEFRA RAFT LEAN CONTRACT JSON---";

pub fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

pub fn load_raw_snapshot_json() -> Result<Value, String> {
    let raw = if let Ok(path) = std::env::var("DEFRA_RAFT_LEAN_CONTRACT_FILE") {
        std::fs::read_to_string(&path).map_err(|e| format!("read {path}: {e}"))?
    } else {
        let lean_dir = repo_root().join("proofs/lean");
        let lake = std::env::var("LAKE").unwrap_or_else(|_| {
            let home_lake = std::env::var("HOME")
                .map(|h| PathBuf::from(h).join(".elan/bin/lake"))
                .ok();
            home_lake
                .filter(|p| p.is_file())
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|| "lake".to_owned())
        });
        let output = Command::new(&lake)
            .args(["env", "lean", "--run", "DefraRaft/Conformance/Contracts.lean"])
            .current_dir(&lean_dir)
            .output()
            .map_err(|e| format!("failed to run `{lake} env lean --run`: {e}"))?;
        if !output.status.success() {
            return Err(format!(
                "`lake env lean --run` failed ({}):\nstdout: {}\nstderr: {}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            ));
        }
        String::from_utf8(output.stdout).map_err(|e| format!("invalid utf-8: {e}"))?
    };

    let after_begin = raw
        .split_once(BEGIN_MARKER)
        .ok_or_else(|| format!("missing `{BEGIN_MARKER}` in Lean output"))?
        .1;
    let json_str = after_begin
        .split_once(END_MARKER)
        .ok_or_else(|| format!("missing `{END_MARKER}` in Lean output"))?
        .0
        .trim();

    serde_json::from_str(json_str).map_err(|e| format!("invalid Lean contract JSON: {e}"))
}

static SNAPSHOT: OnceLock<Result<LeanContractSnapshot, String>> = OnceLock::new();

pub fn lean_contract_snapshot() -> &'static LeanContractSnapshot {
    match SNAPSHOT.get_or_init(|| {
        let val = load_raw_snapshot_json()?;
        serde_json::from_value(val).map_err(|e| format!("decode snapshot: {e}"))
    }) {
        Ok(snap) => snap,
        Err(err) => panic!("failed to load Lean contract snapshot: {err}"),
    }
}
