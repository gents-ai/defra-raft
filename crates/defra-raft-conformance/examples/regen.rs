use std::fs;

use defra_raft_conformance::family::live_schema_text;
use defra_raft_conformance::{load_raw_snapshot_json, repo_root, tla_dir, tla_generated_dir};
use gents_lean_vocab::tla::{render_modules_from_snapshots, write_modules};

fn main() {
    let raw_snapshot = load_raw_snapshot_json().expect("load raw DefraRaft Lean snapshot");
    let schema_path = repo_root().join("proofs/families.schema.json");
    fs::write(&schema_path, live_schema_text()).expect("write proofs/families.schema.json");
    println!("wrote {}", schema_path.display());

    let tla_path = tla_dir();
    if tla_path.exists() {
        let modules = render_modules_from_snapshots(&[&raw_snapshot], &tla_path)
            .expect("render TLA+ LeanDecision modules");
        let gen_dir = tla_generated_dir();
        write_modules(&gen_dir, &modules).expect("write TLA+ LeanDecision modules");
        println!(
            "wrote {} generated TLA+ decision module(s) in {}",
            modules.len(),
            gen_dir.display()
        );
    }
}
