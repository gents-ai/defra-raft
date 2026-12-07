use std::fs;
use std::path::PathBuf;

use defra_raft_conformance::family::render_family_schema;
use defra_raft_conformance::load_raw_snapshot_json;
use defra_raft_conformance::tla::{generated_dir, render_modules_from_snapshot, tla_dir, write_modules};

fn main() {
    let snapshot = load_raw_snapshot_json().expect("load Lean contract snapshot");
    let schema = render_family_schema(&snapshot).expect("render family schema");
    let schema_path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("families.schema.json");
    fs::write(&schema_path, schema).expect("write families.schema.json");
    println!("wrote {}", schema_path.display());

    let tla_path = tla_dir();
    if tla_path.exists() {
        let modules = render_modules_from_snapshot(&snapshot, &tla_path)
            .expect("render TLA+ LeanDecision modules");
        let gen_dir = generated_dir();
        write_modules(&gen_dir, &modules).expect("write TLA+ LeanDecision modules");
        println!(
            "wrote {} generated TLA+ decision module(s) in {}",
            modules.len(),
            gen_dir.display()
        );
    }
}
