//! TLA+ decision table generator from Lean `@[conformance_function]` snapshots.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::{FamilySnapshot, LeanContractSnapshot};

pub const MODULE_PREFIX: &str = "LeanDecision_";

pub fn tla_dir() -> PathBuf {
    crate::repo_root().join("proofs/tla")
}

pub fn generated_dir() -> PathBuf {
    tla_dir().join("generated")
}

pub fn named_owners(tla: &Path) -> Result<BTreeSet<String>, String> {
    let mut owners = BTreeSet::new();
    for entry in fs::read_dir(tla).map_err(|e| format!("{}: {e}", tla.display()))? {
        let path = entry.map_err(|e| e.to_string())?.path();
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if path.extension().is_none_or(|ext| ext != "tla") || stem.starts_with("MC") {
            continue;
        }
        let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        if let Some(list) = text
            .lines()
            .nth(1)
            .and_then(|line| line.strip_prefix("\\* lean: "))
            .filter(|l| *l != "none")
        {
            owners.extend(list.split(", ").map(str::to_owned));
        }
    }
    Ok(owners)
}

fn wire_name(lean: &str) -> String {
    let chars: Vec<char> = lean.chars().collect();
    let mut out = String::new();
    for (index, &c) in chars.iter().enumerate() {
        let starts_word = c.is_ascii_uppercase()
            && index > 0
            && (chars[index - 1].is_ascii_lowercase()
                || chars[index - 1].is_ascii_digit()
                || (chars[index - 1].is_ascii_uppercase()
                    && chars
                        .get(index + 1)
                        .is_some_and(|next| next.is_ascii_lowercase())));
        if starts_word {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

fn components(owner: &str) -> Vec<&str> {
    owner
        .strip_prefix("Conformance.")
        .unwrap_or(owner)
        .split('.')
        .collect()
}

pub fn wire_key(owner: &str) -> String {
    components(owner)
        .iter()
        .map(|part| wire_name(part))
        .collect::<Vec<_>>()
        .join("_")
}

fn is_identifier(name: &str) -> bool {
    name.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn domain_len(schema: &Value) -> Option<usize> {
    if schema == "bool" {
        return Some(2);
    }
    schema.get("enum")?;
    Some(schema.get("values")?.as_array()?.len())
}

fn literal(value: &Value) -> Option<String> {
    match value {
        Value::Bool(true) => Some("TRUE".into()),
        Value::Bool(false) => Some("FALSE".into()),
        Value::Number(n) => n.as_u64().map(|v| v.to_string()),
        Value::String(s) if s.chars().all(|c| c.is_ascii_graphic() || c == ' ') => {
            Some(format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"")))
        }
        _ => None,
    }
}

fn balanced(rows: &[String]) -> Vec<String> {
    if rows.len() <= 1 {
        return rows.to_vec();
    }
    let (left, right) = rows.split_at(rows.len().div_ceil(2));
    let mut lines: Vec<String> = balanced(left)
        .into_iter()
        .enumerate()
        .map(|(i, l)| format!("{}{l}", if i == 0 { "(" } else { " " }))
        .collect();
    lines.extend(
        balanced(right)
            .into_iter()
            .enumerate()
            .map(|(i, l)| format!("{}{l}", if i == 0 { " @@ " } else { "    " })),
    );
    if let Some(last) = lines.last_mut() {
        last.push(')');
    }
    lines
}

fn render_decision(owner: &str, name: &str, family: &FamilySnapshot) -> Option<String> {
    let optional = family.output.get("option");
    let result = optional.unwrap_or(&family.output);
    if !(result == "bool" || result == "nat" || result.get("enum").is_some()) {
        return None;
    }
    let none = Value::from("none");
    let mut parameters = Vec::new();
    let mut size = 1usize;
    for field in family.input.get("fields")?.as_array()? {
        let field = field.as_array()?;
        let parameter = field.first()?.as_str()?;
        if !is_identifier(parameter) {
            return None;
        }
        size = size.checked_mul(domain_len(field.get(1)?)?)?;
        parameters.push(parameter);
    }
    let mut seen = BTreeSet::new();
    let mut rows = Vec::new();
    for case in &family.cases {
        let key = parameters
            .iter()
            .map(|p| literal(case.input.get(*p)?))
            .collect::<Option<Vec<_>>>()?
            .join(", ");
        if !seen.insert(key.clone()) {
            return None;
        }
        let expected = match (optional, &case.expected) {
            (Some(_), Value::Null) => &none,
            _ => &case.expected,
        };
        rows.push(format!("<<{key}>> :> {}", literal(expected)?));
    }
    if parameters.is_empty() || rows.len() != size {
        return None;
    }
    let mut text = format!("\\* Lean `{owner}`.\n{name}_table ==\n");
    for line in balanced(&rows) {
        text.push_str(&format!("  {line}\n"));
    }
    let args = parameters.join(", ");
    text.push_str(&format!("\n{name}({args}) ==\n  {name}_table[<<{args}>>]\n"));
    Some(text)
}

pub fn render_modules(
    snapshot: &LeanContractSnapshot,
    tla: &Path,
) -> Result<BTreeMap<String, String>, String> {
    let mut modules: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for owner in named_owners(tla)? {
        let key = wire_key(&owner);
        let family = snapshot
            .families
            .get(&key)
            .ok_or_else(|| format!("Lean owner {owner} has no conformance family {key}"))?;
        let parts = components(&owner);
        let (name, namespace) = parts.split_last().expect("owner has name");
        let text = (!namespace.is_empty() && is_identifier(name))
            .then(|| render_decision(&owner, name, family))
            .flatten()
            .ok_or_else(|| format!("Lean owner {owner} is not a finite-domain TLA+ decision"))?;
        modules
            .entry(format!("{MODULE_PREFIX}{}", namespace.join("_")))
            .or_default()
            .push(text);
    }
    Ok(modules
        .into_iter()
        .map(|(module, decisions)| {
            (
                format!("{module}.tla"),
                format!(
                    "---- MODULE {module} ----\n\\* Generated by `make lean-regen`; do not edit.\nEXTENDS TLC\n\n{}\n====\n",
                    decisions.join("\n")
                ),
            )
        })
        .collect())
}

pub fn write_modules(dir: &Path, modules: &BTreeMap<String, String>) -> std::io::Result<bool> {
    let mut changed = false;
    if dir.exists() {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if name.starts_with(MODULE_PREFIX) && !modules.contains_key(name) {
                fs::remove_file(&path)?;
                changed = true;
            }
        }
    }
    if !modules.is_empty() {
        fs::create_dir_all(dir)?;
    }
    for (name, text) in modules {
        let path = dir.join(name);
        if fs::read(&path).is_ok_and(|current| current == text.as_bytes()) {
            continue;
        }
        fs::write(&path, text)?;
        changed = true;
    }
    Ok(changed)
}

pub fn checked_in_modules(dir: &Path) -> BTreeMap<String, String> {
    let Ok(entries) = fs::read_dir(dir) else {
        return BTreeMap::new();
    };
    entries
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let name = path.file_name()?.to_str()?.to_owned();
            name.starts_with(MODULE_PREFIX)
                .then(|| Some((name, fs::read_to_string(&path).ok()?)))?
        })
        .collect()
}
