use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

const CHECKED_IN_SCHEMA: &str = include_str!("../../../proofs/families.schema.json");

type Schema = BTreeMap<String, BTreeMap<String, Value>>;

fn live_schema() -> &'static Schema {
    static LIVE: OnceLock<Schema> = OnceLock::new();
    LIVE.get_or_init(|| {
        let snapshot = crate::lean_contract_snapshot();
        BTreeMap::from([
            (
                "functions".into(),
                snapshot
                    .families
                    .iter()
                    .map(|(k, f)| {
                        (
                            k.clone(),
                            serde_json::json!({ "input": f.input, "output": f.output }),
                        )
                    })
                    .collect(),
            ),
            ("vocabularies".into(), snapshot.family_vocabularies.clone()),
        ])
    })
}

fn checked_in_schema() -> &'static Schema {
    static CHECKED_IN: OnceLock<Schema> = OnceLock::new();
    CHECKED_IN
        .get_or_init(|| serde_json::from_str(CHECKED_IN_SCHEMA).expect("checked-in family schema"))
}

pub fn live_schema_text() -> String {
    let kinds: Vec<String> = live_schema()
        .iter()
        .map(|(kind, families)| {
            let entries: Vec<String> = families
                .iter()
                .map(|(key, shape)| format!("  {key:?}: {shape}"))
                .collect();
            format!(" {kind:?}: {{\n{}\n }}", entries.join(",\n"))
        })
        .collect();
    format!("{{\n{}\n}}\n", kinds.join(",\n"))
}

pub fn checked_in_schema_text() -> &'static str {
    CHECKED_IN_SCHEMA
}

fn assert_shape_is_checked_in(key: &str) {
    assert_eq!(
        live_schema()["functions"].get(key),
        checked_in_schema()["functions"].get(key),
        "family {key} changed shape in Lean; regenerate with `make lean-regen`"
    );
}

#[must_use = "each conformance case must be checked with `.check(...)`"]
pub struct Case<I, O> {
    pub input: I,
    key: String,
    index: usize,
    raw_input: Value,
    expected: Value,
    checked: AtomicBool,
    output: PhantomData<fn(O)>,
}

impl<I, O> Drop for Case<I, O> {
    fn drop(&mut self) {
        if !*self.checked.get_mut() && !std::thread::panicking() {
            panic!(
                "Lean conformance case {}#{} (input {}) dropped without `.check(...)`",
                self.key, self.index, self.raw_input
            );
        }
    }
}

impl<I, O> Case<I, O>
where
    O: Serialize,
{
    pub fn check(&self, actual: O) {
        self.checked.store(true, Ordering::Relaxed);
        let actual = serde_json::to_value(actual).expect("family output encodes");
        assert_eq!(
            actual, self.expected,
            "family {} input {}",
            self.key, self.raw_input
        );
    }
}

#[must_use = "conformance cases must be iterated and verified with `.check(...)`"]
pub fn cases<I, O>(key: &str) -> Vec<Case<I, O>>
where
    I: DeserializeOwned,
{
    assert_shape_is_checked_in(key);
    let family = &crate::lean_contract_snapshot().families[key];
    assert!(!family.cases.is_empty(), "family {key} has no cases");
    family
        .cases
        .iter()
        .enumerate()
        .map(|(index, case)| Case {
            input: serde_json::from_value(case.input.clone())
                .unwrap_or_else(|error| panic!("family {key} input {}: {error}", case.input)),
            key: key.to_owned(),
            index,
            raw_input: case.input.clone(),
            expected: case.expected.clone(),
            checked: AtomicBool::new(false),
            output: PhantomData,
        })
        .collect()
}

pub fn replay<I, O>(key: &str, run: impl Fn(&I) -> O)
where
    I: DeserializeOwned,
    O: Serialize,
{
    for case in cases::<I, O>(key) {
        case.check(run(&case.input));
    }
}
