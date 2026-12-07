use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

const CHECKED_IN_SCHEMA: &str = include_str!("../families.schema.json");

type Schema<'a> = BTreeMap<&'static str, BTreeMap<&'a str, Value>>;

fn build_schema<'a>(
    functions: impl Iterator<Item = (&'a str, &'a Value, &'a Value)>,
    vocabularies: impl Iterator<Item = (&'a str, &'a Value)>,
) -> Schema<'a> {
    let functions = functions
        .map(|(key, input, output)| (key, serde_json::json!({ "input": input, "output": output })));
    let vocabularies = vocabularies.map(|(key, vocabulary)| (key, vocabulary.clone()));
    BTreeMap::from([
        ("functions", functions.collect()),
        ("vocabularies", vocabularies.collect()),
    ])
}

pub fn live_schema_text() -> String {
    let snapshot = crate::lean_contract_snapshot();
    render(&build_schema(
        snapshot
            .families
            .iter()
            .map(|(key, family)| (key.as_str(), &family.input, &family.output)),
        snapshot
            .family_vocabularies
            .iter()
            .map(|(key, vocabulary)| (key.as_str(), vocabulary)),
    ))
}

pub fn checked_in_schema_text() -> &'static str {
    CHECKED_IN_SCHEMA
}

fn render(schema: &Schema<'_>) -> String {
    let kinds: Vec<String> = schema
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

pub fn render_family_schema(snapshot: &Value) -> Result<String, String> {
    let object = |key: &str| {
        snapshot
            .get(key)
            .and_then(Value::as_object)
            .ok_or_else(|| format!("snapshot has no {key} object"))
    };
    let families = object("families")?;
    let vocabularies = object("family_vocabularies")?;
    let functions = families
        .iter()
        .map(|(key, family)| {
            let input = family
                .get("input")
                .ok_or_else(|| format!("family {key} has no input"))?;
            let output = family
                .get("output")
                .ok_or_else(|| format!("family {key} has no output"))?;
            Ok((key.as_str(), input, output))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(render(&build_schema(
        functions.into_iter(),
        vocabularies
            .iter()
            .map(|(key, vocabulary)| (key.as_str(), vocabulary)),
    )))
}

fn assert_shape_is_checked_in(kind: &str, key: &str) {
    let checked_in: BTreeMap<&str, BTreeMap<&str, Value>> =
        serde_json::from_str(CHECKED_IN_SCHEMA).expect("checked-in family schema");
    let snapshot = crate::lean_contract_snapshot();
    let live = build_schema(
        snapshot
            .families
            .iter()
            .map(|(k, f)| (k.as_str(), &f.input, &f.output)),
        snapshot
            .family_vocabularies
            .iter()
            .map(|(k, v)| (k.as_str(), v)),
    );
    assert_eq!(
        live[kind].get(key),
        checked_in[kind].get(key),
        "family {key} changed shape in Lean; regenerate with `make lean-regen`"
    );
}

pub fn replay_vocabulary<T>(key: &str, all: &[T])
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    assert_shape_is_checked_in("vocabularies", key);
    let lean = &crate::lean_contract_snapshot().family_vocabularies[key]["values"];
    let lean = lean.as_array().expect("vocabulary values");
    for name in lean {
        let decoded: T = serde_json::from_value(name.clone()).unwrap_or_else(|error| {
            panic!("vocabulary {key}: {name} is not a production value: {error}")
        });
        assert!(
            all.contains(&decoded),
            "vocabulary {key}: {decoded:?} missing from production list"
        );
    }
    for value in all {
        let name = serde_json::to_value(value).expect("vocabulary value encodes");
        assert!(
            lean.contains(&name),
            "vocabulary {key}: production {name} is not a Lean value"
        );
    }
    assert_eq!(all.len(), lean.len(), "vocabulary {key} repeats a value");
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
    assert_shape_is_checked_in("functions", key);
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
