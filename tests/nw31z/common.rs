//! NW.31z (vault spec/items/NW.31z.md): shared by the two digest-order tests through `#[path]`.
use serde_json::Value;

pub const ROWS: usize = 40;

/// `(path, metamodel_digest, state_digest)` per fixture, as at 1251af7.
pub fn rows(manifest_dir: &str) -> Vec<(String, String, String)> {
    let root = format!("{manifest_dir}/..");
    let text = std::fs::read_to_string(format!("{root}/tests/nw31z/expected-1251af7.txt")).unwrap();
    let rows: Vec<_> = text
        .lines()
        .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
        .map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            (
                format!("{root}/{}", f[0]),
                f[1].to_string(),
                f[2].to_string(),
            )
        })
        .collect();
    assert_eq!(
        rows.len(),
        ROWS,
        "set-up: expected-1251af7.txt lists {ROWS} fixtures"
    );
    rows
}

pub fn read(path: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The same value with every object's keys inserted in reverse order. A no-op on a sorted map;
/// with `preserve_order` it gives each object the opposite order to the one it was read in.
pub fn reversed(v: &Value) -> Value {
    match v {
        Value::Object(m) => Value::Object(
            m.iter()
                .rev()
                .map(|(k, v)| (k.clone(), reversed(v)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(reversed).collect()),
        other => other.clone(),
    }
}

/// One line per fixture whose digest is not the 1251af7 value.
pub fn moved(
    rows: &[(String, String)],
    digest: impl Fn(&Value) -> String,
    reorder: bool,
) -> Vec<String> {
    rows.iter()
        .filter_map(|(path, want)| {
            let value = read(path);
            let got = digest(&if reorder { reversed(&value) } else { value });
            (&got != want).then(|| format!("{path}: {got}, at 1251af7 {want}"))
        })
        .collect()
}
