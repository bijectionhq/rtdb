use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;

use serde_json::Value;

#[test]
fn deps_stay_within_the_kernel_dag() {
    let output = Command::new(env!("CARGO"))
        .args(["metadata", "--offline", "--locked", "--format-version", "1", "--no-deps"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("start cargo metadata");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).expect("cargo metadata JSON");
    let packages: BTreeMap<_, _> = metadata["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|package| (package["name"].as_str().unwrap(), package))
        .collect();
    let allowed: BTreeMap<&str, &[&str]> = BTreeMap::from([
        ("rtdb-budget", &["rtdb-value"][..]),
        ("rtdb-columnar", &["rtdb-budget", "rtdb-value"][..]),
        ("rtdb-fold-core", &["rtdb-budget", "rtdb-value"][..]),
        ("rtdb-fold-persisted", &["rtdb-budget", "rtdb-columnar", "rtdb-fold-core", "rtdb-format", "rtdb-keys", "rtdb-log", "rtdb-observe", "rtdb-store", "rtdb-unit-store", "rtdb-value"][..]),
        ("rtdb-format", &["rtdb-budget", "rtdb-columnar", "rtdb-java-date", "rtdb-value"][..]),
        ("rtdb-identity", &["rtdb-budget", "rtdb-log", "rtdb-value"][..]),
        ("rtdb-java-date", &["rtdb-budget", "rtdb-value"][..]),
        ("rtdb-keys", &["rtdb-budget", "rtdb-value"][..]),
        ("rtdb-log", &["rtdb-value"][..]),
        ("rtdb-observe", &["rtdb-budget", "rtdb-value"][..]),
        ("rtdb-store", &["rtdb-budget", "rtdb-log", "rtdb-value"][..]),
        ("rtdb-unit-store", &["rtdb-budget", "rtdb-columnar", "rtdb-identity", "rtdb-keys", "rtdb-log", "rtdb-observe", "rtdb-store", "rtdb-value"][..]),
        ("rtdb-value", &[][..]),
    ]);
    let mut pending = vec![env!("CARGO_PKG_NAME")];
    let mut visited = BTreeSet::new();
    while let Some(name) = pending.pop() {
        if !visited.insert(name) {
            continue;
        }
        for dependency in packages[name]["dependencies"].as_array().unwrap() {
            let target = dependency["name"].as_str().unwrap();
            if dependency["kind"].as_str() == Some("dev") || !packages.contains_key(target) {
                continue;
            }
            assert!(
                allowed[name].contains(&target),
                "unexpected edge {name} -> {target}"
            );
            assert!(
                dependency["path"].is_string(),
                "{name} -> {target} must use a workspace crate"
            );
            pending.push(target);
        }
    }
}
