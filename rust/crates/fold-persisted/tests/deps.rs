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
        ("rtdb-fold-core", &["rtdb-types"][..]),
        ("rtdb-fold-persisted", &["rtdb-columnar", "rtdb-fold-core", "rtdb-format", "rtdb-keys", "rtdb-log", "rtdb-observe", "rtdb-store", "rtdb-types"][..]),
        ("rtdb-columnar", &["rtdb-types"][..]),
        ("rtdb-format", &["rtdb-columnar", "rtdb-java-date", "rtdb-types"][..]),
        ("rtdb-identity", &["rtdb-types"][..]),
        ("rtdb-java-date", &["rtdb-types"][..]),
        ("rtdb-keys", &["rtdb-columnar", "rtdb-observe", "rtdb-store", "rtdb-types"][..]),
        ("rtdb-log", &["rtdb-identity", "rtdb-types"][..]),
        ("rtdb-observe", &["rtdb-types"][..]),
        ("rtdb-store", &["rtdb-types"][..]),
        ("rtdb-types", &[][..]),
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
