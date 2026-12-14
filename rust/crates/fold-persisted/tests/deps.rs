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
        ("rtdb-blob", &["rtdb-budget", "rtdb-effects", "rtdb-value"][..]),
        ("rtdb-budget", &["rtdb-value"][..]),
        ("rtdb-catalog", &[
            "rtdb-blob", "rtdb-budget", "rtdb-columnar", "rtdb-erase-ledger", "rtdb-fold-core", "rtdb-format",
            "rtdb-index", "rtdb-keys", "rtdb-seal", "rtdb-store", "rtdb-typed", "rtdb-unit-store", "rtdb-value",
        ][..]),
        ("rtdb-columnar", &["rtdb-budget", "rtdb-value"][..]),
        ("rtdb-cow-tree", &["rtdb-blob", "rtdb-budget", "rtdb-format", "rtdb-unit-store", "rtdb-value"][..]),
        ("rtdb-crypto", &["rtdb-value"][..]),
        ("rtdb-effects", &["rtdb-crypto", "rtdb-value"][..]),
        ("rtdb-erase-ledger", &[
            "rtdb-blob", "rtdb-fold-core", "rtdb-index", "rtdb-lineage", "rtdb-log", "rtdb-seal",
            "rtdb-store", "rtdb-typed", "rtdb-unit-store", "rtdb-value",
        ][..]),
        ("rtdb-fold-core", &["rtdb-budget", "rtdb-history", "rtdb-value"][..]),
        ("rtdb-fold-persisted", &[
            "rtdb-blob", "rtdb-budget", "rtdb-catalog", "rtdb-columnar", "rtdb-cow-tree", "rtdb-effects", "rtdb-erase-ledger",
            "rtdb-fold-core", "rtdb-format",
            "rtdb-geometry", "rtdb-history", "rtdb-index", "rtdb-keys", "rtdb-lineage", "rtdb-log", "rtdb-observe", "rtdb-reclaim-ledger",
            "rtdb-row-deadlines", "rtdb-seal", "rtdb-store", "rtdb-text", "rtdb-typed", "rtdb-unit-store", "rtdb-value",
        ][..]),
        ("rtdb-format", &["rtdb-budget", "rtdb-columnar", "rtdb-layout", "rtdb-value"][..]),
        ("rtdb-geometry", &["rtdb-value"][..]),
        ("rtdb-history", &["rtdb-value"][..]),
        ("rtdb-index", &["rtdb-crypto", "rtdb-geometry", "rtdb-seal", "rtdb-text", "rtdb-value"][..]),
        ("rtdb-keys", &["rtdb-blob", "rtdb-crypto", "rtdb-effects", "rtdb-index", "rtdb-reclaim", "rtdb-seal", "rtdb-value"][..]),
        ("rtdb-lineage", &[
            "rtdb-blob", "rtdb-budget", "rtdb-effects", "rtdb-format", "rtdb-keys", "rtdb-store", "rtdb-unit-store", "rtdb-value",
        ][..]),
        ("rtdb-log", &["rtdb-blob", "rtdb-effects", "rtdb-format", "rtdb-history", "rtdb-store", "rtdb-value"][..]),
        ("rtdb-observe", &["rtdb-budget", "rtdb-effects", "rtdb-value"][..]),
        ("rtdb-read-tiers", &["rtdb-blob", "rtdb-budget", "rtdb-effects", "rtdb-value"][..]),
        ("rtdb-reclaim", &["rtdb-blob", "rtdb-value"][..]),
        ("rtdb-reclaim-ledger", &[
            "rtdb-blob", "rtdb-history", "rtdb-index", "rtdb-keys", "rtdb-lineage", "rtdb-log", "rtdb-seal", "rtdb-store",
            "rtdb-unit-store", "rtdb-value",
        ][..]),
        ("rtdb-row-deadlines", &[
            "rtdb-budget", "rtdb-cow-tree", "rtdb-fold-core", "rtdb-format", "rtdb-history",
            "rtdb-log", "rtdb-store", "rtdb-typed", "rtdb-value",
        ][..]),
        ("rtdb-scratch", &["rtdb-crypto", "rtdb-effects", "rtdb-seal", "rtdb-value"][..]),
        ("rtdb-seal", &["rtdb-crypto", "rtdb-effects", "rtdb-layout", "rtdb-value"][..]),
        ("rtdb-store", &["rtdb-blob", "rtdb-value"][..]),
        ("rtdb-text", &["rtdb-value"][..]),
        ("rtdb-trust", &["rtdb-crypto", "rtdb-effects", "rtdb-value"][..]),
        ("rtdb-typed", &["rtdb-budget", "rtdb-history", "rtdb-index", "rtdb-text", "rtdb-value"][..]),
        ("rtdb-unit-store", &[
            "rtdb-blob", "rtdb-budget", "rtdb-crypto", "rtdb-effects", "rtdb-format", "rtdb-history",
            "rtdb-index", "rtdb-keys", "rtdb-log", "rtdb-observe", "rtdb-read-tiers", "rtdb-scratch",
            "rtdb-seal", "rtdb-store", "rtdb-trust", "rtdb-value",
        ][..]),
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
