use std::collections::BTreeMap;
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
        ("rtdb-arrow-ipc", &[][..]),
        ("rtdb-blob", &["rtdb-budget", "rtdb-buggify", "rtdb-effects", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-bounds", &["rtdb-domain", "rtdb-scalar", "rtdb-schema", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-budget", &["rtdb-domain", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-buggify", &[][..]),
        ("rtdb-catalog", &["rtdb-blob", "rtdb-budget", "rtdb-buggify", "rtdb-columnar", "rtdb-domain", "rtdb-effects", "rtdb-fold-core", "rtdb-format", "rtdb-format-keys", "rtdb-history", "rtdb-index", "rtdb-ipc", "rtdb-keys", "rtdb-reclaim", "rtdb-scalar", "rtdb-schema-vocab", "rtdb-scratch", "rtdb-storage-encoding", "rtdb-store", "rtdb-unit-store", "rtdb-value"][..]),
        ("rtdb-changes", &["rtdb-domain", "rtdb-history", "rtdb-index", "rtdb-read", "rtdb-schema", "rtdb-series", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-codec-derive", &[][..]),
        ("rtdb-columnar", &["rtdb-arrow-ipc", "rtdb-budget", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-cow-tree", &["rtdb-arrow-ipc", "rtdb-budget", "rtdb-buggify", "rtdb-columnar", "rtdb-effects", "rtdb-ipc", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-crypto", &["rtdb-buggify", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-domain", &["rtdb-scalar", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-dr-recovery", &["rtdb-crypto", "rtdb-domain", "rtdb-effects", "rtdb-history", "rtdb-keys", "rtdb-log", "rtdb-recovery-proof", "rtdb-seal", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-effects", &["rtdb-buggify", "rtdb-domain", "rtdb-run-plan", "rtdb-value"][..]),
        ("rtdb-erase-ledger", &["rtdb-blob", "rtdb-budget", "rtdb-buggify", "rtdb-domain", "rtdb-dr-recovery", "rtdb-effects", "rtdb-fold-core", "rtdb-format", "rtdb-format-keys", "rtdb-frame-evidence", "rtdb-history", "rtdb-index", "rtdb-keys", "rtdb-lineage", "rtdb-read", "rtdb-reclaim", "rtdb-register-schema", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-store", "rtdb-unit-store", "rtdb-value"][..]),
        ("rtdb-fold-core", &["rtdb-budget", "rtdb-domain", "rtdb-history", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-fold-persisted", &["rtdb-blob", "rtdb-bounds", "rtdb-budget", "rtdb-buggify", "rtdb-catalog", "rtdb-changes", "rtdb-columnar", "rtdb-cow-tree", "rtdb-domain", "rtdb-dr-recovery", "rtdb-effects", "rtdb-erase-ledger", "rtdb-fold-core", "rtdb-format", "rtdb-format-keys", "rtdb-frame-evidence", "rtdb-geometry", "rtdb-history", "rtdb-index", "rtdb-ipc", "rtdb-keys", "rtdb-lineage", "rtdb-log", "rtdb-read", "rtdb-reclaim", "rtdb-reclaim-ledger", "rtdb-record-payload", "rtdb-scalar", "rtdb-schema", "rtdb-schema-vocab", "rtdb-scratch", "rtdb-series", "rtdb-storage-encoding", "rtdb-store", "rtdb-submit", "rtdb-text", "rtdb-text-epochs", "rtdb-tx-contract", "rtdb-typed-index", "rtdb-unit-store", "rtdb-value"][..]),
        ("rtdb-format", &["rtdb-arrow-ipc", "rtdb-budget", "rtdb-columnar", "rtdb-format-keys", "rtdb-history", "rtdb-ipc", "rtdb-scalar", "rtdb-schema-vocab", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-format-keys", &["rtdb-scalar", "rtdb-schema-vocab", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-frame-evidence", &["rtdb-domain", "rtdb-history", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-geometry", &["rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-history", &["rtdb-domain", "rtdb-scalar", "rtdb-schema", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-identity", &["rtdb-budget", "rtdb-buggify", "rtdb-crypto", "rtdb-domain", "rtdb-effects", "rtdb-net", "rtdb-store", "rtdb-value"][..]),
        ("rtdb-index", &["rtdb-domain", "rtdb-geometry", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-text", "rtdb-value"][..]),
        ("rtdb-index-witness", &["rtdb-domain", "rtdb-index", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-text", "rtdb-text-epochs", "rtdb-value"][..]),
        ("rtdb-ipc", &["rtdb-arrow-ipc", "rtdb-budget", "rtdb-columnar", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-keys", &["rtdb-blob", "rtdb-budget", "rtdb-buggify", "rtdb-crypto", "rtdb-domain", "rtdb-effects", "rtdb-reclaim", "rtdb-scalar", "rtdb-seal", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-lineage", &["rtdb-blob", "rtdb-buggify", "rtdb-domain", "rtdb-effects", "rtdb-format", "rtdb-keys", "rtdb-reclaim", "rtdb-recovery-proof", "rtdb-store", "rtdb-unit-store", "rtdb-value"][..]),
        ("rtdb-log", &["rtdb-blob", "rtdb-buggify", "rtdb-domain", "rtdb-effects", "rtdb-format", "rtdb-frame-evidence", "rtdb-history", "rtdb-scratch", "rtdb-storage-encoding", "rtdb-store", "rtdb-value"][..]),
        ("rtdb-net", &["rtdb-buggify", "rtdb-crypto", "rtdb-domain", "rtdb-effects", "rtdb-value"][..]),
        ("rtdb-observe", &["rtdb-value"][..]),
        ("rtdb-read", &["rtdb-budget", "rtdb-columnar", "rtdb-domain", "rtdb-geometry", "rtdb-history", "rtdb-index", "rtdb-index-witness", "rtdb-scalar", "rtdb-schema", "rtdb-series", "rtdb-storage-encoding", "rtdb-text", "rtdb-typed-plan", "rtdb-value"][..]),
        ("rtdb-read-tiers", &["rtdb-blob", "rtdb-budget", "rtdb-buggify", "rtdb-domain", "rtdb-effects", "rtdb-identity", "rtdb-net", "rtdb-value"][..]),
        ("rtdb-reclaim", &["rtdb-blob", "rtdb-buggify", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-reclaim-ledger", &["rtdb-blob", "rtdb-buggify", "rtdb-domain", "rtdb-effects", "rtdb-frame-evidence", "rtdb-index", "rtdb-keys", "rtdb-lineage", "rtdb-log", "rtdb-reclaim", "rtdb-scalar", "rtdb-seal", "rtdb-storage-encoding", "rtdb-store", "rtdb-unit-store", "rtdb-value"][..]),
        ("rtdb-record-payload", &["rtdb-blob", "rtdb-frame-evidence", "rtdb-history", "rtdb-keys", "rtdb-unit-store", "rtdb-value"][..]),
        ("rtdb-recovery-proof", &["rtdb-crypto", "rtdb-domain", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-register-schema", &["rtdb-value"][..]),
        ("rtdb-scalar", &[][..]),
        ("rtdb-schema", &["rtdb-domain", "rtdb-index", "rtdb-scalar", "rtdb-storage-encoding", "rtdb-text", "rtdb-value"][..]),
        ("rtdb-schema-vocab", &["rtdb-scalar", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-scratch", &["rtdb-effects", "rtdb-seal", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-seal", &["rtdb-crypto", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-series", &["rtdb-budget", "rtdb-schema", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-storage-encoding", &["rtdb-scalar", "rtdb-value"][..]),
        ("rtdb-store", &["rtdb-blob", "rtdb-buggify", "rtdb-effects", "rtdb-register-schema", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-submit", &["rtdb-bounds", "rtdb-domain", "rtdb-history", "rtdb-index", "rtdb-index-witness", "rtdb-read", "rtdb-schema", "rtdb-series", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-text", &["rtdb-value"][..]),
        ("rtdb-text-epochs", &["rtdb-domain", "rtdb-index", "rtdb-storage-encoding", "rtdb-text", "rtdb-value"][..]),
        ("rtdb-tx-contract", &["rtdb-bounds", "rtdb-budget", "rtdb-columnar", "rtdb-domain", "rtdb-frame-evidence", "rtdb-index-witness", "rtdb-ipc", "rtdb-read", "rtdb-register-schema", "rtdb-scalar", "rtdb-schema-vocab", "rtdb-storage-encoding", "rtdb-submit", "rtdb-value"][..]),
        ("rtdb-typed-index", &["rtdb-domain", "rtdb-index", "rtdb-read", "rtdb-scalar", "rtdb-schema", "rtdb-storage-encoding", "rtdb-value"][..]),
        ("rtdb-unit-store", &["rtdb-blob", "rtdb-budget", "rtdb-buggify", "rtdb-crypto", "rtdb-domain", "rtdb-dr-recovery", "rtdb-effects", "rtdb-format", "rtdb-format-keys", "rtdb-index", "rtdb-keys", "rtdb-lineage", "rtdb-observe", "rtdb-read-tiers", "rtdb-reclaim", "rtdb-recovery-proof", "rtdb-register-schema", "rtdb-scalar", "rtdb-scratch", "rtdb-seal", "rtdb-storage-encoding", "rtdb-store", "rtdb-value"][..]),
        ("rtdb-value", &["rtdb-codec-derive", "rtdb-scalar"][..]),
    ]);
    let output = Command::new(env!("CARGO"))
        .args(["tree", "--offline", "--locked", "--package", env!("CARGO_PKG_NAME"),
            "--edges", "normal", "--prefix", "depth", "--format", " {p}"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("start cargo tree");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let tree = String::from_utf8(output.stdout).expect("cargo tree text");
    let mut parents = Vec::new();
    for line in tree.lines() {
        let (depth, package) = line.split_once(' ').expect("tree entry has a depth and a package");
        let depth: usize = depth.parse().expect("tree depth is an integer");
        let target = package.split_ascii_whitespace().next().expect("package name");
        parents.truncate(depth);
        assert_eq!(parents.len(), depth, "missing parent for {target}");
        if let Some(&name) = parents.last()
            && let (Some(parent), true) = (packages.get(name), packages.contains_key(target))
        {
            assert!(allowed[name].contains(&target), "unexpected edge {name} -> {target}");
            let workspace_path = parent["dependencies"].as_array().unwrap().iter()
                .any(|dependency| dependency["name"].as_str() == Some(target)
                    && dependency["kind"].is_null() && dependency["path"].is_string());
            assert!(workspace_path, "{name} -> {target} must use a workspace crate");
        }
        parents.push(target);
    }
}
