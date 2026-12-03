use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;

use serde_json::Value;

#[test]
fn deps_stay_within_the_kernel_dag() {
    let output = Command::new(env!("CARGO"))
        .args(["metadata", "--locked", "--format-version", "1", "--no-deps"])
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
        ("rtdb-fold", &["rtdb-types", "rtdb-reclaim"][..]),
        ("rtdb-reclaim", &["rtdb-types"][..]),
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
            let kind = dependency["kind"].as_str();
            if name == "rtdb-types" && !packages.contains_key(target) {
                continue;
            }
            if kind == Some("dev") && target == "serde_json" {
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

#[test]
fn deps_exclude_arrow_and_runtime_io() {
    let output = Command::new(env!("CARGO"))
        .args([
            "tree",
            "--locked",
            "-p",
            env!("CARGO_PKG_NAME"),
            "--features=",
            "--edges=normal,build",
            "--prefix=none",
            "--format={p}",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("start cargo tree");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let tree = String::from_utf8(output.stdout).expect("UTF-8 Cargo dependency tree");
    let mut packages = tree
        .lines()
        .filter_map(|line| line.split_whitespace().next());
    assert_eq!(packages.next(), Some(env!("CARGO_PKG_NAME")));
    let forbidden: BTreeSet<_> = packages
        .filter(|&package| {
            matches!(package, "arrow" | "tokio" | "object_store" | "rtdb-storage")
                || package.starts_with("arrow-")
                || package.starts_with("tokio-")
        })
        .collect();
    assert!(
        forbidden.is_empty(),
        "production dependency closure contains {forbidden:?}"
    );
}
