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
    let dependencies = |name| {
        packages[name]["dependencies"].as_array().unwrap().iter().filter_map(|dependency| {
            let target = dependency["name"].as_str().unwrap();
            if dependency["kind"].as_str() == Some("dev") || !packages.contains_key(target) {
                return None;
            }
            assert!(dependency["path"].is_string(), "{name} -> {target} must use a workspace crate");
            Some(target)
        }).collect::<BTreeSet<_>>()
    };
    let direct = dependencies(env!("CARGO_PKG_NAME"));
    assert_eq!(direct, BTreeSet::from(["rtdb-blob", "rtdb-value"]));

    let graph = include_str!("../../../../tools/crate-graph/ideal.py");
    let (_, foundation) = graph.split_once("'Foundation': '").expect("Foundation band");
    let (foundation, _) = foundation.split_once('\'').expect("end of Foundation band");
    let foundation: BTreeSet<_> = foundation.split_whitespace().collect();

    let mut pending: Vec<_> = direct.into_iter().collect();
    let mut visited = BTreeSet::new();
    while let Some(name) = pending.pop() {
        if !visited.insert(name) {
            continue;
        }
        assert!(
            name == "rtdb-blob" || name.strip_prefix("rtdb-").is_some_and(|crate_name| foundation.contains(crate_name)),
            "unexpected non-Foundation crate {name} in reclaim's dependency closure"
        );
        pending.extend(dependencies(name));
    }
}
