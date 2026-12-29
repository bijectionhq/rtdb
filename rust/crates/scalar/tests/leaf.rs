use std::process::Command;

fn dependencies(features: &[&str]) -> Vec<String> {
    let output = Command::new(env!("CARGO"))
        .args(["tree", "--locked", "-p", env!("CARGO_PKG_NAME"), "--depth=1", "--edges=normal,build,dev", "--target=all", "--prefix=none", "--format={p}"])
        .args(features)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("start cargo tree");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let tree = String::from_utf8(output.stdout).expect("UTF-8 Cargo dependency tree");
    tree.lines().skip(1).filter_map(|line| line.split_whitespace().next().map(str::to_owned)).collect()
}

#[test]
fn only_timestamp_serialization_needs_a_dependency() {
    assert!(dependencies(&[]).is_empty());
    assert_eq!(dependencies(&["--all-features"]), ["serde"]);
}
