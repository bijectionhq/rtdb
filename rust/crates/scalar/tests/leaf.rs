use std::process::Command;

#[test]
fn the_crate_depends_on_nothing() {
    let output = Command::new(env!("CARGO"))
        .args(["tree", "--locked", "-p", env!("CARGO_PKG_NAME"), "--all-features", "--edges=all", "--target=all", "--prefix=none", "--format={p}"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("start cargo tree");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let tree = String::from_utf8(output.stdout).expect("UTF-8 Cargo dependency tree");
    let packages: Vec<_> = tree.lines().filter_map(|line| line.split_whitespace().next()).collect();
    assert_eq!(packages, [env!("CARGO_PKG_NAME")]);
}
