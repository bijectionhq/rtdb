use std::process::Command;

#[test]
fn kernel_dependency_profile_excludes_runtime_libraries() {
    let output = Command::new(env!("CARGO"))
        .args([
            "tree",
            "--locked",
            "-p",
            env!("CARGO_PKG_NAME"),
            "--no-default-features",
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
    for package in packages {
        let forbidden = package.starts_with("arrow-") || package.starts_with("logkeeper-")
            || matches!(package, "arrow" | "tokio" | "object_store" | "rtdb-storage" | "rtdb-storage-encoding" | "bijection-primitives" | "logkeeper" | "imbl" | "ciborium"
                | "bigdecimal" | "num-bigint" | "num-rational" | "unicode-normalization" | "half" | "sha2");
        assert!(!forbidden, "forbidden kernel dependency {package}");
    }
}
