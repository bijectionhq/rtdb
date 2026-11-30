use std::process::Command;

#[test]
fn standalone_is_no_longer_a_cell_command() {
    let binary = env!("CARGO_BIN_EXE_rtdb-multi");
    let help = Command::new(binary).arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(!String::from_utf8(help.stdout).unwrap().contains("standalone"));

    let build_info = Command::new(binary).arg("--build-info").output().unwrap();
    assert!(build_info.status.success());
    let build_info: serde_json::Value = serde_json::from_slice(&build_info.stdout).unwrap();
    assert!(build_info.get("standalone_protocol").is_none());

    let state = tempfile::tempdir().unwrap();
    for command in ["initialize-standalone", "standalone"] {
        let output = Command::new(binary)
            .arg(command)
            .arg("--state")
            .arg(state.path())
            .args(["--name", "development", "--id", "00000000-0000-0000-0000-000000000001"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(&format!("Unknown command {command}")), "{stderr}");
    }
    assert!(state.path().read_dir().unwrap().next().is_none());
}
