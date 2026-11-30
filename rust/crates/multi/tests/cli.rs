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

#[test]
fn hosted_roles_require_application_configuration_before_opening_resources() {
    let binary = env!("CARGO_BIN_EXE_rtdb-multi");
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("classic.yaml");
    std::fs::write(&config, "server:\n  port: 0\n").unwrap();

    for role in ["node", "gateway", "reaper"] {
        let missing = Command::new(binary).arg(role).output().unwrap();
        assert!(!missing.status.success());
        let stderr = String::from_utf8(missing.stderr).unwrap();
        assert!(stderr.contains("--config is required"), "{stderr}");

        let classic = Command::new(binary).arg(role).arg("--config").arg(&config).output().unwrap();
        assert!(!classic.status.success());
        let stderr = String::from_utf8(classic.stderr).unwrap();
        assert!(stderr.contains("Configure a signed application journal"), "{stderr}");
    }
}

#[test]
fn classic_cell_provisioning_and_keeper_commands_are_retired() {
    let binary = env!("CARGO_BIN_EXE_rtdb-multi");
    for command in [
        "create", "install", "cell-map", "logkeeper", "place-journals", "decommission-logkeeper",
        "release-journal-copy", "init-storage", "replay-broker", "custody-domain",
    ] {
        let result = Command::new(binary).arg(command).output().unwrap();
        assert!(!result.status.success());
        let stderr = String::from_utf8(result.stderr).unwrap();
        assert!(stderr.contains(&format!("Unknown command {command}")), "{stderr}");
    }
}

#[test]
fn classic_disposal_commands_are_retired() {
    let binary = env!("CARGO_BIN_EXE_rtdb-multi");
    for command in ["delete", "schedule-disposal"] {
        let output = Command::new(binary).arg(command).output().unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(&format!("Unknown command {command}")), "{stderr}");
    }
}

#[test]
fn application_reaper_refuses_a_classic_recovery_listener() {
    let output = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .args(["reaper", "--recovery-listen", "127.0.0.1:0"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("Configure signed recovery with --application-recovery-config"), "{stderr}");
}

#[test]
fn ordered_preview_control_commands_are_retired() {
    let binary = env!("CARGO_BIN_EXE_rtdb-multi");
    for command in ["ordered-journal", "custodian", "prepare-ordered-deployment", "stage-sql-erasure"] {
        let output = Command::new(binary).arg(command).output().unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(&format!("Unknown command {command}")), "{stderr}");
    }
}

#[test]
fn controller_refuses_classic_journal_placement() {
    let output = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .args(["controller", "--journal-balance", "1"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("Use Logkeeper repair to change journal placement"), "{stderr}");
}

#[test]
fn classic_cell_archive_and_transfer_commands_are_retired() {
    let binary = env!("CARGO_BIN_EXE_rtdb-multi");
    for command in [
        "capture", "restore", "stage-checkpoint", "read-checkpoint-stage",
        "move-cell", "cancel-cell-move", "prepare-cell-transfer", "activate-cell-transfer",
        "schedule-recovery-disposal", "recovery-disposal", "audit", "audit-log", "audit-acceptance",
    ] {
        let output = Command::new(binary).arg(command).output().unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(&format!("Unknown command {command}")), "{stderr}");
    }
}
