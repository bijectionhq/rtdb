use std::process::Command;

#[cfg(feature = "dynamodb")]
#[test]
fn admission_slots_enable_through_the_native_directory_command() {
    let Ok(endpoint) = std::env::var("RTDB_DYNAMODB_ENDPOINT") else { return; };
    let directory = format!("dynamodb:rtdb-cli-test-{}", uuid::Uuid::new_v4().simple());
    let invoke = |capacity| Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
        .env("RTDB_DYNAMODB_ENDPOINT", &endpoint)
        .args(["enable-admission-slots", "--directory", &directory, "--capacity", capacity])
        .output().unwrap();
    for _ in 0..2 {
        let output = invoke("64");
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    }
    let mismatch = invoke("65");
    assert!(!mismatch.status.success());
    assert!(String::from_utf8_lossy(&mismatch.stderr).contains("rtdb.directory/escrow-state"));
}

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
        "release-journal-copy", "init-storage", "replay-broker", "custody-domain", "read-width",
    ] {
        let result = Command::new(binary).arg(command).output().unwrap();
        assert!(!result.status.success());
        let stderr = String::from_utf8(result.stderr).unwrap();
        assert!(stderr.contains(&format!("Unknown command {command}")), "{stderr}");
    }
}

#[test]
fn commands_reject_unknown_and_retired_options_before_opening_resources() {
    for (command, flag) in [
        ("controller", "--read-sessions-per-node"),
        ("controller", "--max-read-width"),
        ("controller", "--journal-balance"),
        ("gateway", "--cell-map"),
        ("gateway", "--installed-cell"),
        ("node", "--installed-journals"),
        ("node", "--compaction-worker"),
        ("reaper", "--recovery-listen"),
        ("reaper", "--keys"),
        ("status", "--target-per-member"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"))
            .args([command, flag, "2"]).output().unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(&format!("Unknown {command} option {flag}")), "{stderr}");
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

#[tokio::test]
async fn owned_writer_resolves_and_seals_through_native_commands() {
    use std::io::Write;

    use rtdb_directory::{AssignedWriter, Directory, MemberPool, MemberRecord, MemberRole, MemberState, MemoryDirectory, WriterAdmission, WriterAssignment, now_ms};
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    let binary = env!("CARGO_BIN_EXE_rtdb-multi");
    let directory = MemoryDirectory::new();
    let assignment = WriterAssignment {
        authority: Uuid::new_v4(), control_connection_sha256: [1; 32], cell: Uuid::new_v4(),
        service_arn: "arn:aws:ecs:eu-north-1:123456789012:service/cell/rtdb-node".into(),
        owner_configuration: [2; 32], slot: Uuid::new_v4(), attempt: Uuid::new_v4(),
        task_arn: "arn:aws:ecs:eu-north-1:123456789012:task/cell/00000000000000000000000000000001".into(),
        zone: "eu-north-1a".into(),
    };
    let member = assignment.member();
    directory.register_member(MemberRecord {
        assigned_writer: Some(AssignedWriter { assignment: assignment.clone(), admission: WriterAdmission::Unused }),
        id: member.clone(), role: MemberRole::Node, address: "127.0.0.1:42".into(), control_address: Some("127.0.0.1:43".into()),
        availability_zone: assignment.zone.clone(), engine_version: "0".into(), lease_expires_at_ms: now_ms() + 60_000,
        state: MemberState::Eligible, drain_target_engine: None, pool: MemberPool::General, storage_namespaces: None, version: 0,
    }).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let cancellation = CancellationToken::new();
    let stop = cancellation.clone().drop_guard();
    let server = tokio::spawn(rtdb_directory::serve(listener, directory.clone(), cancellation));
    let invoke = |command: &str, request: serde_json::Value| {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&serde_json::to_vec(&request).unwrap()).unwrap();
        let mut process = tokio::process::Command::new(binary);
        process.args([command, "--directory", &address, "--request"]).arg(file.path());
        async move {
            let response = process.output().await.unwrap();
            drop(file);
            assert!(response.status.success(), "{}", String::from_utf8_lossy(&response.stderr));
            serde_json::from_slice::<serde_json::Value>(&response.stdout).unwrap()
        }
    };
    let lookup = serde_json::json!({
        "binding": {
            "authority": assignment.authority, "control_connection_sha256": assignment.control_connection_sha256,
            "cell": assignment.cell, "service_arn": assignment.service_arn, "owner_configuration": assignment.owner_configuration,
            "minimum_serving_nodes": 2, "tolerated_zone_losses": 1,
        },
        "launch": {"slot": assignment.slot, "attempt": assignment.attempt},
        "task_arn": assignment.task_arn,
    });
    let resolved = invoke("resolve-writer-assignment", lookup.clone()).await;
    assert_eq!(resolved["id"], member.as_str());
    assert_eq!(resolved["assigned_writer"]["assignment"]["task_arn"], assignment.task_arn);
    let request = serde_json::json!({
        "assignment": assignment, "operation": Uuid::new_v4(), "reservation": Uuid::new_v4(), "membership_revision": 3,
    });
    let sealed = invoke("seal-unused-writer", request.clone()).await;
    assert_eq!(sealed["request"], request);
    assert_eq!(invoke("seal-unused-writer", request).await, sealed);
    assert_eq!(invoke("resolve-writer-assignment", lookup).await["state"], "draining");
    assert_eq!(directory.member(&member).await.unwrap().unwrap().state, MemberState::Draining);
    drop(stop);
    server.await.unwrap().unwrap();
}
