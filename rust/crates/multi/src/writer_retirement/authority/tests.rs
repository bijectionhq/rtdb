use std::os::unix::fs::PermissionsExt;

use ring::digest::{Context, SHA256, digest};
use rtdb_directory::{
    MemberPool, MemberRole, MemoryDirectory, StorageNamespaces, WriterAssignment,
};
use rtdb_stream_journal::{
    testing::{Cluster, Options, genesis},
    text::{genesis_to_text, stream_to_text},
};
use serde::Serialize;
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixStream},
    sync::watch,
    task::JoinSet,
};

use super::super::WriterLaunch;
use super::*;
use crate::{
    admin,
    capability::CellSecret,
    lease::{LeaseOptions, MemberLease, Registration},
};

struct Ping;
const PRINCIPAL: &str = "urn:logkeeper:client:writer-retirement-test";

fn binding(cluster: &Cluster, path: &Path) -> JournalFile {
    cluster.credentials(PRINCIPAL).unwrap();
    let root = genesis(cluster, 42);
    std::fs::write(
        path,
        json!({
            "url": cluster.url(),
            "anchor": cluster.anchor_file(),
            "tls_dir": cluster.credentials_dir(PRINCIPAL),
            "root": stream_to_text(root.stream_id()),
            "root_genesis": genesis_to_text(&root),
        })
        .to_string(),
    )
    .unwrap();
    JournalFile::read(path).unwrap()
}

#[async_trait::async_trait]
impl control::Handler for Ping {
    async fn handle(&self, request: control::Request) -> control::Response {
        assert!(matches!(request, control::Request::Ping));
        control::Response::Done
    }
}

async fn member(
    directory: Arc<dyn Directory>,
    owner: &WriterOwnerBinding,
    zone: usize,
    namespaces: StorageNamespaces,
    control: ControlKey,
    stop: CancellationToken,
    tasks: &mut JoinSet<()>,
) -> (Node, Arc<MemberLease>) {
    let pgwire = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pgwire_address = pgwire.local_addr().unwrap();
    tasks.spawn(async move {
        while let Ok((mut connection, _)) = pgwire.accept().await {
            let mut probe = [0; rtdb_pgwire::SERVING_PROBE.len()];
            connection.read_exact(&mut probe).await.unwrap();
            assert_eq!(probe, rtdb_pgwire::SERVING_PROBE);
            connection
                .write_all(&rtdb_pgwire::SERVING_REPLY)
                .await
                .unwrap();
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let control_address = listener.local_addr().unwrap().to_string();
    tasks.spawn(async move {
        let (_status, status) = watch::channel(rtdb_pgwire::ServerStatus::default());
        control::serve_with_pgwire(
            listener,
            Arc::new(Ping),
            control,
            stop,
            pgwire_address,
            None,
            status,
        )
        .await
        .unwrap();
    });
    let assignment = WriterAssignment {
        authority: owner.authority,
        control_connection_sha256: owner.control_connection_sha256,
        cell: owner.cell,
        service_arn: owner.service_arn.clone(),
        owner_configuration: owner.owner_configuration,
        slot: Uuid::new_v4(),
        attempt: Uuid::new_v4(),
        task_arn: format!("arn:aws:ecs:europe:123456789012:task/cell/{zone:032x}"),
        zone: format!("europe-{zone}"),
    };
    let node = Node::from(&assignment);
    let lease = MemberLease::register(
        directory,
        Registration {
            role: MemberRole::Node,
            availability_zone: assignment.zone.clone(),
            writer_assignment: Some(assignment),
            address: pgwire_address.to_string(),
            control_address: Some(control_address),
            engine_version: "0".into(),
            pool: MemberPool::General,
            storage_namespaces: Some(namespaces),
        },
        LeaseOptions {
            lease: Duration::from_secs(60),
            ..LeaseOptions::default()
        },
    )
    .await
    .unwrap();
    (node, lease)
}

async fn post(path: &Path, method: &str, body: &impl Serialize, status: u16) -> Value {
    let body = serde_json::to_string(body).unwrap();
    let mut socket = UnixStream::connect(path).await.unwrap();
    let request = format!(
        "POST /v1/writer-owner/{method} HTTP/1.1\r\nHost: rtdb\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    );
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    assert!(
        response.starts_with(&format!("HTTP/1.1 {status} ")),
        "{response}"
    );
    let (_, body) = response.split_once("\r\n\r\n").unwrap();
    if status == 200 {
        serde_json::from_str(body).unwrap()
    } else {
        Value::Null
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_writer_owner_replays_an_exact_empty_retirement_over_unix() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let activation = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let data = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let control_path = dir.path().join("control.json");
    let activation_binding = binding(&activation, &control_path);
    let application = binding(&data, &dir.path().join("application.json"));
    let profile = dir.path().join("profile.json");
    std::fs::write(&profile, json!({ "shards": [control_path] }).to_string()).unwrap();
    let mut anchor = Vec::new();
    activation_binding.anchor.write_to(&mut anchor).unwrap();
    let mut connection = Context::new(&SHA256);
    connection.update(b"rtdb.activation.shards/v1\0");
    connection.update(&1u64.to_be_bytes());
    connection.update(digest(&SHA256, &anchor).as_ref());
    connection.update(&activation_binding.root.0.to_be_bytes());
    let connection = connection.finish();
    let owner = WriterOwnerBinding {
        authority: Uuid::from_slice(&connection.as_ref()[..16]).unwrap(),
        cell: Uuid::new_v4(),
        service_arn: "arn:aws:ecs:europe:123456789012:service/cell/rtdb-node".into(),
        control_connection_sha256: connection.as_ref().try_into().unwrap(),
        owner_configuration: [2; 32],
        minimum_serving_nodes: 2,
        tolerated_zone_losses: 1,
    };
    assert!(
        open_records(owner.clone(), &profile, &application, false)
            .await
            .is_err()
    );
    commission(owner.clone(), &profile, &application)
        .await
        .unwrap();
    commission(owner.clone(), &profile, &application)
        .await
        .unwrap();
    let (records, _) = open_records(owner.clone(), &profile, &application, false)
        .await
        .unwrap();

    let directory = MemoryDirectory::new();
    let control = ControlKey(Some(Arc::new(CellSecret::new(&[7; 32]).unwrap())));
    let namespaces = StorageNamespaces {
        objects: Uuid::new_v4(),
        keys: [8; 32],
    };
    let stop = CancellationToken::new();
    let mut probes = JoinSet::new();
    let (victim, victim_lease) = member(
        directory.clone(),
        &owner,
        1,
        namespaces,
        control.clone(),
        stop.clone(),
        &mut probes,
    )
    .await;
    let (successor, _) = member(
        directory.clone(),
        &owner,
        2,
        namespaces,
        control.clone(),
        stop.clone(),
        &mut probes,
    )
    .await;
    let (other, other_lease) = member(
        directory.clone(),
        &owner,
        3,
        namespaces,
        control.clone(),
        stop.clone(),
        &mut probes,
    )
    .await;
    assert!(
        admin::drain(directory.as_ref(), &other_lease.id())
            .await
            .is_err()
    );

    let path = dir.path().join("writer.sock");
    let authority = Arc::new(Authority {
        owner: owner.clone(),
        records,
        directory,
        control,
    });
    let writer = tokio::spawn({
        let path = path.clone();
        let stop = stop.clone();
        async move {
            socket::serve(&path, authority, stop).await.unwrap();
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        post(&path, "verify-owner", &owner, 200).await,
        serde_json::to_value(&owner).unwrap()
    );
    let mut wrong_owner = owner.clone();
    wrong_owner.cell = Uuid::new_v4();
    post(&path, "verify-owner", &wrong_owner, 409).await;
    post(&path, "verify-owner", &json!({ "unknown": true }), 400).await;
    let lookup = WriterLookup {
        binding: owner.clone(),
        launch: WriterLaunch {
            slot: victim.node,
            attempt: victim.incarnation,
        },
        task_arn: victim.task_arn.clone(),
    };
    assert_eq!(
        post(&path, "resolve-task", &lookup, 200).await,
        serde_json::to_value(&victim).unwrap()
    );

    let operation = Uuid::new_v4();
    let lookup_decision = json!({ "authority": owner.authority, "operation": operation });
    assert_eq!(
        post(&path, "load-decision", &lookup_decision, 200).await,
        Value::Null
    );
    let selection = Selection {
        request: super::super::protocol::Request {
            operation,
            authority: owner.authority,
            service_arn: owner.service_arn.clone(),
            victim: victim.clone(),
            successor: successor.clone(),
        },
        id: Uuid::new_v4(),
        membership_revision: 3,
        victims: vec![victim.clone()],
        desired_before: 3,
        minimum_serving_nodes: 2,
        tolerated_zone_losses: 1,
    };
    let fence: Fence =
        serde_json::from_value(post(&path, "fence-victim", &selection, 200).await).unwrap();
    assert!(victim_lease.admit_writer_claim().await.is_err());
    assert_eq!(
        post(&path, "fence-victim", &selection, 200).await,
        serde_json::to_value(&fence).unwrap()
    );
    let mut another = selection.clone();
    another.request.operation = Uuid::new_v4();
    another.id = Uuid::new_v4();
    post(&path, "fence-victim", &another, 409).await;
    let mut wrong_fence = fence.clone();
    wrong_fence.duties = [6; 32];
    post(
        &path,
        "certify-successor",
        &json!({ "selection": &selection, "fence": wrong_fence }),
        409,
    )
    .await;
    let handoff = serde_json::from_value(
        post(
            &path,
            "certify-successor",
            &json!({
                "selection": &selection, "fence": &fence,
            }),
            200,
        )
        .await,
    )
    .unwrap();
    let decision = Decision {
        selection: selection.clone(),
        handoff,
    };
    assert_eq!(decision.handoff.installed_by, successor);
    assert!(
        decision
            .handoff
            .survivors
            .iter()
            .any(|witness| witness.node == other)
    );
    let receipt = Receipt {
        operation,
        reservation: selection.id,
        removed: victim,
        desired_after: 2,
    };
    post(&path, "authorize-retirement", &decision, 409).await;
    post(&path, "complete-retirement", &receipt, 409).await;
    assert_eq!(
        post(&path, "record-decision", &decision, 200).await,
        serde_json::to_value(&decision).unwrap()
    );
    let mut forged = decision.clone();
    forged.handoff.survivors.reverse();
    post(&path, "authorize-retirement", &forged, 409).await;
    assert_eq!(
        post(&path, "authorize-retirement", &decision, 200).await,
        serde_json::to_value(&decision).unwrap()
    );
    assert_eq!(
        post(&path, "complete-retirement", &receipt, 200).await,
        serde_json::to_value(&receipt).unwrap()
    );
    stop.cancel();
    writer.await.unwrap();

    let (current, _) = open_records(owner.clone(), &profile, &application, false)
        .await
        .unwrap();
    assert_eq!(
        current
            .read(|state| Ok(state.decision(operation)))
            .await
            .unwrap(),
        Some(decision)
    );
    current
        .write(Record::Completed {
            receipt: receipt.clone(),
        })
        .await
        .unwrap();
    let mut changed = receipt;
    changed.desired_after += 1;
    assert!(
        current
            .write(Record::Completed { receipt: changed })
            .await
            .is_err()
    );
    let mut different_owner = owner;
    different_owner.owner_configuration = [12; 32];
    let (wrong, _) = open_records(different_owner, &profile, &application, false)
        .await
        .unwrap();
    assert!(
        wrong
            .read(|state| Ok(state.is_commissioned()))
            .await
            .is_err()
    );
}
