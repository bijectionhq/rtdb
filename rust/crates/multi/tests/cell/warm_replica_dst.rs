use std::{collections::BTreeMap, os::unix::fs::PermissionsExt};

use arrow_flight::{FlightData, Ticket, decode::FlightRecordBatchStream, sql::Any};
use futures::TryStreamExt as _;
use prost::Name as _;

use super::*;

const WARM_TEST: &str = "dst::warm_replica_dst::warm_replica_exact_reads_and_adoption_replay_across_processes";
const WARM_TRACE: &str = "RTDB_DST_WARM_REPLICA_TRACE";
const WARM_DB: &str = "shop-0";

async fn open_exact_session(
    address: SocketAddr, name: &str, installation: Uuid,
) -> Result<(FlightServiceClient<tonic::transport::Channel>, tonic::metadata::MetadataValue<tonic::metadata::Ascii>, String), tonic::Status> {
    let channel = tonic::transport::Channel::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel);
    let mut handshake = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
    let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
    handshake.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
    handshake.metadata_mut().insert("x-xtdb-database", format!("{name}@{}", installation.simple()).parse().unwrap());
    handshake.metadata_mut().insert("x-rtdb-exact-read", "1".parse().unwrap());
    handshake.set_timeout(Duration::from_secs(10));
    let accepted = client.handshake(handshake).await?;
    assert_eq!(accepted.metadata().get("x-rtdb-exact-read").and_then(|v| v.to_str().ok()), Some("1"));
    let source = accepted.metadata().get("x-rtdb-exact-read-source").unwrap().to_str().unwrap().to_owned();
    let bearer = accepted.metadata().get("authorization").unwrap().clone();
    let mut greeting = accepted.into_inner();
    while greeting.message().await?.is_some() {}
    Ok((client, bearer, source))
}

async fn exact_query(
    client: &mut FlightServiceClient<tonic::transport::Channel>,
    bearer: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>,
    basis: v1::Basis,
) -> Result<(Vec<(i64, String)>, v1::Basis), tonic::Status> {
    let request = v1::QueryRequest {
        source: Some(v1::Source {
            branch: "main".into(),
            at: Some(v1::At { selection: Some(v1::at::Selection::Exactly(basis)) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, label FROM items ORDER BY _id".into(),
        ..Default::default()
    };
    let command = Any { type_url: v1::QueryRequest::type_url(), value: request.encode_to_vec().into() };
    let mut get = tonic::Request::new(Ticket { ticket: command.encode_to_vec().into() });
    get.metadata_mut().insert("authorization", bearer.clone());
    get.set_timeout(Duration::from_secs(10));
    let mut frames: Vec<FlightData> = client.do_get(get).await?.into_inner().try_collect().await?;
    let last = frames.pop().expect("query trailer");
    let trailer = v1::QueryTrailer::decode(last.app_metadata).unwrap();
    let stream = futures::stream::iter(frames.into_iter().map(Ok));
    let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream).try_collect().await.unwrap();
    let mut out = Vec::new();
    for batch in batches {
        let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let labels = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        for row in 0..batch.num_rows() {
            out.push((ids.value(row), labels.value(row).to_owned()));
        }
    }
    Ok((out, trailer.basis.unwrap()))
}

async fn run_warm_replica_dst(seed: u64, trace: &Path) {
    let mut events = Vec::<serde_json::Value>::new();
    let record = |events: &mut Vec<serde_json::Value>, event: serde_json::Value| {
        events.push(event);
        std::fs::write(trace, serde_json::to_vec_pretty(&json!({"schema_version": 1, "seed": seed, "events": events})).unwrap()).unwrap();
    };

    let root = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let directory = MemoryDirectory::new();
    let directory_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = directory_listener.local_addr().unwrap();
    let directory_task = tokio::spawn(rtdb_directory::serve(directory_listener, directory.clone(), stop.clone()));

    let runtime = Runtime::start(stop.clone()).await;
    let broker = runtime.broker.clone();
    let zones = ["warm-a", "warm-b", "warm-c"];
    let _hold_renewals: Vec<_> = zones.iter().map(|zone| broker.arm(Point::StopRenewing((*zone).into()))).collect();

    let mut application = Cluster::start(Options::new([PRINCIPAL]).timed().seed(seed)).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let application_binding = root.path().join("application.json");
    let stream = genesis(&application, 41);
    binding(&application, &application_binding, stream).await;
    let control_binding = root.path().join("control.json");
    let namespace = StreamJournal::for_cluster(&activation, PRINCIPAL).unwrap().namespace_genesis().await.unwrap();
    binding(&activation, &control_binding, namespace).await;
    let profile = root.path().join("activation-profile.json");
    std::fs::write(&profile, json!({ "shards": [control_binding] }).to_string()).unwrap();
    let (activation_authority, digest) = ActivationAuthority::profile_identity(&profile).unwrap();
    let control_connection: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let cell_secret = root.path().join("cell-secret");
    std::fs::write(&cell_secret, [19u8; 32]).unwrap();
    let capabilities = Arc::new(rtdb_multi::capability::CellSecret::from_file(&cell_secret).unwrap());
    let control_key = ControlKey(capabilities.clone());
    let environment = Environment {
        directory: directory_address.to_string(),
        objects: root.path().join("objects"),
        vault,
        control_binding: profile,
        cell_secret,
        authority: activation_authority.to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let app_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{app_config}server:\n  port: 0\n")).unwrap();
    let demand = root.path().join("default-demand.json");
    std::fs::write(&demand, json!({ "memory_bytes": 32 << 20, "cpu_millis_per_second": 100, "replay_bytes": 8 << 20 }).to_string()).unwrap();
    std::fs::set_permissions(&demand, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut controller = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
    controller.kill_on_drop(true).stdout(Stdio::null()).arg("controller")
        .arg("--directory").arg(&environment.directory).arg("--cell-secret").arg(&environment.cell_secret)
        .arg("--protected-placement").arg(&demand);
    let mut controller = controller.spawn().unwrap();

    let capacity = rtdb_directory::PlacementResources {
        memory_bytes: 4 * (32 << 20),
        cpu_millis_per_second: 400,
        replay_bytes: 4 * (8 << 20),
    };
    let mut nodes: Vec<_> = zones.iter().enumerate().map(|(index, zone)| {
        let settings = SeededNode {
            directory: environment.directory.clone(),
            config: node_config.clone(),
            secret: environment.cell_secret.clone(),
            storage: environment.objects.clone(),
            cache: root.path().join(format!("cache-{index}")),
            clock: None,
            zone: (*zone).into(),
            broker: Some(runtime.address),
            placement_capacity: Some(capacity),
            warm_replica_bytes: Some(128 << 20),
        };
        let mut node = Command::new(std::env::current_exe().unwrap());
        node.args([NODE_TEST, "--exact", "--ignored", "--nocapture"])
            .env(NODE_SETTINGS, serde_json::to_string(&settings).unwrap())
            .stdout(Stdio::null()).kill_on_drop(true);
        environment.configure_cell(&mut node);
        let logs = root.path().join(zone);
        std::fs::create_dir_all(&logs).unwrap();
        node.stderr(Stdio::from(std::fs::File::create(logs.join("node.log")).unwrap()));
        node.spawn().unwrap()
    }).collect();

    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: BTreeMap<_, _> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.may_receive_placements(rtdb_directory::now_ms()))
                .map(|member| (member.id.clone(), member)).collect();
            if members.len() == 3 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{app_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n", keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "ab".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(&token_file)
        .args(["--install-org", "acme", "--install-capacity", "4"])
        .spawn().unwrap();
    let installation = Uuid::new_v4();
    let admitted = installer_request(install_address, certificate.clone(), json!({
        "operation": "admit_install", "token": token, "name": WARM_DB, "authority": installation,
        "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
        "control_connection_sha256": control_connection, "cell": environment.cell, "attempt": 1,
    })).await;
    assert_eq!(admitted["outcome"], "admitted", "{admitted}");
    let active = installer_request(install_address, certificate, json!({
        "operation": "active_binding", "token": token, "name": WARM_DB, "authority": installation,
        "incarnation": 1, "org": "acme", "activation_authority": environment.authority,
        "control_connection_sha256": control_connection,
    })).await;
    let active_incarnation: Uuid = serde_json::from_value(active["active_incarnation"].clone()).unwrap();

    let route = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let state = directory.capacity_state().await.unwrap();
            if let Some(pair) = state.routes.get(&installation.to_string()) { break pair.clone(); }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let primary = &members[&route.primary];
    let backup = &members[&route.backup];
    let primary_zone = primary.availability_zone.clone();
    let primary_control = primary.control_address.clone().unwrap();
    let backup_zone = backup.availability_zone.clone();
    let backup_control = backup.control_address.clone().unwrap();

    let flight_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flight_address = flight_listener.local_addr().unwrap();
    let pg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_address = pg_listener.local_addr().unwrap();
    let gw_options = gateway::GatewayOptions::new(capabilities);
    let flight_task = tokio::spawn(flight_gateway::serve(flight_listener, directory.clone(), gw_options.clone(), stop.clone()));
    let pg_task = tokio::spawn(gateway::serve(pg_listener, directory.clone(), gw_options, stop.clone()));
    let (pg_client, pg_connection) = tokio_postgres::connect(&format!(
        "host=127.0.0.1 port={} dbname={WARM_DB}@{} user=xtdb password=cell-test",
        pg_address.port(), installation.simple()
    ), tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(async move { let _ = pg_connection.await; });

    let (mut writer, writer_bearer) = flight_session_for(flight_address, WARM_DB, installation).await;
    let first = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(1, "first")).await.unwrap();
    let first_basis = first.basis.clone().unwrap();
    let first_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&first_basis.value).unwrap().position();
    let second = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(2, "second")).await.unwrap();
    let second_basis = second.basis.clone().unwrap();
    let second_pos = rtdb_types::rtdb_v1::Basis::from_bytes(&second_basis.value).unwrap().position();

    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(Response::WarmReplicaStatus { replica: Some(replica) }) =
                control::call(&backup_control, &Request::WarmReplicaStatus { name: WARM_DB.into() }, Duration::from_secs(2), &control_key).await
                && replica.through >= second_pos && replica.flight_endpoint.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("warm backup replica did not become ready");

    let (mut exact, exact_bearer, source) = open_exact_session(flight_address, WARM_DB, installation).await.unwrap();
    assert_eq!(source, "replica");
    let (rows, _) = exact_query(&mut exact, &exact_bearer, first_basis.clone()).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into())]);
    let (rows, _) = exact_query(&mut exact, &exact_bearer, second_basis.clone()).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into()), (2, "second".into())]);
    record(&mut events, json!("warm_replica_exact_reads_ready"));

    // Gate primary checkpoint at capture and manifest reply while commits and warm exact reads run.
    let capture = broker.arm(Point::CheckpointCapture(primary_zone.clone()));
    let manifest = broker.arm(Point::Manifest(primary_zone.clone()));
    let primary_ctrl = primary_control.clone();
    let key_clone = control_key.clone();
    let mut checkpoint = tokio::spawn(async move {
        control::call(&primary_ctrl, &Request::MaintainApplication { name: WARM_DB.into(), parked: None }, Duration::from_secs(30), &key_clone).await
    });
    let capture = tokio::select! {
        paused = capture.reached() => paused,
        result = &mut checkpoint => panic!("primary checkpoint bypassed capture gate: {result:?}"),
    };
    let first_retained = Lsn(capture.payload.as_u64().unwrap() + 1);
    assert!(capture.complete(Decision::Deliver).await);
    let manifest = tokio::select! {
        paused = manifest.reached() => paused,
        result = &mut checkpoint => panic!("primary checkpoint bypassed manifest gate: {result:?}"),
    };
    record(&mut events, json!("primary_checkpoint_manifest_held"));

    let observer = StreamJournal::for_cluster(&application, PRINCIPAL).unwrap();
    let (mut store_client, store_bearer) = {
        let channel = tonic::transport::Channel::from_shared(format!("http://{flight_address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let bearer = open_flight_session_with_release(&mut client, WARM_DB, installation, Some(LINKED_STORE_RELEASE)).await.unwrap();
        (client, bearer)
    };
    let store_req = store::AppendRequest {
        incarnation: active_incarnation.as_bytes().to_vec(),
        key: Uuid::from_u128(55).into_bytes().into(),
        writes: vec![store::Write { key: b"\x00\x01p/warm-suffix".to_vec(), value: Some(b"after-cut".to_vec()), ..Default::default() }],
        window: Some(store::Window { before: Some(rtdb_directory::now_ms() * 1_000 + 60_000_000), not_before: None }),
        ..Default::default()
    };
    let store_gate = broker.arm(Point::StoreReply(primary_zone.clone()));
    let pending_req = store_req.clone();
    let mut pending_store = tokio::spawn(async move { append_store(&mut store_client, &store_bearer, pending_req).await });
    let chosen = tokio::select! {
        paused = store_gate.reached() => paused,
        result = &mut pending_store => panic!("warm replica Store append bypassed StoreReply gate: {result:?}"),
    };
    let stream_id = StreamId(u128::from_str_radix(chosen.payload["stream_id"].as_str().unwrap(), 16).unwrap());
    assert!(chosen.complete(Decision::Deliver).await);
    let store_reply = pending_store.await.unwrap().unwrap();
    let Some(store::append_reply::Outcome::Committed(stamp)) = &store_reply.outcome else { panic!("{store_reply:?}") };
    let store_pos = Lsn(stamp.version);
    assert!(store_pos >= first_retained);
    let store_proof = observer.inclusion(stream_id, store_pos, store_pos).await.unwrap().verify(observer.anchor()).unwrap();

    let third = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(3, "during-checkpoint")).await.unwrap();
    let third_basis = third.basis.clone().unwrap();
    let (rows, _) = exact_query(&mut exact, &exact_bearer, third_basis.clone()).await.unwrap();
    assert_eq!(rows, vec![(1, "first".into()), (2, "second".into()), (3, "during-checkpoint".into())]);
    assert!(manifest.complete(Decision::Deliver).await);
    let maintained = checkpoint.await.unwrap();
    assert!(matches!(maintained, Ok(Response::ApplicationMaintained { manifest: Some(_) })), "{maintained:?}");
    let retained = observer.retained_prefix(stream_id).await.unwrap();
    require("warm_primary_checkpoint_preserves_suffix", retained.floor == first_retained && retained.head >= store_pos);
    assert_eq!(observer.inclusion(stream_id, store_pos, store_pos).await.unwrap().verify(observer.anchor()).unwrap(), store_proof);

    // Exact warm-replica reads at historical and post-cut bases remain valid after trim.
    assert_eq!(exact_query(&mut exact, &exact_bearer, first_basis.clone()).await.unwrap().0, vec![(1, "first".into())]);
    assert_eq!(exact_query(&mut exact, &exact_bearer, second_basis.clone()).await.unwrap().0, vec![(1, "first".into()), (2, "second".into())]);
    assert_eq!(
        exact_query(&mut exact, &exact_bearer, third_basis.clone()).await.unwrap().0,
        vec![(1, "first".into()), (2, "second".into()), (3, "during-checkpoint".into())],
    );
    record(&mut events, json!("warm_replica_exact_reads_survived_checkpoint_trim"));

    // Take one keeper down and kill the primary while exact reads stay live on the warm backup.
    let keeper = application.keepers()[(seed % 3) as usize];
    application.stop(keeper).await.unwrap();
    let primary_index = zones.iter().position(|zone| *zone == primary_zone).unwrap();
    nodes[primary_index].start_kill().unwrap();
    assert!(!nodes[primary_index].wait().await.unwrap().success());
    assert_eq!(
        exact_query(&mut exact, &exact_bearer, third_basis.clone()).await.unwrap().0,
        vec![(1, "first".into()), (2, "second".into()), (3, "during-checkpoint".into())],
    );
    let (mut fresh_exact, fresh_bearer, fresh_source) = open_exact_session(flight_address, WARM_DB, installation).await.unwrap();
    assert_eq!(fresh_source, "replica");
    assert_eq!(
        exact_query(&mut fresh_exact, &fresh_bearer, third_basis.clone()).await.unwrap().0,
        vec![(1, "first".into()), (2, "second".into()), (3, "during-checkpoint".into())],
    );
    record(&mut events, json!("warm_replica_served_reads_during_primary_and_keeper_loss"));

    // Promote the warm backup with one keeper down and verify adoption, session invalidation, and exact reads.
    let fourth = tokio::time::timeout(Duration::from_secs(30), async {
        let mut bearer = None;
        loop {
            let attempt = async {
                if bearer.is_none() {
                    bearer = Some(open_flight_session(&mut writer, WARM_DB, installation).await?);
                }
                request_receipt(&mut writer, bearer.as_ref().unwrap(), "rtdb.v1.Transact", item_transaction(4, "after-promotion")).await
            }.await;
            match attempt {
                Ok(receipt) => break receipt,
                Err(_) => {
                    bearer = None;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }).await.expect("warm backup promotion did not complete");
    let fourth_basis = fourth.basis.clone().unwrap();
    assert_eq!(directory.deployment_by_name(WARM_DB).await.unwrap().unwrap().holder.as_ref(), Some(&route.backup));
    assert_eq!(exact_query(&mut exact, &exact_bearer, fourth_basis.clone()).await.unwrap_err().code(), tonic::Code::Unavailable);

    let (mut reconnected, reconnected_bearer, reconnected_source) = open_exact_session(flight_address, WARM_DB, installation).await.unwrap();
    assert!(matches!(reconnected_source.as_str(), "replica" | "holder"), "{reconnected_source}");
    assert_eq!(
        exact_query(&mut reconnected, &reconnected_bearer, fourth_basis.clone()).await.unwrap().0,
        vec![(1, "first".into()), (2, "second".into()), (3, "during-checkpoint".into()), (4, "after-promotion".into())],
    );
    let (mut store_client, store_bearer) = {
        let channel = tonic::transport::Channel::from_shared(format!("http://{flight_address}")).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        let bearer = open_flight_session_with_release(&mut client, WARM_DB, installation, Some(LINKED_STORE_RELEASE)).await.unwrap();
        (client, bearer)
    };
    assert_eq!(append_store(&mut store_client, &store_bearer, store_req).await.unwrap().outcome, store_reply.outcome);
    record(&mut events, json!("warm_backup_promoted_with_keeper_down"));

    // Heal the third keeper and verify a successor checkpoint preserves concurrent writes.
    application.restart(keeper).await.unwrap();
    let capture = broker.arm(Point::CheckpointCapture(backup_zone.clone()));
    let manifest = broker.arm(Point::Manifest(backup_zone));
    let key_clone = control_key.clone();
    let mut successor_cp = tokio::spawn(async move {
        control::call(&backup_control, &Request::MaintainApplication { name: WARM_DB.into(), parked: None }, Duration::from_secs(30), &key_clone).await
    });
    let capture = tokio::select! {
        paused = capture.reached() => paused,
        result = &mut successor_cp => panic!("promoted backup checkpoint bypassed capture gate: {result:?}"),
    };
    let next_retained = Lsn(capture.payload.as_u64().unwrap() + 1);
    assert!(capture.complete(Decision::Deliver).await);
    let manifest = tokio::select! {
        paused = manifest.reached() => paused,
        result = &mut successor_cp => panic!("promoted backup checkpoint bypassed manifest gate: {result:?}"),
    };
    let (mut writer, writer_bearer) = flight_session_for(flight_address, WARM_DB, installation).await;
    let fifth = request_receipt(&mut writer, &writer_bearer, "rtdb.v1.Transact", item_transaction(5, "after-successor-checkpoint")).await.unwrap();
    let fifth_basis = fifth.basis.clone().unwrap();
    assert!(manifest.complete(Decision::Deliver).await);
    let maintained = successor_cp.await.unwrap();
    assert!(matches!(maintained, Ok(Response::ApplicationMaintained { manifest: Some(_) })), "{maintained:?}");
    let after = observer.retained_prefix(stream_id).await.unwrap();
    require("promoted_warm_checkpoint_preserves_suffix", after.floor == next_retained && after.head.0 >= first_pos);
    let rows = query_labels(&pg_client, "SELECT label FROM items ORDER BY _id").await;
    assert_eq!(rows, ["first", "second", "during-checkpoint", "after-promotion", "after-successor-checkpoint"]);
    assert_eq!(
        exact_query(&mut reconnected, &reconnected_bearer, fifth_basis).await.unwrap().0,
        vec![
            (1, "first".into()),
            (2, "second".into()),
            (3, "during-checkpoint".into()),
            (4, "after-promotion".into()),
            (5, "after-successor-checkpoint".into()),
        ],
    );
    record(&mut events, json!({"warm_replica_final_rows": rows}));

    for (index, node) in nodes.iter_mut().enumerate() {
        if index != primary_index { node.kill().await.unwrap(); }
    }
    installer.kill().await.unwrap();
    stop.cancel();
    controller.kill().await.unwrap();
    flight_task.await.unwrap().unwrap();
    pg_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    activation.shutdown().await.unwrap();
    application.shutdown().await.unwrap();
}

async fn run_warm_child(seed: u64, trace: &Path) -> String {
    let child = Command::new(std::env::current_exe().unwrap())
        .args([WARM_TEST, "--exact", "--nocapture"])
        .env("RTDB_DST_SEED", seed.to_string())
        .env(WARM_TRACE, trace)
        .kill_on_drop(true)
        .output();
    let outcome = tokio::time::timeout(Duration::from_secs(120), child).await
        .unwrap_or_else(|_| panic!("warm replica DST stalled on seed {seed}"))
        .unwrap();
    assert!(
        outcome.status.success(),
        "warm replica DST failed on seed {seed}:\n{}\n{}",
        String::from_utf8_lossy(&outcome.stdout),
        String::from_utf8_lossy(&outcome.stderr),
    );
    std::fs::read_to_string(trace).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_replica_exact_reads_and_adoption_replay_across_processes() {
    let seed = std::env::var("RTDB_DST_SEED").map_or(0u64, |seed| seed.parse().unwrap());
    if let Some(trace) = std::env::var_os(WARM_TRACE) {
        run_warm_replica_dst(seed, Path::new(&trace)).await;
        return;
    }
    let files = tempfile::tempdir().unwrap();
    let first = run_warm_child(seed, &files.path().join("warm-run.json")).await;
    let second = run_warm_child(seed, &files.path().join("warm-replay.json")).await;
    assert_eq!(first, second, "warm replica DST observations diverged on seed {seed}");
}
