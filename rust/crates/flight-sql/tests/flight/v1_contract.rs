use super::*;

#[tokio::test]
async fn store_changed_keys_resumes_within_one_commit_and_covers_the_quiet_tail() {
    use rtdb_flight_sql::rtdb::store::v1 as store;
    use rtdb_node::serving::NativeServingAuthority;

    let incarnation = [54; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let running = Running::start_with_clocked_resources(
        Some("secret"), FlightConfig { store_only: true, ..Default::default() },
        &[], None, Default::default(), Some(resources),
    ).await;
    let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut writer = connect_linked_store(&running.server).await;
    let mut reader = connect_linked_store(&running.server).await;

    let write = |key: &[u8], value| store::Write { key: key.to_vec(), value, ..Default::default() };
    let mut versions = Vec::new();
    for (ordinal, writes) in [
        vec![write(b"k2", Some(vec![2])), write(b"m", Some(vec![3])), write(b"k1", Some(vec![1]))],
        vec![write(b"k1", None)],
        vec![write(b"z", Some(vec![4]))],
    ].into_iter().enumerate() {
        let append = store::AppendRequest {
            key: vec![ordinal as u8 + 1; 16], incarnation: incarnation.to_vec(), writes, ..Default::default()
        };
        let replies = writer.action("rtdb.store.v1.Append", append.encode_to_vec().into()).await.unwrap();
        let reply = store::AppendReply::decode(replies[0].body.clone()).unwrap();
        let Some(store::append_reply::Outcome::Committed(stamp)) = reply.outcome else { panic!("{reply:?}"); };
        versions.push(stamp.version);
    }

    let [first, deleted, quiet]: [u64; 3] = versions.try_into().unwrap();
    let mut request = store::ChangedKeysRequest {
        incarnation: incarnation.to_vec(),
        ranges: vec![store::KeyRange { start: b"k".to_vec(), end: Some(b"l".to_vec()) }; 2],
        after: first - 1, through: quiet, after_key: None, limit: 1, retention: None,
    };
    for (version, through, key, more) in [
        (Some(first), first - 1, Some(b"k1"), true),
        (Some(first), first, Some(b"k2"), false),
        (Some(deleted), deleted, Some(b"k1"), false),
        (None, quiet, None, false),
    ] {
        let replies = reader.action("rtdb.store.v1.ChangedKeys", request.encode_to_vec().into()).await.unwrap();
        let reply = store::ChangedKeysReply::decode(replies[0].body.clone()).unwrap();
        assert_eq!(reply.incarnation, incarnation);
        assert_eq!(reply.version, version);
        assert_eq!(reply.covered_through, through);
        assert_eq!(reply.keys, key.into_iter().map(|key| key.to_vec()).collect::<Vec<_>>());
        assert_eq!(reply.more_in_version, more);
        request.after = through;
        request.after_key = more.then(|| reply.keys.last().unwrap().clone());
    }
    running.stop().await;
}

#[tokio::test]
async fn store_watch_returns_the_first_touch_and_resumes_across_disjoint_writes() {
    use rtdb_flight_sql::rtdb::store::v1 as store;
    use rtdb_node::serving::NativeServingAuthority;

    let incarnation = [53; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let running = Running::start_with_clocked_resources(
        Some("secret"), FlightConfig { store_only: true, ..Default::default() },
        &[], None, Default::default(), Some(resources),
    ).await;
    let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut writer = connect_linked_store(&running.server).await;
    let mut reader = connect_linked_store(&running.server).await;

    let mut positions = Vec::new();
    for (ordinal, (key, value)) in [(b"m", Some(vec![1])), (b"z", Some(vec![2])), (b"m", Some(vec![3])),
        (b"a", Some(vec![4])), (b"z", None), (b"m", Some(vec![6]))].into_iter().enumerate()
    {
        let append = store::AppendRequest {
            key: vec![ordinal as u8 + 1; 16], incarnation: incarnation.to_vec(),
            writes: vec![store::Write { key: key.to_vec(), value, ..Default::default() }],
            ..Default::default()
        };
        let replies = writer.action("rtdb.store.v1.Append", append.encode_to_vec().into()).await.unwrap();
        let reply = store::AppendReply::decode(replies[0].body.clone()).unwrap();
        let Some(store::append_reply::Outcome::Committed(stamp)) = reply.outcome else { panic!("{reply:?}"); };
        positions.push(stamp.version);
    }

    let range = |start, end| store::KeyRange { start: vec![start], end: Some(vec![end]) };
    let watched = vec![range(b'a', b'c'), range(b'z', b'{'), range(b'a', b'b')];
    let mut after = positions[0];
    for (touched, matched_ranges) in [
        (Some(positions[1]), &[1][..]),
        (Some(positions[3]), &[0, 2][..]),
        (Some(positions[4]), &[1][..]),
        (None, &[][..]),
    ] {
        let request = store::WatchRequest {
            incarnation: incarnation.to_vec(), ranges: watched.clone(), after,
            wait_millis: if touched.is_some() { 0 } else { 10 }, retention: None,
        };
        let replies = reader.action("rtdb.store.v1.Watch", request.encode_to_vec().into()).await.unwrap();
        let reply = store::WatchReply::decode(replies[0].body.clone()).unwrap();
        assert_eq!(reply.incarnation, incarnation);
        assert_eq!(reply.touched, touched);
        assert_eq!(reply.through, touched.unwrap_or(positions[5]));
        assert_eq!(reply.matched_ranges, matched_ranges);
        after = reply.through;
    }
    running.stop().await;
}
use arrow_array::ArrayRef;
use arrow_flight::{FlightData, Ticket};
use prost::Name;
use rtdb_flight_sql::rtdb::v1::{self as v1, at::Selection};
use rtdb_types::EntityId;

const CHANGE_IMAGE_HEADER: &str = "x-rtdb-changes-images";
const STORE_RELEASE_HEADER: &str = "x-rtdb-store-release";
const WRITER_FENCE_HEADER: &str = "x-rtdb-store-writer-fence";

#[path = "store_purge.rs"]
mod store_purge;

fn assert_kernel_unavailable(status: Status) {
    assert_eq!(status.code(), tonic::Code::Unavailable);
    let detail = error(status, v1::AnomalyCategory::Unavailable, "rtdb/funding-kernel-unavailable");
    assert!(detail.message.contains("Bijection Kernel"));
}

#[tokio::test]
async fn without_a_kernel_funded_calls_refuse_before_serving() {
    for store_only in [true, false] {
        let config = FlightConfig { store_only, ..Default::default() };
        let running = Running::start(Some("secret"), config).await;
        let mut client = Client::connect(&running.server, Some("xtdb:secret")).await;
        for action in [
            "rtdb.v1.OfferDecisionClock",
            "rtdb.v1.PrepareFundedAppointment",
            "rtdb.v1.ActivateFundedAppointment",
        ] {
            assert_kernel_unavailable(client.action(action, Bytes::new()).await.unwrap_err());
        }
        let request = v1::TransactRequest { key: vec![7; 16], ..Default::default() };
        for funded in [
            v1::TransactRequest {
                require: vec!["transact.decision-clock-offer".into()],
                ..request.clone()
            },
            v1::TransactRequest {
                require: vec!["transact.funded-appointment".into()],
                ..request.clone()
            },
            v1::TransactRequest {
                require: vec!["transact.decision-clock-offer".into()],
                decision_clock_offer: Some(vec![5; 16]),
                ops: vec![v1::Op {
                    op: Some(v1::op::Op::Put(v1::Put {
                        branch: "main".into(),
                        table: "funded_probe".into(),
                        rows: vec![v1::Row {
                            cells: [("_id".into(), integer_cell(1))].into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    })),
                }],
                ..request.clone()
            },
            v1::TransactRequest {
                funded_appointment: Some(v1::FundedAppointmentUse {
                    booking: vec![5; 16], intent_sha256: vec![6; 32],
                }),
                ..request.clone()
            },
        ] {
            let status = client.action("rtdb.v1.Transact", funded.encode_to_vec().into()).await.unwrap_err();
            assert_kernel_unavailable(status);
        }
        if store_only {
            let status = client.action("rtdb.v1.Transact", request.encode_to_vec().into()).await.unwrap_err();
            assert_eq!(status.code(), tonic::Code::Unimplemented);
        } else {
            let reply = client.action("rtdb.v1.Capabilities", Bytes::new()).await.unwrap();
            let capabilities = v1::CapabilitiesResponse::decode(reply[0].body.clone()).unwrap();
            assert!(capabilities.features.iter().all(|feature| !matches!(
                feature.as_str(), "transact.decision-clock-offer" | "transact.funded-appointment"
            )));
        }
        running.stop().await;
    }
}

#[tokio::test]
async fn store_reads_on_the_writer_route_request_a_new_handshake_for_an_unknown_bearer() {
    let running = Running::start_with_placements(
        Some("secret"), FlightConfig::default(), &["application"],
    ).await;
    let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("application")).await;
    client.headers.remove("cookie");
    client.headers.insert("authorization", "Bearer unknown-session".parse().unwrap());

    for action in ["rtdb.store.v1.Read", "rtdb.store.v1.Watch", "rtdb.store.v1.ChangedKeys", "rtdb.store.v1.Rank"] {
        let status = client.action(action, Bytes::new()).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unauthenticated, "{action}");
        assert_eq!(status.message(), "unknown session");
    }
    for action in ["rtdb.store.v1.Append", "rtdb.store.v1.PurgeFloor", "rtdb.store.v1.FenceWriter"] {
        let status = client.action(action, Bytes::new()).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied, "{action}");
    }
    running.stop().await;
}

#[tokio::test]
async fn a_store_read_requires_the_session_that_negotiated_the_linked_release() {
    let release = tonic::metadata::MetadataValue::from_static(::store::CONTRACT_VERSION);
    let running = Running::start(Some("secret"), FlightConfig::default()).await;
    let channel = Channel::from_shared(format!("http://{}", running.server.address())).unwrap()
        .connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel);
    let handshake = || {
        let mut request = Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
        request.metadata_mut().insert("authorization", "Basic eHRkYjpzZWNyZXQ=".parse().unwrap());
        request
    };

    let mut offered = handshake();
    offered.metadata_mut().insert(STORE_RELEASE_HEADER, "mismatched".parse().unwrap());
    let status = client.handshake(offered).await.err().expect("the release offer is refused");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    for header in [STORE_RELEASE_HEADER, "authorization", "set-cookie"] {
        assert!(!status.metadata().contains_key(header));
    }
    assert_eq!(running.server.status().sessions, 0);

    let mut duplicate = handshake();
    duplicate.metadata_mut().append(STORE_RELEASE_HEADER, release.clone());
    duplicate.metadata_mut().append(STORE_RELEASE_HEADER, release.clone());
    let status = client.handshake(duplicate).await.err().expect("the repeated offer is refused");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(running.server.status().sessions, 0);

    let direct = |authorization| {
        let mut request = Request::new(Action { r#type: "rtdb.store.v1.Read".into(), body: Bytes::new() });
        request.metadata_mut().insert("authorization", authorization);
        request
    };
    let status = client.do_action(direct("Basic eHRkYjpzZWNyZXQ=".parse().unwrap())).await
        .err().expect("direct Basic cannot admit a store read");
    assert_eq!(status.code(), tonic::Code::PermissionDenied);

    let reply = client.handshake(handshake()).await.unwrap();
    assert!(!reply.metadata().contains_key(STORE_RELEASE_HEADER));
    assert!(!reply.metadata().contains_key(WRITER_FENCE_HEADER));
    let bearer = reply.metadata().get("authorization").unwrap().clone();
    assert!(reply.into_inner().message().await.unwrap().is_none());

    let mut reuse = handshake();
    reuse.metadata_mut().insert("authorization", bearer.clone());
    reuse.metadata_mut().insert(STORE_RELEASE_HEADER, release.clone());
    let status = client.handshake(reuse).await.err().expect("a session cannot be upgraded");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);

    let status = client.do_action(direct(bearer.clone())).await.err().expect("the unchecked session is refused");
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
    let mut action = direct(bearer);
    action.metadata_mut().insert(STORE_RELEASE_HEADER, release.clone());
    let status = client.do_action(action).await.err().expect("store actions cannot negotiate a release");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    let mut matching = handshake();
    matching.metadata_mut().insert(STORE_RELEASE_HEADER, release.clone());
    let reply = client.handshake(matching).await.unwrap();
    assert_eq!(reply.metadata().get_all(STORE_RELEASE_HEADER).iter().collect::<Vec<_>>(), [&release]);
    assert_eq!(reply.metadata().get(WRITER_FENCE_HEADER).unwrap(), "2");
    let bearer = reply.metadata().get("authorization").unwrap().clone();
    assert!(reply.into_inner().message().await.unwrap().is_none());
    let status = client.do_action(direct(bearer)).await.err().expect("the empty store read is refused");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(status.message(), "A read names at least one range");
    running.stop().await;
}

#[tokio::test]
async fn a_forwarded_reader_checks_the_release_before_issuing_a_session() {
    #[derive(Debug)]
    struct FreshPeer;

    impl rtdb_flight_sql::FlightPeerVerifier for FreshPeer {
        fn verify(&self, proof: &str, _: &rtdb_node::Database) -> Result<(std::net::IpAddr, bool)> {
            assert_eq!(proof, "fresh-fixture");
            Ok((std::net::Ipv4Addr::LOCALHOST.into(), true))
        }
    }

    let config = FlightConfig { forwarded_peer: Some(Arc::new(FreshPeer)), ..Default::default() };
    let running = Running::start_with_placements(Some("secret"), config, &["application"]).await;
    let channel = Channel::from_shared(format!("http://{}", running.server.address())).unwrap()
        .connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel);
    let handshake = |release: &'static str| {
        let mut request = Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
        let headers = request.metadata_mut();
        headers.insert("authorization", "Basic eHRkYjpzZWNyZXQ=".parse().unwrap());
        headers.insert("x-xtdb-database", "application".parse().unwrap());
        headers.insert(rtdb_flight_sql::FORWARDED_PEER_HEADER, "fresh-fixture".parse().unwrap());
        headers.insert(STORE_RELEASE_HEADER, tonic::metadata::MetadataValue::from_static(release));
        request
    };

    let status = client.handshake(handshake("mismatched")).await.err().expect("the release offer is refused");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(!status.metadata().contains_key("authorization"));
    assert!(!status.metadata().contains_key("set-cookie"));
    assert!(!status.metadata().contains_key(STORE_RELEASE_HEADER));
    assert_eq!(running.server.status().sessions, 0);

    let mut replica = Client::connect_with_peer(
        &running.server, Some("xtdb:secret"), Some("application"), Some("fresh-fixture"),
    ).await;
    for action in ["rtdb.store.v1.Read", "rtdb.store.v1.Watch", "rtdb.store.v1.Rank", "rtdb.store.v1.Append", "rtdb.store.v1.PurgeFloor"] {
        assert_eq!(replica.action(action, Bytes::new()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    }

    let reply = client.handshake(handshake(::store::CONTRACT_VERSION)).await.unwrap();
    assert_eq!(reply.metadata().get(STORE_RELEASE_HEADER).unwrap().as_encoded_bytes(), ::store::CONTRACT_VERSION.as_bytes());
    assert_eq!(reply.metadata().get(WRITER_FENCE_HEADER).unwrap(), "2");
    assert!(!reply.metadata().contains_key("x-rtdb-store-close-receipt"));
    let mut headers = MetadataMap::new();
    headers.insert("authorization", reply.metadata().get("authorization").unwrap().clone());
    headers.insert("x-xtdb-database", "application".parse().unwrap());
    assert!(reply.into_inner().message().await.unwrap().is_none());
    let mut checked = Client { client: client.clone(), headers };
    let status = checked.action("rtdb.store.v1.Read", Bytes::new()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(status.message(), "A read names at least one range");
    for action in ["rtdb.store.v1.Append", "rtdb.store.v1.StorageSizes", "rtdb.store.v1.PurgeFloor"] {
        assert_eq!(checked.action(action, Bytes::new()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    }

    checked.headers.insert("authorization", "Bearer expired".parse().unwrap());
    let status = checked.action("rtdb.store.v1.Read", Bytes::new()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);

    let status = client.handshake(handshake("mismatched")).await.err().unwrap();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    let reply = client.handshake(handshake(::store::CONTRACT_VERSION)).await.unwrap();
    assert_eq!(reply.metadata().get(WRITER_FENCE_HEADER).unwrap(), "2");
    checked.headers.insert("authorization", reply.metadata().get("authorization").unwrap().clone());
    assert!(reply.into_inner().message().await.unwrap().is_none());
    let status = checked.action("rtdb.store.v1.Read", Bytes::new()).await.unwrap_err();
    assert_eq!(status.message(), "A read names at least one range");
    running.stop().await;
}

#[tokio::test]
async fn forwarded_handshake_and_tx_status_report_detached_placements_unavailable() {
    #[derive(Debug)]
    struct WriterPeer;

    impl rtdb_flight_sql::FlightPeerVerifier for WriterPeer {
        fn verify(&self, proof: &str, _: &rtdb_node::Database) -> Result<(std::net::IpAddr, bool)> {
            assert_eq!(proof, "writer-fixture");
            Ok((std::net::Ipv4Addr::LOCALHOST.into(), false))
        }
    }

    let config = FlightConfig { forwarded_peer: Some(Arc::new(WriterPeer)), ..Default::default() };
    let running = Running::start_with_placements(Some("secret"), config, &["application"]).await;
    let channel = Channel::from_shared(format!("http://{}", running.server.address())).unwrap()
        .connect().await.unwrap();
    let mut raw = FlightServiceClient::new(channel);
    let handshake = |database: &'static str| {
        let mut request = Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
        let headers = request.metadata_mut();
        headers.insert("authorization", "Basic eHRkYjpzZWNyZXQ=".parse().unwrap());
        headers.insert("x-xtdb-database", database.parse().unwrap());
        headers.insert(rtdb_flight_sql::FORWARDED_PEER_HEADER, "writer-fixture".parse().unwrap());
        request
    };

    let missing = raw.handshake(handshake("unattached")).await.err().expect("missing placement must be unavailable");
    assert_eq!(missing.code(), tonic::Code::Unavailable);

    let mut session = Client::connect_with_peer(
        &running.server, Some("xtdb:secret"), Some("application"), Some("writer-fixture"),
    ).await;
    running.node.detach_local("application".into()).await.unwrap();
    let retry = v1::TxStatusRequest { key: vec![7; 16] }.encode_to_vec();
    let detached = session.action("rtdb.v1.TxStatus", retry.into()).await.unwrap_err();
    assert_eq!(detached.code(), tonic::Code::Unavailable);
    let reopened = raw.handshake(handshake("application")).await.err().expect("detached placement must be unavailable");
    assert_eq!(reopened.code(), tonic::Code::Unavailable);
    running.stop().await;
}

#[tokio::test]
async fn exact_replica_sessions_serve_only_exact_queries_outside_the_writer_catalog() {
    use rtdb_flight_sql::{ExactReplicaAttachment, ExactReplicaResolver};
    use rtdb_storage::cache::BufferPool;

    let installation = uuid::Uuid::new_v4();
    let instance = uuid::Uuid::new_v4();
    let database = uuid::Uuid::from_bytes(FIXTURE_INCARNATION);
    let tokens = fixture_tokens(database).await;
    let memory = MemoryBudget::new(1 << 27);
    let driver = Arc::new(AppliedFixture {
        applied: AppliedState::new(),
        tokens,
        memory: Arc::clone(&memory),
        admission: Default::default(),
        hold_first: std::sync::atomic::AtomicBool::new(false),
        waiting: Default::default(),
        release: Default::default(),
        restore: None,
    });

    #[derive(Debug)]
    struct ExactPeer { installation: uuid::Uuid, instance: uuid::Uuid }
    impl rtdb_flight_sql::FlightPeerVerifier for ExactPeer {
        fn verify(&self, _: &str, _: &rtdb_node::Database) -> Result<(std::net::IpAddr, bool)> {
            Ok((std::net::Ipv4Addr::LOCALHOST.into(), false))
        }
        fn verify_exact_replica(&self, proof: &str) -> Result<Option<(std::net::IpAddr, uuid::Uuid, uuid::Uuid)>> {
            Ok((proof == "exact-replica").then_some((std::net::Ipv4Addr::LOCALHOST.into(), self.installation, self.instance)))
        }
        fn verify_exact_holder(&self, proof: &str, _: &rtdb_node::Database) -> Result<Option<std::net::IpAddr>> {
            Ok((proof == "exact-holder").then_some(std::net::Ipv4Addr::LOCALHOST.into()))
        }
    }

    struct Resolver(std::sync::Mutex<Option<ExactReplicaAttachment>>);
    impl std::fmt::Debug for Resolver {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Resolver") }
    }
    impl ExactReplicaResolver for Resolver {
        fn resolve(&self, database: &str, installation: uuid::Uuid, instance: uuid::Uuid) -> Option<ExactReplicaAttachment> {
            self.0.lock().unwrap().as_ref()
                .filter(|item| item.database == database && item.installation == installation && item.instance == instance)
                .cloned()
        }
    }

    let resolver = Arc::new(Resolver(std::sync::Mutex::new(Some(ExactReplicaAttachment {
        database: "replica-only".into(),
        installation,
        instance,
        driver: driver.clone(),
        storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 0)),
        memory,
        cpu: None,
    }))));
    let resources = Arc::new(AppliedFixtureResources {
        native: Default::default(),
        driver: driver.clone(),
        provisioned: None,
    });
    let config = FlightConfig {
        forwarded_peer: Some(Arc::new(ExactPeer { installation, instance })),
        exact_replicas: Some(resolver.clone()),
        ..Default::default()
    };
    let running = Running::start_with_resources(
        Some("secret"), config, &["writer-db"], None, Default::default(), Some(resources),
    ).await;
    assert!(running.node.catalog().database("replica-only").is_err());

    let mut writer = Client::connect_with_peer(
        &running.server, Some("xtdb:secret"), Some("writer-db"), Some("writer"),
    ).await;
    async fn commit(writer: &mut Client, id: i64, key_byte: u8) -> v1::Basis {
        let request = v1::TransactRequest {
            key: vec![key_byte; 16],
            ops: vec![v1::Op {
                op: Some(v1::op::Op::Put(v1::Put {
                    branch: "main".into(),
                    table: "items".into(),
                    rows: vec![v1::Row {
                        cells: [
                            ("_id".into(), integer_cell(id)),
                            ("n".into(), integer_cell(id * 10)),
                        ].into(),
                        ..Default::default()
                    }],
                    if_absent: false,
                })),
            }],
            ..Default::default()
        };
        let reply = writer.action("rtdb.v1.Transact", request.encode_to_vec().into()).await.unwrap();
        v1::Receipt::decode(reply[0].body.as_ref()).unwrap().basis.unwrap()
    }
    let first = commit(&mut writer, 1, 1).await;
    let second = commit(&mut writer, 2, 2).await;

    let mut replica = Client::connect_with_peer(
        &running.server, Some("xtdb:secret"), Some("replica-only"), Some("exact-replica"),
    ).await;
    let capabilities = v1::CapabilitiesResponse::decode(
        replica.action("rtdb.v1.Capabilities", v1::CapabilitiesRequest {}.encode_to_vec().into()).await.unwrap()[0].body.as_ref(),
    ).unwrap();
    assert_eq!(capabilities.features, vec!["query", "query.page"]);

    let exact_request = |basis: v1::Basis| v1::QueryRequest {
        source: Some(v1::Source {
            branch: "main".into(),
            at: Some(v1::At { selection: Some(v1::at::Selection::Exactly(basis)) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, n FROM items ORDER BY _id".into(),
        ..Default::default()
    };
    let at_least_request = |basis: v1::Basis, page: Option<v1::Page>| v1::QueryRequest {
        source: Some(v1::Source {
            branch: "main".into(),
            at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(basis)) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, n FROM items ORDER BY _id".into(),
        page,
        ..Default::default()
    };
    let (batches, trailer): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut replica, exact_request(first.clone())).await.unwrap();
    assert_eq!(ints(&batches), vec![1]);
    assert_eq!(trailer.basis.unwrap().value, first.value);
    let (batches, trailer): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut replica, exact_request(second.clone())).await.unwrap();
    assert_eq!(ints(&batches), vec![1, 2]);
    assert_eq!(trailer.basis.unwrap().value, second.value);
    let (batches, trailer): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut replica, at_least_request(first.clone(), None)).await.unwrap();
    assert_eq!(ints(&batches), vec![1, 2]);
    assert_eq!(trailer.basis.unwrap().value, second.value);

    let (batches, page_one): (Vec<RecordBatch>, v1::QueryTrailer) = get(
        &mut replica,
        at_least_request(first.clone(), Some(v1::Page { limit: 1, after: Vec::new() })),
    ).await.unwrap();
    assert_eq!(ints(&batches), vec![1]);
    assert_eq!(page_one.basis.as_ref().unwrap().value, second.value);
    let next = page_one.next.clone().expect("continuation token");
    let _third = commit(&mut writer, 3, 3).await;
    let (batches, page_two): (Vec<RecordBatch>, v1::QueryTrailer) = get(
        &mut replica,
        at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next.clone() })),
    ).await.unwrap();
    assert_eq!(ints(&batches), vec![2]);
    assert_eq!(page_two.basis.as_ref().unwrap().value, second.value);
    assert!(page_two.next.is_none());

    let mut wrong_sql = at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next.clone() }));
    wrong_sql.sql = "SELECT _id FROM items ORDER BY _id".into();
    assert_eq!(get::<_, v1::QueryTrailer>(&mut replica, wrong_sql).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    assert_eq!(
        get::<_, v1::QueryTrailer>(&mut replica, at_least_request(first.clone(), Some(v1::Page { limit: 0, after: Vec::new() }))).await.unwrap_err().code(),
        tonic::Code::InvalidArgument,
    );

    let latest = v1::QueryRequest {
        source: Some(v1::Source { branch: "main".into(), at: None, layer: v1::Layer::Merged as i32 }),
        sql: "SELECT _id FROM items".into(),
        ..Default::default()
    };
    assert_eq!(get::<_, v1::QueryTrailer>(&mut replica, latest).await.unwrap_err().code(), tonic::Code::Unimplemented);
    let mut tracked = exact_request(first.clone());
    tracked.track = true;
    assert_eq!(get::<_, v1::QueryTrailer>(&mut replica, tracked).await.unwrap_err().code(), tonic::Code::Unimplemented);
    assert_eq!(replica.action("rtdb.v1.TxStatus", v1::TxStatusRequest { key: vec![1; 16] }.encode_to_vec().into()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(replica.action("rtdb.v1.Transact", v1::TransactRequest { key: vec![9; 16], ..Default::default() }.encode_to_vec().into()).await.unwrap_err().code(), tonic::Code::PermissionDenied);

    *resolver.0.lock().unwrap() = None;
    assert_eq!(
        get::<_, v1::QueryTrailer>(&mut replica, at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next.clone() }))).await.unwrap_err().code(),
        tonic::Code::Unavailable,
    );

    let mut holder = Client::connect_with_peer(
        &running.server, Some("xtdb:secret"), Some("writer-db"), Some("exact-holder"),
    ).await;
    let holder_capabilities = v1::CapabilitiesResponse::decode(
        holder.action("rtdb.v1.Capabilities", v1::CapabilitiesRequest {}.encode_to_vec().into()).await.unwrap()[0].body.as_ref(),
    ).unwrap();
    assert_eq!(holder_capabilities.features, vec!["query", "query.page"]);
    let (batches, resumed): (Vec<RecordBatch>, v1::QueryTrailer) = get(
        &mut holder,
        at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next })),
    ).await.unwrap();
    assert_eq!(ints(&batches), vec![2]);
    assert_eq!(resumed.basis.as_ref().unwrap().value, second.value);
    assert!(resumed.next.is_none());
    let (batches, trailer): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut holder, exact_request(first.clone())).await.unwrap();
    assert_eq!(ints(&batches), vec![1]);
    assert_eq!(trailer.basis.unwrap().value, first.value);
    assert_eq!(holder.action("rtdb.v1.Transact", v1::TransactRequest { key: vec![9; 16], ..Default::default() }.encode_to_vec().into()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    let linearizable = v1::QueryRequest {
        source: Some(v1::Source {
            branch: "main".into(),
            at: Some(v1::At { selection: Some(v1::at::Selection::Linearizable(())) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT 1".into(),
        ..Default::default()
    };
    assert_eq!(get::<_, v1::QueryTrailer>(&mut holder, linearizable).await.unwrap_err().code(), tonic::Code::Unimplemented);
    running.stop().await;
}

#[tokio::test]
async fn exact_replica_mid_stream_erasure_and_revocation_abort_delivery() {
    use rtdb_crypt::{KeyService, LocalKeyService};
    use rtdb_flight_sql::{ExactReplicaAttachment, ExactReplicaResolver};
    use rtdb_storage::cache::BufferPool;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    let installation = uuid::Uuid::new_v4();
    let instance = uuid::Uuid::new_v4();
    let database = uuid::Uuid::from_bytes(FIXTURE_INCARNATION);
    let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::default());
    let token_gen = fixture_generation(database, 0);
    let data_gen = fixture_generation(database, 1);
    let successor_gen = fixture_generation(database, 2);
    let token_key = rtdb_crypt::tokens::TokenKey::create(keys.as_ref(), token_gen).await.unwrap();
    keys.create(data_gen).await.unwrap();
    keys.create(successor_gen).await.unwrap();

    let tokens = rtdb_crypt::tokens::TokenAuthority::new(database, Arc::clone(&keys), token_gen.domain, Arc::new(FixtureTokenKeys(token_key)));
    let memory = MemoryBudget::new(1 << 27);
    let inner = Arc::new(AppliedFixture {
        applied: AppliedState::new(),
        tokens,
        memory: Arc::clone(&memory),
        admission: Default::default(),
        hold_first: std::sync::atomic::AtomicBool::new(false),
        waiting: Default::default(),
        release: Default::default(),
        restore: None,
    });

    struct FencedExactDriver {
        inner: Arc<AppliedFixture>,
        keys: Arc<dyn KeyService>,
        database: uuid::Uuid,
        active_generation: AtomicU64,
        delivery_calls: AtomicUsize,
        pause_on_call: AtomicUsize,
        paused: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    #[async_trait]
    impl rtdb_node::serving::ServingDriver for FencedExactDriver {
        fn incarnation(&self) -> [u8; 16] { self.inner.incarnation() }
        fn token_authority(&self) -> Option<rtdb_crypt::tokens::TokenAuthority> { self.inner.token_authority() }
        fn features(&self) -> &[&str] { self.inner.features() }

        async fn query(
            &self,
            source: rtdb_node::serving::QuerySource,
            track: bool,
            now: Timestamp,
            cancellation: &tokio_util::sync::CancellationToken,
        ) -> Result<rtdb_node::serving::QueryView> {
            let mut view = self.inner.query(source, track, now, cancellation).await?;
            view.key_generation = Some(self.active_generation.load(Ordering::SeqCst));
            Ok(view)
        }

        async fn check_read_delivery(
            &self,
            generation: Option<u64>,
            _groups: &std::collections::BTreeSet<[u8; 16]>,
            _cancellation: &tokio_util::sync::CancellationToken,
        ) -> Result<()> {
            let call = self.delivery_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if call == self.pause_on_call.load(Ordering::SeqCst) {
                self.paused.notify_one();
                self.resume.notified().await;
            }
            if let Some(number) = generation
                && self.keys.destroyed(fixture_generation(self.database, number)).await? {
                return Err(rtdb_crypt::erased_under_view());
            }
            Ok(())
        }

        async fn transact(
            &self,
            request: rtdb_tx::transact::Transact,
            cancellation: &tokio_util::sync::CancellationToken,
        ) -> Result<rtdb_tx::transact::Receipt> {
            self.inner.transact(request, cancellation).await
        }

        async fn tx_status(
            &self,
            key: &[u8],
            cancellation: &tokio_util::sync::CancellationToken,
        ) -> Result<rtdb_tx::transact::Receipt> {
            self.inner.tx_status(key, cancellation).await
        }

        async fn changes(
            &self,
            request: rtdb_node::serving::Changes,
            cancellation: &tokio_util::sync::CancellationToken,
        ) -> Result<rtdb_node::serving::ChangePage> {
            self.inner.changes(request, cancellation).await
        }
    }

    let fenced = Arc::new(FencedExactDriver {
        inner: Arc::clone(&inner),
        keys: Arc::clone(&keys),
        database,
        active_generation: AtomicU64::new(data_gen.generation),
        delivery_calls: AtomicUsize::new(0),
        pause_on_call: AtomicUsize::new(0),
        paused: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
    });

    #[derive(Debug)]
    struct ExactPeer { installation: uuid::Uuid, instance: uuid::Uuid }
    impl rtdb_flight_sql::FlightPeerVerifier for ExactPeer {
        fn verify(&self, _: &str, _: &rtdb_node::Database) -> Result<(std::net::IpAddr, bool)> {
            Ok((std::net::Ipv4Addr::LOCALHOST.into(), false))
        }
        fn verify_exact_replica(&self, proof: &str) -> Result<Option<(std::net::IpAddr, uuid::Uuid, uuid::Uuid)>> {
            Ok((proof == "exact-replica").then_some((std::net::Ipv4Addr::LOCALHOST.into(), self.installation, self.instance)))
        }
    }

    struct Resolver(std::sync::Mutex<Option<ExactReplicaAttachment>>);
    impl std::fmt::Debug for Resolver {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Resolver") }
    }
    impl ExactReplicaResolver for Resolver {
        fn resolve(&self, database: &str, installation: uuid::Uuid, instance: uuid::Uuid) -> Option<ExactReplicaAttachment> {
            self.0.lock().unwrap().as_ref()
                .filter(|item| item.database == database && item.installation == installation && item.instance == instance)
                .cloned()
        }
    }

    let attachment = |attached_instance| ExactReplicaAttachment {
        database: "replica-only".into(),
        installation,
        instance: attached_instance,
        driver: fenced.clone(),
        storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 0)),
        memory: Arc::clone(&memory),
        cpu: None,
    };
    let resolver = Arc::new(Resolver(std::sync::Mutex::new(Some(attachment(instance)))));
    let resources = Arc::new(AppliedFixtureResources {
        native: Default::default(),
        driver: Arc::clone(&inner),
        provisioned: None,
    });
    let config = FlightConfig {
        forwarded_peer: Some(Arc::new(ExactPeer { installation, instance })),
        exact_replicas: Some(resolver.clone()),
        ..Default::default()
    };
    let running = Running::start_with_resources(
        Some("secret"), config, &["writer-db"], None, Default::default(), Some(resources),
    ).await;

    let mut writer = Client::connect_with_peer(
        &running.server, Some("xtdb:secret"), Some("writer-db"), Some("writer"),
    ).await;
    async fn commit(writer: &mut Client, id: i64, key_byte: u8) -> v1::Basis {
        let request = v1::TransactRequest {
            key: vec![key_byte; 16],
            ops: vec![v1::Op {
                op: Some(v1::op::Op::Put(v1::Put {
                    branch: "main".into(),
                    table: "items".into(),
                    rows: vec![v1::Row {
                        cells: [
                            ("_id".into(), integer_cell(id)),
                            ("n".into(), integer_cell(id * 10)),
                        ].into(),
                        ..Default::default()
                    }],
                    if_absent: false,
                })),
            }],
            ..Default::default()
        };
        let reply = writer.action("rtdb.v1.Transact", request.encode_to_vec().into()).await.unwrap();
        v1::Receipt::decode(reply[0].body.as_ref()).unwrap().basis.unwrap()
    }
    let first = commit(&mut writer, 1, 1).await;
    let _second = commit(&mut writer, 2, 2).await;

    let mut replica = Client::connect_with_peer(
        &running.server, Some("xtdb:secret"), Some("replica-only"), Some("exact-replica"),
    ).await;
    let multi_batch_query = v1::QueryRequest {
        source: Some(v1::Source {
            branch: "main".into(),
            at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(first.clone())) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, n FROM items WHERE _id = 1 UNION ALL SELECT _id, n FROM items WHERE _id = 2".into(),
        ..Default::default()
    };
    async fn open_stream(
        client: &mut Client, request: v1::QueryRequest,
    ) -> std::result::Result<tonic::Streaming<FlightData>, Status> {
        let command = Any {
            type_url: v1::QueryRequest::type_url(),
            value: request.encode_to_vec().into(),
        };
        let ticket = client.request(Ticket { ticket: command.encode_to_vec().into() });
        Ok(client.client.do_get(ticket).await?.into_inner())
    }

    fenced.delivery_calls.store(0, Ordering::SeqCst);
    fenced.pause_on_call.store(3, Ordering::SeqCst);
    let mut stream = open_stream(&mut replica, multi_batch_query.clone()).await.unwrap();
    let schema_frame = stream.next().await.unwrap().unwrap();
    assert!(arrow_ipc::root_as_message(&schema_frame.data_header).unwrap().header_as_schema().is_some());
    let first_batch_frame = stream.next().await.unwrap().unwrap();
    let batch_one: Vec<RecordBatch> = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
        futures::stream::iter([Ok(schema_frame), Ok(first_batch_frame)]),
    ).try_collect().await.unwrap();
    assert!(!ints(&batch_one).is_empty());

    tokio::time::timeout(Duration::from_secs(5), fenced.paused.notified()).await.unwrap();
    keys.destroy(&condemn(data_gen)).await.unwrap();
    fenced.resume.notify_one();

    let mid_stream_err = stream.next().await.unwrap().unwrap_err();
    assert_eq!(mid_stream_err.code(), tonic::Code::NotFound);
    error(mid_stream_err, v1::AnomalyCategory::NotFound, "rtdb/erased-under-view");

    fenced.pause_on_call.store(0, Ordering::SeqCst);
    let retired_err = get::<_, v1::QueryTrailer>(&mut replica, multi_batch_query.clone()).await.unwrap_err();
    assert_eq!(retired_err.code(), tonic::Code::NotFound);
    error(retired_err, v1::AnomalyCategory::NotFound, "rtdb/erased-under-view");

    fenced.active_generation.store(successor_gen.generation, Ordering::SeqCst);
    let (batches, _): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut replica, multi_batch_query.clone()).await.unwrap();
    let mut ids = ints(&batches);
    ids.sort();
    assert_eq!(ids, vec![1, 2]);

    fenced.delivery_calls.store(0, Ordering::SeqCst);
    fenced.pause_on_call.store(3, Ordering::SeqCst);
    let mut stream = open_stream(&mut replica, multi_batch_query.clone()).await.unwrap();
    let schema_frame = stream.next().await.unwrap().unwrap();
    let first_batch_frame = stream.next().await.unwrap().unwrap();
    let batch_one: Vec<RecordBatch> = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
        futures::stream::iter([Ok(schema_frame), Ok(first_batch_frame)]),
    ).try_collect().await.unwrap();
    assert!(!ints(&batch_one).is_empty());

    tokio::time::timeout(Duration::from_secs(5), fenced.paused.notified()).await.unwrap();
    *resolver.0.lock().unwrap() = Some(attachment(uuid::Uuid::new_v4()));
    fenced.resume.notify_one();

    let revoked_err = stream.next().await.unwrap().unwrap_err();
    assert_eq!(revoked_err.code(), tonic::Code::Unavailable);

    fenced.pause_on_call.store(0, Ordering::SeqCst);
    *resolver.0.lock().unwrap() = Some(attachment(instance));
    let paged_query = |after: Vec<u8>| v1::QueryRequest {
        source: Some(v1::Source {
            branch: "main".into(),
            at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(first.clone())) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, n FROM items ORDER BY _id".into(),
        page: Some(v1::Page { limit: 1, after }),
        ..Default::default()
    };
    let (batches, page_one): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut replica, paged_query(Vec::new())).await.unwrap();
    assert_eq!(ints(&batches), vec![1]);
    let token = page_one.next.expect("continuation token");

    keys.destroy(&condemn(token_gen)).await.unwrap();
    let token_err = get::<_, v1::QueryTrailer>(&mut replica, paged_query(token)).await.unwrap_err();
    assert_eq!(token_err.code(), tonic::Code::NotFound);
    error(token_err, v1::AnomalyCategory::NotFound, "rtdb/erased-under-view");

    running.stop().await;
}

#[tokio::test]
async fn a_store_access_probe_binds_a_verified_denial_to_the_placed_store() {
    use rtdb_auth::{GrantedAccess, Method, MethodRule, PasswordHash};
    use rtdb_flight_sql::rtdb::store::v1::StoreAccessDenial;
    use rtdb_node::serving::NativeServingAuthority;

    const PROBE: &str = "x-rtdb-store-access-probe-bin";
    const DENIAL: &str = "x-rtdb-store-access-denial-bin";
    let incarnation = [54; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("catalog", NativeServingAuthority { incarnation, checkpoints: None })));
    let running = Running::start_with_clocked_resources(
        None, FlightConfig::default(), &["catalog"], None, Default::default(), Some(resources),
    ).await;
    let password = PasswordHash::bcrypt("secret").unwrap();
    let auth_config = AuthConfig::UserList {
        users: [("tenant".into(), password.clone()), ("owner".into(), password)].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [
            ("tenant".into(), [("catalog".into(), GrantedAccess::Deny)].into()),
            ("owner".into(), [("catalog".into(), GrantedAccess::Read)].into()),
        ].into(),
    };
    let auth = Authenticator::open(auth_config, MemoryBudget::new(64 << 20), running.clock.clone(), Arc::new(NoHttp)).await.unwrap();
    let config = FlightConfig { address: "127.0.0.1:0".parse().unwrap(), ..Default::default() };
    let (server, driver) = ServerDriver::bind_with_clock(config, running.node.clone(), auth, running.clock.clone()).await.unwrap();
    let task = tokio::spawn(driver.run());
    let channel = Channel::from_shared(format!("http://{}", server.address())).unwrap().connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel);
    let probe = |credentials, expected: [u8; 16]| {
        use base64::Engine;
        let mut request = Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
        let headers = request.metadata_mut();
        headers.insert("authorization", format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(credentials)).parse().unwrap());
        headers.insert("x-xtdb-database", "catalog".parse().unwrap());
        headers.insert_bin(PROBE, tonic::metadata::MetadataValue::from_bytes(&expected));
        request
    };
    let refusal = client.handshake(probe("tenant:secret", incarnation)).await.err().unwrap();
    assert_eq!(refusal.code(), tonic::Code::PermissionDenied);
    let details = refusal.metadata().get_bin(DENIAL).unwrap().to_bytes().unwrap();
    assert_eq!(StoreAccessDenial::decode(details).unwrap(), StoreAccessDenial {
        database: "catalog".into(), incarnation: incarnation.to_vec(), principal: "tenant".into(),
    });
    assert!(!refusal.metadata().contains_key("authorization"));
    for (credential, expected) in [("tenant:wrong", incarnation), ("tenant:secret", [1; 16]), ("owner:secret", incarnation)] {
        let refusal = client.handshake(probe(credential, expected)).await.err().unwrap();
        assert!(refusal.metadata().get_bin(DENIAL).is_none());
    }
    assert_eq!(server.status().sessions, 0);
    server.shutdown();
    task.await.unwrap().unwrap();
    running.stop().await;
}

#[tokio::test]
async fn exact_logical_store_handoff_requires_the_owner_and_admits_only_its_successor() {
    use rtdb_auth::{GrantedAccess, Method, MethodRule, PasswordHash};
    use rtdb_flight_sql::rtdb::store::v1 as store;
    use rtdb_node::serving::NativeServingAuthority;

    const HANDOFF: &str = "rtdb.store.v1.HandoffWriter";
    const CLAIM: &str = "rtdb.store.v1.ClaimWriter";
    const FENCE: &str = "rtdb.store.v1.FenceWriter";

    let incarnation = [53; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let running = Running::start_with_clocked_resources(
        None, FlightConfig::default(), &["xtdb"], None, Default::default(), Some(resources),
    ).await;
    let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let password = PasswordHash::bcrypt("secret").unwrap();
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [("owner".into(), password.clone()), ("data".into(), password)].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [
            ("owner".into(), [("xtdb".into(), GrantedAccess::ReadAndHandoffWriter)].into()),
            ("data".into(), [("xtdb".into(), GrantedAccess::Write)].into()),
        ].into(),
    }, MemoryBudget::new(64 << 20), running.clock.clone(), Arc::new(NoHttp)).await.unwrap();
    let config = FlightConfig { address: "127.0.0.1:0".parse().unwrap(), store_only: true, ..Default::default() };
    let (server, driver) = ServerDriver::bind_with_clock(config, running.node.clone(), auth, running.clock.clone()).await.unwrap();
    let task = tokio::spawn(driver.run());
    let mut owner = Client::handshake(&server, Some("owner:secret"), Some("xtdb"), None, true).await;
    let mut data = Client::handshake(&server, Some("data:secret"), Some("xtdb"), None, true).await;

    let order = store::HandoffWriterRequest {
        incarnation: incarnation.to_vec(), operation: vec![1; 16], predecessor: None, successor: Some(vec![3; 16]),
    };
    assert_eq!(data.action(HANDOFF, order.encode_to_vec().into()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    let response = owner.action(HANDOFF, order.encode_to_vec().into()).await.unwrap();
    let first = store::HandoffWriterReply::decode(response[0].body.clone()).unwrap();
    assert_eq!(first.handoff.as_ref(), Some(&order));
    let epoch = first.close.unwrap().epoch;

    let wrong = store::ClaimWriterRequest {
        incarnation: incarnation.to_vec(), epoch, assignment: vec![4; 16], attempt: vec![5; 16],
        reading_floor_micros: None,
    };
    assert_eq!(data.action(CLAIM, wrong.encode_to_vec().into()).await.unwrap_err().code(), tonic::Code::Aborted);
    let claim = store::ClaimWriterRequest { assignment: vec![3; 16], ..wrong };
    data.action(CLAIM, claim.encode_to_vec().into()).await.unwrap();
    let bypass = store::FenceWriterRequest { incarnation: incarnation.to_vec(), epoch: epoch + 1, writer: None };
    assert_eq!(owner.action(FENCE, bypass.encode_to_vec().into()).await.unwrap_err().code(), tonic::Code::PermissionDenied);

    let release = store::HandoffWriterRequest {
        operation: vec![2; 16], predecessor: Some(order.operation.clone()), successor: None, ..order
    };
    let response = owner.action(HANDOFF, release.encode_to_vec().into()).await.unwrap();
    let final_close = store::HandoffWriterReply::decode(response[0].body.clone()).unwrap();
    assert_eq!(final_close.handoff, Some(release));
    let close = final_close.close.unwrap();
    assert_eq!(close.epoch, epoch + 1);
    assert_eq!(close.previous.unwrap().writer, vec![3; 16]);
    assert!(close.final_cut.unwrap().version < close.fenced.unwrap().version);

    server.shutdown();
    task.await.unwrap().unwrap();
    running.stop().await;
}

#[tokio::test]
async fn store_appends_require_the_latest_claim_for_the_same_placement() {
    use rtdb_flight_sql::rtdb::store::v1 as store;
    use rtdb_node::serving::NativeServingAuthority;

    const FENCE: &str = "rtdb.store.v1.FenceWriter";
    const CLAIM: &str = "rtdb.store.v1.ClaimWriter";
    const APPEND: &str = "rtdb.store.v1.Append";
    const READ: &str = "rtdb.store.v1.Read";
    let incarnation = [53; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let config = FlightConfig { store_only: true, ..Default::default() };
    let running = Running::start_with_clocked_resources(
        Some("secret"), config, &[], None, Default::default(), Some(resources),
    ).await;
    let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = connect_linked_store(&running.server).await;

    let order = |epoch, writer| store::FenceWriterRequest { incarnation: incarnation.to_vec(), epoch, writer }.encode_to_vec().into();
    let append = |key, writer_fence| store::AppendRequest {
        claim_alternative: None,
        key: vec![key; 16], incarnation: incarnation.to_vec(), writer_fence,
        writes: vec![store::Write { key: vec![b'h', key], value: Some(vec![key]), ..Default::default() }],
        ..Default::default()
    }.encode_to_vec().into();
    let writer = [3; 16].to_vec();
    let claim = |attempt| store::ClaimWriterRequest {
        incarnation: incarnation.to_vec(), epoch: 1, assignment: writer.clone(), attempt: vec![attempt; 16],
        reading_floor_micros: None,
    };
    let first = claim(1);
    let reply = client.action(CLAIM, first.encode_to_vec().into()).await.unwrap();
    let reply = store::ClaimWriterReply::decode(reply[0].body.clone()).unwrap();
    assert_eq!(reply.claim, Some(first));
    let attached = Some(store::WriterFence { epoch: 1, writer: writer.clone(), generation: reply.generation, claim: vec![1; 16] });
    let reply = client.action(APPEND, append(1, attached.clone())).await.unwrap();
    let reply = store::AppendReply::decode(reply[0].body.clone()).unwrap();
    let Some(store::append_reply::Outcome::Committed(first_write)) = reply.outcome else { panic!("expected commit"); };
    let reply = client.action(CLAIM, claim(2).encode_to_vec().into()).await.unwrap();
    let reply = store::ClaimWriterReply::decode(reply[0].body.clone()).unwrap();
    assert!(reply.generation > attached.as_ref().unwrap().generation);
    assert_eq!(client.action(APPEND, append(2, attached.clone())).await.unwrap_err().code(), tonic::Code::Aborted);
    let successor = Some(store::WriterFence { epoch: 1, writer, generation: reply.generation, claim: vec![2; 16] });
    let reply = client.action(APPEND, append(2, successor.clone())).await.unwrap();
    let reply = store::AppendReply::decode(reply[0].body.clone()).unwrap();
    let Some(store::append_reply::Outcome::Committed(last_write)) = reply.outcome else { panic!("expected commit"); };
    let reply = client.action(FENCE, order(2, None)).await.unwrap();
    let closed = store::FenceWriterReply::decode(reply[0].body.clone()).unwrap();
    assert_eq!((closed.incarnation.as_slice(), closed.epoch), (incarnation.as_slice(), 2));
    assert_eq!(closed.previous, successor);
    let retired = closed.final_cut.unwrap().version;
    assert_eq!(retired, last_write.version);
    assert!(retired < closed.fenced.unwrap().version);
    assert_eq!(client.action(APPEND, append(3, successor)).await.unwrap_err().code(), tonic::Code::Aborted);
    assert_eq!(client.action(APPEND, append(3, None)).await.unwrap_err().code(), tonic::Code::Aborted);

    let claim = store::ClaimWriterRequest {
        incarnation: incarnation.to_vec(), epoch: 2, assignment: vec![4; 16], attempt: vec![5; 16],
        reading_floor_micros: None,
    };
    let reply = client.action(CLAIM, claim.encode_to_vec().into()).await.unwrap();
    let reply = store::ClaimWriterReply::decode(reply[0].body.clone()).unwrap();
    let changed = store::AppendRequest {
        key: vec![4; 16], incarnation: incarnation.to_vec(),
        writer_fence: Some(store::WriterFence { epoch: 2, writer: claim.assignment,
            generation: reply.generation, claim: claim.attempt }),
        writes: vec![
            store::Write { key: vec![b'h', 1], value: None, ..Default::default() },
            store::Write { key: vec![b'h', 3], value: Some(vec![3]), ..Default::default() },
        ],
        ..Default::default()
    };
    let reply = client.action(APPEND, changed.encode_to_vec().into()).await.unwrap();
    let reply = store::AppendReply::decode(reply[0].body.clone()).unwrap();
    let Some(store::append_reply::Outcome::Committed(changed)) = reply.outcome else { panic!("expected commit"); };

    for (at, winners) in [(retired, [(1, first_write.version), (2, retired)]),
                           (changed.version, [(2, retired), (3, changed.version)])] {
        let mut after = None;
        for (page, (key, written)) in winners.into_iter().enumerate() {
            let key = vec![b'h', key];
            let read = store::ReadRequest {
                incarnation: incarnation.to_vec(), at: Some(at), limit: 1, after,
                ranges: vec![store::KeyRange { start: vec![b'h'], end: Some(vec![b'i']) }],
                ..Default::default()
            };
            let replies = client.action(READ, read.encode_to_vec().into()).await.unwrap();
            let reply = store::ReadReply::decode(replies[0].body.clone()).unwrap();
            assert_eq!(reply.incarnation, incarnation);
            assert_eq!(reply.at, at);
            let [returned]: [store::RangePage; 1] = reply.pages.try_into().expect("one requested range");
            assert_eq!(returned.entries, [store::Entry { key: key.clone(), value: Some(vec![key[1]]), written }]);
            assert_eq!(returned.resume, (page == 0).then_some(key));
            after = returned.resume;
        }
    }
    running.stop().await;
}

async fn connect_linked_store(server: &ServerHandle) -> Client {
    let channel = Channel::from_shared(format!("http://{}", server.address())).unwrap()
        .connect().await.unwrap();
    connect_linked_store_channel(channel, None).await
}

async fn connect_linked_store_channel(channel: Channel, database: Option<&'static str>) -> Client {
    let mut client = Client { client: FlightServiceClient::new(channel), headers: MetadataMap::new() };
    let mut request = Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
    request.metadata_mut().insert("authorization", "Basic eHRkYjpzZWNyZXQ=".parse().unwrap());
    if let Some(database) = database {
        let header = tonic::metadata::MetadataValue::from_static(database);
        request.metadata_mut().insert("x-xtdb-database", header.clone());
        client.headers.insert("x-xtdb-database", header);
    }
    let release = tonic::metadata::MetadataValue::from_static(::store::CONTRACT_VERSION);
    request.metadata_mut().insert(STORE_RELEASE_HEADER, release.clone());
    let reply = client.client.handshake(request).await.unwrap();
    assert_eq!(reply.metadata().get_all(STORE_RELEASE_HEADER).iter().collect::<Vec<_>>(), [&release]);
    client.headers.insert("authorization", reply.metadata().get("authorization").unwrap().clone());
    assert!(reply.into_inner().message().await.unwrap().is_none());
    client
}

#[cfg(feature = "dst")]
#[test]
fn shared_scheduler_successor_at_a_later_epoch_replays_the_original_append_through_flight() {
    use rtdb_flight_sql::{dst::Fixture, rtdb::store::v1 as store};
    use rtdb_journal_logkeeper::testing::dst::{Decision, Outcome, Quiescence, Scheduler};

    async fn append(client: &mut Client, request: &store::AppendRequest) -> (u64, i64) {
        let reply = client.action("rtdb.store.v1.Append", request.encode_to_vec().into()).await.unwrap();
        let reply = store::AppendReply::decode(reply[0].body.clone()).unwrap();
        let Some(store::append_reply::Outcome::Committed(stamp)) = reply.outcome else { panic!("{reply:?}"); };
        (stamp.version, stamp.micros)
    }

    fn run(replay: Option<&[Decision]>) -> Vec<Decision> {
        let quiescence = Quiescence::default();
        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder.enable_all().start_paused(true);
        quiescence.install(&mut builder);
        builder.build().unwrap().block_on(async {
            let (mut scheduler, io) = Scheduler::new(29, quiescence);
            scheduler.drive(async {
                for seed in 29..32 {
                    let mut fixture = Fixture::start(seed, io.clone()).await.unwrap();
                    let epoch = fixture.writer_epoch();
                    let mut client = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
                    let write = |id| store::AppendRequest {
                        key: vec![id; 16],
                        incarnation: fixture.incarnation().to_vec(),
                        writes: vec![store::Write {
                            key: vec![id],
                            value: Some(vec![id]),
                            ..Default::default()
                        }],
                        ..Default::default()
                    };
                    let original = write(1);
                    let mut fresh = write(2);
                    let stamp = append(&mut client, &original).await;
                    fresh.since = stamp.0;
                    let witness = fixture.witness(fixture.journal_head().await.unwrap()).await.unwrap();

                    drop(client);
                    fixture.takeover().await.unwrap();
                    assert!(fixture.writer_epoch() > epoch);
                    let mut successor = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
                    assert_eq!(fixture.witness(witness.position).await.unwrap(), witness);
                    assert_eq!(append(&mut successor, &original).await, stamp);
                    assert!(append(&mut successor, &fresh).await.0 > witness.position);
                    drop(successor);
                    fixture.shutdown().await.unwrap();
                }
            }, replay, |_| Outcome::Complete).await.unwrap();
            scheduler.trace().to_vec()
        })
    }

    std::thread::Builder::new()
        .stack_size(32 << 20)
        .spawn(|| {
            let recorded = run(None);
            assert!(!recorded.is_empty());
            assert_eq!(run(Some(&recorded)), recorded);
        }).unwrap().join().unwrap();
}

/// Runs `scenario` under the shared scheduler, then replays its recorded schedule and expects the same trace.
#[cfg(feature = "dst")]
fn replays_identically<F, Fut>(seed: u64, scenario: F)
where
    F: Fn(rtdb_journal_logkeeper::testing::dst::Io) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()>,
{
    use rtdb_journal_logkeeper::testing::dst::{Decision, Outcome, Quiescence, Scheduler};

    let run = move |replay: Option<&[Decision]>| -> Vec<Decision> {
        let quiescence = Quiescence::default();
        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder.enable_all().start_paused(true);
        quiescence.install(&mut builder);
        builder.build().unwrap().block_on(async {
            let (mut scheduler, io) = Scheduler::new(seed, quiescence);
            scheduler.drive(scenario(io), replay, |_| Outcome::Complete).await.unwrap();
            scheduler.trace().to_vec()
        })
    };
    std::thread::Builder::new()
        .stack_size(32 << 20)
        .spawn(move || {
            let recorded = run(None);
            assert!(!recorded.is_empty());
            assert_eq!(run(Some(&recorded)), recorded);
        }).unwrap().join().unwrap();
}

#[cfg(feature = "dst")]
fn dst_write(fixture: &rtdb_flight_sql::dst::Fixture, id: u8) -> rtdb_flight_sql::rtdb::store::v1::AppendRequest {
    use rtdb_flight_sql::rtdb::store::v1 as store;
    store::AppendRequest {
        key: vec![id; 16],
        incarnation: fixture.incarnation().to_vec(),
        writes: vec![store::Write { key: vec![id], value: Some(vec![id]), ..Default::default() }],
        ..Default::default()
    }
}

/// The append's stamp if it committed; `None` if the holder refused it, by status or by outcome.
#[cfg(feature = "dst")]
async fn dst_append(client: &mut Client, request: &rtdb_flight_sql::rtdb::store::v1::AppendRequest) -> Option<(u64, i64)> {
    use rtdb_flight_sql::rtdb::store::v1 as store;
    let reply = client.action("rtdb.store.v1.Append", request.encode_to_vec().into()).await.ok()?;
    match store::AppendReply::decode(reply[0].body.clone()).unwrap().outcome {
        Some(store::append_reply::Outcome::Committed(stamp)) => Some((stamp.version, stamp.micros)),
        _ => None,
    }
}

#[cfg(feature = "dst")]
#[test]
fn shared_scheduler_successor_whose_seal_faults_does_not_serve_and_a_retry_replays_the_original() {
    use rtdb_flight_sql::dst::Fixture;
    use rtdb_journal_logkeeper::log::{LogError, memory::LogCall};

    replays_identically(41, |io| async move {
        let mut fixture = Fixture::start(41, io).await.unwrap();
        let epoch = fixture.writer_epoch();
        let mut client = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        let original = dst_write(&fixture, 1);
        let stamp = dst_append(&mut client, &original).await.expect("the holder commits the original");
        let head = fixture.journal_head().await.unwrap();
        let witness = fixture.witness(head).await.unwrap();
        drop(client);

        fixture.crash().await.unwrap();
        fixture.mount_successor(&[(LogCall::Seal, LogError::Unavailable)]).await.unwrap_err();
        assert_eq!(fixture.writer_epoch(), epoch);
        fixture.channel().await.unwrap_err();
        assert_eq!(fixture.journal_head().await.unwrap(), head);

        fixture.mount_successor(&[]).await.unwrap();
        assert_eq!(fixture.writer_epoch(), epoch + 1);
        let mut successor = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        assert_eq!(fixture.witness(head).await.unwrap(), witness);
        assert_eq!(dst_append(&mut successor, &original).await, Some(stamp));
        drop(successor);
        fixture.shutdown().await.unwrap();
    });
}

#[cfg(feature = "dst")]
#[test]
fn shared_scheduler_holder_fenced_at_append_refuses_and_the_successor_commits_above_its_head() {
    use rtdb_flight_sql::dst::Fixture;
    use rtdb_journal_logkeeper::log::{LogError, memory::LogCall};

    replays_identically(43, |io| async move {
        let mut fixture = Fixture::start(43, io).await.unwrap();
        let mut client = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        let write = dst_write(&fixture, 1);
        let committed = dst_append(&mut client, &write).await.expect("the holder commits before the fault");
        let head = fixture.journal_head().await.unwrap();
        let witness = fixture.witness(head).await.unwrap();

        fixture.inject(LogCall::Append, LogError::Fenced).unwrap();
        let mut refused = dst_write(&fixture, 2);
        refused.since = committed.0;
        assert_eq!(dst_append(&mut client, &refused).await, None);
        assert_eq!(fixture.journal_head().await.unwrap(), head);
        drop(client);

        fixture.takeover().await.unwrap();
        let mut successor = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        assert_eq!(fixture.witness(head).await.unwrap(), witness);
        let stamp = dst_append(&mut successor, &refused).await.expect("the successor commits the refused append");
        assert!(stamp.0 > head);
        drop(successor);
        fixture.shutdown().await.unwrap();
    });
}

#[cfg(feature = "dst")]
#[test]
fn an_administrator_runs_a_key_reclamation_pass_on_the_multi_holder() {
    use rtdb_flight_sql::{
        DeploymentAdminAction, DeploymentAdminAuthority, dst::Fixture,
        rtdb::admin::v1::{ReclaimKeysRequest, ReclaimedKeys},
    };

    #[derive(Debug)]
    struct Administrators;

    impl DeploymentAdminAuthority for Administrators {
        fn authorize(&self, principal: &rtdb_auth::Principal, action: DeploymentAdminAction<'_>) -> rtdb_types::Result<()> {
            assert_eq!(principal.user_id(), Some("xtdb"));
            assert_eq!(action, DeploymentAdminAction::ReclaimKeys { deployment: "xtdb" });
            Ok(())
        }
    }

    replays_identically(47, |io| async move {
        let fixture = Fixture::start_administered(47, io, Arc::new(Administrators)).await.unwrap();
        let mut client = connect_linked_store_channel(fixture.channel().await.unwrap(), Some("xtdb")).await;
        let body = ReclaimKeysRequest { deployment: "xtdb".into() }.encode_to_vec().into();
        let reply = client.action("rtdb.admin.v1.ReclaimKeys", body).await.unwrap();
        let reclaimed = ReclaimedKeys::decode(reply[0].body.clone()).unwrap();
        assert_eq!(reclaimed, ReclaimedKeys {
            deployment: "xtdb".into(), custody_groups: Vec::new(), retired_generation: None, forced_unreadable: Vec::new(),
        });
        drop(client);
        fixture.shutdown().await.unwrap();
    });
}

async fn linked_store() -> (Running, Client, [u8; 16]) {
    use rtdb_node::serving::NativeServingAuthority;

    let incarnation = [51; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let config = FlightConfig { store_only: true, ..Default::default() };
    let running = Running::start_with_clocked_resources(
        Some("secret"), config, &[], None, Default::default(), Some(resources),
    ).await;
    let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let client = connect_linked_store(&running.server).await;
    (running, client, incarnation)
}

#[tokio::test]
async fn linked_rank_reads_the_stated_cut_and_refuses_the_old_digest() {
    use ::store::{
        RankReply, RankRequest, Stamp, Version,
        catalog::{PathDeclaration, PathKind},
        event::{Event, Interval, Op, Precedence, ReadStamp},
        keys::{self, FactId},
        layout::{Place, catalog_place},
        rank::{RankQuery, frame::Frame, vector::{self, VectorPartition, VectorQuery}},
    };
    use rtdb_flight_sql::rtdb::store::v1 as proto;

    let (running, mut client, incarnation) = linked_store().await;
    let relation = "documents";
    let path = "embedding";
    let place = Place { partition: [7; 16], world: [0; 16] };
    let fact = FactId::Utf8("stored-fact".into());
    let path_key = keys::path(catalog_place(), relation, path);
    let declaration = PathDeclaration {
        columns: vec![path.into()],
        unique: false,
        kind: PathKind::Vector { dimensions: 1, recall: None, filters: vec![] },
        claims: None,
    };
    let one_i8_vector = vec![0x14, 1, 0x02, 0x81, 0];
    let image = std::collections::BTreeMap::from([(path.to_owned(), one_i8_vector)]);
    let [(path_values, path_value)]: [_; 1] = vector::entries(path, &[], &image).unwrap().try_into().unwrap();
    let (posting_key, posting_stamp) = keys::pending_path_entry(place, relation, path, &path_values, &fact, 1);
    let (event_key, event_stamp) = keys::pending_event(&keys::fact(place, relation, &fact), 1);
    let event = Event {
        precedence: Precedence::planned(1), op: Op::Put, valid: Interval::ALL,
        assertion_ordinal: None, commit_position: 0, image: Some(image),
    };
    let writes = vec![
        proto::Write {
            key: keys::relation(catalog_place(), relation),
            value: Some(br#"{"validity":"explicit","fields":["embedding"],"document":""}"#.to_vec()),
            ..Default::default()
        },
        proto::Write {
            key: path_key.clone(),
            value: Some(serde_json::to_vec(&declaration).unwrap()),
            ..Default::default()
        },
        proto::Write {
            key: posting_key, value: Some(path_value), key_stamp: Some(posting_stamp), ..Default::default()
        },
        proto::Write {
            key: event_key, value: Some(event.encode_value()), key_stamp: Some(event_stamp), ..Default::default()
        },
    ];
    let append = proto::AppendRequest { key: vec![1; 16], incarnation: incarnation.to_vec(), writes, ..Default::default() };
    let replies = client.action("rtdb.store.v1.Append", append.encode_to_vec().into()).await.unwrap();
    let reply = proto::AppendReply::decode(replies[0].body.clone()).unwrap();
    let Some(proto::append_reply::Outcome::Committed(original)) = reply.outcome else { panic!("{reply:?}"); };
    let delete = proto::AppendRequest {
        key: vec![2; 16], incarnation: incarnation.to_vec(), since: original.version,
        writes: vec![proto::Write { key: path_key, ..Default::default() }],
        ..Default::default()
    };
    let replies = client.action("rtdb.store.v1.Append", delete.encode_to_vec().into()).await.unwrap();
    let reply = proto::AppendReply::decode(replies[0].body.clone()).unwrap();
    let Some(proto::append_reply::Outcome::Committed(deleted)) = reply.outcome else { panic!("{reply:?}"); };

    let program = |stamp: proto::Stamp| {
        let version = Version(stamp.version);
        let frame = Frame {
            place, version, present_micros: stamp.micros,
            cut: ReadStamp::through(Stamp { version, micros: stamp.micros }),
            scope: None, sealed: false, world: None, derived: Default::default(),
        };
        RankRequest::new(vec![frame], RankQuery::Vector(VectorQuery {
            partitions: vec![VectorPartition {
                frame: 0, relation: relation.into(), path: path.into(), filters: vec![], ordinal: 0,
            }],
            filters: vec![], probe: vec![1.0], k: 1, valid: None, staged: vec![], project: None,
        })).encode().unwrap()
    };
    let request = |program| proto::RankRequest { incarnation: incarnation.to_vec(), program, retention: None }.encode_to_vec().into();
    let original_version = original.version;
    let bytes = program(original);
    let replies = client.action("rtdb.store.v1.Rank", request(bytes.clone())).await.unwrap();
    let reply = proto::RankReply::decode(replies[0].body.clone()).unwrap();
    assert_eq!(reply.incarnation, incarnation);
    assert!(reply.retention.is_none());
    let RankReply::Vector(page) = RankReply::decode(&reply.reply).unwrap() else { panic!("expected a vector window"); };
    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].id, fact);
    assert_eq!(page.hits[0].distance, 0.0);
    assert_eq!(page.reads.len(), 1);
    assert_eq!(page.reads[0].len(), 1);

    let foreign = proto::RankRequest { incarnation: vec![0; 16], program: bytes.clone(), retention: None };
    let status = client.action("rtdb.store.v1.Rank", foreign.encode_to_vec().into()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);

    let retained = proto::RankRequest {
        incarnation: incarnation.to_vec(), program: bytes.clone(),
        retention: Some(proto::HeldVersionKey { hold_id: vec![1; 16], at: Some(original_version) }),
    };
    let status = client.action("rtdb.store.v1.Rank", retained.encode_to_vec().into()).await.unwrap_err();
    assert!(matches!(status.code(), tonic::Code::FailedPrecondition | tonic::Code::Unimplemented));

    let status = client.action("rtdb.store.v1.Rank", request(program(deleted))).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(status.message().contains("the partition has no vector path"));

    let mut prerelease: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    prerelease["digest"] = "pre-release".into();
    let status = client.action("rtdb.store.v1.Rank", request(serde_json::to_vec(&prerelease).unwrap())).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(status.message().contains("the ranked program does not decode"));
    running.stop().await;
}

#[tokio::test]
async fn store_sizes_reports_the_committed_version_and_checks_incarnation() {
    use ::store::segment::segment;
    use rtdb_flight_sql::rtdb::store::v1 as store;

    let (running, mut client, incarnation) = linked_store().await;
    let tablet = [8; 16];
    let mut key = vec![0, 1, b'p', 16];
    key.extend(segment(&[7; 16]));
    key.extend(segment(&tablet));
    key.extend(segment(b"row"));
    key.push(0);
    let append = store::AppendRequest {
        claim_alternative: None,
        key: vec![1; 16], incarnation: incarnation.to_vec(),
        writes: vec![store::Write { key: key.clone(), value: Some(vec![0; 42]), ..Default::default() }],
        ..Default::default()
    };
    let replies = client.action("rtdb.store.v1.Append", append.encode_to_vec().into()).await.unwrap();
    let reply = store::AppendReply::decode(replies[0].body.clone()).unwrap();
    let Some(store::append_reply::Outcome::Committed(stamp)) = reply.outcome.as_ref() else { panic!("{reply:?}"); };

    let replies = client.action("rtdb.store.v1.StorageSizes", Bytes::new()).await.unwrap();
    let reply = store::StorageSizesReply::decode(replies[0].body.clone()).unwrap();
    assert_eq!(reply.incarnation, incarnation);
    let snapshot = reply.snapshot.unwrap();
    assert_eq!(snapshot.at, stamp.version);
    assert_eq!(snapshot.buckets, [store::SizeBucket {
        family: 16, tablet: tablet.to_vec(), key_bytes: key.len() as u64, value_bytes: 42, presences: 1,
    }]);

    running.node.catalog().database("xtdb").unwrap().flush().await.unwrap();
    let replies = client.action("rtdb.store.v1.StorageSizes", Bytes::new()).await.unwrap();
    let flushed = store::StorageSizesReply::decode(replies[0].body.clone()).unwrap().snapshot.unwrap();
    assert_eq!(flushed.buckets, snapshot.buckets, "the balances are rows, read back from the flushed files");

    let stale = store::StorageSizesRequest { incarnation: vec![0; 16], reconcile_epoch: Some(1) };
    let refusal = client.action("rtdb.store.v1.StorageSizes", stale.encode_to_vec().into()).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
    running.stop().await;
}

#[tokio::test]
async fn default_store_reads_every_range_at_the_selected_retained_version() {
    use rtdb_flight_sql::rtdb::store::v1 as store;
    use rtdb_node::serving::NativeServingAuthority;

    let incarnation = [52; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let config = FlightConfig { store_only: true, ..Default::default() };
    let running = Running::start_with_clocked_resources(
        Some("secret"), config, &[], None, Default::default(), Some(resources),
    ).await;
    let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = connect_linked_store(&running.server).await;

    let mut versions = Vec::new();
    for value in [1, 2] {
        let writes = [b"ax", b"cz"].into_iter().map(|key| store::Write {
            key: key.to_vec(), value: Some(vec![value]), ..Default::default()
        }).collect();
        let append = store::AppendRequest {
            claim_alternative: None,
            key: vec![value; 16], incarnation: incarnation.to_vec(), writes, ..Default::default()
        };
        let replies = client.action("rtdb.store.v1.Append", append.encode_to_vec().into()).await.unwrap();
        let reply = store::AppendReply::decode(replies[0].body.clone()).unwrap();
        let Some(store::append_reply::Outcome::Committed(stamp)) = reply.outcome else { panic!("expected commit"); };
        versions.push(stamp.version);
    }

    let range = |start, end| store::KeyRange { start: vec![start], end: Some(vec![end]) };
    for (at, version, value) in [(Some(versions[0]), versions[0], 1), (None, versions[1], 2)] {
        let read = store::ReadRequest {
            ranges: vec![range(b'c', b'd'), range(b'b', b'c'), range(b'a', b'b')],
            incarnation: incarnation.to_vec(), at, limit: 1, ..Default::default()
        };
        let replies = client.action("rtdb.store.v1.Read", read.encode_to_vec().into()).await.unwrap();
        let reply = store::ReadReply::decode(replies[0].body.clone()).unwrap();
        assert_eq!(reply.incarnation, incarnation);
        assert_eq!(reply.at, version);
        let pages: Vec<_> = reply.pages.into_iter().map(|page| page.entries).collect();
        let entry = |key: &[u8]| store::Entry { key: key.to_vec(), value: Some(vec![value]), written: version };
        assert_eq!(pages, [vec![entry(b"cz")], vec![], vec![entry(b"ax")]]);
    }
    running.stop().await;
}

#[tokio::test]
async fn a_store_range_read_returns_its_keys_in_key_order_whatever_their_iids() {
    use rtdb_flight_sql::rtdb::store::v1 as store;
    use rtdb_node::serving::NativeServingAuthority;

    let incarnation = [54; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let config = FlightConfig { store_only: true, ..Default::default() };
    let running = Running::start_with_clocked_resources(
        Some("secret"), config, &[], None, Default::default(), Some(resources),
    ).await;
    let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = connect_linked_store(&running.server).await;

    let keys: [&[u8]; 6] = [b"m1", b"a9", b"zz", b"abcdefghijklmnopq", b"ab", b"abcdefghijklmnop"];
    let writes = keys.iter().map(|key| store::Write { key: key.to_vec(), value: Some(vec![1]), ..Default::default() }).collect();
    let append = store::AppendRequest {
        claim_alternative: None, key: vec![9; 16], incarnation: incarnation.to_vec(), writes, ..Default::default()
    };
    let replies = client.action("rtdb.store.v1.Append", append.encode_to_vec().into()).await.unwrap();
    let reply = store::AppendReply::decode(replies[0].body.clone()).unwrap();
    assert!(matches!(reply.outcome, Some(store::append_reply::Outcome::Committed(_))));

    let read = store::ReadRequest {
        ranges: vec![store::KeyRange { start: b"a".to_vec(), end: Some(b"z".to_vec()) }],
        incarnation: incarnation.to_vec(), limit: 16, ..Default::default()
    };
    let replies = client.action("rtdb.store.v1.Read", read.encode_to_vec().into()).await.unwrap();
    let reply = store::ReadReply::decode(replies[0].body.clone()).unwrap();
    let read: Vec<Vec<u8>> = reply.pages.into_iter().flat_map(|page| page.entries).map(|entry| entry.key).collect();
    let expected: Vec<Vec<u8>> = [b"a9".as_slice(), b"ab", b"abcdefghijklmnop", b"abcdefghijklmnopq", b"m1"].map(<[u8]>::to_vec).into();
    assert_eq!(read, expected);
    running.stop().await;
}

/// A guarded read of a fact that hides one column reads every field key but
/// that column's. The store judges it by key intersection alone: a later
/// write to the omitted key leaves the append valid, and a later write to any
/// key it reads conflicts.
#[tokio::test]
async fn an_append_whose_reads_omit_a_key_ignores_later_writes_to_it() {
    use rtdb_flight_sql::rtdb::store::v1 as store;
    use rtdb_node::serving::NativeServingAuthority;

    let incarnation = [53; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let config = FlightConfig { store_only: true, ..Default::default() };
    let running = Running::start_with_clocked_resources(
        Some("secret"), config, &[], None, Default::default(), Some(resources),
    ).await;
    let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = connect_linked_store(&running.server).await;

    let (open, hidden, other) = (b"fact\x01open".to_vec(), b"fact\x01secret".to_vec(), b"other".to_vec());
    async fn append(
        client: &mut Client, incarnation: [u8; 16], serial: u8, since: u64, reads: Vec<store::KeyRange>, key: &[u8],
    ) -> Option<store::append_reply::Outcome> {
        let request = store::AppendRequest {
            key: vec![serial; 16], incarnation: incarnation.to_vec(), since, reads,
            writes: vec![store::Write { key: key.to_vec(), value: Some(vec![serial]), ..Default::default() }],
            ..Default::default()
        };
        let replies = client.action("rtdb.store.v1.Append", request.encode_to_vec().into()).await.unwrap();
        store::AppendReply::decode(replies[0].body.clone()).unwrap().outcome
    }
    let Some(store::append_reply::Outcome::Committed(base)) = append(&mut client, incarnation, 1, 0, vec![], &open).await else {
        panic!("expected the fact to commit");
    };
    // The reader's field range, and the same range without the hidden key:
    // everything below it, then everything above it up to the range's end.
    let fields = store::KeyRange { start: b"fact\x01".to_vec(), end: Some(b"fact\x02".to_vec()) };
    let visible = vec![
        store::KeyRange { start: fields.start.clone(), end: Some(hidden.clone()) },
        store::KeyRange { start: [hidden.clone(), vec![0]].concat(), end: fields.end.clone() },
    ];
    assert!(matches!(append(&mut client, incarnation, 2, base.version, vec![], &hidden).await, Some(store::append_reply::Outcome::Committed(_))));

    // The hidden column changed after the read: reading all fields conflicts,
    // reading all but that column does not.
    assert!(matches!(
        append(&mut client, incarnation, 3, base.version, vec![fields], &other).await,
        Some(store::append_reply::Outcome::Conflict(0))
    ));
    assert!(matches!(
        append(&mut client, incarnation, 4, base.version, visible.clone(), &other).await,
        Some(store::append_reply::Outcome::Committed(_))
    ));
    // A later write to a key it reads does conflict, and names that range.
    assert!(matches!(append(&mut client, incarnation, 5, base.version, vec![], &open).await, Some(store::append_reply::Outcome::Committed(_))));
    assert!(matches!(
        append(&mut client, incarnation, 6, base.version, visible, b"later").await,
        Some(store::append_reply::Outcome::Conflict(_))
    ));
    running.stop().await;
}

#[cfg(feature = "multi")]
#[path = "managed_workload_qualification.rs"]
mod managed_workload_qualification;

#[cfg(feature = "multi")]
#[tokio::test]
async fn checkpoint_administration_requires_a_verified_unscoped_credential() {
    use rtdb_flight_sql::{
        DeploymentAdminAction, DeploymentAdminAuthority, rtdb::admin::v1::ExportCheckpointRequest,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Default)]
    struct Authority(AtomicUsize);

    impl DeploymentAdminAuthority for Authority {
        fn authorize(&self, principal: &rtdb_auth::Principal, action: DeploymentAdminAction<'_>) -> rtdb_types::Result<()> {
            assert_eq!(principal.user_id(), Some("xtdb"));
            assert_eq!(action, DeploymentAdminAction::Export { deployment: "xtdb" });
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let authority = Arc::new(Authority::default());
    let config = FlightConfig { deployment_admin: Some(authority.clone()), ..Default::default() };
    let body: Bytes = ExportCheckpointRequest { deployment: "xtdb".into(), ..Default::default() }
        .encode_to_vec().into();
    let action = "rtdb.admin.v1.ExportCheckpoint";

    let running = Running::start(None, config.clone()).await;
    let mut trust = Client::connect(&running.server, Some("xtdb:unverified")).await;
    assert_eq!(trust.action(action, body.clone()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(authority.0.load(Ordering::Relaxed), 0);
    running.stop().await;

    let running = Running::start(Some("secret"), config).await;
    let mut verified = Client::connect(&running.server, Some("xtdb:secret")).await;
    error(verified.action(action, body).await.unwrap_err(), v1::AnomalyCategory::Incorrect, "rtdb/invalid-request");
    assert_eq!(authority.0.load(Ordering::Relaxed), 1);
    running.stop().await;
}

#[cfg(feature = "multi")]
#[tokio::test]
async fn key_reclamation_needs_an_administrator_and_refuses_a_default_database() {
    use rtdb_flight_sql::{
        DeploymentAdminAction, DeploymentAdminAuthority, rtdb::admin::v1::ReclaimKeysRequest,
    };

    #[derive(Debug)]
    struct Authority { admits: bool }

    impl DeploymentAdminAuthority for Authority {
        fn authorize(&self, _: &rtdb_auth::Principal, action: DeploymentAdminAction<'_>) -> rtdb_types::Result<()> {
            assert_eq!(action, DeploymentAdminAction::ReclaimKeys { deployment: "xtdb" });
            if self.admits {
                Ok(())
            } else {
                Err(rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Forbidden, "rtdb/deployment-admin-principal", "No grant"))
            }
        }
    }

    let action = "rtdb.admin.v1.ReclaimKeys";
    let body: Bytes = ReclaimKeysRequest { deployment: "xtdb".into() }.encode_to_vec().into();
    let admitted = |admits| FlightConfig { deployment_admin: Some(Arc::new(Authority { admits })), ..Default::default() };

    let running = Running::start(None, admitted(true)).await;
    let mut unverified = Client::connect(&running.server, Some("xtdb:unverified")).await;
    assert_eq!(unverified.action(action, body.clone()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    running.stop().await;

    let running = Running::start(Some("secret"), admitted(false)).await;
    let mut refused = Client::connect(&running.server, Some("xtdb:secret")).await;
    error(refused.action(action, body.clone()).await.unwrap_err(), v1::AnomalyCategory::Forbidden, "rtdb/forbidden");
    running.stop().await;

    let running = Running::start(Some("secret"), admitted(true)).await;
    let mut administrator = Client::connect(&running.server, Some("xtdb:secret")).await;
    error(administrator.action(action, body).await.unwrap_err(), v1::AnomalyCategory::Unsupported, "rtdb/key-reclamation");
    running.stop().await;
}

#[cfg(feature = "multi")]
#[tokio::test]
async fn managed_workload_can_only_create_and_reopen_its_exact_deployment() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use rtdb_auth::{Method, MethodRule, OidcConfig, WorkloadGrantConfig};
    use rtdb_flight_sql::rtdb::admin::v1::{CreateDeploymentRequest, Deployment};
    use serde_json::json;
    use tokio::sync::Mutex;

    struct Issuer(Arc<MemoryBudget>);

    #[async_trait]
    impl HttpTransport for Issuer {
        async fn request(&self, request: HttpRequest) -> Result<HttpResponse> {
            let body = match request {
                HttpRequest::Get { bearer: None, .. } => json!({
                    "issuer": "https://issuer.example",
                    "token_endpoint": "https://issuer.example/token",
                    "userinfo_endpoint": "https://issuer.example/userinfo",
                }),
                HttpRequest::Form { fields, .. } => {
                    assert_eq!(fields["client_id"].expose(), "workload-create");
                    json!({"access_token": "scoped", "expires_in": 60})
                }
                HttpRequest::Get { bearer: Some(_), .. } => {
                    let grant_id = [17; 16];
                    json!({"sub": "provisioner", "rtdb_workload_grant": {
                        "version": 1, "audience": "cell", "database": "reports",
                        "incarnation": FIXTURE_INCARNATION, "grant_id": grant_id,
                        "expires_at_micros": 60_000_000, "operations": ["create-deployment"],
                    }})
                }
            };
            HttpResponse::new(200, body, &self.0)
        }
    }

    let memory = MemoryBudget::new(64 << 20);
    let clock = Arc::new(ManualClock(AtomicI64::new(1_000_000)));
    let auth = Authenticator::open(AuthConfig::OpenIdConnect(OidcConfig {
        issuer_url: "https://issuer.example".parse().unwrap(),
        issuer_ca_pem: None,
        client_id: "rtdb".into(),
        client_secret: Secret::new("configured"),
        rules: vec![MethodRule::any(Method::ClientCredentials)],
        workload_grants: Some(WorkloadGrantConfig::new("cell".into(), "workload-".into()).unwrap()),
    }), memory.clone(), clock.clone(), Arc::new(Issuer(memory.clone()))).await.unwrap();
    let uuid = uuid::Uuid::from_bytes(FIXTURE_INCARNATION);
    let tokens = fixture_tokens(uuid).await;
    let provisioned = Arc::new(Mutex::new(Vec::new()));
    let resources = Arc::new(AppliedFixtureResources {
        native: Default::default(),
        driver: Arc::new(AppliedFixture {
            applied: AppliedState::new(),
            tokens,
            memory,
            admission: Default::default(),
            hold_first: Default::default(),
            waiting: Default::default(),
            release: Default::default(),
            restore: None,
        }),
        provisioned: Some(provisioned.clone()),
    });
    let options = NodeOptions {
        membership: Membership::Managed(Default::default()),
        automatic_compaction: false,
        automatic_gc: false,
        ..Default::default()
    };
    let services = NodeServices {
        clock: clock.clone(),
        resources,
        ..NodeServices::local(auth.clone(), Arc::new(Observer), auth.clone(), Arc::new(Metrics))
    };
    let (node, driver) = Node::open(options, services).await.unwrap();
    let node_task = tokio::spawn(driver.run());
    let config = FlightConfig { address: "127.0.0.1:0".parse().unwrap(), ..Default::default() };
    let (server, driver) = ServerDriver::bind_with_clock(config, node.clone(), auth, clock.clone()).await.unwrap();
    let server_task = tokio::spawn(driver.run());
    let running = Running { node, node_task, server, server_task, clock };
    let channel = Channel::from_shared(format!("http://{}", running.server.address())).unwrap().connect().await.unwrap();
    let mut client = Client { client: FlightServiceClient::new(channel), headers: MetadataMap::new() };
    client.headers.insert("authorization", format!("Client {}", STANDARD.encode("workload-create:secret")).parse().unwrap());
    let create = "rtdb.admin.v1.CreateDeployment";
    let request = |name: &str, incarnation| Bytes::from(CreateDeploymentRequest {
        deployment: name.into(),
        incarnation,
    }.encode_to_vec());
    for (action, body) in [
        (create, request("reports", None)),
        (create, request("other", Some(FIXTURE_INCARNATION.to_vec()))),
        (create, request("reports", Some(vec![7; 16]))),
        ("rtdb.admin.v1.DeleteDeployment", Bytes::new()),
        ("rtdb.v1.Transact", Bytes::new()),
        ("rtdb.v1.ManagedWorkload", Bytes::new()),
        ("rtdb.v1.TxStatus", Bytes::new()),
        ("BeginTransaction", Bytes::new()),
    ] {
        assert!(client.action(action, body).await.is_err(), "{action}");
    }
    assert!(provisioned.lock().await.is_empty());

    let body = request("reports", Some(FIXTURE_INCARNATION.to_vec()));
    let first = client.action(create, body.clone()).await.unwrap();
    let handshake = client.request(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
    let response = client.client.handshake(handshake).await.unwrap();
    client.headers.insert("authorization", response.metadata().get("authorization").unwrap().clone());
    let _: Vec<_> = response.into_inner().try_collect().await.unwrap();
    assert!(client.action("rtdb.v1.Capabilities", Bytes::new()).await.is_err());
    let replay = client.action(create, body.clone()).await.unwrap();
    let deployment = Deployment::decode(first[0].body.clone()).unwrap();
    assert_eq!(deployment.deployment, "reports");
    assert_eq!(deployment.incarnation, FIXTURE_INCARNATION);
    assert_eq!(replay[0].body, first[0].body);
    assert_eq!(*provisioned.lock().await, [(String::from("reports"), uuid), (String::from("reports"), uuid)]);

    running.clock.0.store(60_000_000, Ordering::Relaxed);
    assert!(client.action(create, body).await.is_err());
    assert_eq!(provisioned.lock().await.len(), 2);
    running.stop().await;
}

fn input(sql: &str) -> v1::QueryRequest {
    v1::QueryRequest {
        source: Some(v1::Source {
            branch: "main".into(),
            at: None,
            layer: v1::Layer::Merged as i32,
        }),
        sql: sql.into(),
        ..Default::default()
    }
}

async fn get<M: Message + Name, R: Message + Default>(
    client: &mut Client,
    message: M,
) -> std::result::Result<(Vec<RecordBatch>, R), Status> {
    let (batches, trailer, _) = get_response(client, message).await?;
    Ok((batches, trailer))
}

async fn get_response<M: Message + Name, R: Message + Default>(
    client: &mut Client,
    message: M,
) -> std::result::Result<(Vec<RecordBatch>, R, MetadataMap), Status> {
    let command = Any {
        type_url: M::type_url(),
        value: message.encode_to_vec().into(),
    };
    let request = client.request(Ticket {
        ticket: command.encode_to_vec().into(),
    });
    let response = client.client.do_get(request).await?;
    let metadata = response.metadata().clone();
    let mut frames: Vec<FlightData> = response.into_inner().try_collect().await?;
    let last = frames.pop().expect("typed trailer");
    assert!(last.data_header.is_empty() && last.data_body.is_empty());
    let trailer = R::decode(last.app_metadata).expect("protobuf stream trailer");
    let schema =
        arrow_ipc::root_as_message(&frames.first().expect("Arrow schema").data_header).unwrap();
    assert!(schema.header_as_schema().is_some());
    let stream = futures::stream::iter(frames.into_iter().map(Ok));
    let batches = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(stream)
        .try_collect()
        .await
        .unwrap();
    Ok((batches, trailer, metadata))
}

fn error(status: Status, expected: v1::AnomalyCategory, code: &str) -> v1::Error {
    let metadata = status
        .metadata()
        .get_bin("rtdb-error-bin")
        .expect("typed error");
    let detail = v1::Error::decode(metadata.to_bytes().unwrap()).unwrap();
    assert_eq!(detail.category, expected as i32);
    assert_eq!(detail.code, code);
    detail
}

async fn query(
    client: &mut Client,
    query: v1::QueryRequest,
) -> (Vec<RecordBatch>, v1::QueryTrailer) {
    get(client, query).await.unwrap()
}

fn ints(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| (0..batch.num_rows()).map(move |row| integer(batch, 0, row)))
        .collect()
}

#[tokio::test]
async fn page_tokens_resume_within_their_ttl_and_are_refused_after_it() {
    let running = Running::start(None, FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO pagettl (_id) VALUES (1), (2), (3)", None).await;
    let mut request = input("SELECT _id FROM pagettl ORDER BY _id");
    request.page = Some(v1::Page { limit: 1, after: vec![] });
    let (rows, first) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [1]);
    let mut continuation = request.clone();
    continuation.page.as_mut().unwrap().after = first.next.unwrap();
    assert_eq!(ints(&query(&mut client, continuation).await.0), [2]);
    running.stop().await;

    let running = Running::start(None, FlightConfig { page_token_ttl: Duration::from_micros(1), ..Default::default() }).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO pagettl (_id) VALUES (1), (2), (3)", None).await;
    let (_, first) = query(&mut client, request.clone()).await;
    let mut continuation = request.clone();
    continuation.page.as_mut().unwrap().after = first.next.unwrap();
    let status = get::<_, v1::QueryTrailer>(&mut client, continuation.clone()).await.unwrap_err();
    error(status, v1::AnomalyCategory::Incorrect, "rtdb/page-token-expired");
    continuation.sql = "SELECT _id FROM pagettl ORDER BY _id DESC".into();
    let status = get::<_, v1::QueryTrailer>(&mut client, continuation).await.unwrap_err();
    error(status, v1::AnomalyCategory::Incorrect, "rtdb/page-token-expired");
    running.stop().await;
}

#[tokio::test]
async fn query_parameters_require_one_row_and_continuations_bind_the_exact_ipc() {
    fn batch(name: &str, values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_from_iter([(name, Arc::new(Int64Array::from(values)) as ArrayRef)]).unwrap()
    }
    fn stream(batch: &RecordBatch, count: usize) -> Vec<u8> {
        rtdb_format::ipc::write_stream(batch.schema_ref(), &vec![batch.clone(); count]).unwrap()
    }

    let running = Running::start(None, FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO wire_params (_id) VALUES (1), (2), (3)", None).await;

    let mut request = input("SELECT _id FROM wire_params WHERE _id >= $1 ORDER BY _id");
    request.page = Some(v1::Page { limit: 1, after: vec![] });
    let one = batch("p", vec![2]);
    request.params_ipc = Some(stream(&one, 1));
    let (rows, first) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [2]);
    let mut continuation = request.clone();
    continuation.page.as_mut().unwrap().after = first.next.unwrap();
    assert_eq!(ints(&query(&mut client, continuation.clone()).await.0), [3]);

    continuation.params_ipc = Some(stream(&batch("renamed", vec![2]), 1));
    let status = get::<_, v1::QueryTrailer>(&mut client, continuation).await.unwrap_err();
    let detail = error(status, v1::AnomalyCategory::Incorrect, "rtdb/invalid-request");
    assert_eq!(detail.message, "Continuation belongs to a different query");

    for (bytes, message) in [
        (stream(&one, 0), "Parameters require exactly one Arrow batch"),
        (stream(&one, 2), "Parameters require exactly one Arrow batch"),
        (stream(&batch("p", vec![]), 1), "Parameters require exactly one row"),
        (stream(&batch("p", vec![2, 3]), 1), "Parameters require exactly one row"),
    ] {
        request.params_ipc = Some(bytes);
        let status = get::<_, v1::QueryTrailer>(&mut client, request.clone()).await.unwrap_err();
        let detail = error(status, v1::AnomalyCategory::Incorrect, "rtdb/invalid-request");
        assert_eq!(detail.message, message);
    }
    running.stop().await;
}

#[tokio::test]
async fn query_parameter_binding_preserves_result_types_and_errors() {
    use arrow_array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Float64Array, Int32Array, ListArray, NullArray, UInt8Array, UInt16Array, UInt32Array,
        UInt64Array, cast::AsArray, types::Float32Type,
    };
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use rtdb_types::Value;

    fn parameter(values: ArrayRef) -> Vec<u8> {
        let nullable = values.is_nullable();
        let batch =
            RecordBatch::try_from_iter_with_nullable([("argument", values, nullable)]).unwrap();
        rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap()
    }

    let running = Running::start(None, FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let single_nan = f32::from_bits(0x7fc0_0042);
    let double_nan = f64::from_bits(0x7ff8_0000_0000_0042);
    for (values, data_type, expected) in [
        (
            Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
            DataType::Boolean,
            Value::Bool(true),
        ),
        (
            Arc::new(Int32Array::from(vec![i32::MIN])) as ArrayRef,
            DataType::Int32,
            Value::I32(i32::MIN),
        ),
        (
            Arc::new(Float32Array::from(vec![single_nan])) as ArrayRef,
            DataType::Float32,
            Value::F32(single_nan),
        ),
        (
            Arc::new(Float32Array::from(vec![-0.0])) as ArrayRef,
            DataType::Float32,
            Value::F32(-0.0),
        ),
        (
            Arc::new(Float64Array::from(vec![double_nan])) as ArrayRef,
            DataType::Float64,
            Value::F64(double_nan),
        ),
        (
            Arc::new(Float64Array::from(vec![-0.0])) as ArrayRef,
            DataType::Float64,
            Value::F64(-0.0),
        ),
        (
            Arc::new(Float32Array::from(vec![None])) as ArrayRef,
            DataType::Float32,
            Value::Null,
        ),
        (
            Arc::new(Int64Array::from(vec![None])) as ArrayRef,
            DataType::Int64,
            Value::Null,
        ),
        (
            Arc::new(NullArray::new(1)) as ArrayRef,
            DataType::Null,
            Value::Null,
        ),
        (
            Arc::new(StringArray::from(vec!["café"])) as ArrayRef,
            DataType::Utf8,
            Value::Utf8("café".into()),
        ),
        (
            Arc::new(BinaryArray::from(vec![&b"\x00\xff"[..]])) as ArrayRef,
            DataType::Binary,
            Value::Binary(vec![0, 255]),
        ),
        (
            Arc::new(Date32Array::from(vec![-42])) as ArrayRef,
            DataType::Date32,
            Value::DateDay(-42),
        ),
        (
            Arc::new(
                Decimal128Array::from(vec![-123])
                    .with_precision_and_scale(8, 2)
                    .unwrap(),
            ) as ArrayRef,
            DataType::Decimal128(8, 2),
            Value::Decimal(
                rtdb_types::DecimalValue::new((-123_i128).to_be_bytes().to_vec(), 8, 2, 128)
                    .unwrap(),
            ),
        ),
        (
            Arc::new(UInt8Array::from(vec![u8::MAX])) as ArrayRef,
            DataType::Int8,
            Value::I8(-1),
        ),
        (
            Arc::new(UInt16Array::from(vec![u16::MAX])) as ArrayRef,
            DataType::Int16,
            Value::I16(-1),
        ),
        (
            Arc::new(UInt32Array::from(vec![u32::MAX])) as ArrayRef,
            DataType::Int32,
            Value::I32(-1),
        ),
        (
            Arc::new(UInt64Array::from(vec![u64::MAX])) as ArrayRef,
            DataType::Int64,
            Value::I64(-1),
        ),
        (
            Arc::new(UInt64Array::from(vec![None])) as ArrayRef,
            DataType::Int64,
            Value::Null,
        ),
        (
            Arc::new(ListArray::new(
                Arc::new(Field::new("$data$", DataType::UInt8, false)),
                OffsetBuffer::new(ScalarBuffer::from(vec![0, 0])),
                Arc::new(UInt8Array::from(Vec::<u8>::new())),
                None,
            )) as ArrayRef,
            DataType::List(Arc::new(Field::new("$data$", DataType::Int8, false))),
            Value::list(vec![]),
        ),
    ] {
        let mut request = input("SELECT $1 AS n");
        request.params_ipc = Some(parameter(values));
        let (batches, _) = query(&mut client, request).await;
        let batch = &batches[0];
        let field = batch.schema_ref().field(0);
        assert_eq!(field.data_type(), &data_type);
        let actual = rtdb_columnar::read_value(field, batch.column(0).as_ref(), 0).unwrap();
        match (actual, expected) {
            (Value::F32(actual), Value::F32(expected)) => {
                assert_eq!(actual.to_bits(), expected.to_bits())
            }
            (Value::F64(actual), Value::F64(expected)) => {
                assert_eq!(actual.to_bits(), expected.to_bits())
            }
            (actual, expected) => assert_eq!(actual, expected),
        }
    }

    let item = Arc::new(Field::new("$data$", DataType::Float32, false));
    let list = ListArray::new(
        Arc::clone(&item),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 2])),
        Arc::new(Float32Array::from(vec![-0.0, single_nan])),
        None,
    );
    let mut request = input("SELECT $1 AS n");
    request.params_ipc = Some(parameter(Arc::new(list)));
    let (batches, _) = query(&mut client, request).await;
    let batch = &batches[0];
    assert_eq!(
        batch.schema_ref().field(0).data_type(),
        &DataType::List(item)
    );
    let values = batch.column(0).as_list::<i32>().value(0);
    let values = values.as_primitive::<Float32Type>();
    assert_eq!(values.value(0).to_bits(), (-0.0_f32).to_bits());
    assert_eq!(values.value(1).to_bits(), single_nan.to_bits());

    let item = Arc::new(Field::new("$data$", DataType::Float32, true));
    for track in [false, true] {
        for (components, null_list) in [(vec![Some(-0.0), None], false), (vec![], false), (vec![], true)] {
            let list = ListArray::new(
                Arc::clone(&item),
                OffsetBuffer::new(ScalarBuffer::from(vec![0, components.len() as i32])),
                Arc::new(Float32Array::from(components.clone())),
                null_list.then(|| arrow_buffer::NullBuffer::new_null(1)),
            );
            let mut request = input("SELECT $1 AS n");
            request.track = track;
            request.params_ipc = Some(parameter(Arc::new(list)));
            let (batches, trailer) = query(&mut client, request).await;
            let batch = &batches[0];
            assert_eq!(trailer.claim.is_some(), track);
            assert_eq!(batch.schema_ref().field(0).data_type(), &DataType::List(Arc::clone(&item)));
            let list = batch.column(0).as_list::<i32>();
            assert_eq!(list.is_null(0), null_list);
            assert_eq!(list.value(0).as_primitive::<Float32Type>().iter().map(|value| value.map(f32::to_bits)).collect::<Vec<_>>(),
                components.iter().map(|value| value.map(f32::to_bits)).collect::<Vec<_>>());
        }
    }

    let mut request = input("SELECT 10::BIGINT / $1 AS n");
    request.params_ipc = Some(parameter(Arc::new(UInt64Array::from(vec![u64::MAX]))));
    assert_eq!(ints(&query(&mut client, request).await.0), [-10]);

    for values in [
        Arc::new(Int64Array::from(vec![0])) as ArrayRef,
        Arc::new(Float64Array::from(vec![-0.0])) as ArrayRef,
    ] {
        let mut request = input("SELECT 10::BIGINT / $1 AS n");
        request.params_ipc = Some(parameter(values));
        let status = get::<_, v1::QueryTrailer>(&mut client, request)
            .await
            .unwrap_err();
        let detail = error(
            status,
            v1::AnomalyCategory::Incorrect,
            "rtdb/invalid-request",
        );
        assert_eq!(detail.message, "data exception - division by zero");
    }

    let uri = rtdb_columnar::to_field(
        "address",
        &rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Uri),
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("divisor", DataType::Int64, false),
        uri,
    ]));
    let invalid_uri = "1:bad-scheme";
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(StringArray::from(vec![invalid_uri])),
        ],
    )
    .unwrap();
    for track in [false, true] {
        let mut request = input("SELECT 10::BIGINT / $1 AS n, $2 AS address");
        request.track = track;
        request.params_ipc = Some(
            rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap(),
        );
        let status = get::<_, v1::QueryTrailer>(&mut client, request).await.unwrap_err();
        let detail = error(status, v1::AnomalyCategory::Incorrect, "rtdb/invalid-request");
        assert_eq!(detail.message, "Illegal scheme name");
    }
    running.stop().await;
}

#[tokio::test]
async fn query_parameter_binding_tracks_the_same_row_as_scalar_binding() {
    use arrow_array::UInt64Array;
    use rtdb_types::{TableRef, rtdb_v1::{Claim, ClaimRegion}};

    let running = Running::start(Some("secret"), FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, Some("xtdb:secret")).await;
    client.update("INSERT INTO bound_claim_rows (_id, n) VALUES (-1, 10), (1, 20)", None).await;
    let mut bound = input("SELECT n FROM bound_claim_rows WHERE _id = $1");
    bound.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
    bound.track = true;
    let parameters = |field: Field| {
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])),
            vec![Arc::new(UInt64Array::from(vec![u64::MAX]))]).unwrap();
        rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap()
    };
    let field = Field::new("id", DataType::UInt64, false);
    bound.params_ipc = Some(parameters(field.clone().with_metadata([("client".into(), "scalar".into())].into())));
    let (rows, expected) = query(&mut client, bound.clone()).await;
    assert_eq!(ints(&rows), [10]);

    bound.source.as_mut().unwrap().at = Some(v1::At { selection: expected.basis.clone().map(Selection::Exactly) });
    bound.params_ipc = Some(parameters(field));
    let (rows, actual) = query(&mut client, bound.clone()).await;
    assert_eq!(ints(&rows), [10]);
    assert_eq!(actual.basis, expected.basis);
    assert_eq!(actual.claim, expected.claim);
    let database = running.node.catalog().database("xtdb").unwrap();
    let authority = database.token_authority().await.unwrap();
    let evidence = authority.open_claim(&Claim::from_bytes(actual.claim.unwrap().value)).await.unwrap();
    assert_eq!(evidence.footprint.regions().unwrap(), &[ClaimRegion::Row {
        table: TableRef::new("public", "bound_claim_rows"),
        iid: database.snapshot().iids(&TableRef::new("public", "bound_claim_rows")).of(&EntityId::Integer(-1)),
    }].into_iter().collect());

    client.headers.remove("cookie");
    client.headers.insert("authorization", "Bearer unknown-session".parse().unwrap());
    let refusal = get::<_, v1::QueryTrailer>(&mut client, bound).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Unauthenticated);
    assert_eq!(error(refusal, v1::AnomalyCategory::Forbidden, "rtdb/forbidden").message, "unknown session");
    running.stop().await;
}

#[tokio::test]
async fn tracked_query_retains_mixed_integer_list_parameters_without_changing_claims() {
    use arrow_array::{Array, Int64Array, ListArray, UInt64Array};
    use arrow_buffer::OffsetBuffer;

    let running = Running::start(Some("secret"), FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, Some("xtdb:secret")).await;
    client.update("INSERT INTO mixed_claim_rows (_id, n) VALUES (-1, 10), (1, 20)", None).await;
    let mut request = input("SELECT n, CAST(ARRAY_LENGTH($2, 1) AS BIGINT) AS len FROM mixed_claim_rows WHERE _id = $1");
    request.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
    request.track = true;
    let parameters = |annotate| {
        let child = Arc::new(Field::new("$data$", DataType::Int64, false));
        let list = ListArray::new(child, OffsetBuffer::new(vec![0, 2].into()), Arc::new(Int64Array::from(vec![7, 9])), None);
        let mut list_field = Field::new("items", list.data_type().clone(), false);
        if annotate { list_field = list_field.with_metadata([("client".into(), "scalar".into())].into()); }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false), list_field])),
            vec![Arc::new(UInt64Array::from(vec![u64::MAX])), Arc::new(list)]).unwrap();
        rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap()
    };
    request.params_ipc = Some(parameters(true));
    let (rows, expected) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [10]);
    assert_eq!(integer(&rows[0], 1, 0), 2);
    request.source.as_mut().unwrap().at = Some(v1::At { selection: expected.basis.clone().map(Selection::Exactly) });
    request.params_ipc = Some(parameters(false));
    let (rows, actual) = query(&mut client, request).await;
    assert_eq!(ints(&rows), [10]);
    assert_eq!(integer(&rows[0], 1, 0), 2);
    assert_eq!(actual.basis, expected.basis);
    assert_eq!(actual.claim, expected.claim);
    running.stop().await;
}

#[tokio::test]
async fn tracked_query_keeps_plain_byte_arguments_with_client_annotations() {
    use arrow_array::{BinaryArray, StringArray};

    let running = Running::start(Some("secret"), FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, Some("xtdb:secret")).await;
    client.update("INSERT INTO byte_claim_rows (_id, n) VALUES ('left', 10), ('right', 20)", None).await;
    let payload = &b"\0\xfe\xff"[..];
    let parameters = |annotate| {
        let fields = [("id", DataType::Utf8), ("payload", DataType::Binary)].map(|(name, data_type)| {
            let field = Field::new(name, data_type, false);
            if annotate { field.with_metadata([("client".into(), "annotation".into())].into()) }
            else { field }
        });
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())),
            vec![Arc::new(StringArray::from(vec!["left"])), Arc::new(BinaryArray::from(vec![payload]))]).unwrap();
        rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap()
    };
    let mut request = input("SELECT n, $2 AS payload FROM byte_claim_rows WHERE _id = $1");
    request.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
    request.track = true;
    request.params_ipc = Some(parameters(false));
    let (reference, reference_trailer) = query(&mut client, request.clone()).await;
    assert!(reference_trailer.claim.is_some());

    request.source.as_mut().unwrap().at = Some(v1::At { selection: reference_trailer.basis.clone().map(Selection::Exactly) });
    request.params_ipc = Some(parameters(true));
    let (actual, trailer) = query(&mut client, request).await;
    assert_eq!(ints(&actual), [10]);
    assert_eq!(actual[0].schema_ref(), reference[0].schema_ref());
    assert_eq!(actual[0].column(1).as_any().downcast_ref::<BinaryArray>().unwrap().value(0), payload);
    assert_eq!(trailer.basis, reference_trailer.basis);
    assert_eq!(trailer.claim, reference_trailer.claim);
    running.stop().await;
}

#[tokio::test]
async fn scalar_run_query_conversion_preserves_rows_and_tracked_claims() {
    use arrow_array::{Array, Int32Array, Int64Array, RunArray, types::Int32Type};

    let running = Running::start(Some("secret"), FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, Some("xtdb:secret")).await;
    client.update("INSERT INTO run_claim_rows (_id, n) VALUES (-1, 10), (1, 20)", None).await;
    let sql = "SELECT n, CAST($2 AS BIGINT) AS bound_value FROM run_claim_rows WHERE _id = $1";
    let parameters = |annotate| {
        let run = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1]), &Int64Array::from(vec![7])).unwrap();
        let mut field = Field::new("bound", run.data_type().clone(), false);
        if annotate {
            field = field.with_metadata([("client".into(), "scalar".into())].into());
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), field])),
            vec![Arc::new(Int64Array::from(vec![-1])), Arc::new(run)]).unwrap();
        rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap()
    };
    for track in [false, true] {
        let mut request = input(sql);
        request.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
        request.track = track;
        request.params_ipc = Some(parameters(true));
        let (expected_rows, expected) = query(&mut client, request.clone()).await;
        assert_eq!(ints(&expected_rows), [10]);
        assert_eq!(integer(&expected_rows[0], 1, 0), 7);

        request.source.as_mut().unwrap().at = Some(v1::At { selection: expected.basis.clone().map(Selection::Exactly) });
        request.params_ipc = Some(parameters(false));
        let (rows, actual) = query(&mut client, request).await;
        assert_eq!(ints(&rows), [10]);
        assert_eq!(integer(&rows[0], 1, 0), 7);
        assert_eq!(rows[0].schema_ref(), expected_rows[0].schema_ref());
        assert_eq!(actual.basis, expected.basis);
        assert_eq!(actual.claim, expected.claim);
    }
    running.stop().await;
}

#[tokio::test]
async fn all_byte_run_query_bindings_preserve_the_scalar_result_and_claim() {
    use arrow_array::{Array, BinaryArray, Int32Array, RunArray, StringArray, types::Int32Type};
    use rtdb_types::Value;

    let running = Running::start(Some("secret"), FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, Some("xtdb:secret")).await;
    const UUID: &str = "aa353fc0-ba11-4e1c-a7b7-4bcd7cb8f3f6";
    client.update(
        &format!("INSERT INTO byte_run_claim_rows (_id, n) VALUES ('left', 10), ('right', 20), (UUID '{UUID}', 30)"),
        None,
    ).await;

    let payload = &b"\0\xfe\xff"[..];
    let parameters = |id, include_payload, annotate| {
        let run_end = Int32Array::from(vec![1]);
        let id = RunArray::<Int32Type>::try_new(&run_end, &StringArray::from(vec![id])).unwrap();
        let mut id_field = Field::new("id", id.data_type().clone(), false);
        if annotate {
            id_field = id_field.with_metadata([("client".into(), "scalar".into())].into());
        }
        let mut fields = vec![id_field];
        let mut arrays = vec![Arc::new(id) as arrow_array::ArrayRef];
        if include_payload {
            let run = RunArray::<Int32Type>::try_new(&run_end, &BinaryArray::from(vec![payload])).unwrap();
            fields.push(Field::new("payload", run.data_type().clone(), false));
            arrays.push(Arc::new(run));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap()
    };
    for (sql, id, n, include_payload) in [
        ("SELECT n FROM byte_run_claim_rows WHERE _id = $1", "left", 10, false),
        ("SELECT n, $2 AS payload FROM byte_run_claim_rows WHERE _id = $1", "left", 10, true),
        ("SELECT n FROM byte_run_claim_rows WHERE _id = CAST($1 AS UUID)", UUID, 30, false),
    ] {
        for track in [false, true] {
            let mut request = input(sql);
            request.track = track;
            request.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
            request.params_ipc = Some(parameters(id, include_payload, true));
            let (expected_rows, expected) = query(&mut client, request.clone()).await;
            assert_eq!(ints(&expected_rows), [n]);
            assert_eq!(expected.claim.is_some(), track);

            request.source.as_mut().unwrap().at = Some(v1::At { selection: expected.basis.clone().map(Selection::Exactly) });
            request.params_ipc = Some(parameters(id, include_payload, false));
            let (rows, actual) = query(&mut client, request).await;
            assert_eq!(ints(&rows), [n]);
            assert_eq!(rows[0].schema_ref(), expected_rows[0].schema_ref());
            if include_payload {
                let read = |batch: &RecordBatch| {
                    rtdb_columnar::read_value(batch.schema_ref().field(1), batch.column(1).as_ref(), 0).unwrap()
                };
                assert_eq!(read(&rows[0]), Value::Binary(payload.to_vec()));
                assert_eq!(read(&rows[0]), read(&expected_rows[0]));
            }
            assert_eq!(actual.basis, expected.basis);
            assert_eq!(actual.claim, expected.claim);
        }
    }
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_capabilities_paging_and_stable_errors() {
    let running = Running::start(None, FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    let reply = client
        .action("rtdb.v1.Capabilities", Bytes::new())
        .await
        .unwrap();
    let caps = v1::CapabilitiesResponse::decode(reply[0].body.clone()).unwrap();
    assert_eq!(caps.api, "rtdb.v1");
    assert!(caps.features.iter().any(|feature| feature == "query.track"));
    assert!(caps.features.iter().any(|feature| feature == "changes.progress-only"));
    assert!(caps.features.iter().any(|feature| feature == "changes.images.stream-v1"));
    assert_eq!(caps.limits.unwrap().min_key_bytes, 16);
    client
        .update(
            "INSERT INTO wire_rows (_id, n) VALUES (1, 10), (2, 20), (3, 30)",
            None,
        )
        .await;
    let mut request = input("SELECT n FROM wire_rows ORDER BY _id");
    request.track = true;
    request.page = Some(v1::Page {
        limit: 2,
        after: vec![],
    });
    request.source.as_mut().unwrap().at = Some(v1::At {
        selection: Some(Selection::Linearizable(())),
    });
    let (rows, first) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [10, 20]);
    assert!(first.claim.is_some());
    client
        .update("UPDATE wire_rows SET n = 300 WHERE _id = 3", None)
        .await;
    request.page.as_mut().unwrap().after = first.next.unwrap();
    let mut other_session = Client::connect(&running.server, None).await;
    let (rows, second) = query(&mut other_session, request.clone()).await;
    assert_eq!(ints(&rows), [30]);
    assert_eq!(first.basis, second.basis);
    assert_eq!(first.claim, second.claim);
    assert!(second.next.is_none());

    let mut exact = input("SELECT n FROM wire_rows WHERE _id = 3");
    exact.source.as_mut().unwrap().at = Some(v1::At {
        selection: Some(Selection::Exactly(first.basis.clone().unwrap())),
    });
    assert_eq!(ints(&query(&mut client, exact.clone()).await.0), [30]);
    exact.source.as_mut().unwrap().at = Some(v1::At {
        selection: Some(Selection::AtLeast(first.basis.unwrap())),
    });
    assert_eq!(ints(&query(&mut client, exact.clone()).await.0), [300]);
    exact.source.as_mut().unwrap().at = Some(v1::At {
        selection: Some(Selection::AsOfMicros(first.system_time_micros)),
    });
    assert_eq!(ints(&query(&mut client, exact).await.0), [30]);

    request.page.as_mut().unwrap().after[8] ^= 1;
    let status = get::<_, v1::QueryTrailer>(&mut client, request)
        .await
        .unwrap_err();
    error(status, v1::AnomalyCategory::NotFound, "rtdb/cursor-expired");

    let mut branch = input("SELECT 1");
    branch.source.as_mut().unwrap().branch = "feature".into();
    let status = get::<_, v1::QueryTrailer>(&mut client, branch)
        .await
        .unwrap_err();
    error(status, v1::AnomalyCategory::Unsupported, "rtdb/branches-retired");
    let mut layer = input("SELECT 1");
    layer.source.as_mut().unwrap().layer = v1::Layer::Local as i32;
    let status = get::<_, v1::QueryTrailer>(&mut client, layer)
        .await
        .unwrap_err();
    error(status, v1::AnomalyCategory::Unsupported, "rtdb/branches-retired");
    let status = get::<_, v1::QueryTrailer>(&mut client, input("DELETE FROM wire_rows"))
        .await
        .unwrap_err();
    error(
        status,
        v1::AnomalyCategory::Incorrect,
        "rtdb/invalid-request",
    );
    let status = client
        .action("rtdb.v1.TxStatus", Bytes::new())
        .await
        .unwrap_err();
    error(
        status,
        v1::AnomalyCategory::Incorrect,
        "rtdb/invalid-request",
    );
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_tokens_survive_database_and_flight_restart() {
    use rtdb_format::database::proto::{DatabaseConfig, LocalLog, LocalStorage, database_config};
    use rtdb_types::{EntityId, TableRef, rtdb_v1::{Claim, ClaimRegion}};

    let root = tempfile::tempdir().unwrap();
    let keys: Arc<dyn rtdb_crypt::KeyService> = Arc::new(rtdb_crypt::LocalKeyService::default());
    let resources = || {
        let keys = Arc::clone(&keys);
        Some(Box::new(move |clock: Arc<dyn Clock>| {
            Arc::new(fixture_resources(clock).with_key_service(keys)) as Arc<dyn rtdb_node::ResourceFactory>
        }) as FixtureResources)
    };
    let options = || NodeOptions {
        membership: Membership::Durable {
            primary: DatabaseConfig {
                log: Some(database_config::Log::LocalLog(LocalLog {
                    path: Some(root.path().join("log").to_string_lossy().into()), ..Default::default()
                })),
                storage: Some(database_config::Storage::LocalStorage(LocalStorage {
                    path: Some(root.path().join("objects").to_string_lossy().into()), ..Default::default()
                })),
                ..Default::default()
            },
            skipped: Default::default(),
        },
        ..Default::default()
    };
    let mut request = input("SELECT n FROM wire_rows WHERE _id = 1 OR _id = 2 ORDER BY _id");
    // The Flight SQL update acknowledgement does not select an applied v1 cut.
    request.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
    request.track = true;
    request.page = Some(v1::Page { limit: 1, after: Vec::new() });

    let first = {
        let running = Running::start_with_clocked_resources(None, FlightConfig::default(), &[], None, options(), resources()).await;
        let mut client = Client::connect(&running.server, None).await;
        client.update("INSERT INTO wire_rows (_id, n) VALUES (1, 10), (2, 20), (3, 30)", None).await;
        let (rows, first) = query(&mut client, request.clone()).await;
        assert_eq!(ints(&rows), [10]);
        let database = running.node.catalog().database("xtdb").unwrap();
        let authority = database.token_authority().await.unwrap();
        let claim = Claim::from_bytes(first.claim.clone().unwrap().value);
        let opened = authority.open_claim(&claim).await.unwrap();
        let table = TableRef::new("public", "wire_rows");
        assert_eq!(opened.footprint.regions().unwrap(), &[
            ClaimRegion::Row { table: table.clone(), iid: database.snapshot().iids(&table).of(&EntityId::Integer(1)) },
            ClaimRegion::Row { table: table.clone(), iid: database.snapshot().iids(&table).of(&EntityId::Integer(2)) },
        ].into_iter().collect());
        client.update("UPDATE wire_rows SET n = 200 WHERE _id = 2", None).await;
        let latest = v1::QueryRequest { page: None, track: false, ..request.clone() };
        assert_eq!(ints(&query(&mut client, latest).await.0), [10, 200]);
        assert_eq!(database.destroy_retired_token_key(1).await.unwrap_err().code, "rtdb/token-key-destruction");
        running.stop().await;
        first
    };

    request.page.as_mut().unwrap().after = first.next.clone().unwrap();
    let rerouted = Running::start_with_clocked_resources(None, FlightConfig::default(), &[], None, options(), resources()).await;
    let mut client = Client::connect(&rerouted.server, None).await;
    let (rows, second) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [20]);
    assert_eq!(first.basis, second.basis);
    assert!(second.next.is_none());
    let database = rerouted.node.catalog().database("xtdb").unwrap();
    let authority = database.token_authority().await.unwrap();
    let before = Claim::from_bytes(first.claim.unwrap().value);
    let after = Claim::from_bytes(second.claim.unwrap().value);
    assert_eq!(before, after);
    assert_eq!(authority.open_claim(&before).await.unwrap().scope.branch, "main");
    rerouted.stop().await;

    let foreign = Running::start(None, FlightConfig::default()).await;
    let mut client = Client::connect(&foreign.server, None).await;
    let status = get::<_, v1::QueryTrailer>(&mut client, request).await.unwrap_err();
    error(status, v1::AnomalyCategory::NotFound, "rtdb/cursor-expired");
    foreign.stop().await;
}

#[tokio::test]
async fn rtdb_v1_sql_parameters_search_nearest_and_history() {
    let running = Running::start(None, FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client.update("INSERT INTO wire_docs (_id, body, embedding) VALUES (1, 'red invoice', ARRAY[1.0, 0.0]), (2, 'blue receipts', ARRAY[0.0, 1.0])", None).await;
    client
        .update(
            "UPDATE wire_docs SET body = 'paid invoice' WHERE _id = 1",
            None,
        )
        .await;
    let mut search = input(
        "SELECT _id FROM wire_docs WHERE MATCH(body, $1) ORDER BY SEARCH_SCORE(body, $1) DESC, _id",
    );
    let parameters = RecordBatch::try_from_iter([(
        "query",
        Arc::new(StringArray::from(vec!["invoice"])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    search.params_ipc = Some(
        rtdb_format::ipc::write_stream(parameters.schema().as_ref(), &[parameters.clone()])
            .unwrap(),
    );
    assert_eq!(ints(&query(&mut client, search.clone()).await.0), [1]);
    search.sql = "SELECT _id FROM RTDB_SEARCH(wire_docs, body, $1)".into();
    assert_eq!(ints(&query(&mut client, search).await.0), [1]);
    let nearest = input(
        "SELECT _id FROM wire_docs ORDER BY COSINE_DISTANCE(embedding, ARRAY[0.0, 1.0]), _id LIMIT 1",
    );
    assert_eq!(ints(&query(&mut client, nearest).await.0), [2]);
    let nearest = input("SELECT _id FROM RTDB_NEAREST(wire_docs, embedding, ARRAY[0.0, 1.0], 1)");
    assert_eq!(ints(&query(&mut client, nearest).await.0), [2]);
    let stemmed = input("SELECT _id FROM wire_docs WHERE MATCH(body, 'receipt', 'english') ORDER BY _id");
    assert_eq!(ints(&query(&mut client, stemmed).await.0), [2]);
    let unstemmed = input("SELECT _id FROM wire_docs WHERE MATCH(body, 'receipt') ORDER BY _id");
    assert!(ints(&query(&mut client, unstemmed).await.0).is_empty());
    let stemmed = input("SELECT _id FROM RTDB_SEARCH(wire_docs, body, 'receipt', 'english')");
    assert_eq!(ints(&query(&mut client, stemmed).await.0), [2]);
    let hybrid = input("SELECT _id FROM RTDB_HYBRID(wire_docs, body, 'invoice', embedding, ARRAY[0.0, 1.0], 2, 2)");
    assert_eq!(ints(&query(&mut client, hybrid).await.0), [1, 2]);
    let history =
        input("SELECT _id FROM wire_docs FOR ALL SYSTEM_TIME WHERE _id = 1 ORDER BY _system_from");
    assert_eq!(ints(&query(&mut client, history).await.0), [1, 1]);
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_changes_whole_groups_images_wait_and_expiry() {
    use arrow_array::BinaryArray;
    let running = Running::start(None, FlightConfig::default()).await;
    let mut reader = Client::connect(&running.server, None).await;
    let mut writer = Client::connect(&running.server, None).await;
    writer
        .update("INSERT INTO wire_changes (_id, n) VALUES (1, 10)", None)
        .await;
    let start = query(&mut reader, input("SELECT n FROM wire_changes"))
        .await
        .1;
    let request = v1::ChangesRequest {
        branch: "main".into(),
        tables: vec!["wire_changes".into()],
        after: start.basis.clone(),
        images: v1::Images::Both as i32,
        limit: 1,
        wait_millis: Some(2_000),
        ..Default::default()
    };
    let wait = async {
        get::<_, v1::ChangesTrailer>(&mut reader, request.clone())
            .await
            .unwrap()
    };
    let write = async {
        tokio::time::sleep(Duration::from_millis(25)).await;
        writer
            .update("UPDATE wire_changes SET n = 20 WHERE _id = 1", None)
            .await;
    };
    let ((rows, page), ()) = tokio::join!(wait, write);
    assert!(page.complete);
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    for column in [3, 4, 5] {
        let payloads = rows
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                column.iter().flatten()
            })
            .collect::<Vec<_>>();
        assert_eq!(payloads.len(), if column == 3 { 2 } else { 1 });
        for payload in payloads {
            assert!(
                StreamReader::try_new(payload, None)
                    .unwrap()
                    .next()
                    .unwrap()
                    .is_ok()
            );
        }
    }
    let mut shared_request = request.clone();
    shared_request.until = page.through.clone();
    shared_request.wait_millis = None;
    reader.headers.insert(CHANGE_IMAGE_HEADER, "stream-v1".parse().unwrap());
    let (shared, shared_page, headers) =
        get_response::<_, v1::ChangesTrailer>(&mut reader, shared_request).await.unwrap();
    assert_eq!(headers.get(CHANGE_IMAGE_HEADER).unwrap(), "stream-v1");
    assert_eq!(shared, rows);
    assert_eq!(shared_page, page);
    reader.headers.remove(CHANGE_IMAGE_HEADER);

    let mut request = request;
    request.after = page.through;
    request.after.as_mut().unwrap().value[0] ^= 1;
    let status = get::<_, v1::ChangesTrailer>(&mut reader, request.clone())
        .await
        .unwrap_err();
    error(status, v1::AnomalyCategory::NotFound, "rtdb/cursor-expired");
    let database = running.node.catalog().database("xtdb").unwrap();
    database.flush().await.unwrap();
    running
        .node
        .sync_all(
            Duration::from_secs(10),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    request.after = start.basis;
    let status = get::<_, v1::ChangesTrailer>(&mut reader, request)
        .await
        .unwrap_err();
    error(status, v1::AnomalyCategory::NotFound, "rtdb/cursor-expired");
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_changes_packs_rows_and_progress_covers_the_same_groups() {
    use arrow_array::{Array, cast::AsArray, types::TimestampMicrosecondType};
    use rtdb_types::rtdb_v1::Basis;

    let running = Running::start(None, FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, None).await;
    client
        .update("INSERT INTO wire_a (_id, n) VALUES (0, 0)", None)
        .await;
    client
        .update("INSERT INTO wire_z (_id, n) VALUES (0, 0)", None)
        .await;
    let (_, current) = query(&mut client, input("SELECT 1")).await;
    let (empty, start) = query(&mut client, input("SELECT 1 LIMIT 0")).await;
    assert_eq!(empty.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    assert_eq!(current.basis, start.basis);

    let tx = client.begin().await;
    client
        .update(
            "INSERT INTO wire_a (_id, n) VALUES (1, 10), (2, 20)",
            Some(tx.clone()),
        )
        .await;
    client
        .update(
            "INSERT INTO wire_z (_id, n) VALUES (1, 30)",
            Some(tx.clone()),
        )
        .await;
    client.end(tx, true).await.unwrap();
    let (_, earlier) = query(&mut client, input("SELECT 1 LIMIT 0")).await;
    client
        .update("INSERT INTO wire_a (_id, n) VALUES (3, 40), (4, 50)", None)
        .await;
    let (_, later) = query(&mut client, input("SELECT 1 LIMIT 0")).await;

    for (order, expected_time, row_counts, table_names) in [
        (
            v1::Order::Ascending,
            earlier.system_time_micros,
            &[2, 1][..],
            &["public.wire_a", "public.wire_z"][..],
        ),
        (
            v1::Order::Descending,
            later.system_time_micros,
            &[2][..],
            &["public.wire_a"][..],
        ),
    ] {
        let mut request = v1::ChangesRequest {
            branch: "main".into(),
            tables: vec!["wire_z".into(), "wire_a".into()],
            after: start.basis.clone(),
            until: later.basis.clone(),
            order: order as i32,
            images: v1::Images::Both as i32,
            limit: 1,
            ..Default::default()
        };
        let (rows, images, headers) =
            get_response::<_, v1::ChangesTrailer>(&mut client, request.clone()).await.unwrap();
        assert!(headers.get(CHANGE_IMAGE_HEADER).is_none());
        assert_eq!(
            rows.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            row_counts,
        );
        for (batch, table) in rows.iter().zip(table_names) {
            let times = batch.column(1).as_primitive::<TimestampMicrosecondType>();
            let keys = batch.column(3).as_binary::<i32>();
            let before = batch.column(4).as_binary::<i32>();
            let after = batch.column(5).as_binary::<i32>();
            for row in 0..batch.num_rows() {
                assert_eq!(batch.column(0).as_string::<i32>().value(row), *table);
                assert_eq!(times.value(row), expected_time);
                assert!(batch.column(2).as_boolean().value(row));
                assert!(keys.is_valid(row) && after.is_valid(row) && before.is_null(row));
                let key = StreamReader::try_new(keys.value(row), None)
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap();
                let after = StreamReader::try_new(after.value(row), None)
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap();
                assert_eq!(key.num_rows(), 1);
                assert_eq!(after.num_rows(), 1);
                assert_eq!(
                    key.column(0).as_ref(),
                    after.column_by_name("_id").unwrap().as_ref()
                );
            }
        }
        assert!(!images.complete);
        let expected_through = match order {
            v1::Order::Ascending => earlier.basis.clone().unwrap(),
            v1::Order::Descending => {
                let basis = Basis::from_bytes(&later.basis.as_ref().unwrap().value).unwrap();
                v1::Basis {
                    value: Basis::new(basis.incarnation(), basis.position() - 1)
                        .to_bytes()
                        .to_vec(),
                }
            }
        };
        assert_eq!(images.through, Some(expected_through));

        client.headers.insert(CHANGE_IMAGE_HEADER, "stream-v1".parse().unwrap());
        let (shared, shared_trailer, headers) =
            get_response::<_, v1::ChangesTrailer>(&mut client, request.clone()).await.unwrap();
        assert_eq!(headers.get(CHANGE_IMAGE_HEADER).unwrap(), "stream-v1");
        assert_eq!(shared_trailer, images);
        assert_eq!(shared.len(), rows.len());
        for (ordinary, shared) in rows.iter().zip(&shared) {
            assert_eq!(shared.schema(), ordinary.schema());
            assert_eq!(&shared.columns()[..3], &ordinary.columns()[..3]);
            for column in [3, 4, 5] {
                let ordinary = ordinary.column(column).as_binary::<i32>();
                let shared = shared.column(column).as_binary::<i32>();
                assert!(shared.iter().skip(1).all(|cell| cell.is_none()));
                let decoded = match shared.iter().next().flatten() {
                    Some(stream) => StreamReader::try_new(stream, None)
                        .unwrap()
                        .collect::<std::result::Result<Vec<_>, _>>()
                        .unwrap(),
                    None => Vec::new(),
                };
                let expected = ordinary
                    .iter()
                    .flatten()
                    .map(|cell| StreamReader::try_new(cell, None).unwrap().next().unwrap().unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(decoded, expected);
            }
        }

        client.headers.insert(CHANGE_IMAGE_HEADER, "future".parse().unwrap());
        let (unknown, unknown_trailer, headers) =
            get_response::<_, v1::ChangesTrailer>(&mut client, request.clone()).await.unwrap();
        assert!(headers.get(CHANGE_IMAGE_HEADER).is_none());
        assert_eq!(unknown, rows);
        assert_eq!(unknown_trailer, images);

        request.images = v1::Images::None as i32;
        client.headers.insert(CHANGE_IMAGE_HEADER, "stream-v1".parse().unwrap());
        let (_, ordinary, headers) =
            get_response::<_, v1::ChangesTrailer>(&mut client, request.clone()).await.unwrap();
        assert!(headers.get(CHANGE_IMAGE_HEADER).is_none());
        assert_eq!(ordinary, images);
        request.progress_only = true;
        let (rows, progress, headers) =
            get_response::<_, v1::ChangesTrailer>(&mut client, request.clone()).await.unwrap();
        assert!(headers.get(CHANGE_IMAGE_HEADER).is_none());
        assert!(rows.is_empty());
        assert_eq!(progress, ordinary);
        client.headers.remove(CHANGE_IMAGE_HEADER);

        request.images = v1::Images::Keys as i32;
        let status = get::<_, v1::ChangesTrailer>(&mut client, request)
            .await
            .unwrap_err();
        error(
            status,
            v1::AnomalyCategory::Incorrect,
            "rtdb/invalid-request",
        );
    }

    let mut request = v1::ChangesRequest {
        branch: "main".into(),
        tables: vec!["wire_a".into()],
        after: start.basis,
        limit: 1,
        wait_millis: Some(30_000),
        progress_only: true,
        ..Default::default()
    };
    let (rows, observed) = tokio::time::timeout(
        Duration::from_secs(10),
        get::<_, v1::ChangesTrailer>(&mut client, request.clone()),
    )
    .await
    .expect("a matching group completes the wait")
    .unwrap();
    assert!(rows.is_empty());
    assert_eq!(observed.through, earlier.basis);
    assert!(!observed.complete);

    request.after = later.basis.clone();
    request.wait_millis = Some(10);
    let (rows, timeout) = get::<_, v1::ChangesTrailer>(&mut client, request)
        .await
        .unwrap();
    assert!(rows.is_empty());
    assert_eq!(timeout.through, later.basis);
    assert!(timeout.complete);
    running.stop().await;
}

#[tokio::test]
#[ignore = "requires a running Flight endpoint"]
async fn rtdb_v1_remote_consumer() {
    let endpoint = std::env::var("RTDB_CONFORMANCE_ENDPOINT").expect("conformance endpoint");
    let transport = Channel::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = Client {
        client: FlightServiceClient::new(transport),
        headers: MetadataMap::new(),
    };
    if let Ok(database) = std::env::var("RTDB_CONFORMANCE_DATABASE") {
        client
            .headers
            .insert("x-xtdb-database", database.parse().unwrap());
    }
    if let Ok(token) = std::env::var("RTDB_CONFORMANCE_AUTHORIZATION") {
        client
            .headers
            .insert("authorization", token.parse().unwrap());
    }
    let reply = client
        .action("rtdb.v1.Capabilities", Bytes::new())
        .await
        .unwrap();
    assert_eq!(
        v1::CapabilitiesResponse::decode(reply[0].body.clone())
            .unwrap()
            .api,
        "rtdb.v1"
    );
    let (rows, trailer) = query(&mut client, input("SELECT 42::BIGINT AS value")).await;
    assert_eq!(ints(&rows), [42]);
    assert!(trailer.basis.is_some());
}

struct IndexedFixtureResources {
    native: rtdb_node::NativeResources,
    confirmations: Arc<AtomicI64>,
}

struct FixtureReadIndex(Arc<AtomicI64>);

#[async_trait]
impl rtdb_node::ReplicaReadIndex for FixtureReadIndex {
    async fn confirm(&self) -> Result<rtdb_storage::log::LogOffset> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(rtdb_storage::log::LogOffset(-1))
    }
}

#[async_trait]
impl rtdb_node::ResourceFactory for IndexedFixtureResources {
    fn lineage_secrets(&self) -> rtdb_types::Result<Arc<dyn rtdb_types::LineageSecrets>> { self.native.lineage_secrets() }
    fn validate(
        &self,
        name: &str,
        config: &rtdb_format::database::proto::DatabaseConfig,
    ) -> Result<()> {
        self.native.validate(name, config)
    }
    async fn open_storage(
        &self,
        name: &str,
        config: &rtdb_format::database::proto::DatabaseConfig,
    ) -> Result<rtdb_node::DatabaseStorage> {
        self.native.open_storage(name, config).await
    }
    async fn open_logs(
        &self,
        name: &str,
        config: &rtdb_format::database::proto::DatabaseConfig,
        access: rtdb_node::LogAccess,
        cancellation: tokio_util::sync::CancellationToken,
        storage: &rtdb_node::DatabaseStorage,
    ) -> Result<rtdb_node::OpenedLogs> {
        let mut logs = self
            .native
            .open_logs(name, config, access, cancellation, storage)
            .await?;
        logs.replica_read_index = Some(Box::new(FixtureReadIndex(self.confirmations.clone())));
        Ok(logs)
    }
    async fn close(&self) -> Result<()> {
        self.native.close().await
    }
}

#[tokio::test]
async fn rtdb_v1_placed_attachment_uses_the_replica_read_index() {
    let confirmations = Arc::new(AtomicI64::new(0));
    let resources = IndexedFixtureResources {
        native: Default::default(),
        confirmations: confirmations.clone(),
    };
    let options = NodeOptions {
        read_only: true,
        ..Default::default()
    };
    let running = Running::start_with_resources(
        None,
        FlightConfig::default(),
        &["wire-tenant"],
        None,
        options,
        Some(Arc::new(resources)),
    )
    .await;
    let mut client =
        Client::connect_with_database(&running.server, None, Some("wire-tenant")).await;
    let mut request = input("SELECT 42::BIGINT");
    request.source.as_mut().unwrap().at = Some(v1::At {
        selection: Some(Selection::Linearizable(())),
    });
    let (rows, selected) = query(&mut client, request).await;
    assert_eq!(ints(&rows), [42]);
    assert!(selected.basis.is_some());
    assert_eq!(confirmations.load(Ordering::Relaxed), 1);
    running.stop().await;
}

const FIXTURE_INCARNATION: [u8; 16] = [41; 16];

/// A transaction state over an empty head, with the in-memory pool its reads prefetch through.
struct AppliedState {
    state: tokio::sync::Mutex<rtdb_tx::transact::TransactState>,
    storage: Arc<BufferPool>,
}

impl AppliedState {
    fn new() -> Self {
        let store: Arc<dyn rtdb_storage::ObjectStore> = Arc::new(rtdb_storage::MemoryStore::default());
        let head = rtdb_index::head::HeadState::empty(
            rtdb_storage::reclaim::names::legacy_incarnation(uuid::Uuid::from_bytes(FIXTURE_INCARNATION)),
            rtdb_index::fold_meta::FoldMeta::new(FIXTURE_INCARNATION), &store, rtdb_index::catalog::PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)),
            Default::default(), rtdb_types::LineageKeys::for_tests(),
        );
        Self {
            state: tokio::sync::Mutex::new(rtdb_tx::transact::TransactState::new(head, MemoryBudget::new(1 << 27))),
            storage: Arc::new(BufferPool::new(store, 1 << 24)),
        }
    }

    async fn read(&self, head: &rtdb_index::head::HeadState, keys: &std::collections::BTreeSet<rtdb_query::ReadKey>,
        at: rtdb_index::head::Cut) -> Result<rtdb_query::ReadSet> {
        use rtdb_index::catalog::{Limits, UnannouncedBudget};
        let mut admission = UnannouncedBudget::new(Limits { unannounced_bytes: 1 << 24, l0_files_per_table: u32::MAX })?.admit(0, 0)?;
        rtdb_query::prefetch(head, &self.storage, keys, at, &mut admission).await
    }
}

struct AppliedFixture {
    applied: AppliedState,
    tokens: rtdb_crypt::tokens::TokenAuthority,
    memory: Arc<MemoryBudget>,
    admission: std::sync::Mutex<Option<rtdb_tx::transact::ResolvedTransact>>,
    hold_first: std::sync::atomic::AtomicBool,
    waiting: tokio::sync::Notify,
    release: tokio::sync::Notify,
    restore: Option<rtdb_index::fold_meta::RestoreMark>,
}

struct FixtureTokenKeys(rtdb_crypt::tokens::TokenKey);

fn fixture_generation(database: uuid::Uuid, generation: u64) -> rtdb_crypt::ServiceGeneration {
    rtdb_crypt::ServiceGeneration { domain: rtdb_storage::reclaim::names::legacy_incarnation(database), generation }
}

/// A token authority whose one key is generation 0 of `database`'s domain in a volatile key service.
async fn fixture_tokens(database: uuid::Uuid) -> rtdb_crypt::tokens::TokenAuthority {
    let keys: Arc<dyn rtdb_crypt::KeyService> = Arc::new(rtdb_crypt::LocalKeyService::default());
    let generation = fixture_generation(database, 0);
    let key = rtdb_crypt::tokens::TokenKey::create(keys.as_ref(), generation).await.unwrap();
    rtdb_crypt::tokens::TokenAuthority::new(database, keys, generation.domain, Arc::new(FixtureTokenKeys(key)))
}

fn condemn(generation: rtdb_crypt::ServiceGeneration) -> rtdb_crypt::DestructionGrant {
    use rtdb_storage::reclaim::kernel::{
        EdgeSet, Edges, Name, Position, SourcePosition, SourceWatermarks, Src, State, grant, install, release_allocation,
    };
    struct Empty(std::collections::BTreeMap<Src, SourcePosition>);
    impl SourceWatermarks for Empty {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> { None }
    }
    impl Edges for Empty {
        fn catalog(&self, _: std::ops::RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
        fn replica(&self, _: std::ops::RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
        fn source(&self, _: &Src, _: std::ops::RangeInclusive<SourcePosition>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
        fn source_heads(&self) -> Option<&std::collections::BTreeMap<Src, SourcePosition>> { Some(&self.0) }
    }
    let producer = rtdb_types::kernel::Incarnation([99; 32]);
    let name = Name::Key(generation);
    let initial = install(&State::new(generation.domain), 1).unwrap();
    let allocated = initial.allocate_key(initial.require_installed(1).unwrap(), producer, generation.domain, generation.generation)
        .unwrap();
    let released = release_allocation(&allocated, producer, &name).unwrap();
    let (committed, grants) = grant(released.require_installed(1).unwrap(), &Empty(Default::default()), &[name]);
    rtdb_crypt::DestructionGrant::from_committed(&committed, grants.into_iter().next().unwrap()).unwrap()
}

#[async_trait]
impl rtdb_crypt::tokens::TokenKeys for FixtureTokenKeys {
    async fn current(&self) -> Result<rtdb_crypt::tokens::TokenKey> { Ok(self.0.clone()) }

    async fn get(&self, number: u64) -> Result<Option<rtdb_crypt::tokens::TokenKey>> {
        Ok((number == self.0.generation().generation).then(|| self.0.clone()))
    }
}

#[async_trait]
impl rtdb_node::serving::ServingDriver for AppliedFixture {
    fn incarnation(&self) -> [u8; 16] {
        FIXTURE_INCARNATION
    }

    fn token_authority(&self) -> Option<rtdb_crypt::tokens::TokenAuthority> { Some(self.tokens.clone()) }

    fn features(&self) -> &[&str] {
        &[
            "query",
            "query.track",
            "query.page",
            "linearizable",
            "transact",
            "tx-status",
        ]
    }

    async fn query(
        &self,
        source: rtdb_node::serving::QuerySource,
        _track: bool,
        now: Timestamp,
        _: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_node::serving::QueryView> {
        use rtdb_types::rtdb_v1::At;
        let _ = now;
        let head = self.applied.state.lock().await.head().clone();
        let cut = rtdb_node::serving::cut::resolve(&head, &self.applied.storage, source.at).await?;
        Ok(rtdb_node::serving::QueryView {
            custody_groups: Default::default(),
            custody_contributors: None,
            scoped_source_basis: None, label_filter: None, custody_scan: None,
            key_generation: None,
            snapshot: rtdb_node::serving::cut::snapshot(&head, cut, &source.reads).await?,
            cut,
            claim: None,
        })
    }

    async fn transact(
        &self,
        request: rtdb_tx::transact::Transact,
        _: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_tx::transact::Receipt> {
        use rtdb_tx::transact::{Resolved, TransactionRecord};
        if request.key == [1; 16] && self.hold_first.swap(false, std::sync::atomic::Ordering::AcqRel) {
            self.waiting.notify_one();
            self.release.notified().await;
        }
        let claims = self.tokens.verify_claims(request.claims()).await;
        let mut state = self.applied.state.lock().await;
        let cut = state.cut();
        let now = if cut.basis.position() == 0 {
            Timestamp(1)
        } else {
            cut.system_time.next()?
        };
        let mut reads = self.applied.read(state.head(), &state.read_keys(&request, None), cut).await?;
        loop {
            match state.resolve(&request, &reads, cut.basis.position() + 1, now, self.features(), &claims)? {
                Resolved::Answered(receipt) => return Ok(receipt),
                Resolved::NeedReads(more) => {
                    let more = self.applied.read(state.head(), &more, reads.cut()).await?;
                    reads.merge(more)?;
                }
                Resolved::Decided(append, _) => {
                    let record = TransactionRecord::decode(&append.record().encode()?)?;
                    if request.key == [1; 16] {
                        let TransactionRecord::Tx(admitted) = &record else { unreachable!("an admission produces a Tx record"); };
                        *self.admission.lock().unwrap() = Some(admitted.clone());
                    }
                    return Ok(state.apply(append.position(), record)?.unwrap());
                }
            }
        }
    }

    async fn tx_status(
        &self,
        key: &[u8],
        _: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_tx::transact::Receipt> {
        use rtdb_tx::transact::{Lookup, TransactState};
        let state = self.applied.state.lock().await;
        let keys = std::collections::BTreeSet::from([TransactState::receipt_read_key(key, None)]);
        let mut reads = self.applied.read(state.head(), &keys, state.cut()).await?;
        loop {
            match state.tx_status(&reads, key, None)? {
                Lookup::Found(receipt) => return Ok(receipt),
                Lookup::NeedReads(more) => {
                    let more = self.applied.read(state.head(), &more, reads.cut()).await?;
                    reads.merge(more)?;
                }
            }
        }
    }

    async fn changes(
        &self,
        request: rtdb_node::serving::Changes,
        _: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_node::serving::ChangePage> {
        use rtdb_node::serving::{ChangeGroup, ChangeKind, ChangePage, ChangeRow};
        use rtdb_types::{AnomalyCategory, EntityId, TableRef};
        let cut = self.applied.state.lock().await.cut();
        if request.after.is_none() {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb/cursor-expired",
                "History was trimmed",
            ));
        }
        if let (Some(mark), Some(after)) = (self.restore, request.after)
            && mark.position < after.position() && after.position() < mark.at
        {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/feed-restored", "The database was restored before this position"));
        }
        Ok(ChangePage {
            scoped_custody: None,
            groups: vec![ChangeGroup {
                cut,
                restored: self.restore,
                rows: vec![ChangeRow {
                    table: TableRef::new("public", "wire_applied"),
                    id: EntityId::Integer(2),
                    valid: None,
                    kind: ChangeKind::Erased,
                    erased_written_basis: None,
                    before: None,
                    after: None,
                }],
            }],
            through: cut.basis,
            complete: true,
            custody_groups: Default::default(),
            key_generation: None,
        })
    }
}

#[tokio::test]
async fn rtdb_v1_changes_report_a_restore_ahead_of_the_group_above_it_and_refuse_a_resume_inside_what_it_undid() {
    let database = uuid::Uuid::from_bytes(FIXTURE_INCARNATION);
    let tokens = fixture_tokens(database).await;
    let mark = rtdb_index::fold_meta::RestoreMark { position: 1, cap: rtdb_types::Timestamp(5), at: 4 };
    let driver = Arc::new(AppliedFixture {
        applied: AppliedState::new(),
        tokens,
        memory: MemoryBudget::new(1 << 27),
        admission: Default::default(),
        hold_first: std::sync::atomic::AtomicBool::new(false),
        waiting: Default::default(),
        release: Default::default(),
        restore: Some(mark),
    });
    let resources = Arc::new(AppliedFixtureResources { native: Default::default(), driver, provisioned: None });
    let running = Running::start_with_resources(None, FlightConfig::default(), &[], None, Default::default(), Some(resources)).await;
    let mut client = Client::connect(&running.server, None).await;
    let basis = |position| Some(v1::Basis {
        value: rtdb_types::rtdb_v1::Basis::new(FIXTURE_INCARNATION, position).to_bytes().to_vec(),
    });
    let request = v1::ChangesRequest {
        branch: "main".into(),
        tables: vec!["wire_applied".into()],
        after: basis(0),
        limit: 1,
        ..Default::default()
    };
    let command = Any { type_url: v1::ChangesRequest::type_url(), value: request.encode_to_vec().into() };
    let ticket = client.request(Ticket { ticket: command.encode_to_vec().into() });
    let frames: Vec<FlightData> = client.client.do_get(ticket).await.unwrap().into_inner().try_collect().await.unwrap();
    let restored = frames.iter().position(|frame| frame.data_header.is_empty() && !frame.app_metadata.is_empty()).unwrap();
    assert!(restored < frames.len() - 1, "the discontinuity comes ahead of the trailer");
    assert_eq!(
        v1::ChangesFrame::decode(frames[restored].app_metadata.clone()).unwrap().frame,
        Some(v1::changes_frame::Frame::Restored(v1::ChangesRestored { position: basis(1), cap_micros: 5, at: basis(4) })),
    );
    assert!(frames[restored + 1..frames.len() - 1].iter().any(|frame| !frame.data_body.is_empty()),
        "the group above the restore follows its discontinuity");

    let status = get::<_, v1::ChangesTrailer>(&mut client, v1::ChangesRequest { after: basis(2), ..request })
        .await
        .unwrap_err();
    error(status, v1::AnomalyCategory::Conflict, "rtdb/feed-restored");
    running.stop().await;
}

struct AppliedFixtureResources {
    native: rtdb_node::NativeResources,
    driver: Arc<AppliedFixture>,
    provisioned: Option<Arc<tokio::sync::Mutex<Vec<(String, uuid::Uuid)>>>>,
}

#[async_trait]
impl rtdb_node::ResourceFactory for AppliedFixtureResources {
    fn lineage_secrets(&self) -> rtdb_types::Result<Arc<dyn rtdb_types::LineageSecrets>> { self.native.lineage_secrets() }
    async fn provision_managed_database(
        &self,
        name: &str,
        expected: Option<uuid::Uuid>,
    ) -> Result<(rtdb_format::database::proto::DatabaseConfig, uuid::Uuid)> {
        let provisioned = self.provisioned.as_ref().unwrap();
        let incarnation = expected.unwrap();
        provisioned.lock().await.push((name.into(), incarnation));
        Ok((Default::default(), incarnation))
    }

    fn serving_driver(
        &self,
        _: &str,
        _: &rtdb_format::database::proto::DatabaseConfig,
        _: &tokio_util::sync::CancellationToken,
    ) -> Result<Option<Arc<dyn rtdb_node::serving::ServingDriver>>> {
        Ok(Some(self.driver.clone()))
    }

    fn validate(
        &self,
        name: &str,
        config: &rtdb_format::database::proto::DatabaseConfig,
    ) -> Result<()> {
        self.native.validate(name, config)
    }

    async fn open_storage(
        &self,
        name: &str,
        config: &rtdb_format::database::proto::DatabaseConfig,
    ) -> Result<rtdb_node::DatabaseStorage> {
        self.native.open_storage(name, config).await
    }

    async fn open_logs(
        &self,
        name: &str,
        config: &rtdb_format::database::proto::DatabaseConfig,
        access: rtdb_node::LogAccess,
        cancellation: tokio_util::sync::CancellationToken,
        storage: &rtdb_node::DatabaseStorage,
    ) -> Result<rtdb_node::OpenedLogs> {
        self.native
            .open_logs(name, config, access, cancellation, storage)
            .await
    }

    async fn close(&self) -> Result<()> {
        self.native.close().await
    }
}

fn integer_cell(value: i64) -> v1::Cell {
    scalar_cell(Arc::new(Int64Array::from(vec![value])))
}

fn scalar_cell(value: arrow_array::ArrayRef) -> v1::Cell {
    let batch = RecordBatch::try_from_iter([("value", value)]).unwrap();
    v1::Cell {
        value: Some(v1::cell::Value::ArrowIpc(
            rtdb_format::ipc::write_stream(batch.schema_ref(), &[batch.clone()]).unwrap(),
        )),
    }
}

#[tokio::test]
async fn rtdb_v1_ranks_rows_at_the_native_receipt_basis() {
    let resources = rtdb_node::NativeResources::default().with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret)).with_native_serving_authority(
        "xtdb", rtdb_node::serving::NativeServingAuthority { incarnation: [32; 16], checkpoints: None },
    );
    let running = Running::start_with_resources(
        None, FlightConfig::default(), &[], None, Default::default(), Some(Arc::new(resources)),
    ).await;
    let database = running.node.catalog().database("xtdb").unwrap();
    let mut status = database.watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = Client::connect(&running.server, None).await;
    let geometry = [0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let row = |id, text, vector: [f32; 2]| {
        let embedding = arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Float32Type, _, _>([
            Some(vector.map(Some)),
        ]);
        v1::Row {
            cells: [("_id".into(), integer_cell(id)),
                ("body".into(), scalar_cell(Arc::new(StringArray::from(vec![text])))),
                ("geometry".into(), scalar_cell(Arc::new(arrow_array::BinaryArray::from_vec(vec![geometry.as_slice()])))),
                ("embedding".into(), scalar_cell(Arc::new(embedding)))].into_iter().collect(),
            ..Default::default()
        }
    };
    let put = |key: u8, rows| v1::TransactRequest {
        key: vec![key; 16],
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            branch: "main".into(), table: "public.ranked_rows".into(), rows, if_absent: false,
        })) }],
        ..Default::default()
    };
    let original = transact_wire(&mut client, put(1, vec![row(1, "receipt", [1.0, 0.0]), row(2, "invoice", [0.0, 1.0])])).await.unwrap();
    let later = transact_wire(&mut client, put(2, vec![row(1, "invoice", [0.0, 1.0])])).await.unwrap();
    assert!(matches!(later.outcome, Some(v1::receipt::Outcome::Then(()))));
    for (sql, expected) in [
        ("SELECT _id FROM RTDB_SEARCH(ranked_rows, body, 'receipt')", 1),
        ("SELECT _id FROM RTDB_NEAREST(ranked_rows, embedding, ARRAY[0.0, 1.0], 1)", 2),
    ] {
        let mut request = input(sql);
        request.source.as_mut().unwrap().at = Some(v1::At { selection: original.basis.clone().map(Selection::Exactly) });
        let (rows, trailer) = query(&mut client, request).await;
        assert_eq!(ints(&rows), [expected]);
        assert_eq!(trailer.basis, original.basis);
        assert_eq!(trailer.system_time_micros, original.system_time_micros);
        assert!(trailer.receiver_clock.is_none());
    }
    let mut observed = input("SELECT _id FROM ranked_rows");
    observed.source.as_mut().unwrap().at = Some(v1::At { selection: original.basis.clone().map(Selection::Exactly) });
    observed.observe_receiver_clock = true;
    assert!(get::<_, v1::QueryTrailer>(&mut client, observed).await.is_err(), "a query no longer observes the receiver clock");
    for (text, expected) in [("receipt", vec![1]), ("absent", vec![])] {
        let mut request = input(&format!(
            "SELECT SEARCH_TOKEN_COUNT(body) FROM ranked_rows WHERE MATCH(body, '{text}')"
        ));
        request.source.as_mut().unwrap().at = Some(v1::At { selection: original.basis.clone().map(Selection::Exactly) });
        request.track = true;
        request.require_clear_rank_input = true;
        let (rows, trailer) = query(&mut client, request).await;
        assert_eq!(ints(&rows), expected);
        assert_eq!(trailer.basis, original.basis);
        assert!(!trailer.claim.unwrap().value.is_empty());
    }
    let mut request = input(
        "WITH staged AS (
             SELECT _id, embedding FROM (VALUES (2, ARRAY[CAST(0 AS REAL), CAST(0 AS REAL)]),
                    (3, ARRAY[CAST(1 AS REAL), CAST(0 AS REAL)])) AS staged_rows(_id, embedding)
         ), MATERIALIZED candidates AS (
             SELECT _id, embedding FROM ranked_rows
             WHERE _id NOT IN (SELECT _id FROM staged)
             UNION ALL SELECT _id, embedding FROM staged LIMIT 4
         ), MATERIALIZED scores AS (
             SELECT _id, COSINE_DISTANCE_F32(embedding, $1) AS distance FROM candidates
         ), totals AS (
             SELECT RANK_ADMITTED_COUNT(COUNT(*), 3) AS admitted, COUNT(distance) AS total FROM scores
         ), hits AS (
             SELECT _id, distance FROM scores WHERE distance IS NOT NULL
             ORDER BY distance, ENTITY_SORT_KEY(_id) LIMIT 2
         )
         SELECT hits._id, totals.total, totals.admitted FROM totals LEFT JOIN hits ON TRUE
         ORDER BY hits.distance, ENTITY_SORT_KEY(hits._id)"
    );
    let probe = arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Float32Type, _, _>([Some([Some(1.0), Some(0.0)])]);
    let params = RecordBatch::try_from_iter([("probe", Arc::new(probe) as arrow_array::ArrayRef)]).unwrap();
    request.params_ipc = Some(rtdb_format::ipc::write_stream(params.schema_ref(), &[params.clone()]).unwrap());
    request.source.as_mut().unwrap().at = Some(v1::At { selection: original.basis.clone().map(Selection::Exactly) });
    request.track = true;
    request.require_clear_rank_input = true;
    let (rows, trailer) = query(&mut client, request).await;
    assert_eq!(ints(&rows), [1, 3]);
    assert!(rows.iter().all(|batch| (0..batch.num_rows()).all(|row| integer(batch, 1, row) == 2)));
    assert_eq!(trailer.basis, original.basis);
    assert!(!trailer.claim.unwrap().value.is_empty());
    let mut request = input("SELECT _id FROM ranked_rows WHERE FALSE");
    request.track = true;
    request.require_clear_rank_input = true;
    let status = get::<_, v1::QueryTrailer>(&mut client, request).await.unwrap_err();
    error(status, v1::AnomalyCategory::Unsupported, "rtdb/unsupported");

    for (anchor, expected) in [(0, vec![1, 2]), (1, vec![2]), (2, vec![])] {
        let point = "X('00010100000000000000000000000000000000000000')";
        let mut request = input(&format!(
            "WITH MATERIALIZED distances AS (
                 SELECT _id, _rtdb_written_basis, body,
                        SPATIAL_DISTANCE(geometry, {point}, 'tagged-wkb-v1', 'wgs84_geometry_m', 0) AS distance
                 FROM ranked_rows
                 WHERE SPATIAL_MATCH(geometry, {point}, 'tagged-wkb-v1', 'equals')
             )
             SELECT _id, _rtdb_written_basis, body, distance FROM distances
             WHERE distance IS NOT NULL AND (distance > 0 OR ENTITY_SORT_KEY(_id) > ENTITY_SORT_KEY({anchor}))
             ORDER BY distance, ENTITY_SORT_KEY(_id) LIMIT 2"
        ));
        request.source.as_mut().unwrap().at = Some(v1::At { selection: original.basis.clone().map(Selection::Exactly) });
        request.track = true;
        request.require_clear_rank_input = true;
        let (rows, trailer) = query(&mut client, request).await;
        assert_eq!(ints(&rows), expected);
        for batch in &rows {
            for row in 0..batch.num_rows() {
                assert!(!batch.column(1).is_null(row));
                assert!(!batch.column(2).is_null(row));
            }
        }
        assert_eq!(trailer.basis, original.basis);
        assert!(!trailer.claim.unwrap().value.is_empty());
    }
    running.stop().await;
}

async fn transact_wire(
    client: &mut Client,
    request: v1::TransactRequest,
) -> std::result::Result<v1::Receipt, Status> {
    let result = client
        .action("rtdb.v1.Transact", request.encode_to_vec().into())
        .await?;
    Ok(v1::Receipt::decode(result[0].body.clone()).unwrap())
}

#[tokio::test]
async fn native_ivf_proves_the_generation_and_ranks_the_resolved_filtered_overlay() {
    use arrow_array::{BinaryArray, Float64Array, ListArray, types::Float32Type};
    use rtdb_types::rtdb_v1::{Basis, RANKED_IVF};
    use tokio_util::sync::CancellationToken;

    let resources = rtdb_node::NativeResources::default().with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret)).with_native_serving_authority(
        "xtdb", rtdb_node::serving::NativeServingAuthority { incarnation: [33; 16], checkpoints: None },
    );
    let options = NodeOptions { file_size_target: 1, automatic_artefacts: false, ..Default::default() };
    let running = Running::start_with_resources(
        None, FlightConfig::default(), &[], None, options, Some(Arc::new(resources)),
    ).await;
    let database = running.node.catalog().database("xtdb").unwrap();
    let mut status = database.watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = Client::connect(&running.server, None).await;
    let declaration = transact_wire(&mut client, v1::TransactRequest {
        key: vec![1; 16],
        ops: vec![v1::Op { op: Some(v1::op::Op::Declare(v1::Declare {
            table: "public.vectors".into(),
            change: Some(v1::declare::Change::Index(v1::Index {
                name: "vectors_ivf".into(), kind: v1::IndexKind::Vector as i32,
                columns: vec!["embedding".into(), "category".into()],
                options: Some(v1::index::Options::Vector(v1::VectorIndexOptions {
                    method: "ivf".into(), dimensions: 2, recall: 0.9,
                })),
            })),
        })) }],
        ..Default::default()
    }).await.unwrap();
    let generation = Basis::from_bytes(&declaration.basis.unwrap().value).unwrap().position();

    let row = |id, vector: [f32; 2], category: &[u8]| v1::Row {
        cells: [
            ("_id".into(), id),
            ("embedding".into(), scalar_cell(Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>([Some(vector.map(Some))])))),
            ("category".into(), scalar_cell(Arc::new(BinaryArray::from_vec(vec![category])))),
        ].into_iter().collect(),
        ..Default::default()
    };
    let mut rows = vec![
        row(integer_cell(2), [1.0, 0.0], b"allow"),
        row(integer_cell(3), [3.0, 4.0], b"allow"),
        row(scalar_cell(Arc::new(StringArray::from(vec!["3"]))), [3.0, 4.0], b"allow"),
        row(integer_cell(5), [1.0, 0.0], b"allow"),
        row(integer_cell(6), [0.0, 0.0], b"allow"),
    ];
    rows.extend((100..170).map(|id| row(integer_cell(id), [1.0, 0.0], b"deny")));
    let written = transact_wire(&mut client, v1::TransactRequest {
        key: vec![2; 16],
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            table: "public.vectors".into(), branch: "main".into(), rows, if_absent: false,
        })) }],
        ..Default::default()
    }).await.unwrap();

    let mut request = input("");
    request.source.as_mut().unwrap().at = Some(v1::At { selection: written.basis.clone().map(Selection::Exactly) });
    request.track = true;
    request.require_clear_rank_input = true;
    request.ranked_ivf = Some(v1::RankedIvf {
        schema: "public".into(), table: "vectors".into(), index: "vectors_ivf".into(), generation,
        valid_at_micros: Some(written.system_time_micros), k: 8, probe: vec![1.0, 0.0],
        filters: vec![v1::RankedIvfFilter { column: "category".into(), values: vec![b"allow".to_vec(), b"other".to_vec()] }],
        staged: [(2, [0.0, 0.0], Some(b"allow".to_vec())), (4, [1.0, 1.0], Some(b"allow".to_vec())), (5, [1.0, 0.0], None)]
            .into_iter().map(|(id, embedding, value)| v1::RankedIvfStaged {
                identity_key: EntityId::Integer(id).handle_bytes(),
                replacement: Some(v1::RankedIvfReplacement { embedding: embedding.to_vec(), filter_values: vec![v1::RankedIvfFilterCell { value }] }),
            }).collect(),
    });
    assert!(get::<_, v1::QueryTrailer>(&mut client, request.clone()).await.is_err());

    database.flush().await.unwrap();
    running.node.sync_all(Duration::from_secs(10), &CancellationToken::new()).await.unwrap();
    database.compaction().unwrap().compact_all().await.unwrap();
    database.build_artefacts().await.unwrap();
    running.node.sync_all(Duration::from_secs(10), &CancellationToken::new()).await.unwrap();
    let caps = client.action("rtdb.v1.Capabilities", Bytes::new()).await.unwrap();
    assert!(v1::CapabilitiesResponse::decode(caps[0].body.clone()).unwrap().features.iter().any(|feature| feature == RANKED_IVF));

    let mut readiness = input("SELECT COUNT(*) FROM xt.ranked_indexes WHERE _id = 'vectors_ivf' AND artefacts_ready AND serving_mode = 'exact-sql' AND NOT approximate");
    readiness.source = request.source.clone();
    readiness.track = true;
    readiness.require_clear_rank_input = true;
    readiness.verify_ranked_artefacts = true;
    let (rows, trailer) = query(&mut client, readiness).await;
    assert_eq!(ints(&rows), [1]);
    assert!(trailer.ranked_ivf.is_none());

    let mut wrong_generation = request.clone();
    wrong_generation.ranked_ivf.as_mut().unwrap().generation += 1;
    assert!(get::<_, v1::QueryTrailer>(&mut client, wrong_generation).await.is_err());
    let (batches, trailer) = query(&mut client, request.clone()).await;
    assert_eq!(trailer.basis, written.basis);
    assert!(trailer.claim.is_some());
    assert_eq!(trailer.ranked_ivf, Some(v1::RankedIvfResult { generation, approximate: false, candidate_count: 3 }));
    let hits: Vec<_> = batches.iter().flat_map(|batch| {
        let keys = batch.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        let scores = batch.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        (0..batch.num_rows()).map(move |row| (EntityId::from_handle_bytes(keys.value(row)).unwrap(), scores.value(row)))
    }).collect();
    assert_eq!(hits, [
        (EntityId::Integer(4), 1.0 - 1.0 / 2.0_f64.sqrt()),
        (EntityId::String("3".into()), 1.0 - 3.0 / 5.0),
        (EntityId::Integer(3), 1.0 - 3.0 / 5.0),
    ]);

    let mut empty = request.clone();
    empty.ranked_ivf.as_mut().unwrap().filters[0].values = vec![b"absent".to_vec()];
    let (batches, trailer) = query(&mut client, empty).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    assert!(trailer.claim.is_some());
    assert_eq!(trailer.ranked_ivf, Some(v1::RankedIvfResult { generation, approximate: false, candidate_count: 0 }));

    let ranked = request.ranked_ivf.as_mut().unwrap();
    ranked.k = 1;
    ranked.filters.clear();
    ranked.staged.clear();
    let (batches, trailer) = query(&mut client, request).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(trailer.ranked_ivf, Some(v1::RankedIvfResult { generation, approximate: true, candidate_count: 64 }));
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_reads_compound_index_catalog_at_the_declaration_receipt() {
    use rtdb_node::serving::NativeServingAuthority;

    let incarnation = [29; 16];
    let resources: FixtureResources = Box::new(move |clock| Arc::new(super::fixture_resources(clock)
        .with_native_serving_authority("xtdb", NativeServingAuthority { incarnation, checkpoints: None })));
    let running = Running::start_with_clocked_resources(
        None, FlightConfig::default(), &[], None, Default::default(), Some(resources),
    ).await;
    let database = running.node.catalog().database("xtdb").unwrap();
    let mut status = database.watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = Client::connect(&running.server, None).await;
    let declare_index = |name: &str, columns: &[&str]| v1::Op {
        op: Some(v1::op::Op::Declare(v1::Declare {
            table: "public.events".into(),
            change: Some(v1::declare::Change::Index(v1::Index {
                name: name.into(),
                kind: v1::IndexKind::Ordered as i32,
                columns: columns.iter().map(|column| (*column).into()).collect(),
                options: None,
            })),
        })),
    };
    let first = transact_wire(&mut client, v1::TransactRequest {
        key: vec![1; 16],
        ops: vec![declare_index("events_by_partition", &["partition_key", "sequence_no"])],
        ..Default::default()
    }).await.unwrap();
    let mut read = input("SELECT COUNT(*) FROM xt.ordered_indexes WHERE _id = 'events_by_partition' \
        AND schema_name = 'public' AND table_name = 'events' AND columns = ARRAY['partition_key', 'sequence_no']");
    read.source.as_mut().unwrap().at = Some(v1::At { selection: first.basis.clone().map(Selection::AtLeast) });
    let (rows, trailer) = query(&mut client, read).await;
    assert_eq!(ints(&rows), [1]);
    assert_eq!(trailer.basis, first.basis);

    use v1::{IndexKind, index::Options};
    let ranked_index = |name: &str, kind: IndexKind, columns: &[&str], options| v1::Op {
        op: Some(v1::op::Op::Declare(v1::Declare {
            table: "public.events".into(),
            change: Some(v1::declare::Change::Index(v1::Index {
                name: name.into(), kind: kind as i32,
                columns: columns.iter().map(|column| (*column).into()).collect(),
                options: Some(options),
            })),
        })),
    };
    let declarations = vec![
        ranked_index("events_text", IndexKind::Search, &["body"], Options::Search(v1::SearchIndexOptions {
            analyzer: "english_stop".into(), history: true,
        })),
        ranked_index("events_places", IndexKind::Spatial, &["geometry", "partition_key"], Options::Spatial(v1::SpatialIndexOptions {
            geometry_encoding: "tagged-wkb-v1".into(),
        })),
        ranked_index("events_vectors", IndexKind::Vector, &["embedding"], Options::Vector(v1::VectorIndexOptions {
            method: "ivf".into(), dimensions: 2, recall: 0.9,
        })),
    ];
    let ranked = transact_wire(&mut client, v1::TransactRequest {
        key: vec![20; 16], require: vec!["declare.ranked-index".into()], ops: declarations,
        ..Default::default()
    }).await.unwrap();
    assert!(matches!(ranked.outcome, Some(v1::receipt::Outcome::Then(()))));
    let mut read = input("SELECT COUNT(*) FROM xt.ranked_indexes WHERE table_name = 'events'
        AND serving_mode = 'exact-sql' AND NOT artefacts_ready AND NOT approximate AND (
        (kind = 'search' AND analyzer = 'english_stop' AND history)
        OR (kind = 'spatial' AND geometry_encoding = 'tagged-wkb-v1' AND columns = ARRAY['geometry', 'partition_key'])
        OR (kind = 'vector' AND method = 'ivf' AND dimensions = 2 AND recall > 0.8))");
    read.source.as_mut().unwrap().at = Some(v1::At { selection: ranked.basis.map(Selection::Exactly) });
    read.track = true;
    read.require_clear_rank_input = true;
    read.verify_ranked_artefacts = true;
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [3]);
    read.source.as_mut().unwrap().at = Some(v1::At { selection: first.basis.clone().map(Selection::Exactly) });
    assert_eq!(ints(&query(&mut client, read).await.0), [0]);

    let second = transact_wire(&mut client, v1::TransactRequest {
        key: vec![2; 16],
        ops: vec![declare_index("events_by_sequence", &["sequence_no", "partition_key"])],
        ..Default::default()
    }).await.unwrap();
    let mut read = input("SELECT COUNT(*) FROM xt.ordered_indexes WHERE table_name = 'events'");
    read.source.as_mut().unwrap().at = Some(v1::At { selection: second.basis.map(Selection::AtLeast) });
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [2]);
    read.source.as_mut().unwrap().at = Some(v1::At { selection: first.basis.map(Selection::Exactly) });
    assert_eq!(ints(&query(&mut client, read).await.0), [1]);

    let constraint = |change| v1::Op {
        op: Some(v1::op::Op::Declare(v1::Declare {
            table: "public.events".into(),
            change: Some(v1::declare::Change::Constraint(v1::Constraint {
                name: "event_capacity".into(), expression: String::new(), change: Some(change),
            })),
        })),
    };
    let installed = transact_wire(&mut client, v1::TransactRequest {
        key: vec![3; 16],
        require: vec!["declare.constraint.count-range".into()],
        ops: vec![constraint(v1::constraint::Change::CountRange(v1::CountRangeConstraint {
            index: "events_by_partition".into(), n: 2, ..Default::default()
        }))],
        ..Default::default()
    }).await.unwrap();
    assert!(matches!(installed.outcome, Some(v1::receipt::Outcome::Then(()))));
    let mut read = input("SELECT COUNT(*) FROM xt.count_constraints WHERE constraint_name = 'event_capacity'");
    read.source.as_mut().unwrap().at = Some(v1::At { selection: installed.basis.clone().map(Selection::AtLeast) });
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [1]);

    let put = transact_wire(&mut client, v1::TransactRequest {
        key: vec![4; 16],
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            branch: "main".into(), table: "public.events".into(),
            rows: (1..=3).map(|id| v1::Row {
                cells: [("_id".into(), integer_cell(id)), ("partition_key".into(), integer_cell(1)),
                    ("sequence_no".into(), integer_cell(id))].into_iter().collect(),
                ..Default::default()
            }).collect(),
            if_absent: false,
        })) }],
        ..Default::default()
    }).await.unwrap();
    assert!(matches!(put.outcome, Some(v1::receipt::Outcome::Refused(error)) if error.code == "rtdb/count-constraint"));

    let dropped = transact_wire(&mut client, v1::TransactRequest {
        key: vec![5; 16],
        ops: vec![constraint(v1::constraint::Change::Drop(()))],
        ..Default::default()
    }).await.unwrap();
    read.source.as_mut().unwrap().at = Some(v1::At { selection: dropped.basis.map(Selection::AtLeast) });
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [0]);
    read.source.as_mut().unwrap().at = Some(v1::At { selection: installed.basis.map(Selection::Exactly) });
    assert_eq!(ints(&query(&mut client, read).await.0), [1]);
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_serving_driver_uses_one_applied_basis_for_query_claim_write_and_changes() {
    let database = uuid::Uuid::from_bytes(FIXTURE_INCARNATION);
    let tokens = fixture_tokens(database).await;
    let driver = Arc::new(AppliedFixture {
        applied: AppliedState::new(),
        tokens,
        memory: MemoryBudget::new(1 << 27),
        admission: Default::default(),
        hold_first: std::sync::atomic::AtomicBool::new(true),
        waiting: Default::default(),
        release: Default::default(),
        restore: None,
    });
    let resources = Arc::new(AppliedFixtureResources {
        native: Default::default(),
        driver: driver.clone(),
        provisioned: None,
    });
    let running = Running::start_with_resources(
        None,
        FlightConfig::default(),
        &[],
        None,
        Default::default(),
        Some(resources),
    )
    .await;
    let mut client = Client::connect(&running.server, None).await;
    let put = |branch: &str, id, reversed| {
        let mut cells = vec![
            ("_id".to_owned(), integer_cell(id)),
            ("n".to_owned(), integer_cell(id * 10)),
            ("m".to_owned(), integer_cell(id * 100)),
        ];
        if reversed {
            cells.reverse();
        }
        v1::Op {
            op: Some(v1::op::Op::Put(v1::Put {
                branch: branch.into(),
                table: "wire_applied".into(),
                if_absent: true,
                rows: vec![v1::Row {
                    cells: cells.into_iter().collect(),
                    custody_group: Vec::new(),
                    protected_columns: Vec::new(),
                }],
            })),
        }
    };
    let key = vec![1; 16];
    let mut original = v1::TransactRequest {
        key: key.clone(),
        ops: vec![put("main", 1, false)],
        ..Default::default()
    }
    .encode_to_vec();
    original.extend([0xf8, 0x07, 0x01]);
    let original: Bytes = original.into();
    let mut same_session = Client {
        client: client.client.clone(),
        headers: client.headers.clone(),
    };
    let raw = original.clone();
    let held =
        tokio::spawn(async move { same_session.action("rtdb.v1.Transact", raw).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(3), driver.waiting.notified())
        .await
        .unwrap();
    assert!(driver.admission.lock().unwrap().is_none());
    let independent = tokio::time::timeout(
        Duration::from_secs(3),
        transact_wire(
            &mut client,
            v1::TransactRequest {
                key: vec![9; 16],
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(independent.outcome, Some(v1::receipt::Outcome::Then(())));
    driver.release.notify_one();
    let first = v1::Receipt::decode(held.await.unwrap()[0].body.clone()).unwrap();
    {
        let admission = driver.admission.lock().unwrap();
        let record = admission.as_ref().unwrap();
        assert_eq!(record.admission().0, key.as_slice());
        assert_eq!(record.admission().1, Timestamp(1));
        let request = record.canonical_request().unwrap().decode().unwrap();
        assert_eq!(request.key, key);
        assert!(matches!(&request.ops[..], [rtdb_tx::transact::Op::Put { table, .. }] if table.table == "wire_applied"));
        assert_eq!(record.effects().len(), 1);
    }
    let replay = transact_wire(
        &mut client,
        v1::TransactRequest {
            key: key.clone(),
            ops: vec![put("main", 1, true)],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(first.basis, replay.basis);
    assert!(replay.replayed);
    let status = client
        .action(
            "rtdb.v1.TxStatus",
            v1::TxStatusRequest { key }.encode_to_vec().into(),
        )
        .await
        .unwrap();
    assert_eq!(
        v1::Receipt::decode(status[0].body.clone()).unwrap().basis,
        first.basis
    );

    let mut read = input("SELECT n FROM wire_applied ORDER BY n");
    read.track = true;
    read.source.as_mut().unwrap().at = Some(v1::At {
        selection: first.basis.clone().map(Selection::AtLeast),
    });
    let (rows, main) = query(&mut client, read.clone()).await;
    assert_eq!(ints(&rows), [10]);
    assert_eq!(main.basis, first.basis);
    let basis =
        rtdb_types::rtdb_v1::Basis::from_bytes(&main.basis.as_ref().unwrap().value).unwrap();
    assert_eq!(basis.position(), 1);
    assert_eq!(basis.incarnation(), FIXTURE_INCARNATION);

    let validate_key = vec![2; 16];
    let validated = transact_wire(
        &mut client,
        v1::TransactRequest {
            key: validate_key.clone(),
            guards: vec![v1::Guard {
                guard: Some(v1::guard::Guard::Unchanged(main.claim.unwrap())),
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(validated.outcome, Some(v1::receipt::Outcome::Then(())));
    assert_eq!(validated.basis, main.basis);
    let absent = client
        .action(
            "rtdb.v1.TxStatus",
            v1::TxStatusRequest { key: validate_key }
                .encode_to_vec()
                .into(),
        )
        .await
        .unwrap_err();
    assert_eq!(absent.code(), tonic::Code::NotFound);

    let fork = v1::Op {
        op: Some(v1::op::Op::Fork(v1::Fork {
            child: "trial".into(),
            writable: true,
            expires_at_micros: None,
            from: Some(v1::BranchBasis { branch: "main".into(), basis: main.basis.clone() }),
        })),
    };
    let status = transact_wire(&mut client, v1::TransactRequest { key: vec![3; 16], ops: vec![fork], ..Default::default() })
        .await
        .unwrap_err();
    error(status, v1::AnomalyCategory::Unsupported, "rtdb/branches-retired");
    let reviewed = v1::Op {
        op: Some(v1::op::Op::ReserveReviewedCustodyPlacement(v1::ReserveReviewedCustodyPlacement {
            placement: Some(Default::default()),
            source: Some(v1::CustodyReviewCut { branch: "review".into(), ..Default::default() }),
            read_proof: vec![1],
        })),
    };
    let status = transact_wire(&mut client, v1::TransactRequest { key: vec![4; 16], ops: vec![reviewed], ..Default::default() })
        .await
        .unwrap_err();
    error(status, v1::AnomalyCategory::Unsupported, "rtdb/branches-retired");
    for action in ["rtdb.v1.OriginalFamilyLanding", "rtdb.v1.ManagedOriginalFamilyReadback", "rtdb.v1.OriginalPrivateReplay"] {
        let status = client.action(action, Bytes::new()).await.unwrap_err();
        error(status, v1::AnomalyCategory::Unsupported, "rtdb/branches-retired");
    }
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_default_startup_fences_both_arms_and_recovers_receipts() {
    use rtdb_format::database::proto::{DatabaseConfig, LocalLog, LocalStorage, database_config::{Log, Storage}};
    use v1::{receipt::Outcome, version::Expect};

    let root = tempfile::tempdir().unwrap();
    let options = || {
        let path = |name| Some(root.path().join(name).to_string_lossy().into_owned());
        let primary = DatabaseConfig {
            log: Some(Log::LocalLog(LocalLog { path: path("log"), epoch: Some(0) })),
            storage: Some(Storage::LocalStorage(LocalStorage { path: path("storage"), epoch: Some(0) })),
            ..Default::default()
        };
        let mut options = NodeOptions {
            membership: Membership::Durable { primary, skipped: Default::default() },
            default_v1_serving: true,
            ..Default::default()
        };
        options.replication.flush_max_age = Duration::from_millis(100);
        options
    };
    let start = || {
        let options = options();
        async move {
            let running = Running::start_with_options(None, FlightConfig::default(), &[], None, options).await;
            let mut status = running.node.catalog().database("xtdb").unwrap().watch_status();
            tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
                matches!(status.role, rtdb_replication::Role::Leading(_))
            })).await.unwrap().unwrap();
            (running, status)
        }
    };

    let (running, mut status) = start().await;
    let mut client = Client::connect(&running.server, None).await;
    let caps = client.action("rtdb.v1.Capabilities", Bytes::new()).await.unwrap();
    let caps = v1::CapabilitiesResponse::decode(caps[0].body.clone()).unwrap();
    assert!(caps.features.iter().any(|feature| feature == "transact.requires"));

    let put = |id, n| v1::Op { op: Some(v1::op::Op::Put(v1::Put {
        branch: "main".into(), table: "public.wire_owner".into(), if_absent: false,
        rows: vec![v1::Row { cells: [("_id".into(), integer_cell(id)), ("n".into(), integer_cell(n))].into_iter().collect(), custody_group: Vec::new(), protected_columns: Vec::new() }],
    })) };
    let version = |id, expect| v1::Guard { guard: Some(v1::guard::Guard::Version(v1::Version {
        branch: "main".into(), table: "public.wire_owner".into(), id: Some(integer_cell(id)),
        valid_at_micros: None, expect: Some(expect),
    })) };
    let owner = transact_wire(&mut client, v1::TransactRequest {
        key: vec![1; 16], ops: vec![put(1, 10)], ..Default::default()
    }).await.unwrap();
    let successor = transact_wire(&mut client, v1::TransactRequest {
        key: vec![2; 16], ops: vec![put(1, 20)], ..Default::default()
    }).await.unwrap();
    assert!(caps.features.iter().any(|feature| feature == "query.written-basis"));
    let read_version = input("SELECT _rtdb_written_basis FROM wire_owner WHERE _id = 1");
    let (versions, _) = query(&mut client, read_version).await;
    let written = versions[0].column(0).as_any().downcast_ref::<arrow_array::BinaryArray>().unwrap();
    let written = v1::Basis { value: written.value(0).to_vec() };
    assert_eq!(Some(&written), successor.basis.as_ref());
    let (all, _) = query(&mut client, input("SELECT * FROM wire_owner")).await;
    assert!(all[0].schema().field_with_name("_rtdb_written_basis").is_err());

    let stale = v1::TransactRequest {
        key: vec![3; 16], require: vec!["transact.requires".into()],
        requires: vec![version(1, Expect::Written(owner.basis.unwrap()))],
        guards: vec![version(2, Expect::Present(()))],
        ops: vec![put(2, 30)], otherwise: vec![put(3, 40)], ..Default::default()
    };
    let refused = transact_wire(&mut client, stale.clone()).await.unwrap();
    let Some(Outcome::Refused(refusal)) = &refused.outcome else { panic!("expected refusal"); };
    assert_eq!(refusal.category(), v1::AnomalyCategory::Conflict);
    assert_eq!(refusal.code, "rtdb/requirement-failed");
    assert_eq!(refusal.message, "Requirement 0 failed");
    assert!(!refused.replayed);
    let read = input("SELECT n FROM wire_owner ORDER BY n");
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [20]);
    let replayed = v1::Receipt { replayed: true, ..refused };
    assert_eq!(transact_wire(&mut client, stale.clone()).await.unwrap(), replayed);
    let tx_status = client.action(
        "rtdb.v1.TxStatus", v1::TxStatusRequest { key: stale.key.clone() }.encode_to_vec().into(),
    ).await.unwrap();
    assert_eq!(v1::Receipt::decode(tx_status[0].body.clone()).unwrap(), replayed);

    let selected = transact_wire(&mut client, v1::TransactRequest {
        key: vec![4; 16], requires: vec![version(1, Expect::Written(written))], ..stale.clone()
    }).await.unwrap();
    assert_eq!(selected.outcome, Some(Outcome::Otherwise(v1::Otherwise { failed: vec![0] })));
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [20, 40]);
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        status.adopted_block.as_ref().is_some_and(|block| block.as_proto().serving_checkpoint.is_some())
    })).await.unwrap().unwrap();
    running.stop().await;

    let (running, _) = start().await;
    let mut client = Client::connect(&running.server, None).await;
    let status_request = v1::TxStatusRequest { key: stale.key.clone() }.encode_to_vec();
    let tx_status = client.action("rtdb.v1.TxStatus", status_request.clone().into()).await.unwrap();
    assert_eq!(v1::Receipt::decode(tx_status[0].body.clone()).unwrap(), replayed);
    assert_eq!(transact_wire(&mut client, stale).await.unwrap(), replayed);
    let mut read = read;
    read.source.as_mut().unwrap().at = Some(v1::At { selection: selected.basis.clone().map(Selection::Exactly) });
    let (rows, reopened) = query(&mut client, read).await;
    assert_eq!(ints(&rows), [20, 40]);
    assert_eq!(reopened.basis, selected.basis);

    client.update("INSERT INTO classic_only (_id, n) VALUES (1, 50)", None).await;
    assert_eq!(ints(&client.query("SELECT n FROM classic_only FOR ALL VALID_TIME").await), [50]);
    let caps = client.action("rtdb.v1.Capabilities", Bytes::new()).await.unwrap();
    assert!(v1::CapabilitiesResponse::decode(caps[0].body.clone()).unwrap().features.iter().any(|feature| feature == "transact"));
    let shared_status = client.action("rtdb.v1.TxStatus", status_request.into()).await.unwrap();
    assert_eq!(v1::Receipt::decode(shared_status[0].body.clone()).unwrap(), replayed);
    running.stop().await;
}

struct CustodyMountObservations(std::sync::OnceLock<rtdb_node::serving::custody_release::OriginalReceipt>);

#[async_trait]
impl rtdb_node::serving::custody_release::OriginalCarrierObservations for CustodyMountObservations {
    async fn confirmed_writer(
        &self, _: rtdb_node::serving::custody_release::CustodyCarrierAuthority, _: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_node::serving::custody_release::OriginalReceipt> {
        self.0.get().cloned().ok_or_else(|| rtdb_types::Anomaly::unsupported("test/no-writer", "The fixture writer is not confirmed"))
    }

    async fn registered_response(
        &self, _: rtdb_node::serving::custody_release::CustodyCarrierAuthority, _: rtdb_node::serving::custody_release::CustodyResponsePart,
        _: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_node::serving::custody_release::RegisteredCustodyResponse> {
        Err(rtdb_types::Anomaly::unsupported("test/no-response", "This fixture only mounts the original writer"))
    }

    async fn registered_carrier(
        &self, _: rtdb_node::serving::custody_release::CustodyReleaseRegistration, _: &tokio_util::sync::CancellationToken,
    ) -> Result<rtdb_node::serving::custody_release::OriginalCarrierReceipt> {
        Err(rtdb_types::Anomaly::unsupported("test/no-carrier", "This fixture only mounts the original writer"))
    }
}

#[tokio::test]
async fn native_original_custody_mount_rechecks_the_writer_and_withdraws_old_owners() {
    use rtdb_crypt::{KeyService, LocalKeyService};
    use rtdb_node::serving::{NativeServingAuthority, QuerySource, custody_release::{
        CustodyCarrierAuthority, CustodyProviderInstallation, OriginalReceipt, OriginalWriterPoint, original_writer_commitment,
    }};
    use rtdb_types::rtdb_v1::{At, Basis};
    use tokio_util::sync::CancellationToken;

    let incarnation = [74; 16];
    let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::default());
    let selected = fixture_generation(uuid::Uuid::from_bytes(incarnation), 1);
    let successor = rtdb_crypt::ServiceGeneration { generation: 2, ..selected };
    keys.create(selected).await.unwrap();
    keys.create(successor).await.unwrap();
    let resources = rtdb_node::NativeResources::default().with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret)).with_native_serving_authority(
        "xtdb", NativeServingAuthority { incarnation, checkpoints: Some(rtdb_replication::NativeCheckpointAuthority {
            keys: Arc::clone(&keys), generation: successor,
        }) },
    );
    let running = Running::start_with_resources(
        None, FlightConfig::default(), &[], None, Default::default(), Some(Arc::new(resources)),
    ).await;
    let catalog = running.node.catalog();
    let database = catalog.database("xtdb").unwrap();
    let mut status = database.watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = Client::connect(&running.server, None).await;
    let receipt = transact_wire(&mut client, v1::TransactRequest {
        key: vec![76; 16],
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            branch: "main".into(), table: "public.installation".into(), if_absent: true,
            rows: vec![v1::Row { cells: [("_id".into(), integer_cell(1)), ("writer".into(), integer_cell(1))].into(), ..Default::default() }],
        })) }],
        ..Default::default()
    }).await.unwrap();
    let observed = OriginalReceipt {
        key: receipt.key,
        basis: Basis::from_bytes(&receipt.basis.unwrap().value).unwrap(),
        system_time: Timestamp(receipt.system_time_micros),
    };
    let installation = |proof: OriginalReceipt| CustodyProviderInstallation {
        authority: CustodyCarrierAuthority {
            incarnation, source_history: [77; 32], installation: [78; 16], registry: [79; 32],
            original_writer: original_writer_commitment([78; 16], &observed.key),
        },
        writer: OriginalWriterPoint { table: TableRef::new("public", "installation"), id: EntityId::Integer(1), valid_at: observed.system_time },
        observations: Arc::new(CustodyMountObservations(proof.into())),
    };
    let cancellation = CancellationToken::new();
    let wrong = OriginalReceipt { system_time: observed.system_time.next().unwrap(), ..observed.clone() };
    assert!(catalog.mount_original_custody_provider("xtdb", installation(wrong), &cancellation).await.is_err());
    assert!(catalog.original_custody_response_owner("xtdb").is_err());
    let mount = catalog.mount_original_custody_provider("xtdb", installation(observed.clone()), &cancellation).await.unwrap();
    assert!(catalog.mount_original_custody_provider("xtdb", installation(observed.clone()), &cancellation).await.is_err());
    let driver = database.serving_driver().unwrap();
    assert!(!driver.features().contains(&rtdb_tx::transact::ROW_CUSTODY));
    assert!(driver.check_read_delivery(None, &[[1; 16]].into(), &cancellation).await.is_err());
    let writer = rtdb_tx::transact::CustodyWriterFence {
        table: TableRef::new("public", "installation"), id: EntityId::Integer(1), valid_at: observed.system_time, written: observed.basis,
    };
    driver.check_custody_release_delivery(&Default::default(), &writer, Some(selected.generation), &cancellation).await.unwrap();
    keys.destroy(&condemn(selected)).await.unwrap();
    assert_eq!(driver.check_custody_release_delivery(&Default::default(), &writer, Some(selected.generation), &cancellation)
        .await.unwrap_err().code, "rtdb/erased-under-view");
    driver.check_custody_release_delivery(&Default::default(), &writer, Some(successor.generation), &cancellation).await.unwrap();
    let owner = catalog.original_custody_response_owner("xtdb").unwrap();
    let release = owner.response_release(&rtdb_node::SystemClock, &cancellation).unwrap();
    let source = || QuerySource::new(
        At::Linearizable, rtdb_node::serving::cut::Reads::Tables(vec![TableRef::new("public", "installation")]),
    );
    let captured = release.capture_ranked(source()).await.unwrap();
    assert!(captured.view().custody_contributors.as_ref().unwrap().is_empty());
    drop(mount);
    assert!(release.capture_ranked(source()).await.is_err());
    assert!(catalog.original_custody_response_owner("xtdb").is_err());
    let replacement = catalog.mount_original_custody_provider("xtdb", installation(observed.clone()), &cancellation).await.unwrap();
    assert!(owner.response_release(&rtdb_node::SystemClock, &cancellation).is_err());
    assert!(catalog.original_custody_response_owner("xtdb").is_ok());
    drop(replacement);
    running.stop().await;
}

#[tokio::test]
async fn configured_custody_query_mounts_only_for_the_credentialed_owner() {
    use rtdb_node::serving::{NativeServingAuthority, custody_release::{
        CustodyCarrierAuthority, CustodyProviderInstallation, OriginalReceipt, OriginalWriterPoint, original_writer_commitment,
    }};
    use rtdb_types::rtdb_v1::Basis;

    let incarnation = [84; 16];
    let key = vec![85; 16];
    let observations = Arc::new(CustodyMountObservations(Default::default()));
    let provider = Arc::new(rtdb_flight_sql::CustodyProviderRoute::new(CustodyProviderInstallation {
        authority: CustodyCarrierAuthority {
            incarnation, source_history: [86; 32], installation: [87; 16], registry: [88; 32],
            original_writer: original_writer_commitment([87; 16], &key),
        },
        writer: OriginalWriterPoint { table: TableRef::new("public", "installation"), id: EntityId::Integer(1), valid_at: Timestamp(0) },
        observations: observations.clone(),
    }).with_owner("xtdb".into()));
    let config = || FlightConfig {
        custody_providers: [("xtdb".into(), provider.clone())].into(),
        ..Default::default()
    };
    let resources = || Arc::new(rtdb_node::NativeResources::default().with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret)).with_native_serving_authority(
        "xtdb", NativeServingAuthority { incarnation, checkpoints: None },
    ));
    let mut evidence_query = input("SELECT 42 AS n");
    evidence_query.custody_release_evidence = true;

    let trusted = Running::start_with_resources(None, config(), &[], None, Default::default(), Some(resources())).await;
    let mut client = Client::connect(&trusted.server, Some("xtdb:secret")).await;
    let denied = get::<_, v1::QueryTrailer>(&mut client, evidence_query.clone()).await.unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    assert!(trusted.node.catalog().original_custody_response_owner("xtdb").is_err());
    trusted.stop().await;

    let running = Running::start_with_resources(Some("secret"), config(), &[], None, Default::default(), Some(resources())).await;
    let catalog = running.node.catalog();
    let mut status = catalog.database("xtdb").unwrap().watch_status();
    tokio::time::timeout(Duration::from_secs(5), status.wait_for(|status| {
        matches!(status.role, rtdb_replication::Role::Leading(_))
    })).await.unwrap().unwrap();
    let mut client = Client::connect(&running.server, Some("xtdb:secret")).await;
    let receipt = transact_wire(&mut client, v1::TransactRequest {
        key,
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            branch: "main".into(), table: "public.installation".into(), if_absent: true,
            rows: vec![v1::Row { cells: [
                ("_id".into(), integer_cell(1)), ("_valid_from".into(), integer_cell(0)),
                ("writer".into(), integer_cell(1)),
            ].into(), ..Default::default() }],
        })) }],
        ..Default::default()
    }).await.unwrap();
    assert!(observations.0.set(OriginalReceipt {
        key: receipt.key,
        basis: Basis::from_bytes(&receipt.basis.unwrap().value).unwrap(),
        system_time: Timestamp(receipt.system_time_micros),
    }).is_ok());
    let (_, ordinary) = query(&mut client, input("SELECT 42 AS n")).await;
    assert!(ordinary.custody_release_proof.is_none());
    assert!(catalog.original_custody_response_owner("xtdb").is_err());
    let (_, protected) = query(&mut client, evidence_query).await;
    assert!(protected.custody_release_proof.is_some_and(|proof| !proof.is_empty()));
    assert!(catalog.original_custody_response_owner("xtdb").is_ok());
    let capabilities = client.action("rtdb.v1.Capabilities", Bytes::new()).await.unwrap();
    let capabilities = v1::CapabilitiesResponse::decode(capabilities[0].body.clone()).unwrap();
    assert!(!capabilities.features.iter().any(|feature| feature == rtdb_tx::transact::ROW_CUSTODY));
    running.stop().await;
}
