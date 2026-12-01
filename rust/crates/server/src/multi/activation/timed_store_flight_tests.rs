use std::sync::atomic::{AtomicU64, Ordering};

use arrow_flight::{
    Action, FlightData, HandshakeRequest, HandshakeResponse,
    flight_service_client::FlightServiceClient,
};
use rtdb_stream_journal::Lsn;
use prost::Message;
use ring::signature::{Ed25519KeyPair, KeyPair};
use rtdb_crypt::receiver_clock::{ReceiverCertificateBinding, VerifiedReceiverCertificate};
use rtdb_flight_sql::rtdb::{store::v1 as store, v1::Error};
use rtdb_node::CertifiedDecisionClock;
use rtdb_stream_journal::{Credentials, Journal as _, JournalTrustAnchor, StreamJournal};
use rtdb_tx::{DecisionClock, DecisionObservation};
use serde_json::json;
use rtdb_stream_journal::testing::{Cluster, Options};
use tokio::sync::mpsc;
use tonic::{
    Code, Request, Response, Status, Streaming,
    metadata::{Ascii, MetadataValue},
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

use super::super::*;

const PRINCIPAL: &str = "urn:logkeeper:client:rtdb-timed-flight";
const TIMED_CAPABILITY: &str = "x-rtdb-store-timed-append";
const TIMED_INCARNATION: &str = "x-rtdb-store-timed-incarnation-bin";
const AUTHORIZATION_KEY: &[u8] = b"\0\0authorization";
const EFFECT_KEY: &[u8] = b"\0\0effect";

#[test]
fn timed_store_round_trips_over_exact_tls_flight() {
    run_tls_round_trip(false);
}

#[test]
fn placed_timed_store_round_trips_over_exact_tls_flight() {
    run_tls_round_trip(true);
}

#[cfg(unix)]
#[test]
fn placed_installations_commit_timed_store_through_one_listener() {
    run_tls_fixture(shared_listener_round_trip());
}

fn run_tls_round_trip(placed: bool) {
    run_tls_fixture(tls_round_trip(placed));
}

fn run_tls_fixture(fixture: impl std::future::Future<Output = ()> + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(rtdb_node::WORKER_STACK_BYTES)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(rtdb_node::WORKER_STACK_BYTES)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(90), fixture)
                        .await
                        .expect("local timed Store fixture did not finish");
                });
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn tls_round_trip(placed: bool) {
    let incarnation = Uuid::new_v4();
    let certificate = receiver_certificate(incarnation);
    let receiver_digest = certificate.digest();
    let mut keepers = Cluster::start(Options::new([PRINCIPAL]).timed_for_receiver(receiver_digest))
        .await
        .unwrap();
    let identity = keepers.credentials(PRINCIPAL).unwrap();
    let tls_dir = identity.certificate.parent().unwrap().to_owned();
    let credentials = Credentials { certificate: identity.certificate, private_key: identity.private_key, ca: identity.ca };
    let anchor = JournalTrustAnchor::read(&keepers.anchor_file()).unwrap();
    let application = Arc::new(
        StreamJournal::open(&keepers.url(), &credentials, anchor, Duration::from_secs(5))
            .await
            .unwrap(),
    );
    let genesis = application.genesis().await.unwrap();
    let root_id = application.create(genesis.clone()).await.unwrap();
    let root = RootStream::connect(application.clone(), root_id, genesis.clone()).await.unwrap();
    let journal_stream = root.bind(BindingKey::Incarnation { incarnation }).await.unwrap();
    let application_journal = application.anchor().journal();
    let control = super::testing::Control::start().await;
    let authority = control.authority(Uuid::new_v4()).await;
    let binding = authority
        .bootstrap(DEVELOPMENT_DATABASE, incarnation)
        .await
        .unwrap();

    let data = tempfile::tempdir().unwrap();
    let clock = Arc::new(
        CertifiedDecisionClock::new(
            Arc::new(LiveReceiver(AtomicU64::new(1))),
            certificate,
            [9; 16],
        )
        .unwrap(),
    );
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let certificate_pem = identity.cert.pem();
    let tls = crate::tls::from_pem_identity(
        certificate_pem.as_bytes(),
        identity.signing_key.serialize_pem().as_bytes(),
    )
    .unwrap();
    let (handle, server, host) = if placed {
        let mut config = flight_configuration();
        config.journal = Some(crate::config::JournalFile {
            url: keepers.url().to_string(), anchor: application.anchor().clone(), tls_dir,
            root: root_id, root_genesis: genesis, stream_quota_bytes: None,
        });
        let limit = 256 << 20;
        let memory = MemoryBudget::new(config.node_options(limit).unwrap().execution_memory_bytes);
        let database = MultiDatabase::new(
            MultiOptions {
                database: incarnation, stream: journal_stream,
                node: Ipv4Addr::LOCALHOST.into(), lease_micros: WRITER_LEASE_MICROS,
                drift_micros: CLOCK_DRIFT_MICROS,
            },
            application.clone(),
            Arc::new(rtdb_storage::MemoryStore::default()), Arc::new(rtdb_crypt::LocalKms::new(|| SystemClock.now().0)),
            Arc::new(|| SystemClock.now()),
        ).unwrap().with_activation_scope(authority.scope(DEVELOPMENT_DATABASE).unwrap()).unwrap()
            .with_serving_authority(authority.serving_authority(DEVELOPMENT_DATABASE, binding).unwrap())
            .with_history_journal(application.clone());
        database.create().await.unwrap();
        let driver = Arc::new(MultiServing::new(database, memory.clone()));
        let options = crate::PlacedOptions {
            decision_clock: None, capabilities: None, flight_peer: None, read_fence: None,
        };
        let (handle, server) = crate::ServerDriver::open_placed_application_with_clock(
            config, limit, memory, options, Some(Arc::new(tls)), Some(clock),
        ).await.unwrap();
        (handle, server, TimedHost::Placed(driver))
    } else {
        let (config, limit, memory, runtime) = open_runtime(
            data.path(), incarnation, application.clone(), root, authority,
        ).await;
        let (handle, server) = crate::ServerDriver::open_with_multi_certified_clock(
            config, limit, memory, &runtime, Some(tls), clock,
        ).await.unwrap();
        (handle, server, TimedHost::Managed(runtime))
    };
    let server = tokio::spawn(server.run());
    if let TimedHost::Placed(driver) = &host {
        let node = handle.node();
        let permit = node.try_reserve_placed_open().unwrap().unwrap();
        let mut occupied = Vec::new();
        while let Some(other) = node.try_reserve_placed_open().unwrap() {
            occupied.push(other);
        }
        let attachment = node.attach_multi(DEVELOPMENT_DATABASE.into(), driver.clone(), rtdb_node::ApplicationPlacement {
            installation: incarnation, directory_epoch: 1,
        }, permit);
        tokio::time::timeout(Duration::from_secs(5), attachment).await.unwrap().unwrap();
        assert!(node.try_reserve_placed_open().unwrap().is_some());
        drop(occupied);
    }
    let address = handle.addresses().flight_sql.unwrap();
    let mut client = FlightServiceClient::new(
        Endpoint::from_shared(format!("https://{address}"))
            .unwrap()
            .tls_config(
                ClientTlsConfig::new()
                    .domain_name("localhost")
                    .ca_certificate(Certificate::from_pem(certificate_pem)),
            )
            .unwrap()
            .connect()
            .await
            .unwrap(),
    );
    // Drive readiness, then tick explicitly before each exchange so unrelated
    // lease renewals cannot change the journal head during a challenged turn.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            host.tick(handle.node()).await;
            if let Ok(attachment) = handle.node().catalog().database(DEVELOPMENT_DATABASE) {
                let driver = attachment.serving_driver().unwrap();
                if driver.incarnation() == *incarnation.as_bytes() && driver.supports_timed_store_append().await {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();

    assert_eq!(
        handshake(&mut client, DEVELOPMENT_DATABASE, Uuid::new_v4())
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let accepted = handshake(&mut client, DEVELOPMENT_DATABASE, incarnation).await.unwrap();
    assert_eq!(accepted.metadata().get(TIMED_CAPABILITY).unwrap(), "1");
    assert_eq!(
        accepted
            .metadata()
            .get_bin(TIMED_INCARNATION)
            .unwrap()
            .to_bytes()
            .unwrap()
            .as_ref(),
        incarnation.as_bytes()
    );
    assert_eq!(
        accepted
            .metadata()
            .get("x-rtdb-store-writer-fence")
            .unwrap(),
        "2"
    );
    let bearer = accepted.metadata().get("authorization").unwrap().clone();
    assert!(bearer.to_str().unwrap().starts_with("Bearer "));
    let mut handshake_body = accepted.into_inner();
    assert!(handshake_body.message().await.unwrap().is_none());

    let writer_fence = claim_writer(&mut client, DEVELOPMENT_DATABASE, &bearer, incarnation).await;
    let read = read_store(&mut client, DEVELOPMENT_DATABASE, &bearer, incarnation).await;
    assert_eq!(read.incarnation.as_slice(), incarnation.as_bytes());
    assert!(read.pages[0].entries.is_empty());

    host.tick(handle.node()).await;
    let before = application.head(journal_stream).await.unwrap();
    let begin = append_pair(
        incarnation,
        read.at,
        *application_journal.0.as_bytes(),
        receiver_digest,
        &writer_fence,
    );
    let (send, mut output) = exchange(&mut client, DEVELOPMENT_DATABASE, &bearer, begin.clone()).await;
    let challenge = prepared(&mut output).await;
    assert_eq!(challenge.lsn, before.0 + 2);
    assert_eq!(application.head(journal_stream).await.unwrap(), before);
    let mut changed = begin.preview.unwrap();
    changed.writes[0].key = b"\0\0unexpected-authorization".to_vec();
    send.send(frame(store::timed_append_input::Message::Confirm(changed)))
        .await
        .unwrap();
    drop(send);
    assert_status(
        output.message().await.unwrap_err(),
        Code::InvalidArgument,
        "rtdb.store/timed-append-protocol",
    );
    assert_eq!(application.head(journal_stream).await.unwrap(), before);

    host.tick(handle.node()).await;
    let before = application.head(journal_stream).await.unwrap();
    let begin = append_pair(
        incarnation,
        read.at,
        *application_journal.0.as_bytes(),
        receiver_digest,
        &writer_fence,
    );
    let (send, mut output) = exchange(&mut client, DEVELOPMENT_DATABASE, &bearer, begin.clone()).await;
    let challenge = prepared(&mut output).await;
    assert_eq!(challenge.journal.as_slice(), application_journal.0.as_bytes());
    assert_eq!(challenge.stream.as_slice(), journal_stream.0.to_be_bytes());
    assert!(challenge.writer_epoch > 0);
    assert_eq!(challenge.lsn, before.0 + 2);
    assert_eq!(challenge.journal_before_micros, begin.journal_before_micros);
    assert_eq!(
        challenge.receiver_certificate_sha256.as_slice(),
        receiver_digest
    );
    assert_eq!(application.head(journal_stream).await.unwrap(), before);
    let mut confirmed = begin.preview.clone().unwrap();
    confirmed.writes[0].value = Some(challenge.payload_sha256.clone());
    send.send(frame(store::timed_append_input::Message::Confirm(
        confirmed,
    )))
    .await
    .unwrap();
    drop(send);
    let store::timed_append_output::Message::Committed(receipt) = reply(&mut output).await else {
        panic!("expected the committed timed Store receipt");
    };
    assert_eq!(receipt.original.as_ref(), Some(&challenge));
    assert!(matches!(
        receipt.reply.unwrap().outcome,
        Some(store::append_reply::Outcome::Committed(_))
    ));
    assert!(receipt.quorum_sync_at_micros < challenge.journal_before_micros);
    assert_eq!(receipt.evidence_sha256.len(), 32);
    assert_ne!(receipt.evidence_sha256, [0; 32]);
    assert!(output.message().await.unwrap().is_none());

    let at = Lsn(challenge.lsn);
    let (send, mut replay) = exchange(&mut client, DEVELOPMENT_DATABASE, &bearer, begin).await;
    assert_status(
        replay.message().await.unwrap_err(),
        Code::Aborted,
        "rtdb.store/timed-append-ordered",
    );
    drop(send);
    assert_eq!(application.head(journal_stream).await.unwrap(), at);
    let proof = application.inclusion(journal_stream, at, at).await.unwrap();
    let leaf = proof.verify(application.anchor()).unwrap();
    assert_eq!(
        leaf.payload_sha256.as_slice(),
        challenge.payload_sha256.as_slice()
    );
    assert_eq!(
        leaf.timing.unwrap().exclusive_cutoff_micros,
        challenge.journal_before_micros
    );
    let read = read_store(&mut client, DEVELOPMENT_DATABASE, &bearer, incarnation).await;
    let entries = &read.pages[0].entries;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].key, AUTHORIZATION_KEY);
    assert_eq!(
        entries[0].value.as_deref(),
        Some(challenge.payload_sha256.as_slice())
    );
    assert_eq!(entries[1].key, EFFECT_KEY);
    assert_eq!(entries[1].value.as_deref(), Some(b"value".as_slice()));
    assert_eq!(entries[0].written + 1, entries[1].written);

    drop(client);
    handle.shutdown();
    server.await.unwrap().unwrap();
    drop(handle);
    host.close().await;
    keepers.shutdown().await.unwrap();
}

#[cfg(unix)]
async fn shared_listener_round_trip() {
    use std::os::unix::fs::PermissionsExt as _;
    use tokio::{io::{AsyncReadExt as _, AsyncWriteExt as _}, net::UnixListener};

    struct Installation {
        name: &'static str,
        incarnation: Uuid,
        digest: [u8; 32],
        driver: Arc<MultiServing>,
        keepers: Cluster,
        journal: Arc<StreamJournal>,
        stream: rtdb_stream_journal::StreamId,
    }

    let mount = tempfile::tempdir().unwrap();
    let socket = mount.path().join("clock.sock");
    let issuer = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
    let signer = Ed25519KeyPair::from_seed_unchecked(&[8; 32]).unwrap();
    let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let mut config = NodeConfiguration::from_yaml_with_environment(&format!(
        "flightSql:\n  host: 127.0.0.1\n  port: 0\n  kernelTimedStorePrincipal: xtdb\nfundedReceiverClockFleet:\n  installationDirectory: {}\n  issuer: \"{}\"\n  purpose: bijection.rtdb.durable-acceptance-clock.v4\n  cell: local-test\n  image: local-test\n  transport:\n    socket: {}\n    verificationKey: \"{}\"\n    timeoutMillis: 1000\n",
        mount.path().display(), hex(issuer.public_key().as_ref()), socket.display(), hex(signer.public_key().as_ref()),
    ), &|name| (name == "XTDB_PASSWORD").then(|| "secret".into()), false).unwrap();
    let limit = 256 << 20;
    let memory = MemoryBudget::new(config.node_options(limit).unwrap().execution_memory_bytes);
    let control = super::testing::Control::start().await;
    let authority = control.authority(Uuid::new_v4()).await;
    let mut installations = Vec::new();
    let mut prefixes = Vec::new();
    for name in ["fleet-a", "fleet-b"] {
        let incarnation = Uuid::new_v4();
        let deployment = Uuid::new_v4();
        let domain = Uuid::new_v4();
        let (envelope, certificate) = signed_receiver(&issuer, incarnation, deployment);
        std::fs::write(mount.path().join(format!("{incarnation}.json")),
            json!({ "domain": domain, "certificate": envelope, "service_scope": "ab".repeat(32) }).to_string()).unwrap();
        let digest = certificate.digest();
        let mut prefix = b"rtdb/native/receiver-clock/v1\0bijection.rtdb.durable-acceptance-clock.v4\0".to_vec();
        prefix.extend_from_slice(incarnation.as_bytes());
        prefix.extend_from_slice(domain.as_bytes());
        prefix.extend_from_slice(&digest);
        prefix.extend_from_slice(&[0xcd; 32]);
        prefixes.push(prefix);

        let keepers = Cluster::start(Options::new([PRINCIPAL]).timed_for_receiver(digest)).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&keepers, PRINCIPAL).unwrap());
        let genesis = journal.genesis().await.unwrap();
        let root_id = journal.create(genesis.clone()).await.unwrap();
        if config.journal.is_none() {
            let identity = keepers.credentials(PRINCIPAL).unwrap();
            config.journal = Some(crate::config::JournalFile {
                url: keepers.url().to_string(), anchor: journal.anchor().clone(),
                tls_dir: identity.certificate.parent().unwrap().to_owned(),
                root: root_id, root_genesis: genesis.clone(), stream_quota_bytes: None,
            });
        }
        let stream = RootStream::connect(journal.clone(), root_id, genesis).await.unwrap()
            .bind(BindingKey::Incarnation { incarnation }).await.unwrap();
        let binding = authority.bootstrap(name, incarnation).await.unwrap();
        let database = MultiDatabase::new(
            MultiOptions {
                database: incarnation, stream, node: Ipv4Addr::LOCALHOST.into(), lease_micros: WRITER_LEASE_MICROS,
                drift_micros: CLOCK_DRIFT_MICROS,
            },
            journal.clone(), Arc::new(rtdb_storage::MemoryStore::default()),
            Arc::new(rtdb_crypt::LocalKms::new(|| SystemClock.now().0)), Arc::new(|| SystemClock.now()),
        ).unwrap().with_activation_scope(authority.scope(name).unwrap()).unwrap()
            .with_serving_authority(authority.serving_authority(name, binding).unwrap())
            .with_history_journal(journal.clone());
        database.create().await.unwrap();
        let driver = Arc::new(MultiServing::new(database, memory.clone()));
        installations.push((deployment, Installation { name, incarnation, digest, driver, keepers, journal, stream }));
    }

    let listener = UnixListener::bind(&socket).unwrap();
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o660)).unwrap();
    let clock = tokio::spawn(async move {
        let mut sequence = 0u64;
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut request = vec![0; prefixes[0].len() + 32];
            client.read_exact(&mut request).await.unwrap();
            assert!(prefixes.iter().any(|prefix| request.starts_with(prefix)));
            sequence += 1;
            let sample = u64::try_from(SystemClock.now().0).unwrap() * 1_000;
            let reading: Vec<_> = [1u64, sequence, sample, 1].into_iter().flat_map(u64::to_be_bytes).collect();
            request.extend_from_slice(&reading);
            client.write_all(&reading).await.unwrap();
            client.write_all(signer.sign(&request).as_ref()).await.unwrap();
            client.shutdown().await.unwrap();
        }
    });
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let pem = identity.cert.pem();
    let tls = crate::tls::from_pem_identity(pem.as_bytes(), identity.signing_key.serialize_pem().as_bytes()).unwrap();
    let placed = crate::PlacedOptions { decision_clock: None, capabilities: None, flight_peer: None, read_fence: None };
    let (handle, server) = crate::ServerDriver::open_placed_application_with_clock(
        config, limit, memory, placed, Some(Arc::new(tls)), None,
    ).await.unwrap();
    let server = tokio::spawn(server.run());
    for (deployment, installation) in &installations {
        let node = handle.node();
        let permit = node.try_reserve_placed_open().unwrap().unwrap();
        node.attach_multi(installation.name.into(), installation.driver.clone(), rtdb_node::ApplicationPlacement {
            installation: *deployment, directory_epoch: 1,
        }, permit).await.unwrap();
    }
    let address = handle.addresses().flight_sql.unwrap();
    let client = FlightServiceClient::new(Endpoint::from_shared(format!("https://{address}")).unwrap().tls_config(
        ClientTlsConfig::new().domain_name("localhost").ca_certificate(Certificate::from_pem(pem)),
    ).unwrap().connect().await.unwrap());
    let commit = async |mut client: FlightServiceClient<Channel>, installation: &Installation, other_incarnation: Uuid| {
        let Installation { name, incarnation, digest, journal, stream, driver, .. } = installation;
        let assigned = rtdb_db::Assigned { preferred: Some(Ipv4Addr::LOCALHOST.into()), known: true };
        tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(driver.tick(&assigned).await.unwrap(), rtdb_db::Role::Writer(_)) {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        assert_eq!(handshake(&mut client, name, other_incarnation).await.unwrap_err().code(), Code::FailedPrecondition);
        let session = handshake(&mut client, name, *incarnation).await.unwrap();
        let bearer = session.metadata().get("authorization").unwrap().clone();
        assert!(session.into_inner().message().await.unwrap().is_none());
        let fence = claim_writer(&mut client, name, &bearer, *incarnation).await;
        let read = read_store(&mut client, name, &bearer, *incarnation).await;
        let begin = append_pair(*incarnation, read.at, *journal.anchor().journal().0.as_bytes(), *digest, &fence);
        let mut confirmation = begin.preview.clone().unwrap();
        let (input, mut output) = exchange(&mut client, name, &bearer, begin).await;
        let challenge = prepared(&mut output).await;
        assert_eq!(challenge.receiver_certificate_sha256.as_slice(), digest);
        confirmation.writes[0].value = Some(challenge.payload_sha256.clone());
        input.send(frame(store::timed_append_input::Message::Confirm(confirmation))).await.unwrap();
        drop(input);
        let store::timed_append_output::Message::Committed(receipt) = reply(&mut output).await else { panic!("expected a receipt"); };
        assert_eq!(receipt.original, Some(challenge.clone()));
        assert!(output.message().await.unwrap().is_none());
        let proof = journal.inclusion(*stream, Lsn(challenge.lsn), Lsn(challenge.lsn)).await.unwrap();
        let leaf = proof.verify(journal.anchor()).unwrap();
        assert_eq!(leaf.stream, *stream);
        assert_eq!(leaf.payload_sha256.as_slice(), challenge.payload_sha256);
        let read = read_store(&mut client, name, &bearer, *incarnation).await;
        assert_eq!(read.pages[0].entries[1].value.as_deref(), Some(b"value".as_slice()));
    };
    tokio::join!(
        commit(client.clone(), &installations[0].1, installations[1].1.incarnation),
        commit(client, &installations[1].1, installations[0].1.incarnation),
    );
    handle.shutdown();
    server.await.unwrap().unwrap();
    drop(handle);
    for (_, mut installation) in installations {
        installation.driver.shutdown_writer().await.unwrap();
        installation.keepers.shutdown().await.unwrap();
    }
    clock.abort();
}

enum TimedHost {
    Managed(MultiRuntime),
    Placed(Arc<MultiServing>),
}

impl TimedHost {
    async fn tick(&self, node: &rtdb_node::Node) {
        match self {
            Self::Managed(runtime) => runtime.tick(node).await.unwrap(),
            Self::Placed(driver) => {
                let assigned = rtdb_db::Assigned { preferred: Some(Ipv4Addr::LOCALHOST.into()), known: true };
                driver.tick(&assigned).await.unwrap();
            }
        }
    }

    async fn close(self) {
        match self {
            Self::Managed(runtime) => runtime.close().await,
            Self::Placed(driver) => driver.shutdown_writer().await.unwrap(),
        }
    }
}

fn flight_configuration() -> NodeConfiguration {
    NodeConfiguration::from_yaml_with_environment(
        "flightSql:\n  kernelTimedStorePrincipal: xtdb\n",
        &|name| (name == "XTDB_PASSWORD").then(|| "secret".into()), false,
    ).unwrap()
}

async fn open_runtime(
    data: &Path,
    incarnation: Uuid,
    application: Arc<StreamJournal>,
    root: Arc<RootStream>,
    authority: Arc<ActivationAuthority>,
) -> (NodeConfiguration, usize, Arc<MemoryBudget>, MultiRuntime) {
    let mut config = flight_configuration();
    config.primary.storage = Some(Storage::LocalStorage(LocalStorage {
        path: Some(data.join("catalog").to_str().unwrap().to_owned()),
        epoch: Some(0),
    }));
    let limit = 256 << 20;
    let memory = MemoryBudget::new(config.node_options(limit).unwrap().execution_memory_bytes);
    let io = IoRegion::new();
    let backends = Backends {
        journal: application.clone(),
        streams: Streams::Bound { root, history: application },
        store: Arc::new(rtdb_storage::MemoryStore::default()),
        io,
        vault: data.join("keys"),
        node: Ipv4Addr::LOCALHOST.into(),
        peers: None,
        activation: Some(authority),
        development_clock: None,
        #[cfg(all(feature = "s3", feature = "backup-object-holds"))]
        ranked_provider: None,
        offline_scope: None,
        _journal_lock: None,
    };
    let runtime = MultiRuntime::open(
        &mut config,
        memory.clone(),
        BTreeMap::from([(DEVELOPMENT_DATABASE.into(), incarnation)]),
        backends,
        None,
    )
    .await
    .unwrap();
    (config, limit, memory, runtime)
}

struct LiveReceiver(AtomicU64);

#[async_trait::async_trait]
impl DecisionClock for LiveReceiver {
    async fn observe(&self) -> Result<DecisionObservation> {
        Ok(DecisionObservation {
            domain: [9; 16],
            epoch: 1,
            sequence: self.0.fetch_add(1, Ordering::Relaxed),
            instant: SystemClock.now(),
        })
    }
}

fn receiver_certificate(source: Uuid) -> VerifiedReceiverCertificate {
    let signer = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
    signed_receiver(&signer, source, Uuid::new_v4()).1
}

fn signed_receiver(signer: &Ed25519KeyPair, source: Uuid, deployment: Uuid) -> (String, VerifiedReceiverCertificate) {
    let binding = ReceiverCertificateBinding {
        issuer: signer.public_key().as_ref().try_into().unwrap(),
        purpose: "bijection.rtdb.durable-acceptance-clock.v4",
        deployment,
        source,
        cell: "local-test",
        image: "local-test",
        service_scope: &"ab".repeat(32),
    };
    let statement = json!({
        "purpose": binding.purpose, "deployment": binding.deployment, "source": binding.source,
        "cell": binding.cell, "rtdbImage": binding.image, "serviceScope": binding.service_scope,
        "maxStageToDurableLagNs": 5_001_000, "maxJournalClockErrorNs": 1_000,
        "expiresAtNs": (SystemClock.now().0 + 120_000_000) as u64 * 1_000,
        "evidenceSha256": "cd".repeat(32),
    })
    .to_string();
    let signature: String = signer
        .sign(statement.as_bytes())
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let envelope = json!({ "statement": statement, "signature": signature }).to_string();
    let verified = VerifiedReceiverCertificate::verify(envelope.as_bytes(), binding).unwrap();
    (envelope, verified)
}

async fn handshake(
    client: &mut FlightServiceClient<Channel>,
    database: &'static str,
    incarnation: Uuid,
) -> std::result::Result<Response<Streaming<HandshakeResponse>>, Status> {
    let mut request = Request::new(futures::stream::iter([HandshakeRequest::default()]));
    request.metadata_mut().insert(
        "x-xtdb-database",
        MetadataValue::from_static(database),
    );
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Basic eHRkYjpzZWNyZXQ="),
    );
    request
        .metadata_mut()
        .insert(TIMED_CAPABILITY, MetadataValue::from_static("1"));
    request.metadata_mut().insert_bin(
        TIMED_INCARNATION,
        MetadataValue::from_bytes(incarnation.as_bytes()),
    );
    request.metadata_mut().insert(
        "x-rtdb-store-release",
        MetadataValue::from_static(::store::CONTRACT_VERSION),
    );
    client.handshake(request).await
}

async fn claim_writer(
    client: &mut FlightServiceClient<Channel>,
    database: &'static str,
    bearer: &MetadataValue<Ascii>,
    incarnation: Uuid,
) -> store::WriterFence {
    let claim = store::ClaimWriterRequest {
        incarnation: incarnation.as_bytes().to_vec(),
        epoch: 1,
        assignment: Uuid::new_v4().as_bytes().to_vec(),
        attempt: Uuid::new_v4().as_bytes().to_vec(),
        reading_floor_micros: None,
    };
    let request = writer_request(
        Action {
            r#type: "rtdb.store.v1.ClaimWriter".into(),
            body: claim.encode_to_vec().into(),
        },
        database,
        bearer,
    );
    let mut output = client.do_action(request).await.unwrap().into_inner();
    let reply = store::ClaimWriterReply::decode(output.message().await.unwrap().unwrap().body)
        .unwrap();
    assert_eq!(reply.claim.as_ref(), Some(&claim));
    assert!(reply.generation > 0);
    assert!(output.message().await.unwrap().is_none());
    store::WriterFence {
        epoch: claim.epoch,
        writer: claim.assignment,
        generation: reply.generation,
        claim: claim.attempt,
    }
}

async fn read_store(
    client: &mut FlightServiceClient<Channel>,
    database: &'static str,
    bearer: &MetadataValue<Ascii>,
    incarnation: Uuid,
) -> store::ReadReply {
    let read = store::ReadRequest {
        incarnation: incarnation.as_bytes().to_vec(),
        limit: 8,
        ranges: vec![store::KeyRange {
            start: vec![0, 0],
            end: Some(vec![0, 1]),
        }],
        ..Default::default()
    };
    let request = writer_request(
        Action {
            r#type: "rtdb.store.v1.Read".into(),
            body: read.encode_to_vec().into(),
        },
        database,
        bearer,
    );
    let mut output = client.do_action(request).await.unwrap().into_inner();
    let read = store::ReadReply::decode(output.message().await.unwrap().unwrap().body).unwrap();
    assert!(output.message().await.unwrap().is_none());
    read
}

fn writer_request<T>(input: T, database: &'static str, bearer: &MetadataValue<Ascii>) -> Request<T> {
    let mut request = Request::new(input);
    request.metadata_mut().insert(
        "x-xtdb-database",
        MetadataValue::from_static(database),
    );
    request
        .metadata_mut()
        .insert("authorization", bearer.clone());
    request
}

fn append_pair(
    incarnation: Uuid,
    since: u64,
    application_journal: [u8; 16],
    certificate: [u8; 32],
    writer_fence: &store::WriterFence,
) -> store::TimedAppendBegin {
    let now = SystemClock.now().0;
    let decision_before = now + 1_750_000;
    let journal_before = now + 2_000_000;
    let append = |key, address: &[u8], value, before| store::AppendRequest {
        key: vec![key; 16],
        incarnation: incarnation.as_bytes().to_vec(),
        since,
        writes: vec![store::Write {
            key: address.to_vec(),
            value: Some(value),
            ..Default::default()
        }],
        window: Some(store::Window {
            not_before: Some(now),
            before: Some(before),
        }),
        writer_fence: Some(writer_fence.clone()),
        ..Default::default()
    };
    store::TimedAppendBegin {
        preview: Some(append(1, AUTHORIZATION_KEY, vec![0; 32], decision_before)),
        effect: Some(append(2, EFFECT_KEY, b"value".to_vec(), journal_before)),
        application_journal: application_journal.to_vec(),
        decision_before_micros: decision_before,
        journal_before_micros: journal_before,
        receiver_certificate_sha256: certificate.to_vec(),
    }
}

async fn exchange(
    client: &mut FlightServiceClient<Channel>,
    database: &'static str,
    bearer: &MetadataValue<Ascii>,
    begin: store::TimedAppendBegin,
) -> (mpsc::Sender<FlightData>, Streaming<FlightData>) {
    let (send, receive) = mpsc::channel(1);
    send.send(frame(store::timed_append_input::Message::Begin(begin)))
        .await
        .unwrap();
    let input = futures::stream::unfold(receive, |mut receiver| async {
        receiver.recv().await.map(|frame| (frame, receiver))
    });
    let mut request = writer_request(input, database, bearer);
    request.metadata_mut().insert(
        "x-rtdb-store-exchange",
        MetadataValue::from_static("timed-append-v1"),
    );
    let output = client.do_exchange(request).await.unwrap().into_inner();
    (send, output)
}

fn frame(message: store::timed_append_input::Message) -> FlightData {
    FlightData {
        data_body: store::TimedAppendInput {
            message: Some(message),
        }
        .encode_to_vec()
        .into(),
        ..Default::default()
    }
}

async fn reply(output: &mut Streaming<FlightData>) -> store::timed_append_output::Message {
    let frame = output.message().await.unwrap().unwrap();
    assert!(
        frame.flight_descriptor.is_none()
            && frame.data_header.is_empty()
            && frame.app_metadata.is_empty()
    );
    store::TimedAppendOutput::decode(frame.data_body)
        .unwrap()
        .message
        .unwrap()
}

async fn prepared(output: &mut Streaming<FlightData>) -> store::TimedAppendCommitment {
    let store::timed_append_output::Message::Prepared(challenge) = reply(output).await else {
        panic!("expected the timed Store preparation challenge");
    };
    challenge
}

fn assert_status(status: Status, code: Code, error: &str) {
    assert_eq!(status.code(), code, "{status}");
    let detail = status
        .metadata()
        .get_bin("rtdb-error-bin")
        .unwrap()
        .to_bytes()
        .unwrap();
    assert_eq!(Error::decode(detail).unwrap().code, error);
}
