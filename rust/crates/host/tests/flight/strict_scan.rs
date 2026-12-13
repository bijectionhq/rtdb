use std::{collections::BTreeSet, num::NonZeroU32, sync::{Mutex, atomic::{AtomicI64, Ordering}}, time::Duration};

use rtdb_adapter_api::evidence::{certificate, read_selection};
use rtdb_crypto::{ConnectionProof, signed::Signed};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_adapter_api::evidence::certificate::ClientState;
use rtdb_history::certificate::{ReadKind, Verdict};
use rtdb_net::Network;
#[cfg(feature = "shard")]
use rtdb_shard::WriterShards as _;
use rtdb_trust::{
    capability::{Chain, Coverage, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRef, RootRule, RootSet, RootTransition},
    rights::{Right, RightSet},
    trust_roots::TrustRootFreshness,
};
use rtdb_typed::{model::{PlaceBy, TableDef, TableName}, query::Answer, submit::{Mutation, PutRow, Submit, SubmitSeal}};
use rtdb_value::{cell::CellRange, coord::LogId, names::{CellName, PoolName, RootId}, timestamp::Timestamp};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

use super::*;

pub(super) struct ScanFixture {
    running: Running,
    _cell: crate::fixtures::hosted_cell::HostedCell,
    pub(super) seat: Seat,
    pub(super) data: DataClient<Channel>,
    chain: tonic::metadata::AsciiMetadataValue,
    writer_time: Arc<AtomicI64>,
    grant_expiry: Timestamp,
    definition: TableDef,
    signer: rtdb_trust::capability::PoolSignerSlot,
}

impl ScanFixture {
    async fn start(shards: u32) -> Self {
        Self::with_rights(shards, RightSet::only(Right::Read).with(Right::ReadProtected)).await
    }

    pub(super) async fn with_rights(shards: u32, rights: RightSet) -> Self {
        use crate::fixtures::hosted_cell::HostedCell;
        use rtdb_database::attached::AttachmentAt;
        use rtdb_session::serving::Attachment;

        const HOST: &str = "strict-scan.test";
        let server = rcgen::generate_simple_self_signed(vec![HOST.to_owned()]).unwrap();
        let holder = rcgen::generate_simple_self_signed(Vec::<String>::new()).unwrap();
        let ConnectionProof::Keyed(subject_key) = ConnectionProof::from_x509_der(holder.cert.der()).unwrap()
            else { panic!("the client certificate proves a key") };
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server_tls = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions().unwrap()
            .with_client_cert_verifier(rtdb_tls::validation::optional_client_possession(&provider))
            .with_single_cert(
                vec![server.cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(server.signing_key.serialize_der())),
            ).unwrap();
        let mut trusted = rustls::RootCertStore::empty();
        trusted.add(server.cert.der().clone()).unwrap();
        let mut client_tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(trusted)
            .with_client_auth_cert(
                vec![holder.cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(holder.signing_key.serialize_der())),
            ).unwrap();
        client_tls.alpn_protocols = vec![b"h2".to_vec()];

        let signer = PoolSigner::new(1, &[19; 32]);
        let slot = signer.slot();
        let root_id = RootId::try_from("scan-reader".to_owned()).unwrap();
        let root_set = RootSet::genesis().apply(RootTransition::Register {
            id: root_id.clone(),
            ceiling: RootCeiling { coverage: Coverage::Cell, rights },
            rule: RootRule::Single { key: slot.key().clone() },
        }).unwrap();
        let monotonic = rtdb_effects::system::monotonic();
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        roots.install(PoolRoots::new(pool, root_set, Some(slot.clone())), monotonic.now());
        let running = Running::start_with_grpc(
            None, FlightTransport::default(), FlightPorts::default(),
            Grpc {
                data: Some(DataRoutes::Catalog), trust_roots: Some(Arc::new(ChangesTrustRoots(Arc::clone(&roots)))),
                tls: Some(server_tls), ..Grpc::default()
            },
            &[],
        ).await;
        let cell_name = CellName::try_from("cell".to_owned()).unwrap();
        let root = RootRef::Operator(root_id);
        let grant_expiry = Timestamp(running.node.now().0 + 60_000_000);
        let leaf = Leaf {
            cell: cell_name.clone(), root: root.clone(), root_version: 1, parent_digest: [0; 32], subject_key,
            coverage: Coverage::Cell, rights, expires_at: grant_expiry, access: None,
        };
        let chain = Chain::single_leaf(cell_name, root, 1, Signed::sign(&leaf, &signer).unwrap()).unwrap().encode_base64url();
        roots.install_signer(signer).unwrap();

        let writer_time = Arc::new(AtomicI64::new(100));
        let cell = HostedCell::new({
            let time = Arc::clone(&writer_time);
            Arc::new(move || Timestamp(time.fetch_add(20, Ordering::SeqCst)))
        });
        let database = uuid::Uuid::from_bytes(TENANT.0);
        cell.create(database).await;
        let writer = cell.writer(database, 1).await;
        #[cfg(feature = "shard")]
        writer.start_shards_with(NonZeroU32::new(shards).unwrap()).await.unwrap();
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let definition = TableDef {
            table: TableName::new("public", "scan_rows").unwrap(), columns: vec![], indexes: vec![],
            valid_time: false, expires: false, place_by: (shards > 1).then(PlaceBy::place),
        };
        let send = |retry: u8, ops| writer.adapter_submit(
            epoch, [7; 32], Submit { database_id: LogId::of(TENANT).bytes(), retry_key: vec![retry; 16],
                ops, guards: vec![], alternative: None, within: None }, SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
        );
        send(1, vec![Mutation::Define(definition.clone())]).await.unwrap();
        #[cfg(feature = "shard")]
        if shards > 1 {
            writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::of_cells(1 << 62, 1 << 63)]).await.unwrap();
        }
        for number in 0..24 {
            send(2 + number, vec![Mutation::Put {
                table: definition.table.clone(),
                row: PutRow {
                    bound_debits: Default::default(),
                    id: vec![number + 1], place: format!("place-{number}").into_bytes(), units: BTreeSet::new(),
                    valid_from: None, valid_to: None, expires: None, columns: Default::default(),
                },
            }]).await.unwrap();
        }
        writer.flush().await.unwrap();
        let seat = Seat::new(writer);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("tenant".into(), serving, AttachmentAt { database, version: epoch, segment: 1 }, permit).await.unwrap();

        let network = rtdb_net::TcpNetwork::new(monotonic);
        let stream = network.dial(running.server.address(), Duration::from_secs(5)).await.unwrap()
            .secure_client(HOST.try_into().unwrap(), Arc::new(client_tls), Duration::from_secs(5)).await.unwrap();
        let stream = Mutex::new(Some(stream));
        let channel = Channel::from_static("http://strict-scan.test").connect_with_connector(tower::service_fn(move |_: http::Uri| {
            let stream = stream.lock().unwrap().take();
            async move { stream.map(hyper_util::rt::TokioIo::new).ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotConnected)) }
        })).await.unwrap();
        Self {
            running, _cell: cell, seat, data: DataClient::new(channel), chain: chain.parse().unwrap(),
            writer_time, grant_expiry, definition, signer: slot,
        }
    }

    pub(super) fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, self.chain.clone());
        request
    }

    pub(super) fn advance_writer_to_grant_expiry(&self) {
        self.writer_time.store(self.grant_expiry.0, Ordering::SeqCst);
    }

    fn query(&self, limit: u32) -> proto::Query {
        proto::Query {
            predicate: Some(proto::Predicate { table: Some(rtdb_adapter_api::typed::table_to_wire(&self.definition.table)), ..Default::default() }),
            shape: Some(proto::query::Shape::StrictScan(proto::query::StrictScan {
                cells: Some(proto::CellWindow { start: 0, end: None }), project: None, limit,
            })),
            ..Default::default()
        }
    }

    async fn page(&mut self, query: &proto::Query) -> proto::ReadPage {
        let request = proto::ReadRequest {
            database: "tenant".into(), database_id: Some(Bytes::from_static(&TENANT.0)),
            queries: vec![query.clone()], ..Default::default()
        };
        let request = self.request(request);
        let replies: Vec<_> = self.data.read(request).await.unwrap().into_inner().try_collect().await.unwrap();
        let [reply] = replies.as_slice() else { panic!("expected exactly one scan reply: {replies:?}") };
        match reply.outcome.as_ref().unwrap() {
            proto::read_reply::Outcome::Page(page) => page.clone(),
            outcome => panic!("expected a scan page: {outcome:?}"),
        }
    }

    fn verify(&self, page: &proto::ReadPage, query: &proto::Query, from: u64, client: &mut ClientState) -> Verdict {
        let proof = scan_certificate(page);
        let selection = read_selection::verify(page.cut.as_ref().unwrap(), proof, std::slice::from_ref(query),
            "cell", "pool", &self.signer, rtdb_host::database_runtime::install().cut_verifier()).unwrap();
        assert_eq!(selection.selection().windows, vec![CellRange::ALL]);
        certificate::verify_read_page(page, TENANT.0, selection.selection(), &ReadKind::ScanPage { covered_from: from }, client)
            .unwrap().unwrap()
    }

    pub(super) async fn stop(self) {
        drop(self.data);
        self.seat.shutdown().await.unwrap();
        self.running.stop().await;
    }
}

fn scan_certificate(page: &proto::ReadPage) -> &proto::CutCertificate {
    page.evidence.as_ref().unwrap().certificate.as_ref().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "shard")]
async fn strict_scan_across_two_owners_verifies_with_the_client() {
    let mut fixture = ScanFixture::start(2).await;
    let query = fixture.query(64);
    let page = fixture.page(&query).await;
    assert!(page.complete);
    assert_eq!(scan_certificate(&page).scan_window, Some(proto::CellWindow { start: 0, end: None }));
    let Verdict::Certified(verified) = fixture.verify(&page, &query, 0, &mut rtdb_host::database_runtime::install().evidence_client()) else {
        panic!("expected a verified Mark");
    };
    assert_eq!(verified.owners, vec![0, 1]);
    let Answer::Rows { rows, resume: None } = rtdb_adapter_api::typed::answer(&fixture.definition, &page.answers[0]).unwrap().answer else {
        panic!("expected a complete scan of rows");
    };
    assert_eq!(rows.len(), 24);
    let mut missing = scan_certificate(&page).clone();
    missing.scan_window = None;
    assert!(read_selection::verify(page.cut.as_ref().unwrap(), &missing, &[query], "cell", "pool", &fixture.signer, rtdb_host::database_runtime::install().cut_verifier()).is_err());
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "shard")]
async fn strict_scan_reuses_the_preceding_windows_certificate() {
    let mut fixture = ScanFixture::start(2).await;
    let mut query = fixture.query(1);
    let first = fixture.page(&query).await;
    assert!(!first.complete);
    let mut client = rtdb_host::database_runtime::install().evidence_client();
    fixture.verify(&first, &query, 0, &mut client);
    let end = scan_certificate(&first).scan_window.as_ref().unwrap().end.unwrap();
    let Some(proto::answer::Answer::SectionPage(section)) = &first.answers[0].answer else {
        panic!("expected a section continuation");
    };
    query.section_after = section.resume.clone();
    let next = fixture.page(&query).await;
    assert_eq!(next.cut, first.cut);
    let proof = scan_certificate(&next);
    assert_eq!(proof.scan_window.as_ref().unwrap().start, end);
    let Some(proto::cut_certificate::Opening::CriticalPlaced(proof)) = &proof.opening else { panic!("expected placed evidence") };
    assert!(proof.reuse_of.is_some());
    assert!(proof.reused_owners.contains(&0));
    fixture.verify(&next, &query, end, &mut client);
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_scan_on_one_log_verifies_home_and_its_window() {
    let mut fixture = ScanFixture::start(1).await;
    let query = fixture.query(64);
    let page = fixture.page(&query).await;
    let proof = scan_certificate(&page);
    assert!(page.complete && matches!(proof.opening, Some(proto::cut_certificate::Opening::SingleLog(_))));
    assert!(matches!(fixture.verify(&page, &query, 0, &mut ClientState::default()), Verdict::SingleLog { .. }));
    let cut = page.cut.as_ref().unwrap();
    let selection = read_selection::verify(cut, proof, &[query], "cell", "pool", &fixture.signer, rtdb_host::database_runtime::install().cut_verifier()).unwrap();
    let verified = certificate::verify_wire(proof, TENANT.0, cut.position, selection.selection(),
        &ReadKind::ScanPage { covered_from: 0 }, &mut ClientState::default()).unwrap();
    assert_eq!(verified.owners, vec![0]);
    fixture.stop().await;
}
