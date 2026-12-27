use rtdb_value::error::public;
use rtdb_trust::rights::{Right, RightSet};
use tonic::transport::Channel;

use super::*;
use rtdb_unit_store::cache::BufferPool;

use arrow_array::ArrayRef;
use rtdb_native_api::grpc::NativeClient;
use rtdb_wire::session::v1::{Capabilities, Feature, Right as ToldRight};
use rtdb_wire::v1::{self as v1, at::Selection};
use rtdb_value::{error::AnomalyCategory, id::EntityId};

#[path = "reserved_names.rs"]
mod reserved_names;

#[path = "../support/silent_control.rs"]
mod silent_control;

const CHANGE_IMAGE_HEADER: &str = "x-rtdb-changes-images";

/// A caller of `rtdb.v1.Rtdb` on the listener, beside a Flight SQL session it writes fixtures through. Each rtdb.v1
/// call carries `headers` (the caller's Basic credentials) and names `database` in its typed request.
struct V1 {
    flight: Client,
    native: NativeClient<Channel>,
    headers: MetadataMap,
    database: String,
}

impl std::ops::Deref for V1 {
    type Target = Client;
    fn deref(&self) -> &Client { &self.flight }
}

impl std::ops::DerefMut for V1 {
    fn deref_mut(&mut self) -> &mut Client { &mut self.flight }
}

/// One frame of an rtdb.v1 reply stream.
enum Frame<T> {
    Ipc(Bytes),
    Restored,
    Trailer(T),
}

impl V1 {
    async fn connect(server: &FlightServer, basic: Option<&str>) -> Self {
        Self::connect_with_database(server, basic, None).await
    }

    /// rtdb.v1 calls on `database`, beside a Flight SQL session on it.
    async fn connect_with_database(server: &FlightServer, basic: Option<&str>, database: Option<&str>) -> Self {
        let flight = Client::connect_with_database(server, basic, database).await;
        Self::beside(server, flight, basic, database.unwrap_or(DEFAULT_DATABASE)).await
    }

    /// rtdb.v1 calls on `database`, which this node's catalog need not hold, beside a Flight SQL session on the default
    /// database.
    async fn naming(server: &FlightServer, basic: Option<&str>, database: &str) -> Self {
        let flight = Client::connect(server, basic).await;
        Self::beside(server, flight, basic, database).await
    }

    async fn beside(server: &FlightServer, flight: Client, basic: Option<&str>, database: &str) -> Self {
        use base64::Engine;
        let channel = server.channel().await;
        let mut headers = MetadataMap::new();
        let basic = base64::engine::general_purpose::STANDARD.encode(basic.unwrap_or("rtdb:"));
        headers.insert("authorization", format!("Basic {basic}").parse().unwrap());
        Self { flight, native: NativeClient::new(channel), headers, database: database.into() }
    }

    fn call<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        *request.metadata_mut() = self.headers.clone();
        request
    }

    async fn capabilities(&mut self) -> std::result::Result<Capabilities, Status> {
        let request = self.call(v1::CapabilitiesRequest {});
        Ok(self.native.capabilities(request).await?.into_inner())
    }

    async fn transact(&mut self, mut request: v1::TransactRequest) -> std::result::Result<v1::Receipt, Status> {
        if request.database.is_empty() { request.database = self.database.clone(); }
        let request = self.call(request);
        Ok(self.native.transact(request).await?.into_inner())
    }

    async fn tx_status(&mut self, mut request: v1::TxStatusRequest) -> std::result::Result<v1::Receipt, Status> {
        if request.database.is_empty() { request.database = self.database.clone(); }
        let request = self.call(request);
        Ok(self.native.tx_status(request).await?.into_inner())
    }

    async fn query_stream(
        &mut self, mut request: v1::QueryRequest,
    ) -> std::result::Result<tonic::Response<tonic::Streaming<v1::QueryFrame>>, Status> {
        if request.database.is_empty() { request.database = self.database.clone(); }
        let request = self.call(request);
        self.native.query(request).await
    }
}

/// An rtdb.v1 streamed read: its reply frames, ending in a typed trailer.
trait Streamed {
    type Trailer;
    async fn frames(self, client: &mut V1) -> std::result::Result<(MetadataMap, Vec<Frame<Self::Trailer>>), Status>;
}

impl Streamed for v1::QueryRequest {
    type Trailer = v1::QueryTrailer;
    async fn frames(self, client: &mut V1) -> std::result::Result<(MetadataMap, Vec<Frame<v1::QueryTrailer>>), Status> {
        use v1::query_frame::Frame as Reply;
        let response = client.query_stream(self).await?;
        let metadata = response.metadata().clone();
        let frames: Vec<v1::QueryFrame> = response.into_inner().try_collect().await?;
        Ok((metadata, frames.into_iter().map(|frame| match frame.frame.expect("a query frame") {
            Reply::ArrowIpc(bytes) => Frame::Ipc(bytes),
            Reply::Trailer(trailer) => Frame::Trailer(trailer),
        }).collect()))
    }
}

impl Streamed for v1::ChangesRequest {
    type Trailer = v1::ChangesTrailer;
    async fn frames(mut self, client: &mut V1) -> std::result::Result<(MetadataMap, Vec<Frame<v1::ChangesTrailer>>), Status> {
        use v1::changes_frame::Frame as Reply;
        if self.database.is_empty() { self.database = client.database.clone(); }
        let request = client.call(self);
        let response = client.native.changes(request).await?;
        let metadata = response.metadata().clone();
        let frames: Vec<v1::ChangesFrame> = response.into_inner().try_collect().await?;
        Ok((metadata, frames.into_iter().map(|frame| match frame.frame.expect("a change frame") {
            Reply::ArrowIpc(bytes) => Frame::Ipc(bytes),
            Reply::Restored(_) => Frame::Restored,
            Reply::Trailer(trailer) => Frame::Trailer(trailer),
        }).collect()))
    }
}

/// The record batches the Arrow IPC stream `messages` concatenate to.
fn ipc_batches(messages: impl IntoIterator<Item = Bytes>) -> Vec<RecordBatch> {
    let stream: Vec<u8> = messages.into_iter().flat_map(|message| message.to_vec()).collect();
    StreamReader::try_new(stream.as_slice(), None).unwrap().collect::<std::result::Result<_, _>>().unwrap()
}

/// Whether the encapsulated Arrow IPC message `message` is a schema.
fn is_schema(message: &[u8]) -> bool {
    assert_eq!(message[..4], [0xff; 4]);
    arrow_ipc::root_as_message(&message[8..]).unwrap().header_as_schema().is_some()
}

#[tokio::test]
async fn forwarded_handshakes_refuse_unverified_placements_and_native_refuses_the_detached_name() {
    #[derive(Debug)]
    struct WriterPeer;

    impl rtdb_flight_sql::FlightPeerVerifier for WriterPeer {
        fn verify(&self, proof: &str, _: &rtdb_session::node_runtime::Database) -> Result<std::net::IpAddr> {
            assert_eq!(proof, "writer-fixture");
            Ok(std::net::Ipv4Addr::LOCALHOST.into())
        }
    }

    let ports = FlightPorts { forwarded_peer: Some(Arc::new(WriterPeer)), ..Default::default() };
    let running = Running::start_with_ports(Some("secret"), FlightTransport::default(), ports, &["application"]).await;
    let channel = running.server.channel().await;
    let mut raw = FlightServiceClient::new(channel);
    let handshake = |database: &'static str| {
        let mut request = Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
        let headers = request.metadata_mut();
        headers.insert("authorization", "Basic cnRkYjpzZWNyZXQ=".parse().unwrap());
        headers.insert("x-rtdb-database", database.parse().unwrap());
        headers.insert(rtdb_flight_sql::FORWARDED_PEER_HEADER, "writer-fixture".parse().unwrap());
        request
    };

    let missing = raw.handshake(handshake("unattached")).await.err().expect("an unverified placement must be refused");
    assert_eq!(missing.code(), tonic::Code::Unauthenticated);

    let _session = Client::connect_with_peer(
        &running.server, Some("rtdb:secret"), Some("application"), Some("writer-fixture"),
    ).await;
    let mut native = V1::naming(&running.server, Some("rtdb:secret"), "application").await;
    running.detach("application").await;
    let detached = native.tx_status(v1::TxStatusRequest { retry_key: v1_retry_key(7), ..Default::default() }).await.unwrap_err();
    assert_eq!(detached.code(), tonic::Code::PermissionDenied);
    error(detached, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED.kind);
    let reopened = raw.handshake(handshake("application")).await.err().expect("a detached placement cannot verify the forwarder");
    assert_eq!(reopened.code(), tonic::Code::Unauthenticated);
    running.stop().await;
}

#[tokio::test]
async fn exact_replica_reads_serve_only_exact_queries_of_databases_outside_the_writer_catalog() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use rtdb_auth::{Method, MethodRule, PasswordHash, PolicyGrant};
    use rtdb_database::read_progress::InflightBasis;
    use rtdb_adapter_feeds::read_tokens::ReadTokens;
    use rtdb_history::attachment::read_selector::ReadSelector;
    use rtdb_native_api::grpc::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver, ExactReplicaTarget};
    use rtdb_session::serving::Attachment;
    use rtdb_domain::scope::ScopeGrant;
    use tokio_util::sync::CancellationToken;

    let installation = uuid::Uuid::new_v4();
    let instance = uuid::Uuid::new_v4();

    struct Resolver(std::sync::Mutex<Option<ExactReplicaAttachment>>);
    impl std::fmt::Debug for Resolver {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Resolver") }
    }
    impl ExactReplicaResolver for Resolver {
        fn resolve(&self, database: &str) -> Option<ExactReplicaAttachment> {
            self.0.lock().unwrap().as_ref().filter(|item| item.target.database == database).cloned()
        }
    }

    struct CountedReplica {
        inner: Arc<Attachment>,
        opens: AtomicUsize,
        tokens: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ExactReplicaRead for CountedReplica {
        fn database_id(&self) -> [u8; 16] { self.inner.placed().database_id() }

        fn capability_scope(&self) -> Option<(&str, &[u8])> { self.inner.placed().capability_scope() }

        fn read_tokens(&self) -> ReadTokens {
            self.tokens.fetch_add(1, Ordering::Relaxed);
            self.inner.read_tokens()
        }

        async fn admit(&self, at: rtdb_history::attachment::read_selector::ReadSelector, now: Timestamp, cancel: &tokio_util::sync::CancellationToken) -> Result<rtdb_database::held_read::HeldRead> {
            self.opens.fetch_add(1, Ordering::Relaxed);
            self.inner.admit(at, now, cancel).await
        }

        async fn clear_erased_since(&self, basis: &InflightBasis, cancel: &CancellationToken) -> Result<rtdb_database::delivery::cleared::Cleared<()>> {
            self.inner.clear_erased_since(basis, cancel).await
        }
    }

    let resolver = Arc::new(Resolver(std::sync::Mutex::new(None)));
    let native = support::Native { exact_replicas: Some(resolver.clone()), ..Default::default() };
    let read = RightSet::only(Right::Read);
    let auth = AuthConfig::UserList {
        users: ["rtdb", "label-a", "empty-labels", "public-only"].into_iter()
            .map(|name| (name.into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret", rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))).collect(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [
            ("rtdb".into(), [("*".into(), PolicyGrant::rights(RightSet::ALL))].into()),
            ("label-a".into(), [("replica-only".into(), PolicyGrant::scoped(
                read.with(Right::ReadProtected), ScopeGrant { read: [b"a".to_vec()].into(), ..Default::default() },
            ))].into()),
            ("empty-labels".into(), [("replica-only".into(), PolicyGrant::scoped(read, ScopeGrant::default()))].into()),
            ("public-only".into(), [("replica-only".into(), PolicyGrant::rights(read))].into()),
        ].into(),
    };
    let running = Running::start_with_grpc(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        support::Grpc { native: Some(native), auth: Some(auth), ..Default::default() }, &["writer-db"],
    ).await;
    let driver = running.serving("writer-db");
    let id = driver.placed().database_id();
    let counted = Arc::new(CountedReplica { inner: driver.clone(), opens: AtomicUsize::new(0), tokens: AtomicUsize::new(0) });
    *resolver.0.lock().unwrap() = Some(ExactReplicaAttachment {
        target: ExactReplicaTarget {
            database: "replica-only".into(), id, birth_key: id.to_vec(),
            cell: "cell".to_owned().try_into().unwrap(), pool: "pool".to_owned().try_into().unwrap(),
            access: rtdb_history::attachment::access::AttachmentAccess::Open, installation, instance,
        },
        storage: driver.placed().files().clone(),
        read: counted.clone(),
        memory: Arc::clone(&running.cell.memory),
        cpu: None,
    });
    assert!(running.node.catalog().database("replica-only").is_err());

    let mut writer = V1::connect_with_database(&running.server, Some("rtdb:secret"), Some("writer-db")).await;
    async fn commit(writer: &mut V1, id: i64, key_byte: u8) -> v1::Basis {
        let request = v1::TransactRequest {
            window: support::any_time(),
            retry_key: v1_retry_key(key_byte),
            ops: vec![v1::Op {
                op: Some(v1::op::Op::Put(v1::Put {
                                        table: "items".into(),
                    rows: vec![v1::Row {
                        cells: [
                            ("_id".into(), integer_cell(id)),
                            ("n".into(), integer_cell(id * 10)),
                        ].into(),
                        ..Default::default()
                    }],
                    if_absent: Some(false),
                })),
            }],
            ..Default::default()
        };
        writer.transact(request).await.unwrap().basis.unwrap()
    }
    let first = commit(&mut writer, 1, 1).await;
    let second = commit(&mut writer, 2, 2).await;

    let mut replica = V1::naming(&running.server, Some("rtdb:secret"), "replica-only").await;
    let capabilities = replica.capabilities().await.unwrap();
    assert!(capabilities.features.contains(&(Feature::ExactRead as i32)));

    let exact_request = |basis: v1::Basis| v1::QueryRequest {
        source: Some(v1::Source {
                        at: Some(v1::At { selection: Some(v1::at::Selection::Exactly(basis)) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, n FROM items ORDER BY _id".into(),
        require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
        ..Default::default()
    };
    let at_least_request = |basis: v1::Basis, page: Option<v1::Page>| v1::QueryRequest {
        source: Some(v1::Source {
                        at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(basis)) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, n FROM items ORDER BY _id".into(),
        page,
        require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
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

    let enrolled = resolver.0.lock().unwrap().clone().unwrap();
    let mut wrong_pool = enrolled.clone();
    wrong_pool.target.pool = "other-pool".to_owned().try_into().unwrap();
    let mut wrong_birth = enrolled.clone();
    wrong_birth.target.birth_key.push(1);
    for different_attachment in [wrong_pool, wrong_birth] {
        *resolver.0.lock().unwrap() = Some(different_attachment);
        let before = (counted.opens.load(Ordering::Relaxed), counted.tokens.load(Ordering::Relaxed));
        assert!(get::<_, v1::QueryTrailer>(&mut replica, exact_request(first.clone())).await.is_err());
        assert_eq!((counted.opens.load(Ordering::Relaxed), counted.tokens.load(Ordering::Relaxed)), before);
    }
    *resolver.0.lock().unwrap() = Some(enrolled);

    let (batches, page_one): (Vec<RecordBatch>, v1::QueryTrailer) = get(
        &mut replica,
        at_least_request(first.clone(), Some(v1::Page { limit: 1, after: Vec::new() })),
    ).await.unwrap();
    assert_eq!(ints(&batches), vec![1]);
    assert_eq!(page_one.basis.as_ref().unwrap().value, second.value);
    let next = page_one.next.clone().expect("continuation token");
    let protected = |key, id, label: &'static [u8]| v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(key),
        ops: vec![
            v1::Op { op: Some(v1::op::Op::Declare(v1::Declare {
                table: "public.protected_rows".into(),
                change: Some(v1::declare::Change::Visibility(v1::Visibility { column: "label".into() })),
            })) },
            v1::Op { op: Some(v1::op::Op::Put(v1::Put {
                table: "public.protected_rows".into(),
                rows: vec![v1::Row { cells: [
                    ("_id".into(), integer_cell(id)),
                    ("_valid_from".into(), integer_cell(0)),
                    ("label".into(), scalar_cell(Arc::new(arrow_array::BinaryArray::from_vec(vec![label])))),
                ].into() }],
                if_absent: Some(false),
            })) },
        ],
        ..Default::default()
    };
    assert!(matches!(writer.transact(protected(10, 10, b"a")).await.unwrap().outcome, Some(v1::receipt::Outcome::Then(_))));
    let mut hidden = protected(11, 11, b"b");
    hidden.ops.remove(0);
    let hidden = writer.transact(hidden).await.unwrap();
    assert!(matches!(hidden.outcome, Some(v1::receipt::Outcome::Then(_))));

    let channel = running.server.channel().await;
    let mut native = NativeClient::new(channel);
    for user in ["label-a", "empty-labels", "public-only"] {
        use base64::Engine;
        use rtdb_wire::error::v1::{Error, ErrorKind, OutcomeEffect};

        let before = (counted.opens.load(Ordering::Relaxed), counted.tokens.load(Ordering::Relaxed));
        for mut query in [
            exact_request(hidden.basis.clone().unwrap()),
            at_least_request(first.clone(), None),
            at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next.clone() })),
        ] {
            query.database = "replica-only".into();
            let mut request = Request::new(query);
            let basic = base64::engine::general_purpose::STANDARD.encode(format!("{user}:secret"));
            request.metadata_mut().insert("authorization", format!("Basic {basic}").parse().unwrap());
            let error = native.query(request).await.unwrap_err();
            let detail = Error::decode(error.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap()).unwrap();
            assert_eq!(detail.kind, ErrorKind::Unsupported as i32);
            assert_eq!(detail.feature.as_deref(), Some("row-visibility"));
            assert_eq!(detail.diagnostics.unwrap().effect, OutcomeEffect::NotApplied as i32);
        }
        assert_eq!((counted.opens.load(Ordering::Relaxed), counted.tokens.load(Ordering::Relaxed)), before);
    }
    let before = (counted.opens.load(Ordering::Relaxed), counted.tokens.load(Ordering::Relaxed));
    narrowed_replica_capability_is_refused(
        resolver.clone(), id,
        [
            exact_request(hidden.basis.clone().unwrap()),
            at_least_request(first.clone(), None),
            at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next.clone() })),
        ],
    ).await;
    assert_eq!((counted.opens.load(Ordering::Relaxed), counted.tokens.load(Ordering::Relaxed)), before);
    let _third = commit(&mut writer, 3, 3).await;
    let (batches, page_two): (Vec<RecordBatch>, v1::QueryTrailer) = get(
        &mut replica,
        at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next.clone() })),
    ).await.unwrap();
    assert_eq!(ints(&batches), vec![2]);
    assert_eq!(page_two.basis.as_ref().unwrap().value, second.value);
    assert!(page_two.next.is_none());

    // A run that answered in another order would pass over other rows than the ones that page one sent.
    let tokens = running.token_authority("writer-db");
    let (sealed, issuer) = tokens.resume_page_in(&next, None, rtdb_value::timestamp::Timestamp(0)).await.unwrap();
    let reordered = rtdb_value::coord::PageToken { sent: [9; 32], ..sealed };
    let reordered = issuer.seal_page_in(&reordered, None, rtdb_value::timestamp::Timestamp(i64::MAX)).await.unwrap();
    let error = get::<_, v1::QueryTrailer>(
        &mut replica, at_least_request(first.clone(), Some(v1::Page { limit: 1, after: reordered })),
    ).await.unwrap_err();
    assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&error).unwrap().code.name, rtdb_native_api::errors::PAGE_ORDER_CHANGED.name);

    let mut wrong_sql = at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next.clone() }));
    wrong_sql.sql = "SELECT _id FROM items ORDER BY _id".into();
    assert_eq!(get::<_, v1::QueryTrailer>(&mut replica, wrong_sql).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    assert_eq!(
        get::<_, v1::QueryTrailer>(&mut replica, at_least_request(first.clone(), Some(v1::Page { limit: 0, after: Vec::new() }))).await.unwrap_err().code(),
        tonic::Code::InvalidArgument,
    );

    let latest = v1::QueryRequest {
        source: Some(v1::Source { at: None, layer: v1::Layer::Merged as i32 }),
        sql: "SELECT _id FROM items".into(),
        require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
        ..Default::default()
    };
    assert_eq!(get::<_, v1::QueryTrailer>(&mut replica, latest).await.unwrap_err().code(), tonic::Code::Unimplemented);
    let mut tracked = exact_request(first.clone());
    tracked.track = true;
    assert_eq!(get::<_, v1::QueryTrailer>(&mut replica, tracked).await.unwrap_err().code(), tonic::Code::Unimplemented);
    assert_eq!(replica.tx_status(v1::TxStatusRequest { retry_key: v1_retry_key(1), ..Default::default() }).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(replica.transact(v1::TransactRequest { window: support::any_time(), retry_key: v1_retry_key(9), ..Default::default() }).await.unwrap_err().code(), tonic::Code::PermissionDenied);

    *resolver.0.lock().unwrap() = None;
    let error = get::<_, v1::QueryTrailer>(
        &mut replica, at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next.clone() })),
    ).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
    let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error).unwrap();
    assert_eq!(anomaly.kind, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED.kind);

    let mut db_writer = V1::connect_with_database(&running.server, Some("rtdb:secret"), Some("writer-db")).await;
    let (batches, resumed): (Vec<RecordBatch>, v1::QueryTrailer) = get(
        &mut db_writer,
        at_least_request(first.clone(), Some(v1::Page { limit: 1, after: next })),
    ).await.unwrap();
    assert_eq!(ints(&batches), vec![2]);
    assert_eq!(resumed.basis.as_ref().unwrap().value, second.value);
    assert!(resumed.next.is_none());
    let (batches, trailer): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut db_writer, exact_request(first.clone())).await.unwrap();
    assert_eq!(ints(&batches), vec![1]);
    assert_eq!(trailer.basis.unwrap().value, first.value);
    let linearizable = v1::QueryRequest {
        source: Some(v1::Source {
                        at: Some(v1::At { selection: Some(v1::at::Selection::Linearizable(())) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT 1".into(),
        require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
        ..Default::default()
    };
    get::<_, v1::QueryTrailer>(&mut db_writer, linearizable).await.unwrap();
    running.stop().await;
}

async fn narrowed_replica_capability_is_refused(
    resolver: Arc<dyn rtdb_native_api::grpc::ExactReplicaResolver>, id: [u8; 16], queries: [v1::QueryRequest; 3],
) {
    use rtdb_crypto::{ConnectionProof, signed::Signed};
    use rtdb_net::Network;
    use rtdb_trust::{
        capability::{Chain, Coverage, LabelCoverage, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRef, RootRule, RootSet, RootTransition, RootVersions},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_domain::scope::ScopeGrant;
    use rtdb_domain::{names::{CellName, PoolName, RootId}};
    use rtdb_wire::error::v1::{Error, ErrorKind, OutcomeEffect};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    struct Roots(Arc<TrustRootFreshness>);
    impl std::fmt::Debug for Roots {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("ReplicaTrustRoots") }
    }
    #[async_trait::async_trait]
    impl rtdb_auth::TrustRootLookup for Roots {
        async fn roots_for(&self, _: &str, _: RootVersions) -> Result<Arc<TrustRootFreshness>> {
            Ok(Arc::clone(&self.0))
        }

        fn configured_position(&self, _: &str, digest: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition> {
            self.0.observed()?.configured_position(digest)
        }
    }

    const HOST: &str = "replica.test";
    let server = rcgen::generate_simple_self_signed(vec![HOST.into()]).unwrap();
    let holder = rcgen::generate_simple_self_signed(Vec::<String>::new()).unwrap();
    let ConnectionProof::Keyed(subject_key) = ConnectionProof::from_x509_der(holder.cert.der()).unwrap()
        else { panic!("the holder proves its key") };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions().unwrap()
        .with_client_cert_verifier(rtdb_net::tls::validation::optional_client_possession(&provider))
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
    let root_id = RootId::try_from("replica-reader".to_owned()).unwrap();
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let roots = RootSet::genesis().apply(RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights },
        rule: RootRule::Single { key: signer.slot().key().clone() },
    }).unwrap();
    let monotonic = rtdb_effects::system::monotonic();
    let freshness = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
    freshness.install(PoolRoots::new(CellName::try_from("cell".to_owned()).unwrap(), PoolName::try_from("pool".to_owned()).unwrap(), roots, None).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(&monotonic));
    let running = Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        support::Grpc {
            native: Some(support::Native { exact_replicas: Some(resolver), ..Default::default() }),
            trust_roots: Some(Arc::new(Roots(freshness))), tls: Some(tls), ..Default::default()
        }, &[],
    ).await;
    let network = rtdb_net::TcpNetwork::new(monotonic);
    let stream = network.dial(running.server.address(), Duration::from_secs(5)).await.unwrap()
        .secure_client(HOST.try_into().unwrap(), Arc::new(client_tls), Duration::from_secs(5)).await.unwrap();
    let channel = rtdb_grpc::client::channel(Channel::from_static("http://replica.test"), stream).await.unwrap();
    let mut native = NativeClient::new(channel);
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: cell.clone(), root: RootRef::Operator(root_id), root_version: 1, parent_digest: [0; 32], subject_key,
        coverage: Coverage::Database {
            id, birth_key: id.to_vec(),
            labels: LabelCoverage::Only(ScopeGrant { read: [b"a".to_vec()].into(), ..Default::default() }),
        },
        rights, expires_at: Timestamp(running.node.now().0 + 60_000_000), access: None,
    };
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, Signed::sign(&leaf, &signer).unwrap()).unwrap().encode_base64url();
    for mut query in queries {
        query.database = "replica-only".into();
        let mut request = Request::new(query);
        request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, chain.parse().unwrap());
        let error = native.query(request).await.unwrap_err();
        let detail = Error::decode(error.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap()).unwrap();
        assert_eq!(detail.kind, ErrorKind::Unsupported as i32);
        assert_eq!(detail.feature.as_deref(), Some("row-visibility"));
        assert_eq!(detail.diagnostics.unwrap().effect, OutcomeEffect::NotApplied as i32);
    }
    running.stop().await;
}

#[tokio::test]
async fn exact_replica_mid_stream_erasure_and_revocation_abort_delivery() {
    use rtdb_keys::KeyService;
    use rtdb_keys::memory::LocalKeyService;
    use rtdb_native_api::grpc::{ExactReplicaAttachment, ExactReplicaResolver, ExactReplicaTarget};
    use rtdb_session::serving::Attachment;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let installation = uuid::Uuid::new_v4();
    let instance = uuid::Uuid::new_v4();
    let database = support::database_uuid("writer-db", 0);
    let key_fixture = Arc::new(LocalKeyService::new(rtdb_effects::system::entropy()));
    let keys: Arc<dyn KeyService> = key_fixture.clone();
    let token_db = support::database_uuid("token-series", 0);
    let successor_db = support::database_uuid("successor-series", 0);
    let token_gen = fixture_generation(token_db);
    let data_gen = fixture_generation(database);
    let successor_gen = fixture_generation(successor_db);
    let token_key = rtdb_token_issuer::TokenKey::create(keys.as_ref(), token_gen).await.unwrap();
    keys.create(data_gen).await.unwrap();
    keys.create(successor_gen).await.unwrap();

    let tokens: Arc<dyn rtdb_keys::tokens::TokenKeyRing> = Arc::new(
        rtdb_token_issuer::StoredTokenKeyRing::new(Arc::clone(&keys), token_gen.space, Arc::new(FixtureTokenKeys(token_key))),
    );

    /// The Multi writer's reads, under page tokens from `tokens` and the key generation the test names active.
    struct FencedExactDriver {
        inner: Arc<Attachment>,
        tokens: Arc<dyn rtdb_keys::tokens::TokenKeyRing>,
        keys: Arc<dyn KeyService>,
        database: uuid::Uuid,
        data_generations: [rtdb_keys::names::KeyName; 2],
        active_generation: AtomicUsize,
        delivery_calls: AtomicUsize,
        pause_on_call: AtomicUsize,
        paused: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    #[async_trait]
    impl rtdb_native_api::grpc::ExactReplicaRead for FencedExactDriver {
        fn database_id(&self) -> [u8; 16] { self.inner.placed().database_id() }

        fn capability_scope(&self) -> Option<(&str, &[u8])> { self.inner.placed().capability_scope() }
        fn read_tokens(&self) -> rtdb_adapter_feeds::read_tokens::ReadTokens {
            rtdb_adapter_feeds::read_tokens::ReadTokens::new(
                self.database,
                Arc::clone(&self.tokens),
                self.inner.placed().files().engine_files().object_store().ephemeral_custody(),
                Arc::clone(self.inner.placed().files().engine_files().object_store().keys().entropy()),
                rtdb_keys::memory::object_name_key(),
            )
        }

        async fn clear_erased_since(
            &self, basis: &rtdb_database::read_progress::InflightBasis, cancellation: &tokio_util::sync::CancellationToken,
        ) -> Result<rtdb_database::delivery::cleared::Cleared<()>> {
            let call = self.delivery_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if call == self.pause_on_call.load(Ordering::SeqCst) {
                self.paused.notify_one();
                self.resume.notified().await;
            }
            let active = self.data_generations[self.active_generation.load(Ordering::SeqCst)];
            if self.keys.state(active).await? == rtdb_keys::GenerationState::Destroyed {
                return Err(rtdb_blob::error::Error::ErasedUnderView.into());
            }
            self.inner.placed().clear_erased_since(basis, cancellation).await
        }

        async fn admit(&self, at: rtdb_history::attachment::read_selector::ReadSelector, now: Timestamp, cancellation: &tokio_util::sync::CancellationToken) -> Result<rtdb_database::held_read::HeldRead> {
            self.inner.query().admit(at, now, cancellation).await
        }

    }

    struct Resolver(std::sync::Mutex<Option<ExactReplicaAttachment>>);
    impl std::fmt::Debug for Resolver {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Resolver") }
    }
    impl ExactReplicaResolver for Resolver {
        fn resolve(&self, database: &str) -> Option<ExactReplicaAttachment> {
            self.0.lock().unwrap().as_ref().filter(|item| item.target.database == database).cloned()
        }
    }

    let resolver = Arc::new(Resolver(std::sync::Mutex::new(None)));
    let native = support::Native { exact_replicas: Some(resolver.clone()), ..Default::default() };
    let auth = AuthConfig::UserList {
        users: [("rtdb".into(), rtdb_auth::LocalAccount::new(rtdb_auth::PasswordHash::bcrypt("secret", rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![rtdb_auth::MethodRule::any(rtdb_auth::Method::Password)],
        grants: [("rtdb".into(), [("*".into(), rtdb_auth::PolicyGrant::rights(RightSet::ALL))].into())].into(),
    };
    let running = Running::start_with_grpc(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        support::Grpc { native: Some(native), auth: Some(auth), ..Default::default() }, &["writer-db"],
    ).await;
    let inner = running.serving("writer-db");
    assert_eq!(inner.placed().database_id(), *database.as_bytes());
    let storage = inner.placed().files().clone();
    let fenced = Arc::new(FencedExactDriver {
        inner,
        tokens,
        keys: Arc::clone(&keys),
        database,
        data_generations: [data_gen, successor_gen],
        active_generation: AtomicUsize::new(0),
        delivery_calls: AtomicUsize::new(0),
        pause_on_call: AtomicUsize::new(0),
        paused: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
    });
    let attachment = |attached_instance| ExactReplicaAttachment {
        target: ExactReplicaTarget {
            database: "replica-only".into(), id: *database.as_bytes(), birth_key: database.as_bytes().to_vec(),
            cell: "cell".to_owned().try_into().unwrap(), pool: "pool".to_owned().try_into().unwrap(),
            access: rtdb_history::attachment::access::AttachmentAccess::Open, installation, instance: attached_instance,
        },
        read: fenced.clone(),
        storage: storage.clone(),
        memory: Arc::clone(&running.cell.memory),
        cpu: None,
    };
    *resolver.0.lock().unwrap() = Some(attachment(instance));

    let mut writer = V1::connect_with_database(&running.server, Some("rtdb:secret"), Some("writer-db")).await;
    async fn commit(writer: &mut V1, id: i64, key_byte: u8) -> v1::Basis {
        let request = v1::TransactRequest {
            window: support::any_time(),
            retry_key: v1_retry_key(key_byte),
            ops: vec![v1::Op {
                op: Some(v1::op::Op::Put(v1::Put {
                                        table: "items".into(),
                    rows: vec![v1::Row {
                        cells: [
                            ("_id".into(), integer_cell(id)),
                            ("n".into(), integer_cell(id * 10)),
                        ].into(),
                        ..Default::default()
                    }],
                    if_absent: Some(false),
                })),
            }],
            ..Default::default()
        };
        writer.transact(request).await.unwrap().basis.unwrap()
    }
    let first = commit(&mut writer, 1, 1).await;
    let _second = commit(&mut writer, 2, 2).await;

    let mut replica = V1::naming(&running.server, Some("rtdb:secret"), "replica-only").await;
    let multi_batch_query = v1::QueryRequest {
        source: Some(v1::Source {
                        at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(first.clone())) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, n FROM items WHERE _id = 1 UNION ALL SELECT _id, n FROM items WHERE _id = 2".into(),
        require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
        ..Default::default()
    };
    async fn open_stream(
        client: &mut V1, request: v1::QueryRequest,
    ) -> std::result::Result<tonic::Streaming<v1::QueryFrame>, Status> {
        Ok(client.query_stream(request).await?.into_inner())
    }
    fn ipc(frame: v1::QueryFrame) -> Bytes {
        match frame.frame {
            Some(v1::query_frame::Frame::ArrowIpc(bytes)) => bytes,
            _ => panic!("expected an Arrow IPC frame"),
        }
    }

    fenced.delivery_calls.store(0, Ordering::SeqCst);
    fenced.pause_on_call.store(3, Ordering::SeqCst);
    let mut stream = open_stream(&mut replica, multi_batch_query.clone()).await.unwrap();
    let schema_frame = ipc(stream.next().await.unwrap().unwrap());
    assert!(is_schema(&schema_frame));
    let first_batch_frame = ipc(stream.next().await.unwrap().unwrap());
    let batch_one = ipc_batches([schema_frame, first_batch_frame]);
    assert!(!ints(&batch_one).is_empty());

    tokio::time::timeout(Duration::from_secs(5), fenced.paused.notified()).await.unwrap();
    key_fixture.destroy_fixture_generation(data_gen).await.unwrap();
    fenced.resume.notify_one();

    let mid_stream_err = stream.next().await.unwrap().unwrap_err();
    assert_eq!(mid_stream_err.code(), tonic::Code::NotFound);
    error(mid_stream_err, rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotRetained));

    fenced.pause_on_call.store(0, Ordering::SeqCst);
    let retired_err = get::<_, v1::QueryTrailer>(&mut replica, multi_batch_query.clone()).await.unwrap_err();
    assert_eq!(retired_err.code(), tonic::Code::NotFound);
    error(retired_err, rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotRetained));

    fenced.active_generation.store(1, Ordering::SeqCst);
    let (batches, _): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut replica, multi_batch_query.clone()).await.unwrap();
    let mut ids = ints(&batches);
    ids.sort();
    assert_eq!(ids, vec![1, 2]);

    fenced.delivery_calls.store(0, Ordering::SeqCst);
    fenced.pause_on_call.store(3, Ordering::SeqCst);
    let mut stream = open_stream(&mut replica, multi_batch_query.clone()).await.unwrap();
    let schema_frame = ipc(stream.next().await.unwrap().unwrap());
    let first_batch_frame = ipc(stream.next().await.unwrap().unwrap());
    let batch_one = ipc_batches([schema_frame, first_batch_frame]);
    assert!(!ints(&batch_one).is_empty());

    tokio::time::timeout(Duration::from_secs(5), fenced.paused.notified()).await.unwrap();
    *resolver.0.lock().unwrap() = Some(attachment(uuid::Uuid::new_v4()));
    fenced.resume.notify_one();

    let revoked_err = stream.next().await.unwrap().unwrap_err();
    assert_eq!(revoked_err.code(), tonic::Code::Unavailable);

    *resolver.0.lock().unwrap() = Some(attachment(instance));
    running.attach("different-birth").await;
    let different = running.serving("different-birth");
    let different_id = different.placed().database_id();
    fenced.delivery_calls.store(0, Ordering::SeqCst);
    let mut stream = open_stream(&mut replica, multi_batch_query.clone()).await.unwrap();
    assert!(is_schema(&ipc(stream.next().await.unwrap().unwrap())));
    ipc(stream.next().await.unwrap().unwrap());
    tokio::time::timeout(Duration::from_secs(5), fenced.paused.notified()).await.unwrap();
    let mut rebound = attachment(instance);
    rebound.target.id = different_id;
    rebound.target.birth_key = different_id.to_vec();
    rebound.storage = different.placed().files().clone();
    rebound.read = different;
    *resolver.0.lock().unwrap() = Some(rebound);
    fenced.resume.notify_one();
    assert_eq!(stream.next().await.unwrap().unwrap_err().code(), tonic::Code::Unavailable);

    fenced.pause_on_call.store(0, Ordering::SeqCst);
    *resolver.0.lock().unwrap() = Some(attachment(instance));
    let paged_query = |after: Vec<u8>| v1::QueryRequest {
        source: Some(v1::Source {
                        at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(first.clone())) }),
            layer: v1::Layer::Merged as i32,
        }),
        sql: "SELECT _id, n FROM items ORDER BY _id".into(),
        page: Some(v1::Page { limit: 1, after }),
        require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
        ..Default::default()
    };
    let (batches, page_one): (Vec<RecordBatch>, v1::QueryTrailer) = get(&mut replica, paged_query(Vec::new())).await.unwrap();
    assert_eq!(ints(&batches), vec![1]);
    let token = page_one.next.expect("continuation token");

    key_fixture.destroy_fixture_generation(token_gen).await.unwrap();
    let token_err = get::<_, v1::QueryTrailer>(&mut replica, paged_query(token)).await.unwrap_err();
    assert_eq!(token_err.code(), tonic::Code::NotFound);
    error(token_err, rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotRetained));

    running.stop().await;
}

/// The driver holds the answer before its second batch until the proof of the caller's account is too old.
#[tokio::test]
async fn an_account_that_its_provider_withdraws_ends_a_query_at_the_next_frame() {
    use rtdb_auth::test_issuer::{IssuerAnswer, TestIssuer};
    use rtdb_native_api::grpc::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver, ExactReplicaTarget};
    use rtdb_session::serving::Attachment;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const PROOF_AGE: Duration = Duration::from_secs(1);

    struct HeldFrame {
        inner: Arc<Attachment>,
        issuer: Arc<TestIssuer>,
        then: IssuerAnswer,
        frames: AtomicUsize,
    }

    #[async_trait]
    impl ExactReplicaRead for HeldFrame {
        fn database_id(&self) -> [u8; 16] { self.inner.placed().database_id() }
        fn capability_scope(&self) -> Option<(&str, &[u8])> { self.inner.placed().capability_scope() }
        fn read_tokens(&self) -> rtdb_adapter_feeds::read_tokens::ReadTokens { self.inner.placed().read_tokens() }

        async fn admit(&self, at: rtdb_history::attachment::read_selector::ReadSelector, now: Timestamp, cancellation: &tokio_util::sync::CancellationToken) -> Result<rtdb_database::held_read::HeldRead> {
            self.inner.query().admit(at, now, cancellation).await
        }

        async fn clear_erased_since(
            &self, basis: &rtdb_database::read_progress::InflightBasis, cancellation: &tokio_util::sync::CancellationToken,
        ) -> Result<rtdb_database::delivery::cleared::Cleared<()>> {
            // The schema and the first batch go before.
            if self.frames.fetch_add(1, Ordering::SeqCst) == 2 {
                self.issuer.answers(self.then);
                tokio::time::sleep(PROOF_AGE + Duration::from_millis(100)).await;
            }
            self.inner.placed().clear_erased_since(basis, cancellation).await
        }
    }

    #[derive(Default)]
    struct Resolver(std::sync::Mutex<Option<ExactReplicaAttachment>>);
    impl std::fmt::Debug for Resolver {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Resolver") }
    }
    impl ExactReplicaResolver for Resolver {
        fn resolve(&self, database: &str) -> Option<ExactReplicaAttachment> {
            self.0.lock().unwrap().as_ref().filter(|item| item.target.database == database).cloned()
        }
    }

    for (then, ends) in [(IssuerAnswer::Vouches, false), (IssuerAnswer::Refuses, true)] {
        let resolver = Arc::new(Resolver::default());
        let issuer = TestIssuer::vouching();
        let grpc = support::Grpc {
            native: Some(support::Native { exact_replicas: Some(resolver.clone()), ..Default::default() }),
            auth: Some(AuthConfig::OpenIdConnect(TestIssuer::config(PROOF_AGE))), issuer: Some(Arc::clone(&issuer)),
            ..Default::default()
        };
        let running = Running::start_with_grpc(None, FlightTransport::default(), FlightPorts::default(), grpc, &["writer-db"]).await;
        let inner = running.serving("writer-db");
        let id = inner.placed().database_id();
        let storage = inner.placed().files().clone();
        *resolver.0.lock().unwrap() = Some(ExactReplicaAttachment {
            target: ExactReplicaTarget {
                database: "replica-only".into(), id, birth_key: id.to_vec(),
                cell: "cell".to_owned().try_into().unwrap(), pool: "pool".to_owned().try_into().unwrap(),
                access: rtdb_history::attachment::access::AttachmentAccess::Open, installation: uuid::Uuid::new_v4(), instance: uuid::Uuid::new_v4(),
            },
            read: Arc::new(HeldFrame { inner, issuer, then, frames: AtomicUsize::new(0) }),
            storage,
            memory: Arc::clone(&running.cell.memory),
            cpu: None,
        });

        let mut writer = V1::connect_with_database(&running.server, Some("login:secret"), Some("writer-db")).await;
        let rows = [1, 2].map(|id| v1::Row {
            cells: [("_id".into(), integer_cell(id)), ("n".into(), integer_cell(id * 10))].into(), ..Default::default()
        });
        let put = v1::op::Op::Put(v1::Put { table: "items".into(), rows: rows.into(), if_absent: Some(false) });
        let written = writer.transact(v1::TransactRequest {
            window: support::any_time(),
            retry_key: v1_retry_key(1), ops: vec![v1::Op { op: Some(put) }], ..Default::default()
        }).await.unwrap().basis.unwrap();

        let mut reader = V1::naming(&running.server, Some("login:secret"), "replica-only").await;
        let mut answer = reader.query_stream(v1::QueryRequest {
            source: Some(v1::Source {
                at: Some(v1::At { selection: Some(v1::at::Selection::AtLeast(written)) }), layer: v1::Layer::Merged as i32,
            }),
            sql: "SELECT _id, n FROM items WHERE _id = 1 UNION ALL SELECT _id, n FROM items WHERE _id = 2".into(),
            require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
            ..Default::default()
        }).await.unwrap().into_inner();
        let (mut messages, mut refused, mut whole) = (Vec::new(), None, false);
        while let Some(frame) = answer.next().await {
            match frame.map(|frame| frame.frame) {
                Ok(Some(v1::query_frame::Frame::ArrowIpc(message))) => messages.push(message),
                Ok(Some(v1::query_frame::Frame::Trailer(_))) => whole = true,
                Ok(None) => panic!("a frame without content"),
                Err(status) => { refused = Some(status); break; }
            }
        }
        let read = ints(&ipc_batches(messages));
        assert_eq!((read.len(), whole), if ends { (1, false) } else { (2, true) }, "{then:?}");
        assert_eq!(refused.is_some(), ends, "{then:?}");
        if let Some(refused) = refused {
            error(refused, rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied));
        }
        running.stop().await;
    }
}

/// Two reads of one cut claim the same rows. Their claims can differ in the current valid time alone: a linearizable read
/// takes the node's clock, and a read of an exact basis the time of its cut.
async fn assert_same_reads(running: &Running, actual: &Option<v1::Claim>, expected: &Option<v1::Claim>) {
    assert_eq!(actual.is_some(), expected.is_some());
    let (Some(actual), Some(expected)) = (actual, expected) else { return };
    let authority = running.token_authority("rtdb");
    let open = async |claim: &v1::Claim| {
        authority.open_claim(&rtdb_domain::claim::evidence::Claim::from_bytes(claim.value.clone())).await.unwrap()
    };
    let (actual, expected) = (open(actual).await, open(expected).await);
    assert_eq!((actual.basis, &actual.footprint, actual.live_at), (expected.basis, &expected.footprint, expected.live_at));
    assert!(actual.valid_at.is_some() && expected.valid_at.is_some(), "a tracked query names the valid time it read at");
}

fn input(sql: &str) -> v1::QueryRequest {
    v1::QueryRequest {
        source: Some(v1::Source {
                        at: None,
            layer: v1::Layer::Merged as i32,
        }),
        sql: sql.into(),
        require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
        ..Default::default()
    }
}

async fn get<M: Streamed<Trailer = R>, R>(
    client: &mut V1,
    message: M,
) -> std::result::Result<(Vec<RecordBatch>, R), Status> {
    let (batches, trailer, _) = get_response(client, message).await?;
    Ok((batches, trailer))
}

async fn get_response<M: Streamed<Trailer = R>, R>(
    client: &mut V1,
    message: M,
) -> std::result::Result<(Vec<RecordBatch>, R, MetadataMap), Status> {
    let (metadata, mut frames) = message.frames(client).await?;
    let Some(Frame::Trailer(trailer)) = frames.pop() else { panic!("a reply ends in its typed trailer") };
    let messages: Vec<Bytes> = frames.into_iter().filter_map(|frame| match frame {
        Frame::Ipc(message) => Some(message),
        Frame::Restored => None,
        Frame::Trailer(_) => panic!("a reply carries one trailer, last"),
    }).collect();
    assert!(is_schema(messages.first().expect("Arrow schema")));
    Ok((ipc_batches(messages), trailer, metadata))
}

/// The typed error a status carries; its kind is the one identity on the wire.
fn error(status: Status, expected: rtdb_value::error::Kind) -> rtdb_wire::error::v1::Error {
    let metadata = status
        .metadata()
        .get_bin("rtdb-error-bin")
        .expect("typed error");
    let detail = rtdb_wire::error::v1::Error::decode(metadata.to_bytes().unwrap()).unwrap();
    assert_eq!(rtdb_wire::error_codec::decode_anomaly(&detail).kind, expected);
    detail
}

async fn query(
    client: &mut V1,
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
    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO pagettl (_id) VALUES (1), (2), (3)", None).await;
    let mut request = input("SELECT _id FROM pagettl ORDER BY _id");
    request.page = Some(v1::Page { limit: 1, after: vec![] });
    let (rows, first) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [1]);
    let mut continuation = request.clone();
    continuation.page.as_mut().unwrap().after = first.next.unwrap();
    assert_eq!(ints(&query(&mut client, continuation).await.0), [2]);
    running.stop().await;

    let running = Running::start(Some("secret"), FlightTransport { page_token_ttl: Duration::from_micros(1), ..Default::default() }).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO pagettl (_id) VALUES (1), (2), (3)", None).await;
    let (_, first) = query(&mut client, request.clone()).await;
    let mut continuation = request.clone();
    continuation.page.as_mut().unwrap().after = first.next.unwrap();
    let status = get::<_, v1::QueryTrailer>(&mut client, continuation.clone()).await.unwrap_err();
    error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    continuation.sql = "SELECT _id FROM pagettl ORDER BY _id DESC".into();
    let status = get::<_, v1::QueryTrailer>(&mut client, continuation).await.unwrap_err();
    error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    running.stop().await;
}

#[tokio::test]
async fn query_parameters_require_one_row_and_continuations_bind_the_exact_ipc() {
    fn batch(name: &str, values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_from_iter([(name, Arc::new(Int64Array::from(values)) as ArrayRef)]).unwrap()
    }
    fn stream(batch: &RecordBatch, count: usize) -> Vec<u8> {
        rtdb_ipc::write_stream(batch.schema_ref(), &vec![batch.clone(); count], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
    }

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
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
    let detail = error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    assert_eq!(detail.message, "Continuation belongs to a different query");

    for (bytes, message) in [
        (stream(&one, 0), "Parameters require exactly one Arrow batch"),
        (stream(&one, 2), "Parameters require exactly one Arrow batch"),
        (stream(&batch("p", vec![]), 1), "Parameters require exactly one row"),
        (stream(&batch("p", vec![2, 3]), 1), "Parameters require exactly one row"),
    ] {
        request.params_ipc = Some(bytes);
        let status = get::<_, v1::QueryTrailer>(&mut client, request.clone()).await.unwrap_err();
        let detail = error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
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
    use rtdb_value::value::Value;

    fn parameter(values: ArrayRef) -> Vec<u8> {
        let nullable = values.is_nullable();
        let batch =
            RecordBatch::try_from_iter_with_nullable([("argument", values, nullable)]).unwrap();
        rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
    }

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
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
                rtdb_value::decimal_text::DecimalValue::new((-123_i128).to_be_bytes().to_vec(), 8, 2, 128)
                    .unwrap(),
            ),
        ),
        (
            Arc::new(UInt8Array::from(vec![i8::MAX as u8])) as ArrayRef,
            DataType::Int8,
            Value::I8(i8::MAX),
        ),
        (
            Arc::new(UInt16Array::from(vec![i16::MAX as u16])) as ArrayRef,
            DataType::Int16,
            Value::I16(i16::MAX),
        ),
        (
            Arc::new(UInt32Array::from(vec![i32::MAX as u32])) as ArrayRef,
            DataType::Int32,
            Value::I32(i32::MAX),
        ),
        (
            Arc::new(UInt64Array::from(vec![i64::MAX as u64])) as ArrayRef,
            DataType::Int64,
            Value::I64(i64::MAX),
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
    request.params_ipc = Some(parameter(Arc::new(UInt64Array::from(vec![5]))));
    assert_eq!(ints(&query(&mut client, request).await.0), [2]);

    let mut request = input("SELECT $1 AS n");
    request.params_ipc = Some(parameter(Arc::new(UInt64Array::from(vec![1 << 63]))));
    let status = get::<_, v1::QueryTrailer>(&mut client, request).await.unwrap_err();
    let detail = error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::NumericValueOutOfRange));
    assert_eq!(detail.message, "Column 1 (\"argument\") holds 9223372036854775808, which is above the largest signed integer of 64 bits");

    for values in [
        Arc::new(Int64Array::from(vec![0])) as ArrayRef,
        Arc::new(Float64Array::from(vec![-0.0])) as ArrayRef,
    ] {
        let mut request = input("SELECT 10::BIGINT / $1 AS n");
        request.params_ipc = Some(parameter(values));
        let status = get::<_, v1::QueryTrailer>(&mut client, request)
            .await
            .unwrap_err();
        let detail = error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
        assert_eq!(detail.message, "data exception - division by zero");
    }

    let uri = rtdb_columnar::to_field(
        "address",
        &rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Uri),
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
            rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
        );
        let status = get::<_, v1::QueryTrailer>(&mut client, request).await.unwrap_err();
        let detail = error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
        assert_eq!(detail.message, "Illegal scheme name");
    }
    running.stop().await;
}

#[tokio::test]
async fn query_parameter_binding_tracks_the_same_row_as_scalar_binding() {
    use arrow_array::UInt64Array;
    use {rtdb_value::id::TableRef, rtdb_domain::claim::evidence::Claim, rtdb_domain::claim::footprint::ClaimRegion};

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO bound_claim_rows (_id, n) VALUES (-1, 10), (1, 20)", None).await;
    let mut bound = input("SELECT n FROM bound_claim_rows WHERE _id = $1");
    bound.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
    bound.track = true;
    let parameters = |field: Field| {
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])),
            vec![Arc::new(UInt64Array::from(vec![1]))]).unwrap();
        rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
    };
    let field = Field::new("id", DataType::UInt64, false);
    bound.params_ipc = Some(parameters(field.clone().with_metadata([("client", "scalar")])));
    let (rows, expected) = query(&mut client, bound.clone()).await;
    assert_eq!(ints(&rows), [20]);

    bound.source.as_mut().unwrap().at = Some(v1::At { selection: expected.basis.clone().map(Selection::Exactly) });
    bound.params_ipc = Some(parameters(field));
    let (rows, actual) = query(&mut client, bound.clone()).await;
    assert_eq!(ints(&rows), [20]);
    assert_eq!(actual.basis, expected.basis);
    assert_same_reads(&running, &actual.claim, &expected.claim).await;
    let authority = running.token_authority("rtdb");
    let evidence = authority.open_claim(&Claim::from_bytes(actual.claim.unwrap().value)).await.unwrap();
    let table = TableRef::new("public", "bound_claim_rows");
    assert_eq!(evidence.footprint.regions().unwrap(), &[ClaimRegion::Row {
        iid: running.iids("rtdb", &table).await.of(&EntityId::Integer(1)),
        table,
        standing: true,
    }].into_iter().collect());

    client.headers.remove("cookie");
    client.headers.insert("authorization", "Bearer unknown-session".parse().unwrap());
    let refusal = get::<_, v1::QueryTrailer>(&mut client, bound).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Unauthenticated);
    let detail = rtdb_wire::error::v1::Error::decode(refusal.metadata().get_bin("rtdb-error-bin").expect("typed error").to_bytes().unwrap()).unwrap();
    assert_eq!(rtdb_wire::error_codec::decode_anomaly(&detail).category(), AnomalyCategory::Forbidden);
    assert_eq!(detail.message, "Pool requests require their own credentials");
    running.stop().await;
}

#[tokio::test]
async fn tracked_query_retains_mixed_integer_list_parameters_without_changing_claims() {
    use arrow_array::{Array, Int64Array, ListArray, UInt64Array};
    use arrow_buffer::OffsetBuffer;

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO mixed_claim_rows (_id, n) VALUES (-1, 10), (1, 20)", None).await;
    let mut request = input("SELECT n, CAST(ARRAY_LENGTH($2, 1) AS BIGINT) AS len FROM mixed_claim_rows WHERE _id = $1");
    request.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
    request.track = true;
    let parameters = |annotate| {
        let child = Arc::new(Field::new("$data$", DataType::Int64, false));
        let list = ListArray::new(child, OffsetBuffer::new(vec![0, 2].into()), Arc::new(Int64Array::from(vec![7, 9])), None);
        let mut list_field = Field::new("items", list.data_type().clone(), false);
        if annotate { list_field = list_field.with_metadata([("client", "scalar")]); }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false), list_field])),
            vec![Arc::new(UInt64Array::from(vec![1])), Arc::new(list)]).unwrap();
        rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
    };
    request.params_ipc = Some(parameters(true));
    let (rows, expected) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [20]);
    assert_eq!(integer(&rows[0], 1, 0), 2);
    request.source.as_mut().unwrap().at = Some(v1::At { selection: expected.basis.clone().map(Selection::Exactly) });
    request.params_ipc = Some(parameters(false));
    let (rows, actual) = query(&mut client, request).await;
    assert_eq!(ints(&rows), [20]);
    assert_eq!(integer(&rows[0], 1, 0), 2);
    assert_eq!(actual.basis, expected.basis);
    assert_same_reads(&running, &actual.claim, &expected.claim).await;
    running.stop().await;
}

#[tokio::test]
async fn tracked_query_keeps_plain_byte_arguments_with_client_annotations() {
    use arrow_array::{BinaryArray, StringArray};

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO byte_claim_rows (_id, n) VALUES ('left', 10), ('right', 20)", None).await;
    let payload = &b"\0\xfe\xff"[..];
    let parameters = |annotate| {
        let fields = [("id", DataType::Utf8), ("payload", DataType::Binary)].map(|(name, data_type)| {
            let field = Field::new(name, data_type, false);
            if annotate { field.with_metadata([("client", "annotation")]) }
            else { field }
        });
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())),
            vec![Arc::new(StringArray::from(vec!["left"])), Arc::new(BinaryArray::from(vec![payload]))]).unwrap();
        rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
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
    assert_same_reads(&running, &trailer.claim, &reference_trailer.claim).await;
    running.stop().await;
}

#[tokio::test]
async fn scalar_run_query_conversion_preserves_rows_and_tracked_claims() {
    use arrow_array::{Array, Int32Array, Int64Array, RunArray, types::Int32Type};

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO run_claim_rows (_id, n) VALUES (-1, 10), (1, 20)", None).await;
    let sql = "SELECT n, CAST($2 AS BIGINT) AS bound_value FROM run_claim_rows WHERE _id = $1";
    let parameters = |annotate| {
        let run = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1]), &Int64Array::from(vec![7])).unwrap();
        let mut field = Field::new("bound", run.data_type().clone(), false);
        if annotate {
            field = field.with_metadata([("client", "scalar")]);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), field])),
            vec![Arc::new(Int64Array::from(vec![-1])), Arc::new(run)]).unwrap();
        rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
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
        assert_same_reads(&running, &actual.claim, &expected.claim).await;
    }
    running.stop().await;
}

#[tokio::test]
async fn all_byte_run_query_bindings_preserve_the_scalar_result_and_claim() {
    use arrow_array::{Array, BinaryArray, Int32Array, RunArray, StringArray, types::Int32Type};
    use rtdb_value::value::Value;

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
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
            id_field = id_field.with_metadata([("client", "scalar")]);
        }
        let mut fields = vec![id_field];
        let mut arrays = vec![Arc::new(id) as arrow_array::ArrayRef];
        if include_payload {
            let run = RunArray::<Int32Type>::try_new(&run_end, &BinaryArray::from(vec![payload])).unwrap();
            fields.push(Field::new("payload", run.data_type().clone(), false));
            arrays.push(Arc::new(run));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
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
            assert_same_reads(&running, &actual.claim, &expected.claim).await;
        }
    }
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_capabilities_paging_and_stable_errors() {
    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    let caps = client.capabilities().await.unwrap();
    assert!(caps.features.contains(&(Feature::ChangesProgressOnly as i32)));
    assert!(caps.features.contains(&(Feature::ChangesAppliedPositions as i32)));
    let limits = caps.limits.unwrap();
    assert_eq!((limits.min_key_bytes, limits.max_key_bytes), (24, 64));
    let root = caps.caller.unwrap().databases.unwrap();
    assert!(root.all_places && root.control);
    assert!(root.rights.contains(&(ToldRight::Write as i32)) && !root.rights.contains(&(ToldRight::Erase as i32)));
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
    let mut other_session = V1::connect(&running.server, Some("rtdb:secret")).await;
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
    error(status, rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotRetained));

    let mut layer = input("SELECT 1");
    layer.source.as_mut().unwrap().layer = v1::Layer::Local as i32;
    let status = get::<_, v1::QueryTrailer>(&mut client, layer)
        .await
        .unwrap_err();
    error(status, rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported));
    let status = get::<_, v1::QueryTrailer>(&mut client, input("DELETE FROM wire_rows"))
        .await
        .unwrap_err();
    error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    let status = client
        .tx_status(v1::TxStatusRequest::default())
        .await
        .unwrap_err();
    error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_tokens_survive_database_and_flight_restart() {
    use {rtdb_value::id::{EntityId, TableRef}, rtdb_domain::claim::evidence::Claim, rtdb_domain::claim::footprint::ClaimRegion};

    let mut request = input("SELECT n FROM wire_rows WHERE _id = 1 OR _id = 2 ORDER BY _id");
    // The Flight SQL update acknowledgement does not select an applied v1 cut.
    request.source.as_mut().unwrap().at = Some(v1::At { selection: Some(Selection::Linearizable(())) });
    request.track = true;
    request.page = Some(v1::Page { limit: 1, after: Vec::new() });

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    client.update("INSERT INTO wire_rows (_id, n) VALUES (1, 10), (2, 20), (3, 30)", None).await;
    let (rows, first) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [10]);
    let authority = running.token_authority("rtdb");
    let claim = Claim::from_bytes(first.claim.clone().unwrap().value);
    let opened = authority.open_claim(&claim).await.unwrap();
    let table = TableRef::new("public", "wire_rows");
    let iids = running.iids("rtdb", &table).await;
    assert_eq!(opened.footprint.regions().unwrap(), &[
        ClaimRegion::Row { table: table.clone(), iid: iids.of(&EntityId::Integer(1)), standing: true },
        ClaimRegion::Row { table: table.clone(), iid: iids.of(&EntityId::Integer(2)), standing: true },
    ].into_iter().collect());
    client.update("UPDATE wire_rows SET n = 200 WHERE _id = 2", None).await;
    let latest = v1::QueryRequest { page: None, track: false, ..request.clone() };
    assert_eq!(ints(&query(&mut client, latest).await.0), [10, 200]);
    drop(client);

    request.page.as_mut().unwrap().after = first.next.clone().unwrap();
    let rerouted = running.restart().await;
    let mut client = V1::connect(&rerouted.server, Some("rtdb:secret")).await;
    let (rows, second) = query(&mut client, request.clone()).await;
    assert_eq!(ints(&rows), [20]);
    assert_eq!(first.basis, second.basis);
    assert!(second.next.is_none());
    let authority = rerouted.token_authority("rtdb");
    let before = Claim::from_bytes(first.claim.unwrap().value);
    let after = Claim::from_bytes(second.claim.unwrap().value);
    assert_eq!(before, after);
    assert_eq!(
        authority.open_claim(&before).await.unwrap().basis.to_bytes().as_slice(),
        first.basis.as_ref().unwrap().value.as_slice(),
    );
    rerouted.stop().await;

    let foreign = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&foreign.server, Some("rtdb:secret")).await;
    let status = get::<_, v1::QueryTrailer>(&mut client, request).await.unwrap_err();
    error(status, rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotRetained));
    foreign.stop().await;
}

#[tokio::test]
async fn rtdb_v1_sql_parameters_search_nearest_and_history() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, None).await;
    for declaration in [
        "CREATE SEARCH INDEX wire_docs_text ON wire_docs (body)",
        "CREATE SEARCH INDEX wire_docs_stemmed ON wire_docs (body) WITH (analyzer = 'english')",
        "CREATE VECTOR INDEX wire_docs_embedding ON wire_docs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 0.9)",
    ] {
        client.update(declaration, None).await;
    }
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
        rtdb_ipc::write_stream(parameters.schema().as_ref(), &[parameters.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30))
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
    let text_only = input("SELECT _id FROM RTDB_HYBRID(wire_docs, body, 'invoice', embedding, ARRAY[0.0, 1.0], 2, 2, 1, 0)");
    assert_eq!(ints(&query(&mut client, text_only).await.0), [1]);
    let vector_only = input("SELECT _id FROM RTDB_HYBRID(wire_docs, body, 'invoice', embedding, ARRAY[0.0, 1.0], 2, 2, 'simple', 0, 1)");
    assert_eq!(ints(&query(&mut client, vector_only).await.0), [2, 1]);
    let history =
        input("SELECT _id FROM wire_docs FOR ALL SYSTEM_TIME WHERE _id = 1 ORDER BY _system_from");
    assert_eq!(ints(&query(&mut client, history).await.0), [1, 1]);
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_changes_whole_groups_images_wait_and_expiry() {
    use arrow_array::BinaryArray;
    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut reader = V1::connect(&running.server, Some("rtdb:secret")).await;
    let mut writer = V1::connect(&running.server, Some("rtdb:secret")).await;
    writer
        .update("INSERT INTO wire_changes (_id, n) VALUES (1, 10)", None)
        .await;
    let start = query(&mut reader, input("SELECT n FROM wire_changes"))
        .await
        .1;
    let request = v1::ChangesRequest {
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
    let mut request = request;
    let through = rtdb_value::coord::Cut::from_bytes(&page.through.as_ref().unwrap().value).unwrap();
    request.after = page.through;
    request.after.as_mut().unwrap().value[0] ^= 1;
    let status = get::<_, v1::ChangesTrailer>(&mut reader, request.clone())
        .await
        .unwrap_err();
    error(status, rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotRetained));
    let seat = running.seat("rtdb");
    let floor = seat.handle().raise_floor(through.position()).await.unwrap();
    assert_eq!(floor.raised_to, through.position());
    request.after = start.basis;
    let status = get::<_, v1::ChangesTrailer>(&mut reader, request)
        .await
        .unwrap_err();
    error(status, rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotRetained));
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_changes_returns_singleton_images_and_progress_covers_the_same_groups() {
    use arrow_array::{Array, cast::AsArray, types::TimestampMicrosecondType};

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    let put = |table: &str, ids: &[i64]| v1::Op {
        op: Some(v1::op::Op::Put(v1::Put {
                        table: table.into(),
            rows: ids.iter().map(|&id| v1::Row {
                cells: [("_id".into(), integer_cell(id))].into(),
                ..Default::default()
            }).collect(),
            if_absent: Some(false),
        })),
    };
    let request = |key, ops| v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(key),
        ops,
        ..Default::default()
    };
    let start = transact_wire(&mut client, request(1, vec![put("public.wire_a", &[0]), put("public.wire_z", &[0])])).await.unwrap();
    let earlier = transact_wire(&mut client, request(2, vec![put("public.wire_a", &[1, 2]), put("public.wire_z", &[1])])).await.unwrap();
    let later = transact_wire(&mut client, request(3, vec![put("public.wire_a", &[3, 4])])).await.unwrap();

    for (order, expected_time, table_names) in [
        (v1::Order::Ascending, earlier.system_time_micros, &["public.wire_a", "public.wire_a", "public.wire_z"][..]),
        (v1::Order::Descending, later.system_time_micros, &["public.wire_a", "public.wire_a"][..]),
    ] {
        let mut request = v1::ChangesRequest {
                        tables: vec!["wire_z".into(), "wire_a".into()],
            after: start.basis.clone(),
            until: later.basis.clone(),
            order: order as i32,
            images: v1::Images::Both as i32,
            limit: 1,
            ..Default::default()
        };
        client.headers.insert(CHANGE_IMAGE_HEADER, "stream-v1".parse().unwrap());
        let (rows, images, headers) =
            get_response::<_, v1::ChangesTrailer>(&mut client, request.clone()).await.unwrap();
        client.headers.remove(CHANGE_IMAGE_HEADER);
        assert!(headers.get(CHANGE_IMAGE_HEADER).is_none());
        let mut tables = Vec::new();
        for batch in &rows {
            assert_eq!(batch.num_rows(), 1);
            tables.push(batch.column(0).as_string::<i32>().value(0));
            let times = batch.column(1).as_primitive::<TimestampMicrosecondType>();
            let keys = batch.column(3).as_binary::<i32>();
            let before = batch.column(4).as_binary::<i32>();
            let after = batch.column(5).as_binary::<i32>();
            assert_eq!(times.value(0), expected_time);
            assert!(batch.column(2).as_boolean().value(0));
            assert!(keys.is_valid(0) && after.is_valid(0) && before.is_null(0));
            let key = StreamReader::try_new(keys.value(0), None).unwrap().next().unwrap().unwrap();
            let after = StreamReader::try_new(after.value(0), None).unwrap().next().unwrap().unwrap();
            assert_eq!(key.num_rows(), 1);
            assert_eq!(after.num_rows(), 1);
            assert_eq!(key.column(0).as_ref(), after.column_by_name("_id").unwrap().as_ref());
        }
        tables.sort_unstable();
        assert_eq!(tables, table_names);
        assert!(!images.complete);
        assert_eq!(images.through, earlier.basis);

        request.images = v1::Images::None as i32;
        request.progress_only = true;
        let (rows, progress) = get::<_, v1::ChangesTrailer>(&mut client, request.clone()).await.unwrap();
        assert!(rows.is_empty());
        assert_eq!(progress, images);

        request.images = v1::Images::Keys as i32;
        let status = get::<_, v1::ChangesTrailer>(&mut client, request)
            .await
            .unwrap_err();
        error(status, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    }

    let mut request = v1::ChangesRequest {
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
async fn rtdb_v1_native_consumer() {
    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    assert!(client.capabilities().await.unwrap().limits.is_some());
    let frames: Vec<v1::QueryFrame> = client.query_stream(input("SELECT 42::BIGINT AS value"))
        .await.unwrap().into_inner().try_collect().await.unwrap();
    let (messages, trailers): (Vec<_>, Vec<_>) = frames.into_iter().map(|frame| frame.frame.unwrap())
        .partition(|frame| matches!(frame, v1::query_frame::Frame::ArrowIpc(_)));
    let messages = messages.into_iter().map(|frame| match frame {
        v1::query_frame::Frame::ArrowIpc(bytes) => bytes,
        v1::query_frame::Frame::Trailer(_) => unreachable!(),
    });
    assert_eq!(ints(&ipc_batches(messages)), [42]);
    let [v1::query_frame::Frame::Trailer(trailer)] = trailers.as_slice() else { panic!("one trailer") };
    assert!(trailer.basis.is_some());
    running.stop().await;
}

struct FixtureTokenKeys(rtdb_token_issuer::TokenKey);

fn fixture_generation(database: uuid::Uuid) -> rtdb_keys::names::KeyName {
    rtdb_keys::names::KeyName::token(rtdb_value::coord::SpaceId::catalog(database.into()), 1)
}

#[async_trait]
impl rtdb_token_issuer::WrappedTokenKeys for FixtureTokenKeys {
    async fn current(&self) -> Result<rtdb_token_issuer::TokenKey> { Ok(self.0.clone()) }

    async fn get(&self, number: u64) -> Result<Option<rtdb_token_issuer::TokenKey>> {
        Ok((number == self.0.generation().generation).then(|| self.0.clone()))
    }
}

fn at_transaction() -> v1::ValidAt {
    v1::ValidAt { at: Some(v1::valid_at::At::TransactionTime(())) }
}

fn unbounded() -> v1::CountBound {
    v1::CountBound { bound: Some(v1::count_bound::Bound::Unbounded(())) }
}

fn integer_cell(value: i64) -> v1::Cell {
    scalar_cell(Arc::new(Int64Array::from(vec![value])))
}

fn scalar_cell(value: arrow_array::ArrayRef) -> v1::Cell {
    let batch = RecordBatch::try_from_iter([("value", value)]).unwrap();
    v1::Cell {
        value: Some(v1::cell::Value::ArrowIpc(
            rtdb_ipc::write_stream(batch.schema_ref(), &[batch.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
        )),
    }
}

#[tokio::test]
async fn rtdb_v1_ranks_rows_at_the_native_receipt_basis() {
    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    let declarations = [
        ("ranked_text", v1::IndexKind::Search, "body", Some(v1::index::Options::Search(
            v1::SearchIndexOptions { analyzer: "simple".into(), history: Some(false) },
        ))),
        ("ranked_geometry", v1::IndexKind::Spatial, "geometry", None),
        ("ranked_embedding", v1::IndexKind::Vector, "embedding", Some(v1::index::Options::Vector(
            v1::VectorIndexOptions { method: "ivf".into(), dimensions: 2, recall: 0.9 },
        ))),
    ].into_iter().map(|(name, kind, column, options)| v1::Op {
        op: Some(v1::op::Op::Declare(v1::Declare {
            table: "public.ranked_rows".into(),
            change: Some(v1::declare::Change::Index(v1::Index {
                name: name.into(), kind: kind as i32, columns: vec![column.into()], options,
            })),
        })),
    }).collect();
    let defined = transact_wire(&mut client, v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(3), require: vec!["declare.ranked-index".into()], conditions: 1, ops: declarations, ..Default::default()
    }).await.unwrap();
    assert!(matches!(defined.outcome, Some(v1::receipt::Outcome::Then(()))), "{defined:?}");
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
        window: support::any_time(),
        retry_key: v1_retry_key(key),
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            table: "public.ranked_rows".into(), rows, if_absent: Some(false),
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
    }
    for (text, expected) in [("receipt", vec![1]), ("absent", vec![])] {
        let mut request = input(&format!(
            "SELECT SEARCH_TOKEN_COUNT(body) FROM ranked_rows WHERE MATCH(body, '{text}')"
        ));
        request.source.as_mut().unwrap().at = Some(v1::At { selection: original.basis.clone().map(Selection::Exactly) });
        request.track = true;
        request.require_clear_rank_input = Some(true);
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
    request.params_ipc = Some(rtdb_ipc::write_stream(params.schema_ref(), &[params.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap());
    request.source.as_mut().unwrap().at = Some(v1::At { selection: original.basis.clone().map(Selection::Exactly) });
    request.track = true;
    request.require_clear_rank_input = Some(true);
    let (rows, trailer) = query(&mut client, request).await;
    assert_eq!(ints(&rows), [1, 3]);
    assert!(rows.iter().all(|batch| (0..batch.num_rows()).all(|row| integer(batch, 1, row) == 2)));
    assert_eq!(trailer.basis, original.basis);
    assert!(!trailer.claim.unwrap().value.is_empty());
    let capped = input("SELECT RANK_ADMITTED_COUNT(4, 3)");
    let refused = get::<_, v1::QueryTrailer>(&mut client, capped).await.unwrap_err();
    use rtdb_value::error::{IncorrectKind, Kind, LimitKind};
    error(refused, Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)));

    let mut request = input("SELECT _id FROM ranked_rows WHERE FALSE");
    request.track = true;
    request.require_clear_rank_input = Some(true);
    let status = get::<_, v1::QueryTrailer>(&mut client, request).await.unwrap_err();
    error(status, rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported));

    for (anchor, expected) in [(0, vec![1, 2]), (1, vec![2]), (2, vec![])] {
        let point = "X('00010100000000000000000000000000000000000000')";
        let mut request = input(&format!(
            "WITH MATERIALIZED distances AS (
                 SELECT _id, _rtdb_written_basis, body,
                        SPATIAL_DISTANCE(geometry, {point}, 'wgs84_geometry_m', 0) AS distance
                 FROM ranked_rows
                 WHERE SPATIAL_MATCH(geometry, {point}, 'equals')
             )
             SELECT _id, _rtdb_written_basis, body, distance FROM distances
             WHERE distance IS NOT NULL AND (distance > 0 OR ENTITY_SORT_KEY(_id) > ENTITY_SORT_KEY({anchor}))
             ORDER BY distance, ENTITY_SORT_KEY(_id) LIMIT 2"
        ));
        request.source.as_mut().unwrap().at = Some(v1::At { selection: original.basis.clone().map(Selection::Exactly) });
        request.track = true;
        request.require_clear_rank_input = Some(true);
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

fn v1_retry_key(byte: u8) -> Option<v1::RetryKey> {
    support::native_retry_key(byte)
}

async fn transact_wire(
    client: &mut V1,
    request: v1::TransactRequest,
) -> std::result::Result<v1::Receipt, Status> {
    client.transact(request).await
}

#[tokio::test]
async fn an_attachment_without_a_ranked_reader_refuses_rank_verification() {
    let running = Running::start(None, FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, None).await;
    let request = v1::QueryRequest {
        source: Some(v1::Source { layer: v1::Layer::Merged as i32, at: None }),
        sql: "SELECT 1".into(),
        require_clear_rank_input: Some(false),
        verify_ranked_artefacts: Some(true),
        ..Default::default()
    };
    assert_eq!(get::<_, v1::QueryTrailer>(&mut client, request).await.unwrap_err().code(), tonic::Code::Unimplemented);
    running.stop().await;
}

#[tokio::test]
async fn rtdb_v1_reads_compound_index_catalog_at_the_declaration_receipt() {
    let running = Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        support::Grpc { native: Some(support::Native::default()), auth: Some(crate::fixtures::authz::catalog_authentication()), ..Default::default() },
        &[],
    ).await;
    let basic = format!("rtdb:{}", crate::fixtures::authz::CATALOG_PASSWORD);
    let mut client = V1::connect(&running.server, Some(&basic)).await;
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
        window: support::any_time(),
        retry_key: v1_retry_key(1),
        ops: vec![declare_index("events_by_partition", &["partition_key", "sequence_no"])],
        ..Default::default()
    }).await.unwrap();
    assert!(matches!(first.outcome, Some(v1::receipt::Outcome::Then(()))), "{first:?}");
    let mut read = input("SELECT COUNT(*) FROM xt.indexes WHERE name = 'events_by_partition' \
        AND \"table\" = 'public/events' AND kind = 'ordered-index' AND columns = ARRAY['partition_key', 'sequence_no']");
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
                options,
            })),
        })),
    };
    let declarations = vec![
        ranked_index("events_text", IndexKind::Search, &["body"], Some(Options::Search(v1::SearchIndexOptions {
            analyzer: "english_stop".into(), history: Some(true),
        }))),
        ranked_index("events_places", IndexKind::Spatial, &["geometry"], None),
        ranked_index("events_vectors", IndexKind::Vector, &["embedding"], Some(Options::Vector(v1::VectorIndexOptions {
            method: "ivf".into(), dimensions: 2, recall: 0.9,
        }))),
    ];
    let ranked = transact_wire(&mut client, v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(20), require: vec!["declare.ranked-index".into()], conditions: 1, ops: declarations,
        ..Default::default()
    }).await.unwrap();
    assert!(matches!(ranked.outcome, Some(v1::receipt::Outcome::Then(()))));
    let mut read = input("SELECT COUNT(*) FROM xt.indexes WHERE \"table\" = 'public/events' AND (
        (name = 'events_text' AND kind = 'search' AND columns = ARRAY['body'])
        OR (name = 'events_places' AND kind = 'spatial' AND columns = ARRAY['geometry'])
        OR (name = 'events_vectors' AND kind = 'vector' AND columns = ARRAY['embedding']))");
    read.source.as_mut().unwrap().at = Some(v1::At { selection: ranked.basis.map(Selection::Exactly) });
    read.track = true;
    read.require_clear_rank_input = Some(true);
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [3]);
    read.source.as_mut().unwrap().at = Some(v1::At { selection: first.basis.clone().map(Selection::Exactly) });
    assert_eq!(ints(&query(&mut client, read).await.0), [0]);

    let second = transact_wire(&mut client, v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(2),
        ops: vec![declare_index("events_by_sequence", &["sequence_no", "partition_key"])],
        ..Default::default()
    }).await.unwrap();
    assert!(matches!(second.outcome, Some(v1::receipt::Outcome::Then(()))), "{second:?}");
    let mut read = input("SELECT COUNT(*) FROM xt.indexes WHERE \"table\" = 'public/events' AND kind = 'ordered-index'");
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
        window: support::any_time(),
        retry_key: v1_retry_key(3),
        require: vec!["declare.constraint.count-range".into()], conditions: 1,
        ops: vec![constraint(v1::constraint::Change::CountRange(v1::CountRangeConstraint {
            index: "events_by_partition".into(), n: 2, lower: Some(unbounded()), upper: Some(unbounded()), valid_at: Some(at_transaction()),
        }))],
        ..Default::default()
    }).await.unwrap();
    assert!(matches!(installed.outcome, Some(v1::receipt::Outcome::Then(()))));
    let mut read = input("SELECT COUNT(*) FROM xt.count_constraints WHERE constraint_name = 'event_capacity'");
    read.source.as_mut().unwrap().at = Some(v1::At { selection: installed.basis.clone().map(Selection::AtLeast) });
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [1]);

    let put = transact_wire(&mut client, v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(4),
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            table: "public.events".into(),
            rows: (1..=3).map(|id| v1::Row {
                cells: [("_id".into(), integer_cell(id)), ("partition_key".into(), integer_cell(1)),
                    ("sequence_no".into(), integer_cell(id))].into_iter().collect(),
                ..Default::default()
            }).collect(),
            if_absent: Some(false),
        })) }],
        ..Default::default()
    }).await.unwrap();
    let Some(v1::receipt::Outcome::Refused(error)) = put.outcome else { panic!("expected an ordered capacity refusal"); };
    let anomaly = rtdb_wire::error_codec::decode_anomaly(&error);
    assert_eq!(anomaly.code.detail, Some(public::CAPACITY_EXCEEDED));
    assert_eq!(anomaly.message.as_deref(), Some("Capacity exceeded"));
    assert!(!format!("{anomaly:?}").contains("event_capacity"));

    let dropped = transact_wire(&mut client, v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(5),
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
async fn rtdb_v1_default_startup_fences_both_arms_and_recovers_receipts() {
    use v1::{receipt::Outcome, version::Expect};

    let running = Running::start(Some("secret"), FlightTransport::default()).await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;

    let put = |id, n| v1::Op { op: Some(v1::op::Op::Put(v1::Put {
        table: "public.wire_owner".into(), if_absent: Some(false),
        rows: vec![v1::Row { cells: [("_id".into(), integer_cell(id)), ("n".into(), integer_cell(n))].into_iter().collect() }],
    })) };
    let version = |id, expect| v1::Guard { guard: Some(v1::guard::Guard::Version(v1::Version {
        table: "public.wire_owner".into(), id: Some(integer_cell(id)),
        valid_at: Some(at_transaction()), expect: Some(expect),
    })) };
    let owner = transact_wire(&mut client, v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(1), ops: vec![put(1, 10)], ..Default::default()
    }).await.unwrap();
    let successor = transact_wire(&mut client, v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(2), ops: vec![put(1, 20)], ..Default::default()
    }).await.unwrap();
    let read_version = input("SELECT _rtdb_written_basis FROM wire_owner WHERE _id = 1");
    let (versions, _) = query(&mut client, read_version).await;
    let written = versions[0].column(0).as_any().downcast_ref::<arrow_array::BinaryArray>().unwrap();
    let written = v1::Basis { value: written.value(0).to_vec() };
    assert_eq!(Some(&written), successor.basis.as_ref());
    let (all, _) = query(&mut client, input("SELECT * FROM wire_owner")).await;
    assert!(all[0].schema().field_with_name("_rtdb_written_basis").is_err());

    let stale = v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(3), require: vec!["transact.requires".into()], conditions: 3,
        requires: vec![version(1, Expect::Written(owner.basis.unwrap()))],
        guards: vec![version(2, Expect::Present(()))],
        ops: vec![put(2, 30)], otherwise: vec![put(3, 40)], ..Default::default()
    };
    let refused = transact_wire(&mut client, stale.clone()).await.unwrap();
    let Some(Outcome::Refused(refusal)) = &refused.outcome else { panic!("expected refusal"); };
    assert_eq!(rtdb_wire::error_codec::decode_anomaly(refusal).kind, rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict));
    assert_eq!(refusal.message, "Requirement 0 failed");
    assert!(!refused.replayed);
    let read = input("SELECT n FROM wire_owner ORDER BY n");
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [20]);
    let replayed = v1::Receipt { replayed: true, ..refused };
    assert_eq!(transact_wire(&mut client, stale.clone()).await.unwrap(), replayed);
    let tx_status = client.tx_status(v1::TxStatusRequest { retry_key: stale.retry_key.clone(), ..Default::default() }).await.unwrap();
    assert_eq!(tx_status, replayed);

    let selected = transact_wire(&mut client, v1::TransactRequest {
        retry_key: v1_retry_key(4), requires: vec![version(1, Expect::Written(written))], ..stale.clone()
    }).await.unwrap();
    assert_eq!(selected.outcome, Some(Outcome::Otherwise(v1::Otherwise { failed: vec![0] })));
    assert_eq!(ints(&query(&mut client, read.clone()).await.0), [20, 40]);
    drop(client);

    let running = running.restart().await;
    let mut client = V1::connect(&running.server, Some("rtdb:secret")).await;
    let status_request = v1::TxStatusRequest { retry_key: stale.retry_key.clone(), ..Default::default() };
    let tx_status = client.tx_status(status_request.clone()).await.unwrap();
    assert_eq!(tx_status, replayed);
    assert_eq!(transact_wire(&mut client, stale).await.unwrap(), replayed);
    let mut read = read;
    read.source.as_mut().unwrap().at = Some(v1::At { selection: selected.basis.clone().map(Selection::Exactly) });
    let (rows, reopened) = query(&mut client, read).await;
    assert_eq!(ints(&rows), [20, 40]);
    assert_eq!(reopened.basis, selected.basis);

    client.update("INSERT INTO classic_only (_id, n) VALUES (1, 50)", None).await;
    assert_eq!(ints(&client.query("SELECT n FROM classic_only FOR ALL VALID_TIME").await), [50]);
    assert!(client.capabilities().await.unwrap().limits.is_some());
    let shared_status = client.tx_status(status_request).await.unwrap();
    assert_eq!(shared_status, replayed);
    running.stop().await;
}

#[tokio::test]
async fn all_label_native_receipts_are_private_to_the_authenticated_principal() {
    use rtdb_auth::{Method, MethodRule, PasswordHash, PolicyGrant};
    use rtdb_database::transaction::OrderedTransaction;
    use rtdb_value::error::{Kind, NotFoundKind};

    let password = rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret", rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap());
    let authentication = AuthConfig::UserList {
        users: [("alice".into(), password.clone()), ("bob".into(), password)].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: ["alice", "bob"].into_iter().map(|user| {
            (user.to_owned(), [(DEFAULT_DATABASE.to_owned(), PolicyGrant::rights(RightSet::ALL))].into())
        }).collect(),
    };
    let grpc = support::Grpc { native: Some(support::Native::default()), auth: Some(authentication), ..Default::default() };
    let running = Running::start_with_grpc(None, FlightTransport::default(), FlightPorts::default(), grpc, &[]).await;
    let mut alice = V1::connect(&running.server, Some("alice:secret")).await;
    let mut bob = V1::connect(&running.server, Some("bob:secret")).await;
    let put = |key, n| v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(key),
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            table: "public.receipt_isolation".into(),
            if_absent: Some(false),
            rows: vec![v1::Row { cells: [("_id".into(), integer_cell(i64::from(key))), ("n".into(), integer_cell(n))].into() }],
        })) }],
        ..Default::default()
    };
    let status = |key| v1::TxStatusRequest { retry_key: v1_retry_key(key), ..Default::default() };
    let missing = |status| {
        let detail = error(status, Kind::NotFound(NotFoundKind::NotFound));
        assert_eq!(detail.message, "No transaction outcome is recorded for this key in the selected history yet; this does not show the write did not apply. Retry the write under the same key to settle it");
        assert_eq!(detail.diagnostics.unwrap().effect, rtdb_wire::error::v1::OutcomeEffect::MayHaveApplied as i32);
    };

    let first = alice.transact(put(1, 10)).await.unwrap();
    missing(bob.tx_status(status(1)).await.unwrap_err());
    let second = bob.transact(put(1, 10)).await.unwrap();
    assert!(!second.replayed);
    assert_ne!(first.basis, second.basis);
    assert_ne!(first.system_time_micros, second.system_time_micros);
    let first = v1::Receipt { replayed: true, ..first };
    assert_eq!(alice.transact(put(1, 10)).await.unwrap(), first);
    assert_eq!(alice.tx_status(status(1)).await.unwrap(), first);
    assert_eq!(bob.tx_status(status(1)).await.unwrap(), v1::Receipt { replayed: true, ..second });

    let alice_only = alice.transact(put(2, 20)).await.unwrap();
    let different = bob.transact(put(2, 200)).await.unwrap();
    assert!(matches!(different.outcome, Some(v1::receipt::Outcome::Then(_))));
    assert!(!different.replayed);
    assert_ne!(different.basis, alice_only.basis);
    assert_eq!(alice.tx_status(status(2)).await.unwrap(), v1::Receipt { replayed: true, ..alice_only });

    let legacy_body = put(3, 30);
    let memory = &running.cell.memory;
    let old = rtdb_native_api::transact::request(legacy_body.clone(), None, memory, &|_, _, _, _, _, _| unreachable!()).unwrap();
    let ordered = OrderedTransaction::from_native(old, memory.reserve(4096).unwrap()).unwrap();
    let seat = running.seat(DEFAULT_DATABASE);
    let legacy = seat.handle().transact(ordered).await.unwrap();
    assert_eq!(seat.handle().tx_status(&legacy.key).await.unwrap().basis, legacy.basis);
    missing(alice.tx_status(status(3)).await.unwrap_err());
    missing(bob.tx_status(status(3)).await.unwrap_err());
    assert!(!alice.transact(legacy_body.clone()).await.unwrap().replayed);
    assert!(!bob.transact(legacy_body).await.unwrap().replayed);
    running.stop().await;
}

/// Control is silent. A Transact and a TxStatus get the receipt of their own caller and request, and every other one learns
/// that its write may have applied. None of them writes.
#[tokio::test]
async fn while_control_is_silent_a_native_request_gets_only_the_receipt_of_its_own_caller_and_request() {
    use rtdb_auth::{Method, MethodRule, PasswordHash, PolicyGrant};
    use rtdb_value::error::{Kind, UnavailableKind};

    let password = rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret", rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap());
    let authentication = AuthConfig::UserList {
        users: [("alice".into(), password.clone()), ("bob".into(), password)].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: ["alice", "bob"].into_iter().map(|user| {
            (user.to_owned(), [(DEFAULT_DATABASE.to_owned(), PolicyGrant::rights(RightSet::ALL))].into())
        }).collect(),
    };
    let control = Arc::new(silent_control::SilentControl::default());
    let native = support::Native { key_births: Some(control.clone()), ..Default::default() };
    let grpc = support::Grpc { native: Some(native), auth: Some(authentication), ..Default::default() };
    let running = Running::start_with_grpc(None, FlightTransport::default(), FlightPorts::default(), grpc, &[]).await;
    let mut alice = V1::connect(&running.server, Some("alice:secret")).await;
    let mut bob = V1::connect(&running.server, Some("bob:secret")).await;
    let put = |key, n| v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(key),
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            table: "public.silent_control".into(), if_absent: Some(false),
            rows: vec![v1::Row { cells: [("_id".into(), integer_cell(i64::from(key))), ("n".into(), integer_cell(n))].into() }],
        })) }],
        ..Default::default()
    };
    let status = |key| v1::TxStatusRequest { retry_key: v1_retry_key(key), ..Default::default() };
    let first = alice.transact(put(1, 10)).await.unwrap();
    assert!(!first.replayed);

    control.answers(false);
    let first = v1::Receipt { replayed: true, ..first };
    assert_eq!(alice.transact(put(1, 10)).await.unwrap(), first);
    assert_eq!(alice.tx_status(status(1)).await.unwrap(), first);
    let unknown = |status| {
        let detail = error(status, Kind::Unavailable(UnavailableKind::Unavailable));
        assert_eq!(detail.diagnostics.unwrap().effect, rtdb_wire::error::v1::OutcomeEffect::MayHaveApplied as i32);
    };
    unknown(alice.transact(put(1, 11)).await.unwrap_err());
    unknown(alice.transact(put(2, 20)).await.unwrap_err());
    unknown(alice.tx_status(status(2)).await.unwrap_err());
    unknown(bob.transact(put(1, 10)).await.unwrap_err());
    unknown(bob.tx_status(status(1)).await.unwrap_err());

    control.answers(true);
    assert_eq!(ints(&query(&mut alice, input("SELECT n FROM silent_control ORDER BY n")).await.0), [10]);
    assert!(!alice.transact(put(2, 20)).await.unwrap().replayed);
    assert!(!bob.transact(put(1, 10)).await.unwrap().replayed);
    running.stop().await;
}

#[tokio::test]
async fn a_labelled_principals_tx_status_finds_its_own_write() {
    use rtdb_auth::{Method, MethodRule, PasswordHash, PolicyGrant};
    use rtdb_session::connection::{Caller, CallerOwner};
    use {rtdb_value::{coord::Cut, error::{ConflictKind, Kind, NotFoundKind}, id::Place}, rtdb_domain::scope::{ScopeGrant, ScopeFilter}};
    use tokio_util::sync::CancellationToken;

    let labels = ScopeGrant { read: [b"team".to_vec()].into(), write: [b"team".to_vec()].into() };
    let password = rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret", rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap());
    let authentication = AuthConfig::UserList {
        users: [("owner".into(), password.clone()), ("writer".into(), password)].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [
            ("owner".into(), [(DEFAULT_DATABASE.into(), PolicyGrant::rights(RightSet::ALL))].into()),
            ("writer".into(), [(DEFAULT_DATABASE.into(), PolicyGrant::scoped(
                RightSet::only(Right::Read).with(Right::Write), labels.clone(),
            ))].into()),
        ].into(),
    };
    let grpc = support::Grpc { native: Some(support::Native::default()), auth: Some(authentication.clone()), ..Default::default() };
    let running = Running::start_with_grpc(None, FlightTransport::default(), FlightPorts::default(), grpc, &[]).await;
    let mut owner = V1::connect(&running.server, Some("owner:secret")).await;
    let mut writer = V1::connect(&running.server, Some("writer:secret")).await;
    let table = "public.labelled_receipts";
    owner.transact(v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(1),
        ops: vec![v1::Op { op: Some(v1::op::Op::Declare(v1::Declare {
            table: table.into(), change: Some(v1::declare::Change::Visibility(v1::Visibility { column: "label".into() })),
        })) }],
        ..Default::default()
    }).await.unwrap();

    let wire_key = v1_retry_key(2);
    let key = rtdb_native_api::transact::decode_retry_key(wire_key.as_ref()).unwrap().native_ledger_key();
    let write = v1::TransactRequest {
        window: support::any_time(),
        retry_key: wire_key.clone(),
        ops: vec![v1::Op { op: Some(v1::op::Op::Put(v1::Put {
            table: table.into(), if_absent: Some(false),
            rows: vec![v1::Row { cells: [
                ("_id".into(), integer_cell(1)),
                ("_valid_from".into(), integer_cell(0)),
                ("label".into(), scalar_cell(Arc::new(arrow_array::BinaryArray::from_vec(vec![b"team".as_slice()])))),
            ].into() }],
        })) }],
        ..Default::default()
    };
    let applied = writer.transact(write.clone()).await.unwrap();
    assert!(matches!(applied.outcome, Some(v1::receipt::Outcome::Then(_))));
    assert!(!applied.replayed);
    let projected_cut = Cut::from_bytes(&applied.basis.as_ref().unwrap().value).unwrap();
    assert_eq!(projected_cut.position(), 0);
    let status = writer.tx_status(v1::TxStatusRequest { retry_key: wire_key.clone(), ..Default::default() }).await.unwrap();
    assert_eq!(status, v1::Receipt { replayed: true, ..applied });
    assert_eq!(writer.transact(write).await.unwrap(), status);

    let guard_only = v1::TransactRequest {
        window: support::any_time(),
        retry_key: wire_key.clone(),
        guards: vec![v1::Guard { guard: Some(v1::guard::Guard::Version(v1::Version {
            table: table.into(), id: Some(integer_cell(2)), valid_at: Some(at_transaction()),
            expect: Some(v1::version::Expect::Absent(())),
        })) }],
        conditions: 1,
        ..Default::default()
    };
    let detail = error(writer.transact(guard_only.clone()).await.unwrap_err(), Kind::Conflict(ConflictKind::Conflict));
    assert!(rtdb_wire::error_codec::decode_anomaly(&detail).has_detail(public::KEY_CONFLICT));
    let guard_key = v1_retry_key(3);
    let guard_only = v1::TransactRequest { retry_key: guard_key.clone(), ..guard_only };
    let validation = writer.transact(guard_only.clone()).await.unwrap();
    assert_eq!(validation.basis, status.basis);
    assert!(matches!(validation.outcome, Some(v1::receipt::Outcome::Then(_))));
    assert!(!validation.replayed);
    let missing = writer.tx_status(v1::TxStatusRequest { retry_key: guard_key, ..Default::default() }).await.unwrap_err();
    error(missing, Kind::NotFound(NotFoundKind::NotFound));
    assert_eq!(writer.transact(guard_only).await.unwrap(), validation);

    let auth = Authenticator::open(authentication, Arc::clone(running.node.memory()), running.node.monotonic(), None).await.unwrap();
    let principal = auth.verify_password("writer", "secret").await.unwrap();
    assert_eq!(principal.reader_scope(DEFAULT_DATABASE), ScopeFilter::PublicOnly);
    let serving = running.serving(DEFAULT_DATABASE);
    // A label-scoped principal's receipts lie in its actor's one namespace, the same one an unrestricted grant uses.
    let namespace = principal.receipt_namespace().into_bytes();
    let raw = serving.placed().tx_status_at(&key, Some(namespace), Place::Home).await.unwrap();
    assert_eq!(raw.system_time.0, status.system_time_micros);
    assert!(raw.basis.position() > projected_cut.position());

    let caller = Caller { principal, owner: CallerOwner::Anonymous, mac: None };
    let database = running.node.catalog().database(DEFAULT_DATABASE).unwrap();
    let cancellation = CancellationToken::new();
    let admission = rtdb_session::ServiceAdmission::new(running.node.clone());
    let read = admission.admit_database(&caller, &database, Right::Read, &cancellation).unwrap();
    let write = admission.admit_database(&caller, &database, Right::Write, &cancellation).unwrap();
    let read = read.scope().unwrap();
    let write = write.scope().unwrap();
    assert!(read.labels.read.is_empty());
    assert_eq!(write.labels, read.labels);
    assert_eq!(write.labels.write, labels.write);
    assert_eq!((read.receipt_namespace, write.receipt_namespace), (namespace, namespace));
    running.stop().await;
}

#[tokio::test]
async fn change_feed_revoked_capability_between_snapshot_and_delivery_delivers_nothing() {
    use std::collections::BTreeSet;
    use std::sync::Mutex;
    use rtdb_auth::{LabelCoverage, Principal};
    use rtdb_crypto::{KeyDigest, PublicKey, signed::Signed};
    use logkeeper_effects::WallTime;
    use rtdb_adapter_feeds::feeds::{ChangeImages, ChangeOrder, Changes};
    use rtdb_session::{
        ServiceAdmission,
        connection::{Caller, CallerOwner},
    };
    use rtdb_trust::{
        admin::{Held, RootRegisterWrite, Successor, TrustRootAdmin},
        capability::{
            Chain, Coverage, DUE_TICKET_MICROS, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRef, RootRule,
            RootSet, RootTransition, RootVersions,
        },
        trust_roots::TrustRootFreshness,
    };
    use {rtdb_domain::scope::ScopeGrant, rtdb_value::timestamp::Timestamp};
    use rtdb_domain::{
        names::{CellName, PoolName, RootId},
    };

    struct MemRegister(Arc<Mutex<RootSet>>);
    impl RootRegisterWrite for MemRegister {
        type Tag = ();
        async fn current(&self) -> Result<Held<RootSet, ()>> {
            Ok(Held::new(self.0.lock().unwrap().clone(), ()))
        }
        async fn publish(&self, successor: Successor<RootSet, ()>) -> Result<()> {
            let (next, ()) = successor.into_parts();
            *self.0.lock().unwrap() = next;
            Ok(())
        }
    }

    let running = Running::start(None, FlightTransport::default()).await;
    let database = running.node.catalog().database("rtdb").unwrap();
    let monotonic = running.node.monotonic();
    let shared = Arc::new(Mutex::new(RootSet::genesis()));
    let admin = TrustRootAdmin::new(MemRegister(Arc::clone(&shared)));
    let op_signer = PoolSigner::new(1, &[1; 32]);
    let op_id = RootId::try_from("feed-reader".to_owned()).unwrap();
    let coverage = Coverage::Database {
        id: database.database_id(),
        birth_key: database.serving().placed().feed_key().unwrap().to_vec(),
        labels: LabelCoverage::Only(ScopeGrant {
            read: BTreeSet::from([b"public".to_vec()]),
            write: BTreeSet::new(),
        }),
    };
    admin
        .apply(
            1,
            RootTransition::Register {
                id: op_id.clone(),
                ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: coverage.clone(), rights: RightSet::only(Right::Read) },
                rule: RootRule::Single { key: PublicKey::from_spki(op_signer.slot().key().spki()).unwrap() },
            },
        )
        .await
        .unwrap();
    let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let pool = PoolName::try_from("pool".to_owned()).unwrap();
    roots.install(PoolRoots::new(cell.clone(), pool, shared.lock().unwrap().clone(), None).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(&monotonic));
    let key: KeyDigest = [9u8; 32];
    let now = running.node.now();
    let leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: cell.clone(),
        root: RootRef::Operator(op_id),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: key,
        coverage,
        rights: RightSet::only(Right::Read),
        expires_at: Timestamp(now.0 + DUE_TICKET_MICROS),
        access: None,
    };
    let signed = Signed::sign(&leaf, &op_signer).unwrap();
    let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
    let admitted_cap = roots.admit(&chain, key, WallTime::from_micros(now.0)).unwrap();
    let principal = Principal::keyed(admitted_cap, running.node.memory()).unwrap();
    let caller = Caller { owner: CallerOwner::Anonymous, principal, mac: None };
    let cancellation = tokio_util::sync::CancellationToken::new();
    let admission = ServiceAdmission::new(running.node.clone());
    let admitted = admission.admit_database(&caller, &database, Right::Read, &cancellation).unwrap();
    let head = database
        .serving()
        .query()
        .admit(rtdb_history::attachment::read_selector::ReadSelector::latest(), running.node.now(), &cancellation)
        .await
        .unwrap()
        .cut()
        .basis;
    let change = Changes {
        tables: BTreeSet::new(),
        after: Some(head),
        until: None,
        order: ChangeOrder::Ascending,
        images: ChangeImages::After,
        limit: 16,
        wait: std::time::Duration::from_secs(5),
    };

    let (delivered, ()) = tokio::join!(
        admitted.changes(change, running.node.memory()),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            roots.roots_rotated(RootVersions { cell: 2, signer: 0 });
            let mut client = Client::connect(&running.server, None).await;
            client.update("INSERT INTO items (_id, label) VALUES (1, 'public')", None).await;
        },
    );
    let error = delivered.err().expect("capability revoked before delivery must deliver nothing");
    assert_eq!(error.category(), AnomalyCategory::Forbidden);
    running.stop().await;
}

#[tokio::test]
async fn change_feed_revoked_configured_authority_between_snapshot_and_delivery_delivers_nothing() {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use rtdb_auth::{
        AuthConfig, Authenticator, Method, MethodRule,
        OidcConfig, Secret,
    };
    use rtdb_budget::memory::MemoryBudget;
    use logkeeper_effects::{Monotonic, Pause, Tick};
    use rtdb_outbound::{HttpExchange, HttpRequest, HttpResponse};
    use rtdb_adapter_feeds::feeds::{ChangeImages, ChangeOrder, Changes};
    use rtdb_session::{
        ServiceAdmission,
        connection::{Caller, CallerOwner},
    };

    struct OidcClock {
        clock: Arc<dyn Monotonic>,
        elapsed_seconds: AtomicU64,
    }

    impl Monotonic for OidcClock {
        fn now(&self) -> Tick {
            self.clock.now() + Duration::from_secs(self.elapsed_seconds.load(Ordering::Acquire))
        }

        fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
            self.clock.sleep(deadline.saturating_duration_since(self.now()))
        }

        fn yield_now(&self) -> Pause<'_> { self.clock.yield_now() }

        fn cooperate(&self) -> Pause<'_> { self.clock.cooperate() }
    }

    struct RevocableOidc {
        revoked: Arc<AtomicBool>,
        refresh_calls: Arc<AtomicUsize>,
        pre_read_done: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl HttpExchange for RevocableOidc {
        async fn execute(&self, request: HttpRequest) -> Result<HttpResponse> {
            match request.destination.path_and_query() {
                Some("/.well-known/openid-configuration") => HttpResponse::json(
                    200,
                    &serde_json::json!({
                        "issuer": "https://issuer.example",
                        "introspection_endpoint": "https://issuer.example/introspect",
                        "token_endpoint": "https://issuer.example/token",
                        "userinfo_endpoint": "https://issuer.example/userinfo",
                    }),
                ),
                Some("/token")
                    if url::form_urlencoded::parse(&request.body).any(|(key, value)| key == "grant_type" && value == "refresh_token") =>
                {
                    self.refresh_calls.fetch_add(1, Ordering::AcqRel);
                    if self.revoked.load(Ordering::Acquire) {
                        return HttpResponse::json(
                            401,
                            &serde_json::json!({"error": "invalid_grant"}),
                        );
                    }
                    self.pre_read_done.notify_one();
                    HttpResponse::json(
                        200,
                        &serde_json::json!({
                            "access_token": "tok-refreshed",
                            "refresh_token": "ref",
                            "expires_in": 1,
                        }),
                    )
                }
                Some("/token") => HttpResponse::json(
                    200,
                    &serde_json::json!({
                        "access_token": "tok",
                        "refresh_token": "ref",
                        "expires_in": 1,
                    }),
                ),
                Some("/introspect") => HttpResponse::json(200, &serde_json::json!({"active":true,"iss":"https://issuer.example","client_id":"rtdb","sub":"alice","aud":"rtdb"})),
                Some("/userinfo") => {
                    HttpResponse::json(200, &serde_json::json!({"sub": "alice", "aud": "rtdb"}))
                }
                path => panic!("unexpected OIDC endpoint {path:?}"),
            }
        }
    }

    let running = Running::start(None, FlightTransport::default()).await;
    let mut writer = Client::connect(&running.server, None).await;
    writer.update("INSERT INTO items (_id) VALUES (0)", None).await;
    let database = running.node.catalog().database("rtdb").unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let revoked = Arc::new(AtomicBool::new(false));
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let pre_read_done = Arc::new(tokio::sync::Notify::new());
    let clock = Arc::new(OidcClock { clock: running.node.monotonic(), elapsed_seconds: AtomicU64::new(0) });
    let auth = Authenticator::open(
        AuthConfig::OpenIdConnect(OidcConfig {
            issuer_url: "https://issuer.example".into(),
            issuer_anchors: rtdb_outbound::TrustAnchors::new(vec![vec![1]]).unwrap(),            endpoint_hosts: Vec::new(),
            allow_private: false,
            audience: Some("rtdb".into()),
            client_id: "rtdb".into(),
            client_secret: Secret::new("secret"),
            max_proof_age: Duration::from_secs(300),
            accepted_client_credentials: Default::default(),
            grants: [("alice".into(), [("rtdb".into(), rtdb_auth::PolicyGrant::rights(
                rtdb_trust::rights::RightSet::only(rtdb_trust::rights::Right::Read),
            ))].into())].into(),
            rules: vec![MethodRule::any(Method::Password)],
        }),
        Arc::clone(&memory),
        clock.clone(),
        Some(rtdb_auth::OidcTransport {
            wall: rtdb_effects::system::wall(),
            http: Arc::new(RevocableOidc {
                revoked: Arc::clone(&revoked),
                refresh_calls: Arc::clone(&refresh_calls),
                pre_read_done: Arc::clone(&pre_read_done),
            }),
        }),
    )
    .await
    .unwrap();
    let principal = auth.verify_password("alice", "pw").await.unwrap();
    clock.elapsed_seconds.store(1, Ordering::Release);
    let caller = Caller { owner: CallerOwner::Anonymous, principal, mac: None };
    let cancellation = tokio_util::sync::CancellationToken::new();
    let admission = ServiceAdmission::new(running.node.clone());
    let admitted = admission.admit_database(&caller, &database, Right::Read, &cancellation).unwrap();
    let head = database
        .serving()
        .query()
        .admit(rtdb_history::attachment::read_selector::ReadSelector::latest(), running.node.now(), &cancellation)
        .await
        .unwrap()
        .cut()
        .basis;
    let change = Changes {
        tables: BTreeSet::new(),
        after: Some(head),
        until: None,
        order: ChangeOrder::Ascending,
        images: ChangeImages::After,
        limit: 16,
        wait: std::time::Duration::from_secs(5),
    };

    let (delivered, ()) = tokio::join!(
        admitted.changes(change, running.node.memory()),
        async {
            tokio::time::timeout(std::time::Duration::from_secs(5), pre_read_done.notified())
                .await
                .expect("the feed must refresh authority before reading");
            clock.elapsed_seconds.store(2, Ordering::Release);
            revoked.store(true, Ordering::Release);
            writer.update("INSERT INTO items (_id) VALUES (1)", None).await;
        },
    );
    let error = delivered.err().expect("configured authority revoked before delivery must deliver nothing");
    assert_eq!(error.code, rtdb_auth::errors::REFRESH_FAILED, "{error:?}");
    assert!(refresh_calls.load(Ordering::Acquire) >= 2);
    running.stop().await;
}

#[tokio::test]
async fn protecting_rows_requires_the_read_protected_right_in_the_delegated_leaf() {
    use rtdb_crypto::signed::Signed;
    use rtdb_trust::{
        capability::{Chain, Coverage, Delegation, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRef, RootRule, RootSet, RootTransition},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_value::{timestamp::Timestamp};
    use rtdb_domain::{names::{CellName, PoolName, RootId}};

    let running = Running::start(None, FlightTransport::default()).await;
    let mut setup = V1::connect(&running.server, None).await;
    setup.flight.update("INSERT INTO public_rows (_id, n) VALUES (1, 21)", None).await;
    let written = setup.transact(v1::TransactRequest {
        window: support::any_time(),
        retry_key: v1_retry_key(93),
        ops: vec![
            v1::Op { op: Some(v1::op::Op::Declare(v1::Declare {
                table: "public.protected_rows".into(),
                change: Some(v1::declare::Change::Visibility(v1::Visibility { column: "label".into() })),
            })) },
            v1::Op { op: Some(v1::op::Op::Put(v1::Put {
                table: "public.protected_rows".into(),
                rows: vec![v1::Row { cells: [
                    ("_id".into(), integer_cell(1)),
                    ("n".into(), integer_cell(13)),
                    ("_valid_from".into(), integer_cell(0)),
                    ("label".into(), scalar_cell(Arc::new(arrow_array::BinaryArray::from_vec(vec![b"red".as_slice()])))),
                ].into() }],
                if_absent: Some(false),
            })) },
        ],
        ..Default::default()
    }).await.unwrap();
    assert!(matches!(written.outcome, Some(v1::receipt::Outcome::Then(_))));

    let node = &running.node;
    let root_key = PoolSigner::new(1, &[11; 32]);
    let delegate = PoolSigner::new(1, &[12; 32]);
    let root_id = RootId::try_from("read-protected-test".to_owned()).unwrap();
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let pool = PoolName::try_from("pool".to_owned()).unwrap();
    let read = RightSet::only(Right::Read);
    let protected = read.with(Right::ReadProtected);
    let root_set = RootSet::genesis().apply(RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: protected },
        rule: RootRule::Single { key: root_key.slot().key().clone() },
    }).unwrap();
    let monotonic = node.monotonic();
    let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
    roots.install(PoolRoots::new(cell.clone(), pool, root_set, None).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(&monotonic));

    let database = node.catalog().database("rtdb").unwrap();
    let subject = [13; 32];
    let expires_at = Timestamp(node.now().0 + 100_000_000);
    let root = RootRef::Operator(root_id);
    let delegation = Delegation {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest: [0; 32],
        delegate: delegate.slot().key().clone(), coverage: Coverage::Cell, rights: protected,
        expires_at, access: None,
    };
    let parent_digest = Chain::link_digest(&delegation);
    let first = Signed::sign(&delegation, &root_key).unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();

    for (rights, expected) in [(read, Vec::new()), (protected, vec![1])] {
        let leaf = Leaf {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest, subject_key: subject,
            coverage: Coverage::Cell, rights, expires_at, access: None,
        };
        let signed = Signed::sign(&leaf, &delegate).unwrap();
        let chain = Chain::delegated(cell.clone(), root.clone(), 1, first.clone(), Vec::new(), signed).unwrap();
        let capability = roots.admit(&chain, subject, node.clock().now()).unwrap();
        let principal = rtdb_auth::Principal::keyed(capability, node.memory()).unwrap();

        // Flight SQL and pgwire both open sessions through this entry point.
        let mut session = node.session("rtdb", principal.clone()).unwrap();
        let mut rows = session.query_sql("SELECT 1::BIGINT FROM protected_rows", Vec::new()).await.unwrap();
        let mut results = Vec::new();
        while let Some(batch) = rows.next_batch().await.unwrap() {
            results.push(batch.as_record_batch().clone());
        }
        assert_eq!(ints(&results), expected);
        let mut rows = session.query_sql("SELECT n FROM public_rows", Vec::new()).await.unwrap();
        assert_eq!(ints(&[rows.next_batch().await.unwrap().unwrap().as_record_batch().clone()]), [21]);

        let caller = rtdb_session::connection::Caller {
            owner: rtdb_session::connection::CallerOwner::Anonymous, principal, mac: None,
        };
        let admission = rtdb_session::ServiceAdmission::new(node.clone());
        let admitted = admission.admit_database(&caller, &database, Right::Read, &cancel).unwrap();
        let view = admitted.query(
            rtdb_history::attachment::read_selector::ReadSelector::linearizable(),
            None, node.now(),
        ).await.unwrap();
        let context = node.admit_cell_statement(
            "rtdb", database.storage(), view.read, Arc::clone(node.memory()), node.now(), &caller.principal, view.reader_scope,
            None, &cancel,
        ).await.unwrap();
        let statement = context.binding().prepare(rtdb_session::StatementOptions::in_public(), "SELECT 1::BIGINT FROM protected_rows", None).unwrap();
        let mut rows = context.execute(&statement, Vec::new()).await.unwrap();
        let mut results = Vec::new();
        while let Some(batch) = rows.next_batch().await.unwrap() {
            results.push(batch.as_record_batch().clone());
        }
        assert!(rows.check_context().await.is_ok());
        assert_eq!(rows.check_delivery().await.err().unwrap().code.name, "rtdb.multi/unguarded-delivery",
            "a statement its transport judges grants no delivery of its own");
        assert_eq!(ints(&results), expected);
    }
    running.stop().await;
}
