use rtdb_adapter_server::cell::heads::{collaborators::CellHeadsCollaborators, route::PoolWatch};
use rtdb_cell::seat::Seat;
use rtdb_value::labels::DecisionVisibility;
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use prost::Message;
use rtdb_adapter_api::{CellClient, DataClient};
use rtdb_adapter_server::protocol::{
    WriterBinding, decode_status_refusal, proto,
};
use rtdb_adapter_server::cell::service::CellRoutes;
use rtdb_adapter_server::data::adapter::{AdapterIngress, FollowerFanout, ReadIndexRouting, ReaderTarget, WriterPurpose, WriterTarget};
use rtdb_grpc::origin::RequestOrigin;
use rtdb_auth::Principal;
use rtdb_adapter_server::data::service::DataRoutes;
use rtdb_flight_sql::{FlightPorts, FlightTransport};
use rtdb_history::frame_facts::AlignedFacts;
use rtdb_wire::admin::v1 as admin;
use rtdb_value::coord::{DatabaseId, WriterEpoch};
use tonic::{Code, Request, Status, transport::Channel};

use super::{Client, Running, support::{FlightServer, Grpc}};
const POOL_LOG: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/pool-log", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));

const TENANT: DatabaseId = DatabaseId([17; 16]);
/// The end of the lease of a staged part, for a cell whose keepers start at zero.
const STAGED_UNTIL_MICROS: i64 = 20_000_000;

/// A `rtdb.data.v1.Data` client on a fixture's listener. gRPC keeps no session: every call carries its own
/// `authorization`, and names its database and writer epoch in its typed request.
#[derive(Clone)]
struct Data {
    client: DataClient<Channel>,
    authorization: Option<tonic::metadata::AsciiMetadataValue>,
}

impl Data {
    /// `credentials` is `user:secret`, sent as Basic credentials; `None` sends none.
    async fn connect(server: &FlightServer, credentials: Option<&str>) -> Self {
        use base64::Engine as _;
        let channel = server.channel().await;
        let authorization = credentials.map(|credentials| {
            format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(credentials)).parse().unwrap()
        });
        Self { client: DataClient::new(channel), authorization }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(authorization) = &self.authorization {
            request.metadata_mut().insert("authorization", authorization.clone());
        }
        request
    }

    async fn read(&mut self, request: proto::ReadRequest) -> Result<Vec<proto::ReadReply>, Status> {
        let request = self.request(request);
        self.client.read(request).await?.into_inner().try_collect().await
    }

    /// The outcome of a read answered in one reply.
    async fn read_outcome(&mut self, request: proto::ReadRequest) -> proto::read_reply::Outcome {
        let replies = self.read(request).await.unwrap();
        let [reply] = replies.as_slice() else { panic!("expected one Read reply: {replies:?}") };
        reply.outcome.clone().unwrap()
    }

    /// One submit session of `requests`, answered in request order.
    async fn submit(&mut self, requests: Vec<proto::SubmitRequest>) -> Result<Vec<proto::SubmitReply>, Status> {
        let request = self.request(stream::iter(requests));
        self.client.submit(request).await?.into_inner()
            .try_filter(|reply| futures::future::ready(!matches!(reply.outcome, Some(proto::submit_reply::Outcome::Decided(_)))))
            .try_collect().await
    }
}

/// A `rtdb.cell.v1.Cell` client on a fixture's listener; every call carries its own `authorization`.
struct Cell {
    client: CellClient<Channel>,
    authorization: Option<tonic::metadata::AsciiMetadataValue>,
}

impl Cell {
    /// `credentials` is `user:secret`, sent as Basic credentials; `None` sends none.
    async fn connect(server: &FlightServer, credentials: Option<&str>) -> Self {
        use base64::Engine as _;
        let channel = server.channel().await;
        let authorization = credentials.map(|credentials| {
            format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(credentials)).parse().unwrap()
        });
        Self { client: CellClient::new(channel), authorization }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(authorization) = &self.authorization {
            request.metadata_mut().insert("authorization", authorization.clone());
        }
        request
    }
}

fn read_request(database: &str) -> proto::ReadRequest {
    proto::ReadRequest {
        database: database.into(),
        identity: Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&super::support::database_id(database)))),
        ..Default::default()
    }
}

#[derive(Debug)]
struct NoRootLookup;

#[async_trait::async_trait]
impl rtdb_auth::TrustRootLookup for NoRootLookup {
    async fn roots_for(
        &self, _: &str, _: rtdb_trust::capability::RootVersions,
    ) -> rtdb_value::error::Result<Arc<rtdb_trust::trust_roots::TrustRootFreshness>> {
        panic!("a capability chain on an anonymous connection must be refused before looking up trust roots")
    }

    fn configured_position(&self, _: &str, _: &[u8; 32]) -> rtdb_value::error::Result<rtdb_domain::admission::AuthorityPosition> {
        Err(rtdb_trust::trust_roots::unavailable())
    }
}

#[tokio::test]
async fn capability_chain_on_anonymous_connection_is_refused_before_root_lookup() {
    let running = Running::start_with_grpc(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        Grpc {
            data: Some(DataRoutes::Catalog),
            trust_roots: Some(Arc::new(NoRootLookup)),
            ..Grpc::default()
        },
        &["tenant"],
    ).await;
    let mut client = Data::connect(&running.server, None).await;
    let mut request = client.request(read_request("tenant"));
    request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, "not-a-chain".parse().unwrap());
    let err = client.client.read(request).await.unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);
    running.stop().await;
}

struct FixtureTrustRoots(
    Arc<rtdb_trust::trust_roots::TrustRootFreshness>,
    Option<rtdb_trust::capability::PoolRoots>,
);

impl FixtureTrustRoots {
    fn refresh_recorded_policy(&self) {
        if let Some(roots) = &self.1 {
            self.0.install(roots.clone(), rtdb_effects::HeldSince::now(&rtdb_effects::system::monotonic()));
        }
    }
}

impl std::fmt::Debug for FixtureTrustRoots {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("FixtureTrustRoots")
    }
}

#[async_trait::async_trait]
impl rtdb_auth::TrustRootLookup for FixtureTrustRoots {
    async fn roots_for(
        &self, _: &str, _: rtdb_trust::capability::RootVersions,
    ) -> rtdb_value::error::Result<Arc<rtdb_trust::trust_roots::TrustRootFreshness>> {
        self.refresh_recorded_policy();
        Ok(Arc::clone(&self.0))
    }

    fn configured_position(&self, _: &str, digest: &[u8; 32]) -> rtdb_value::error::Result<rtdb_domain::admission::AuthorityPosition> {
        self.refresh_recorded_policy();
        self.0.observed()?.configured_position(digest)
    }
}

#[tokio::test]
async fn changes_admits_signed_interests_over_tls_and_uses_their_own_read_rights() {
    use std::time::Duration;
    use proto::{changes_command::Command, changes_reply::Outcome, refusal::Reason};
    use rtdb_crypto::{ConnectionProof, signed::Signed};
    use rtdb_net::Network;
    use rtdb_trust::{
        capability::{Chain, Coverage, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRef, RootRule, RootSet, RootTransition},
        rights::{Right, RightSet},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_typed::{
        model::{TableDef, TableName},
        submit::{Evidence, Mutation, PutRow, Submit},
    };
    use rtdb_value::{coord::LogId, labels::Visibility, timestamp::Timestamp};
    use rtdb_domain::{names::{CellName, PoolName, RootId}};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    async fn next(replies: &mut tonic::Streaming<proto::ChangesReply>) -> Outcome {
        tokio::time::timeout(Duration::from_secs(5), replies.message()).await
            .expect("a changes reply arrives").unwrap().unwrap().outcome.unwrap()
    }

    const HOST: &str = "changes.test";
    let server = rcgen::generate_simple_self_signed(vec![HOST.to_owned()]).unwrap();
    let holder = rcgen::generate_simple_self_signed(Vec::<String>::new()).unwrap();
    let ConnectionProof::Keyed(subject_key) = ConnectionProof::from_x509_der(holder.cert.der()).unwrap()
        else { panic!("the client certificate proves a key") };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server_tls = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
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
    let root_id = RootId::try_from("changes-reader".to_owned()).unwrap();
    let read = RightSet::only(Right::Read);
    let protected = read.with(Right::ReadProtected);
    let root_set = RootSet::genesis().apply(RootTransition::Register {
        id: root_id.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: protected.with(Right::Write) },
        rule: RootRule::Single { key: signer.slot().key().clone() },
    }).unwrap();
    let monotonic = rtdb_effects::system::monotonic();
    let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
    roots.install(PoolRoots::new(CellName::try_from("cell".to_owned()).unwrap(), PoolName::try_from("pool".to_owned()).unwrap(), root_set, None).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(&monotonic));
    let running = Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        Grpc { data: Some(DataRoutes::Catalog), trust_roots: Some(Arc::new(FixtureTrustRoots(roots, None))), tls: Some(server_tls), ..Grpc::default() },
        &["tenant"],
    ).await;
    let network = rtdb_net::TcpNetwork::new(monotonic);
    let stream = network.dial(running.server.address(), Duration::from_secs(5)).await.unwrap()
        .secure_client(HOST.try_into().unwrap(), Arc::new(client_tls), Duration::from_secs(5)).await.unwrap();
    let channel = rtdb_grpc::client::channel(Channel::from_static("http://changes.test"), stream).await.unwrap();
    let mut client = DataClient::new(channel);

    let root = RootRef::Operator(root_id);
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let expires_at = Timestamp(running.node.now().0 + 60_000_000);
    let chain = |rights| {
        let leaf = Leaf {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest: [0; 32], subject_key,
            coverage: Coverage::Cell, rights, expires_at, access: None,
        };
        let signed = Signed::sign(&leaf, &signer).unwrap();
        Chain::single_leaf(cell.clone(), root.clone(), 1, signed).unwrap().encode_base64url()
    };
    let seat = running.seat("tenant");
    let handle = seat.handle().as_ref();
    let database = DatabaseId(running.database_id("tenant"));
    // The holds of the database are for a writer that sees every row of it.
    for (rights, told) in [(read.with(Right::Write), false), (protected.with(Right::Write), true)] {
        let mut request = Request::new(proto::ReadPinRegisterRequest {
            database: "tenant".into(), database_id: Bytes::copy_from_slice(&database.0), ..Default::default()
        });
        request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, chain(rights).parse().unwrap());
        match client.read_pin_register(request).await {
            Ok(_) => assert!(told, "a chain that hides rows read the register"),
            Err(error) => {
                assert!(!told, "{error}");
                assert!(matches!(decode_status_refusal(&error).and_then(|refusal| refusal.reason),
                    Some(Reason::Unsupported(unsupported)) if unsupported.feature == rtdb_auth::ROW_VISIBILITY));
            }
        }
    }
    let epoch = handle.adapter_writer().await.unwrap().epoch;
    let submit = |key, ops| async move {
        let request = Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(database).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![key; 16]).unwrap(), ops, guards: vec![], alternative: None, within: None,
        };
        let (receipt, _) = handle.adapter_submit(epoch, [7; 32], request, None, DecisionVisibility::unrestricted())
            .await.unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
        receipt.basis.position()
    };
    let table = TableName::new("app", "private_rows").unwrap();
    let after = submit(1, vec![Mutation::DefineGoverned {
        def: TableDef {
            table: table.clone(), columns: vec![], indexes: vec![],
            valid_mode: false.into(), expires: false, place_by: None,
            domain: None,
        },
        visibility: Visibility { column: "_place".into() },
    }]).await;

    let authority = |capability_chain: String| proto::InterestAuthority { capability_chain: capability_chain.into_bytes().into(), writer_epoch: None };
    let register = |id, handle| Command::RegisterInterest(proto::RegisterInterest {
        interest: Some(proto::Interest { id: Some(id), target: Some(proto::interest::Target::Selection(proto::Selection {
            table: Some(proto::Table { schema: "app".into(), name: "private_rows".into() }),
            places: vec![Bytes::from_static(b"private")], ids_only: true, ..Default::default()
        })) }),
        authority_handle: Some(handle),
    });
    let (commands, received) = futures::channel::mpsc::unbounded();
    let send = |command| commands.unbounded_send(proto::ChangesCommand { command: Some(command) }).unwrap();
    send(Command::Open(proto::ChangesOpen {
        database: "tenant".into(), database_id: Bytes::copy_from_slice(&database.0), after, until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default()
    }));
    for (handle, credential) in [(1, authority(chain(read.clone()))), (2, authority(chain(protected.clone()))), (3, authority(String::new()))] {
        send(Command::RegisterAuthority(proto::RegisterAuthority { handle: Some(handle), credential: Some(credential) }));
    }
    send(register(2, 2));
    let mut request = Request::new(received);
    request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, chain(protected.clone()).parse().unwrap());
    let mut replies = tokio::time::timeout(Duration::from_secs(5), client.changes(request)).await.unwrap().unwrap().into_inner();
    assert!(matches!(next(&mut replies).await, Outcome::AuthorityRefused(refused)
        if refused.handle == 1 && matches!(refused.refusal.as_ref().and_then(|refusal| refusal.reason.as_ref()),
            Some(Reason::Unsupported(unsupported)) if unsupported.feature == rtdb_auth::ROW_VISIBILITY)));
    assert!(matches!(next(&mut replies).await, Outcome::AuthorityRegistered(registered)
        if registered.handle == 2 && registered.lapses_at_micros == Some(expires_at.0)));
    assert!(matches!(next(&mut replies).await, Outcome::AuthorityRefused(refused)
        if refused.handle == 3 && matches!(refused.refusal.as_ref().and_then(|refusal| refusal.reason.as_ref()), Some(Reason::Unauthorized(_)))));
    assert!(matches!(next(&mut replies).await, Outcome::Registered(registration)
        if registration.id == 2 && registration.after == after && registration.lapses_at_micros == Some(expires_at.0)));
    let put = |id: u8| Mutation::Put {
        table: table.clone(),
        row: PutRow {
            bound_debits: Default::default(),
            id: vec![id], place: b"private".to_vec(), units: Default::default(),
            valid_from: None, valid_to: None, expires: None, columns: Default::default(),
        },
    };
    let first = submit(2, vec![put(1)]).await;
    let Outcome::Page(page) = next(&mut replies).await else { panic!("the first write produces a page") };
    assert_eq!(page.after, after);
    assert_eq!(page.through.unwrap().position.unwrap(), first);
    let events: Vec<_> = page.groups.iter().flat_map(|group| &group.events)
        .map(|event| (event.interest.unwrap(), event.id.as_ref())).collect();
    assert_eq!(events, [(2, &[1u8][..])]);

    send(Command::RenewAuthority(proto::RenewAuthority { handle: Some(2), credential: Some(authority(chain(protected))) }));
    assert!(matches!(next(&mut replies).await, Outcome::AuthorityRenewed(renewed) if renewed.handle == 2));
    send(Command::RenewAuthority(proto::RenewAuthority { handle: Some(2), credential: Some(authority(chain(read))) }));
    assert!(matches!(next(&mut replies).await, Outcome::AuthorityRefused(refused)
        if refused.handle == 2 && matches!(refused.refusal.as_ref().and_then(|refusal| refusal.reason.as_ref()),
            Some(Reason::Unsupported(unsupported)) if unsupported.feature == rtdb_auth::ROW_VISIBILITY)));
    let second = submit(3, vec![put(2)]).await;
    let Outcome::Page(page) = next(&mut replies).await else { panic!("the write after renewal produces a page") };
    assert_eq!(page.after, first);
    assert_eq!(page.through.unwrap().position.unwrap(), second);
    let mut events: Vec<_> = page.groups.iter().flat_map(|group| &group.events)
        .map(|event| (event.interest.unwrap(), event.id.as_ref())).collect();
    events.sort_unstable();
    assert_eq!(events, [(2, &[2u8][..])]);
    drop(replies);
    drop(client);
    running.stop().await;
}

/// A Flight SQL handshake on `server` naming `tenant`, carrying `chain` and, when given, `authorization`.
async fn chain_handshake(server: &FlightServer, chain: &str, authorization: Option<&str>) -> Status {
    let channel = server.channel().await;
    let mut client = arrow_flight::flight_service_client::FlightServiceClient::new(channel);
    let mut request = Request::new(stream::iter([arrow_flight::HandshakeRequest::default()]));
    request.metadata_mut().insert("x-rtdb-database", "tenant".parse().unwrap());
    request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, chain.parse().unwrap());
    if let Some(authorization) = authorization {
        request.metadata_mut().insert("authorization", authorization.parse().unwrap());
    }
    client.handshake(request).await.err().expect("the chain is refused")
}

#[tokio::test]
async fn a_flight_sql_capability_chain_is_admitted_against_the_connection_key_before_any_root_lookup() {
    let running = Running::start_with_grpc(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        Grpc { trust_roots: Some(Arc::new(NoRootLookup)), ..Grpc::default() }, &["tenant"],
    ).await;
    let refused = chain_handshake(&running.server, "not-a-chain", None).await;
    assert_eq!(refused.code(), Code::Unauthenticated, "an unkeyed connection proves no key for the chain");
    running.stop().await;
}

#[tokio::test]
async fn a_flight_sql_capability_chain_is_refused_without_trust_roots_or_beside_a_session() {
    let running = Running::start_with_placements(Some("secret"), FlightTransport::default(), &["tenant"]).await;
    let refused = chain_handshake(&running.server, "not-a-chain", None).await;
    assert_eq!(refused.code(), Code::Unauthenticated);
    assert!(refused.message().contains("trust roots"), "{refused:?}");

    let session = Client::connect_with_database(&running.server, Some("rtdb:secret"), Some("tenant")).await;
    let bearer = session.headers.get("authorization").unwrap().to_str().unwrap().to_owned();
    let resumed = chain_handshake(&running.server, "not-a-chain", Some(&bearer)).await;
    assert_eq!(resumed.code(), Code::Unauthenticated);
    assert!(resumed.message().contains("its own Flight SQL session"), "{resumed:?}");
    running.stop().await;
}

#[tokio::test]
async fn adapter_read_answers_its_authenticated_placement_and_refuses_an_unrouted_or_unauthenticated_call() {
    let running = Running::start_with_data(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        DataRoutes::Catalog,
        &["tenant", "other"],
    )
    .await;
    let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
    let proto::read_reply::Outcome::Page(page) = client.read_outcome(read_request("tenant")).await else {
        panic!("expected a Read page on the placed database");
    };
    assert!(page.complete);
    assert_eq!(page.cut.unwrap().database_id.as_ref(), &super::support::database_id("tenant"));
    let other = proto::ReadRequest { identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from_static(&TENANT.0))), ..read_request("tenant") };
    let proto::read_reply::Outcome::Refusal(rebound) = client.read_outcome(other).await else {
        panic!("a read naming another database id is refused");
    };
    assert_eq!(rebound.effect(), proto::refusal::Effect::NotApplied);
    assert!(matches!(rebound.reason, Some(proto::refusal::Reason::Gone(_))), "{rebound:?}");

    let unrouted = client.read(read_request("missing")).await.unwrap_err();
    let decoded = decode_status_refusal(&unrouted).expect("routing failure carries typed Refusal");
    assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::Gone(_))), "{decoded:?}");

    client.authorization = Some("Bearer unknown-session".parse().unwrap());
    let bad_session = client.read(read_request("tenant")).await.unwrap_err();
    assert_eq!(bad_session.code(), Code::Unauthenticated);
    let decoded = decode_status_refusal(&bad_session).expect("auth failure carries typed Refusal");
    assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::Unauthorized(_))));

    let mut flight = Client::connect_with_database(&running.server, Some("rtdb:secret"), Some("tenant")).await;
    flight.headers.remove("cookie");
    flight.headers.insert("authorization", "Bearer unknown-session".parse().unwrap());
    let bad_handshake = flight.request(stream::iter([arrow_flight::HandshakeRequest::default()]));
    let handshake_err = flight.client.handshake(bad_handshake).await.unwrap_err();
    assert_eq!(handshake_err.code(), Code::Unauthenticated);
    assert_eq!(handshake_err.message(), "unknown session");
    running.stop().await;
}

/// A submit of no mutation to `database`, keyed by `time`.
fn ordered_submit(database: &str, time: i64) -> proto::SubmitRequest {
    proto::SubmitRequest {
        database: database.into(),
        database_id: Bytes::copy_from_slice(&super::support::database_id(database)),
        retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(Bytes::from(vec![time as u8; 16]))) }),
        within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
    }
}

/// Whether a Submit reply carries an outcome its writer answered, not a session-ending refusal.
fn answered(reply: &proto::SubmitReply) -> bool {
    matches!(reply.outcome, Some(proto::submit_reply::Outcome::Applied(_) | proto::submit_reply::Outcome::Validated(_)))
}

#[tokio::test]
async fn submit_refusals_report_only_the_work_this_attempt_reached() {
    let running = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Catalog, &["tenant"],
    ).await;
    let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
    let bad_guard = |tag, report_work| proto::SubmitRequest {
        guards: vec![proto::Guard {
            guard: Some(proto::guard::Guard::Witnessed(Bytes::from_static(b"invalid"))),
            answer_recipe: Bytes::new(),
        }],
        conditions: 1,
        report_work,
        ..ordered_submit("tenant", tag)
    };
    let closed_window = proto::SubmitRequest {
        within: Some(proto::HistoryWindow::between(None, Some(1))),
        report_work: true,
        ..ordered_submit("tenant", 53)
    };
    let replies = client.submit(vec![bad_guard(51, true), bad_guard(52, false), closed_window]).await.unwrap();
    let [profiled, plain, recorded] = replies.as_slice() else { panic!("expected three refusals"); };
    let refusal = |reply: &proto::SubmitReply| match &reply.outcome {
        Some(proto::submit_reply::Outcome::Refusal(refusal)) => refusal.clone(),
        other => panic!("expected refusal, got {other:?}"),
    };
    let profiled = refusal(profiled);
    let plain = refusal(plain);
    assert!(matches!(&profiled.reason, Some(proto::refusal::Reason::InvalidReadWitness(_))));
    assert_eq!(profiled.reason, plain.reason);
    assert!(plain.work.is_empty());
    let [entry] = profiled.work.as_slice() else { panic!("expected one submit work entry"); };
    let work = entry.submit.as_ref().unwrap();
    assert!(work.receipt_checks > 0);
    assert_eq!(work.witness_checks, 1);
    assert!(work.guard_checks > 0);
    assert_eq!(work.mutation_checks, 0);
    assert_eq!((entry.rows_examined, entry.rows_returned), (0, 0));

    let recorded = refusal(recorded);
    assert!(recorded.recorded_cut.is_some());
    let [entry] = recorded.work.as_slice() else { panic!("expected recorded refusal work"); };
    let work = entry.submit.as_ref().unwrap();
    assert!(work.receipt_checks > 0);
    assert_eq!((work.witness_checks, work.guard_checks, work.mutation_checks), (0, 0, 0));
    running.stop().await;
}

#[tokio::test]
async fn recovery_certificate_read_requires_exact_current_unrestricted_authority() {
    use proto::{read_recovery_certificate_reply::Outcome, refusal::{GoneCause, Reason}};
    use rtdb_auth::{AuthConfig, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};

    let password = rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap());
    let auth = AuthConfig::UserList {
        users: [("full".into(), password.clone()), ("public".into(), password)].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [
            ("full".into(), [("tenant".into(), PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadProtected)))].into()),
            ("public".into(), [("tenant".into(), PolicyGrant::rights(RightSet::only(Right::Read)))].into()),
        ].into(),
    };
    let running = Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        Grpc { data: Some(DataRoutes::Catalog), auth: Some(auth), ..Default::default() }, &["tenant"],
    ).await;
    let epoch = running.seat("tenant").handle().adapter_writer().await.unwrap().epoch;
    let request = proto::ReadRecoveryCertificateRequest {
        database_id: Bytes::copy_from_slice(&running.database_id("tenant")), database: "tenant".into(),
        expected_writer_epoch: epoch, challenge: Bytes::from_static(&[25; 32]),
    };

    let mut full = Data::connect(&running.server, Some("full:secret")).await;
    let reply = full.client.read_recovery_certificate(full.request(request.clone())).await.unwrap().into_inner();
    assert_eq!(reply.outcome, Some(Outcome::RecoveryCertificateUnavailable(proto::Empty {})));

    let stale = proto::ReadRecoveryCertificateRequest { expected_writer_epoch: epoch + 1, ..request.clone() };
    let reply = full.client.read_recovery_certificate(full.request(stale)).await.unwrap().into_inner();
    assert!(matches!(reply.outcome, Some(Outcome::Refusal(refused))
        if matches!(refused.reason, Some(Reason::WriterEpochStale(_)))));

    let rebound = proto::ReadRecoveryCertificateRequest { database_id: Bytes::from_static(&[42; 16]), ..request.clone() };
    let error = full.client.read_recovery_certificate(full.request(rebound)).await.unwrap_err();
    assert!(matches!(decode_status_refusal(&error).unwrap().reason, Some(Reason::Gone(gone))
        if gone.cause == GoneCause::Rebound as i32));

    for malformed in [
        proto::ReadRecoveryCertificateRequest { database_id: Bytes::from_static(&[1; 15]), ..request.clone() },
        proto::ReadRecoveryCertificateRequest { database_id: Bytes::from_static(&[0; 16]), ..request.clone() },
        proto::ReadRecoveryCertificateRequest { database: String::new(), ..request.clone() },
        proto::ReadRecoveryCertificateRequest { expected_writer_epoch: 0, ..request.clone() },
        proto::ReadRecoveryCertificateRequest { challenge: Bytes::from_static(&[1; 31]), ..request.clone() },
    ] {
        assert_eq!(full.client.read_recovery_certificate(full.request(malformed)).await.unwrap_err().code(), Code::InvalidArgument);
    }

    let mut public = Data::connect(&running.server, Some("public:secret")).await;
    let error = public.client.read_recovery_certificate(public.request(request)).await.unwrap_err();
    assert!(matches!(decode_status_refusal(&error).unwrap().reason, Some(Reason::Unsupported(feature))
        if feature.feature == rtdb_auth::ROW_VISIBILITY));
    running.stop().await;
}

#[tokio::test]
async fn bound_submit_replays_the_receipt_on_the_successor() {
    use proto::{refusal::{Effect, Reason}, submit_reply::Outcome};

    use rtdb_auth::{AuthConfig, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};

    let auth = AuthConfig::UserList {
        users: [("rtdb".into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("rtdb".into(), [("tenant".into(), PolicyGrant::rights(
            RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Write),
        ))].into())].into(),
    };
    let running = Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        Grpc { data: Some(DataRoutes::Catalog), auth: Some(auth), ..Default::default() }, &["tenant"],
    ).await;
    let seat = running.seat("tenant");
    let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
    let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
    let applied = proto::SubmitRequest {
        bound: Some(proto::submit_request::Bound::of(Some(epoch))),
        mutations: vec![proto::Mutation {
            op: Some(proto::mutation::Op::SetGlobal(proto::SetGlobal {
                key: Bytes::from_static(b"submit-once"), value_digest: Bytes::from_static(&[8; 32]),
            })),
            ..Default::default()
        }],
        ..ordered_submit("tenant", 51)
    };
    let original = client.submit(vec![applied.clone()]).await.unwrap().pop().unwrap();
    let Some(Outcome::Applied(original)) = original.outcome else { panic!("expected an applied Submit, got {:?}", original.outcome) };
    let strict = proto::SubmitRequest { require_keeper_quorum: true, ..applied.clone() };
    let retried = client.submit(vec![strict]).await.unwrap().pop().unwrap();
    let Some(Outcome::Applied(checked)) = retried.outcome else { panic!("expected a proved replay") };
    assert!(checked.replayed);
    assert_eq!(checked.cut, original.cut);
    assert!(!checked.commit.unwrap().held.is_empty());
    seat.handle().adapter_handoff(Some(epoch)).await.unwrap();

    let running = running.restart().await;
    let successor = running.seat("tenant");
    assert_ne!(successor.handle().adapter_writer().await.unwrap().epoch, epoch);
    let before = successor.maintenance().applied_head().await.unwrap().cut();
    let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
    let replay = client.submit(vec![applied.clone()]).await.unwrap().pop().unwrap();
    let Some(Outcome::Applied(replay)) = replay.outcome else { panic!("expected the original applied Submit") };
    assert_eq!(replay.cut, original.cut);

    let vacant = proto::SubmitRequest { retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![52; 16].into())) }), ..applied };
    let refused = client.submit(vec![vacant]).await.unwrap().pop().unwrap();
    let Some(Outcome::Refusal(refused)) = refused.outcome else { panic!("expected a fenced Submit") };
    assert_eq!(refused.effect(), Effect::MayHaveApplied);
    assert!(matches!(refused.reason, Some(Reason::Fenced(_))));
    assert_eq!(successor.maintenance().applied_head().await.unwrap().cut(), before);
    running.stop().await;
}

#[tokio::test]
async fn adapter_submit_binds_one_database_per_session_on_its_authenticated_placement() {
    let running = Running::start_with_data(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        DataRoutes::Catalog,
        &["tenant", "other"],
    )
    .await;
    let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;

    let unrouted = client.submit(vec![ordered_submit("missing", 50)]).await.unwrap_err();
    assert!(decode_status_refusal(&unrouted).is_some(), "routing failure carries typed Refusal: {unrouted:?}");

    let replies = client.submit([51, 52].map(|time| ordered_submit("tenant", time)).to_vec()).await.unwrap();
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert!(replies.iter().all(answered), "{replies:?}");

    // The first submit binds the session's database: a later submit naming another is refused before the writer.
    let request = client.request(stream::iter([ordered_submit("tenant", 53), ordered_submit("other", 54)]));
    let mut replies = client.client.submit(request).await.unwrap().into_inner();
    assert!(replies.message().await.unwrap().is_some_and(|reply| answered(&reply)));
    let rebound = replies.message().await.unwrap_err();
    let decoded = decode_status_refusal(&rebound).expect("a session naming another database carries typed Refusal");
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::InvalidRequest(_))), "{decoded:?}");
    running.stop().await;
}

struct PoolRoute {
    writer: FlightServer,
    readers: Arc<crate::fixtures::hosted_cell::HostedCell>,
}

impl std::fmt::Debug for PoolRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PoolRoute").field("writer", &self.writer.address()).finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl rtdb_adapter_server::data::adapter::AdapterIngress for PoolRoute {
    fn pool(&self) -> &str { "pool" }

    async fn reader(
        &self, name: &str, _: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin,
        _: rtdb_database::ReplicaRead,
    ) -> rtdb_value::error::Result<rtdb_adapter_server::data::adapter::ReaderTarget> {
        let id = name.strip_prefix("db-").unwrap().parse::<u8>().unwrap();
        let reader = self.readers.reader(uuid::Uuid::from_bytes([id; 16])).await;
        let attachment = Arc::new(rtdb_database::serving::HostedDatabase::new(
            rtdb_database::DatabaseHandle::open(std::sync::Arc::new(reader)), Arc::clone(&self.readers.memory),
        ).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
        Ok(ReaderTarget::Replica { attachment, hold: None })
    }

    async fn recheck_certified_read(&self, name: &str, database: DatabaseId, _: &Principal) -> rtdb_value::error::Result<()> {
        assert_eq!(name, format!("db-{}", database.0[0]));
        Ok(())
    }

    async fn writer(&self, _: &str, _: &rtdb_auth::Principal, origin: rtdb_grpc::origin::RequestOrigin, _: rtdb_adapter_server::data::adapter::WriterPurpose) -> rtdb_value::error::Result<rtdb_adapter_server::data::adapter::WriterTarget> {
        self.writer.relay(origin).await.map(WriterTarget::Peer)
    }
}

/// A pool member's heads over no pool log: the calls this file makes never read a directory.
fn unread_heads(pool_watch: Option<PoolWatch>) -> Arc<rtdb_adapter_server::cell::heads::route::NodeHeads> {
    struct NoPoolLogs;

    #[async_trait::async_trait]
    impl rtdb_cell::PoolLogs for NoPoolLogs {
        async fn of(&self, pool: &rtdb_store::register::Pool) -> rtdb_value::error::Result<rtdb_log::PoolLog> {
            Err(rtdb_value::error::Anomaly::from_code(POOL_LOG, format!("No log of {pool} is read here")))
        }
    }

    rtdb_adapter_server::cell::heads::route::NodeHeads::new(rtdb_cell::head_access::HeadAccess::new(
        rtdb_cell_due::due_store::DueStore::in_memory(), Arc::new(NoPoolLogs), None, rtdb_store::register::Cell::new("cell"),
    ), &AlignedFacts, CellHeadsCollaborators { pool_watch, ..Default::default() })
}

#[tokio::test]
async fn never_placed_changes_opens_an_owner_pass_and_reads_it_from_home() {
    use crate::fixtures::cell_logs::CellLogs;
    use rtdb_adapter_api::evidence::certificate::{verify_owner_change_page, verify_owner_pass_cut};
    use rtdb_adapter_server::cell::heads::route::NodeHeads;
    use rtdb_adapter_server::data::service::PoolData;
    use rtdb_cell::head_access::HeadAccess;
    use rtdb_adapter_api::evidence::certificate::ClientState;
    use rtdb_history::certificate::Selection;
    use rtdb_store::register::{Cell as CellId, Db, Pool};
    use rtdb_trust::trust_roots::TrustRootFreshness;
    use rtdb_typed::{model::{TableDef, TableName}, submit::{Mutation, PutRow, Submit}};
    use rtdb_value::{coord::LogId};
    use rtdb_domain::{cell::CellRange};

    struct OwnerLogs(CellLogs);
    #[async_trait::async_trait]
    impl rtdb_cell::PoolLogs for OwnerLogs {
        async fn of(&self, pool: &Pool) -> rtdb_value::error::Result<rtdb_log::PoolLog> {
            assert_eq!(pool.as_str(), "pool");
            Ok(rtdb_log::PoolLog::new(Arc::new(self.0.handle(0)), self.0.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, CellLogs::scope()))
        }
    }

    let writer = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(),
        DataRoutes::Catalog, &["tenant"]).await;
    let db = Db(uuid::Uuid::from_bytes(writer.database_id("tenant")));
    let database = DatabaseId(*db.0.as_bytes());
    let pool = Pool::new("pool");
    let cell = CellId::new("cell");
    let registers = rtdb_cell_due::due_store::DueStore::in_memory();
    let records = registers.control_records();
    use rtdb_cell_records::records::{NameRecord, NamedRecord};
    let birth = NamedRecord {
        birth_access: Some(rtdb_database::attached::TenantAccess::Open),
        ..NamedRecord::new("tenant", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    records.create_named(&cell, db, &birth).await.unwrap();
    records.claim_route(&cell, "tenant", &pool, db, true).await.unwrap();
    records.put_name(&pool, "tenant", None, &NameRecord::bound(db)).await.unwrap();
    let monotonic = rtdb_effects::system::monotonic();
    let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
    let heads = NodeHeads::new(
        HeadAccess::new(registers, Arc::new(OwnerLogs(writer.cell.logs().clone())), None, cell), &AlignedFacts,
        CellHeadsCollaborators {
            pool_watch: Some(PoolWatch::new("pool".into(), monotonic, rtdb_effects::system::wall(), roots)),
            sealed_changes_reader: Some(crate::fixtures::sealed::sealed_changes_reader(&writer.cell)),
            ..Default::default()
        },
    );

    let seat = writer.seat("tenant");
    let handle = seat.handle().as_ref();
    let epoch = handle.adapter_writer().await.unwrap().epoch;
    let table = TableName::new("app", "owner_rows").unwrap();
    let submit = |retry, op| handle.adapter_submit(
        epoch, [7; 32], Submit { fence_lineage: None, blinding: None, database_id: LogId::of(database).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(), ops: vec![op], guards: vec![], alternative: None, within: None },
        None, DecisionVisibility::unrestricted(),
    );
    let after = submit(1, Mutation::Define(TableDef {
        table: table.clone(), columns: vec![], indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
    })).await.unwrap().0.basis.position();
    let receipt = submit(2, Mutation::Put { table: table.clone(), row: PutRow {
        bound_debits: Default::default(),
        id: b"one".to_vec(), place: b"orders".to_vec(), columns: Default::default(), units: Default::default(),
        valid_from: None, valid_to: None, expires: None,
    }}).await.unwrap().0;
    let through = receipt.basis.position();
    let head = handle.applied_head().await.unwrap().unmasked();

    let oid = head.state().snapshot().table_entry(&table.table_ref()).unwrap().oid;
    let selection = Selection { tables: vec![oid], windows: vec![CellRange::ALL] };
    let mut read_client = Data::connect(&writer.server, Some("rtdb:secret")).await;
    let exact = |at| proto::ReadRequest {
        database: "tenant".into(),
        identity: Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&database.0))),
        selector: Some(proto::read_request::Selector::At(at)),
        require_cut_evidence: true, ..Default::default()
    };
    let proto::read_reply::Outcome::Page(opening) = read_client.read_outcome(exact(after)).await else {
        panic!("expected an opening cut");
    };
    let proto::read_reply::Outcome::Page(ceiling) = read_client.read_outcome(exact(through)).await else {
        panic!("expected an upper cut");
    };
    let mut state = ClientState::default();
    let opening = verify_owner_pass_cut(&opening, database.0, &selection, &mut state).unwrap();
    let ceiling = verify_owner_pass_cut(&ceiling, database.0,
        &Selection { tables: vec![], windows: vec![CellRange::ALL] }, &mut state).unwrap();
    assert_eq!(opening.window, CellRange::ALL);
    assert_eq!(ceiling.window, CellRange::ALL);
    let window = opening.window;

    let receiver = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(),
        DataRoutes::Pool(PoolData {
            ingress: Arc::new(PoolRoute { writer: writer.server.clone(), readers: Arc::clone(&writer.cell) }),
            heads, successor: None,
        }), &[]).await;
    let mut client = Data::connect(&receiver.server, Some("rtdb:secret")).await;
    let table = proto::Table { schema: "app".into(), name: "owner_rows".into() };
    use proto::{changes_command::Command, changes_reply::Outcome};
    let commands = [
        Command::Open(proto::ChangesOpen {
            database: "tenant".into(), database_id: Bytes::copy_from_slice(&database.0), after: opening.version,
            until: Some(proto::changes_open::Until::of(Some(ceiling.version))),
            owner_scope: Some(proto::OwnerScope {
                table: Some(table.clone()), cells: Some(proto::CellWindow { start: Some(window.start), end: window.end }),
                owner_hint: Some(rtdb_value::coord::HOME_OWNER),
            }), ..Default::default()
        }),
        Command::RegisterAuthority(proto::RegisterAuthority { handle: Some(1), credential: Some(proto::InterestAuthority::default()) }),
        Command::RegisterInterest(proto::RegisterInterest {
            interest: Some(proto::Interest { id: Some(1), target: Some(proto::interest::Target::Selection(proto::Selection {
                table: Some(table), places: vec![Bytes::from_static(b"orders")], ..Default::default()
            })) }),
            authority_handle: Some(1),
        }),
    ];
    let (send, received) = futures::channel::mpsc::unbounded();
    for command in commands {
        send.unbounded_send(proto::ChangesCommand { command: Some(command) }).unwrap();
    }
    let request = client.request(received);
    let mut replies = client.client.changes(request).await.unwrap().into_inner();
    let (authority, registered, page) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        (replies.message().await.unwrap().unwrap(), replies.message().await.unwrap().unwrap(), replies.message().await.unwrap().unwrap())
    }).await.unwrap();
    assert!(matches!(authority.outcome, Some(Outcome::AuthorityRegistered(_))));
    assert!(matches!(registered.outcome, Some(Outcome::Registered(_))));
    let Some(Outcome::Page(page)) = page.outcome else { panic!("expected an owner page") };
    let verified = verify_owner_change_page(&page, database.0, opening.version, &selection, rtdb_value::coord::HOME_OWNER, &mut state).unwrap();
    assert_eq!(verified.version, ceiling.version);
    assert_eq!(verified.owner_page.unwrap().time, Some(receipt.system_time));
    assert_eq!(page.groups[0].events[0].id.as_ref(), b"one");
    assert_eq!(handle.applied_head().await.unwrap().cut(), head.cut());
    drop((read_client, client, replies, send));
    receiver.stop().await;
    writer.stop().await;
}

#[tokio::test]
async fn pool_data_calls_route_many_databases_locally_and_relay_the_write() {
    let writer = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Catalog, &["tenant"],
    ).await;
    let reader_ids = 1..=3;
    for id in reader_ids.clone() {
        writer.cell.create(uuid::Uuid::from_bytes([id; 16])).await;
    }
    let receiver = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Pool(rtdb_adapter_server::data::service::PoolData {
        ingress: Arc::new(PoolRoute { writer: writer.server.clone(), readers: Arc::clone(&writer.cell) }),
        heads: unread_heads(None),
        successor: None,
    }), &[]).await;
    let client = Data::connect(&receiver.server, Some("rtdb:secret")).await;
    let reads = reader_ids.map(|id| {
        let mut client = client.clone();
        let request = proto::ReadRequest {
            database: format!("db-{id}"), identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from(vec![id; 16]))), require_cut_evidence: true,
            selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(0)), ..Default::default()
        };
        async move {
            let replies = client.read(request).await.unwrap();
            let [reply] = replies.as_slice() else { panic!("expected one Read reply: {replies:?}") };
            assert_eq!(reply.database_id.as_ref(), &[id; 16]);
            let Some(proto::read_reply::Outcome::Page(page)) = reply.outcome.clone() else { panic!("expected local read") };
            let cut = page.cut.unwrap();
            assert_eq!(cut.database_id.as_ref(), &[id; 16]);
            assert_eq!(cut.position, Some(0));
            assert!(page.complete);
            assert!(matches!(page.evidence.unwrap().anchor, Some(proto::read_cut_evidence::Anchor::Genesis(_))));
        }
    });
    futures::future::join_all(reads).await;
    let write = ordered_submit("tenant", 51);
    let replies = client.clone().submit(vec![write]).await.unwrap();
    let [reply] = replies.as_slice() else { panic!("expected one Submit reply: {replies:?}") };
    assert!(answered(reply), "the relayed write is answered by the writer's node: {reply:?}");
    for routed in [false, true] {
        let mut reader = client.clone();
        let mut request = reader.request(proto::ReadFencesRequest {
            database: "tenant".into(), database_id: super::support::database_id("tenant").to_vec().into(),
            namespace: vec![7; 32].into(), limit: 1, ..Default::default()
        });
        if routed {
            request.metadata_mut().insert(rtdb_grpc::origin::GATEWAY_RELAY_WITNESS_HEADER, "forward".parse().unwrap());
        }
        let fences = reader.client.read_fences(request).await.expect("a relayed writer read is released here by its origin's witness");
        assert_eq!(fences.metadata().get(rtdb_grpc::origin::GATEWAY_RELAY_WITNESS_HEADER).is_some(), routed);
    }
    assert_eq!(reply.database_id.as_ref(), &super::support::database_id("tenant"));
    assert_eq!(receiver.server.status().sessions, 0);
    drop(client);
    receiver.stop().await;
    writer.stop().await;
}

/// A follower's pool ingress: it serves every read from a followed handle of the cell's database and refuses writes.
struct FollowerRoute {
    revoked: Arc<std::sync::atomic::AtomicBool>,
    readers: Arc<crate::fixtures::hosted_cell::HostedCell>,
    qos: Arc<rtdb_budget::qos::SharedQosGovernor>,
}

impl std::fmt::Debug for FollowerRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("FollowerRoute").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl rtdb_adapter_server::data::adapter::AdapterIngress for FollowerRoute {
    fn pool(&self) -> &str { "pool" }

    async fn reader(
        &self, name: &str, _: &rtdb_auth::Principal, origin: rtdb_grpc::origin::RequestOrigin,
        _: rtdb_database::ReplicaRead,
    ) -> rtdb_value::error::Result<rtdb_adapter_server::data::adapter::ReaderTarget> {
        assert!(origin.relayed, "a follower is reached only through a node's relay");
        let id = if name == "tenant" {
            super::support::database_id(name)
        } else {
            [name.strip_prefix("db-").unwrap().parse::<u8>().unwrap(); 16]
        };
        let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(self.readers.reader(uuid::Uuid::from_bytes(id)).await)).await?;
        let attachment = Arc::new(rtdb_database::serving::HostedDatabase::new(
            followed, Arc::clone(&self.readers.memory),
        ).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
        let lease = self.qos.admit_request(DatabaseId(id))?;
        Ok(ReaderTarget::Replica { attachment, hold: Some(Box::new(lease)) })
    }

    async fn writer(&self, _: &str, _: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin, _: rtdb_adapter_server::data::adapter::WriterPurpose) -> rtdb_value::error::Result<rtdb_adapter_server::data::adapter::WriterTarget> {
        panic!("no write reaches a follower")
    }

    async fn recheck_certified_read(
        &self, name: &str, database: DatabaseId, _: &rtdb_auth::Principal,
    ) -> rtdb_value::error::Result<()> {
        if self.revoked.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(rtdb_value::error::Anomaly::gone("Provisioning revoked during the read"));
        }
        if name == "tenant" {
            assert_eq!(database.0, super::support::database_id(name));
        } else {
            assert_eq!(name, format!("db-{}", database.0[0]));
        }
        assert_eq!(self.qos.held(database), 1);
        Ok(())
    }
}

/// A node's pool ingress whose pool places every database's reads on one follower: it relays each read there.
struct RelayToFollower {
    follower: FlightServer,
}

impl std::fmt::Debug for RelayToFollower {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("RelayToFollower").field("follower", &self.follower.address()).finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl rtdb_adapter_server::data::adapter::AdapterIngress for RelayToFollower {
    fn pool(&self) -> &str { "pool" }

    async fn reader(
        &self, _: &str, _: &rtdb_auth::Principal, origin: rtdb_grpc::origin::RequestOrigin,
        _: rtdb_database::ReplicaRead,
    ) -> rtdb_value::error::Result<rtdb_adapter_server::data::adapter::ReaderTarget> {
        self.follower.relay(origin).await.map(ReaderTarget::Peer)
    }

    async fn writer(&self, _: &str, _: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin, _: rtdb_adapter_server::data::adapter::WriterPurpose) -> rtdb_value::error::Result<rtdb_adapter_server::data::adapter::WriterTarget> {
        panic!("this test writes nothing")
    }
}

#[tokio::test]
async fn a_pool_read_is_relayed_to_its_follower_which_refuses_a_min_cut_it_has_not_applied() {
    let writer = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Catalog, &[],
    ).await;
    writer.cell.create(uuid::Uuid::from_bytes([4; 16])).await;
    let revoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let follower = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Pool(rtdb_adapter_server::data::service::PoolData {
        ingress: Arc::new(FollowerRoute {
            revoked: Arc::clone(&revoked),
            readers: Arc::clone(&writer.cell),
            qos: rtdb_budget::qos::SharedQosGovernor::new(1_024),
        }),
        heads: unread_heads(None),
        successor: None,
    }), &[]).await;
    let node = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Pool(rtdb_adapter_server::data::service::PoolData {
        ingress: Arc::new(RelayToFollower { follower: follower.server.clone() }),
        heads: unread_heads(None),
        successor: None,
    }), &[]).await;
    let mut client = Data::connect(&node.server, Some("rtdb:secret")).await;
    let read = |min_cut: Option<u64>| proto::ReadRequest {
        database: "db-4".into(), identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from(vec![4; 16]))), selector: min_cut.map(rtdb_adapter_api::data::v1::read_request::Selector::MinCut), wait_millis: 0,
        ..Default::default()
    };

    let proto::read_reply::Outcome::Page(page) = client.read_outcome(read(Some(0))).await else {
        panic!("the follower answers a read at its admitted cut")
    };
    let answered = page.cut.unwrap().position.unwrap();
    assert_eq!(answered, 0);

    let proto::read_reply::Outcome::Refusal(refused) = client.read_outcome(read(Some(answered + 1))).await else {
        panic!("a follower behind the min cut never answers below it")
    };
    assert!(
        matches!(
            refused.reason.as_ref(),
            Some(proto::refusal::Reason::Busy(busy)) if busy.code == rtdb_fold_persisted::errors::BASIS_AHEAD.name
        ),
        "the follower's basis-ahead refusal comes back through the relay, to be retried: {refused:?}",
    );
    revoked.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(client.read(read(Some(answered))).await.is_err());
    assert_eq!(node.server.status().sessions, 0);
    drop(client);
    node.stop().await;
    follower.stop().await;
    writer.stop().await;
}

/// A node's pool ingress that writes no database: it counts each read handed to its replica, and relays every writer
/// call to the database's writer.
struct CountingNode {
    writer: FlightServer,
    replica_reads: std::sync::atomic::AtomicUsize,
    writer_calls: std::sync::atomic::AtomicUsize,
}

#[derive(Default)]
struct CertifiedRoute {
    writer: Option<FlightServer>,
    follower: Option<FlightServer>,
    advance: Option<Arc<Seat>>,
    counted: std::sync::atomic::AtomicU32,
}

impl std::fmt::Debug for CertifiedRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CertifiedRoute").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl AdapterIngress for CertifiedRoute {
    fn pool(&self) -> &str { "pool" }

    fn read_indexes(&self) -> Option<&dyn ReadIndexRouting> { Some(self) }

    async fn reader(
        &self, _: &str, _: &Principal, _: RequestOrigin, _: rtdb_database::ReplicaRead,
    ) -> rtdb_value::error::Result<ReaderTarget> {
        panic!("no query runs on either node")
    }

    async fn writer(&self, name: &str, _: &Principal, origin: RequestOrigin, _: WriterPurpose) -> rtdb_value::error::Result<WriterTarget> {
        match &self.writer {
            Some(writer) => writer.relay(origin).await.map(WriterTarget::Peer),
            None => Ok(WriterTarget::Local { catalog: name.into(), hold: Box::new(()) }),
        }
    }
}

#[async_trait::async_trait]
impl ReadIndexRouting for CertifiedRoute {
    fn has_read_followers(&self) -> bool { self.follower.is_some() }

    fn count_certified(&self, _: DatabaseId, _: bijection_effects::Tick) -> FollowerFanout {
        let ticket = self.counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        FollowerFanout { width: std::num::NonZeroU32::MIN, ticket: u64::from(ticket) }
    }

    async fn certified_follower(
        &self, _: DatabaseId, fanout: FollowerFanout, origin: RequestOrigin,
    ) -> rtdb_value::error::Result<rtdb_identity::network_caps::CellChannel> {
        assert_eq!(fanout.width.get(), 1);
        self.advance.as_ref().unwrap().maintenance().set_history_window(std::time::Duration::from_secs(120)).await?;
        self.follower.as_ref().unwrap().relay(origin).await
    }
}

#[tokio::test]
async fn a_pool_head_read_obtains_a_remote_read_index_and_the_follower_answers_that_exact_cut() {
    use std::{sync::atomic::Ordering, time::Duration};
    use rtdb_adapter_server::data::service::PoolData;

    let certifier = Arc::new(CertifiedRoute::default());
    let writer = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Pool(PoolData {
        ingress: certifier.clone(), heads: unread_heads(None), successor: None,
    }), &["tenant"]).await;
    let seat = writer.seat("tenant");
    seat.maintenance().set_history_window(Duration::from_secs(90)).await.unwrap();
    let mut sql = Client::connect_with_database(&writer.server, Some("rtdb:secret"), Some("tenant")).await;
    sql.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let committed = seat.maintenance().applied_head().await.unwrap().cut().basis.position();
    let qos = rtdb_budget::qos::SharedQosGovernor::new(1_024);
    let follower = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Pool(PoolData {
        ingress: Arc::new(FollowerRoute { revoked: Default::default(), readers: Arc::clone(&writer.cell), qos: Arc::clone(&qos) }),
        heads: unread_heads(None), successor: None,
    }), &[]).await;
    let ingress = Arc::new(CertifiedRoute { writer: Some(writer.server.clone()), follower: Some(follower.server.clone()), advance: Some(seat.clone()), ..Default::default() });
    let node = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Pool(PoolData {
        ingress: ingress.clone(), heads: unread_heads(None), successor: None,
    }), &[]).await;
    let mut client = Data::connect(&node.server, Some("rtdb:secret")).await;
    // Before the first follower appears the writer already sees demand.
    let mut direct = Data::connect(&writer.server, Some("rtdb:secret")).await;
    assert!(matches!(direct.read_outcome(tenant_read()).await, proto::read_reply::Outcome::Page(_)));
    assert_eq!(certifier.counted.load(Ordering::SeqCst), 1);
    drop(direct);
    // The ingress sees a follower before the writer does.
    let request = proto::ReadRequest {
        wait_millis: 1000, require_cut_evidence: true, signed_cut: Some(proto::SignedCutRequest::default()), ..tenant_read()
    };
    let proto::read_reply::Outcome::Page(page) = client.read_outcome(request).await else { panic!("the follower answers the certified cut") };
    assert_eq!(page.cut.unwrap().position.unwrap(), committed);
    assert_eq!(page.evidence.unwrap().sealed.unwrap().kind(), proto::SealKind::Exact);
    let signed = page.signed_cut.expect("the follower relays the writer's signature with its read index");
    assert!(logkeeper_contract::BatchSeal::decode(&signed.seal).unwrap().commit.0 >= committed);
    let advanced = seat.maintenance().applied_head().await.unwrap().applied_version().0;
    assert!(advanced > committed);
    assert_eq!(certifier.counted.load(Ordering::SeqCst), 2);
    assert_eq!(ingress.counted.load(Ordering::SeqCst), 0);

    drop((client, sql));
    node.stop().await;
    follower.stop().await;
    assert_eq!(qos.held(DatabaseId(super::support::database_id("tenant"))), 0);
    writer.stop().await;
}

/// The ingress of a pool whose one database is suspended: no writer opens, and the parked head is read from a replica.
struct SuspendedRoute {
    readers: Arc<crate::fixtures::hosted_cell::HostedCell>,
    revoked: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for SuspendedRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SuspendedRoute").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl AdapterIngress for SuspendedRoute {
    fn pool(&self) -> &str { "pool" }

    async fn reader(
        &self, _: &str, _: &Principal, _: RequestOrigin, _: rtdb_database::ReplicaRead,
    ) -> rtdb_value::error::Result<ReaderTarget> {
        panic!("a head read names no cut")
    }

    async fn writer(&self, name: &str, _: &Principal, _: RequestOrigin, _: WriterPurpose) -> rtdb_value::error::Result<WriterTarget> {
        let scope = rtdb_value::error::HeldScope {
            database: super::support::database_id(name), writer_epoch: 1, pool: "pool".into(), cell: "cell".into(),
        };
        Err(rtdb_value::error::Anomaly::suspended(&scope, Some((1, None))))
    }

    async fn suspended_reader(
        &self, name: &str, _: &Principal,
    ) -> rtdb_value::error::Result<Option<rtdb_adapter_server::data::adapter::SuspendedReader>> {
        if self.revoked.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(rtdb_value::error::Anomaly::gone("The pool has no binding for this database"));
        }
        let reader = self.readers.reader(uuid::Uuid::from_bytes(super::support::database_id(name))).await;
        let followed = rtdb_database::DatabaseHandle::follow(Arc::new(reader)).await?;
        let read = rtdb_database::ReplicaRead::from_read_index(followed.follower_head()?.cut().basis);
        let attachment = Arc::new(rtdb_database::serving::HostedDatabase::new(followed, Arc::clone(&self.readers.memory))
            .with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
        Ok(Some(rtdb_adapter_server::data::adapter::SuspendedReader { attachment, read, hold: Box::new(()) }))
    }

    async fn recheck_certified_read(&self, name: &str, database: DatabaseId, _: &Principal) -> rtdb_value::error::Result<()> {
        assert_eq!(database.0, super::support::database_id(name));
        Ok(())
    }
}

#[tokio::test]
async fn a_head_read_without_an_epoch_is_served_from_the_parked_head_of_a_suspended_database() {
    let writer = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Catalog, &["tenant"],
    ).await;
    let mut sql = Client::connect_with_database(&writer.server, Some("rtdb:secret"), Some("tenant")).await;
    sql.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let committed = writer.seat("tenant").maintenance().applied_head().await.unwrap().cut().basis.position();
    let ingress = Arc::new(SuspendedRoute { readers: Arc::clone(&writer.cell), revoked: Default::default() });
    let node = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Pool(rtdb_adapter_server::data::service::PoolData {
        ingress: ingress.clone(), heads: unread_heads(None), successor: None,
    }), &[]).await;
    let mut client = Data::connect(&node.server, Some("rtdb:secret")).await;

    let head = proto::ReadRequest { wait_millis: 1000, require_cut_evidence: true, ..tenant_read() };
    let proto::read_reply::Outcome::Page(page) = client.read_outcome(head).await else { panic!("the parked head answers") };
    assert_eq!(page.cut.unwrap().position.unwrap(), committed);
    assert_eq!(page.evidence.unwrap().sealed.unwrap().kind(), proto::SealKind::Exact);

    let refused = async |client: &mut Data, request: proto::ReadRequest| match client.read(request).await {
        Err(status) => rtdb_adapter_server::protocol::decode_status_refusal(&status).unwrap().reason.unwrap(),
        Ok(replies) => match replies.into_iter().next().and_then(|reply| reply.outcome) {
            Some(proto::read_reply::Outcome::Refusal(refusal)) => refusal.reason.unwrap(),
            answer => panic!("the read is refused: {answer:?}"),
        },
    };
    let scoped = proto::ReadRequest { writer_epoch: Some(1), ..tenant_read() };
    assert!(matches!(refused(&mut client, scoped).await, proto::refusal::Reason::Suspended(_)));
    ingress.revoked.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(refused(&mut client, tenant_read()).await, proto::refusal::Reason::Gone(_)), "the caller is admitted as for a living one");
    drop((client, sql));
    node.stop().await;
    writer.stop().await;
}

impl std::fmt::Debug for CountingNode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CountingNode").field("writer", &self.writer.address()).finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl rtdb_adapter_server::data::adapter::AdapterIngress for CountingNode {
    fn pool(&self) -> &str { "pool" }

    async fn reader(
        &self, _: &str, _: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin,
        _: rtdb_database::ReplicaRead,
    ) -> rtdb_value::error::Result<rtdb_adapter_server::data::adapter::ReaderTarget> {
        self.replica_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(rtdb_value::error::Anomaly::gone("This test's replica serves no read"))
    }

    async fn writer(&self, _: &str, _: &rtdb_auth::Principal, origin: rtdb_grpc::origin::RequestOrigin, _: rtdb_adapter_server::data::adapter::WriterPurpose) -> rtdb_value::error::Result<rtdb_adapter_server::data::adapter::WriterTarget> {
        self.writer_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.writer.relay(origin).await.map(WriterTarget::Peer)
    }
}

/// A writer serving `tenant`, and a node of its pool that does not write it, routing through [`CountingNode`].
async fn writer_and_counting_node() -> (Running, Running, Arc<CountingNode>) {
    let writer = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Catalog, &["tenant"],
    ).await;
    let ingress = Arc::new(CountingNode {
        writer: writer.server.clone(),
        replica_reads: Default::default(),
        writer_calls: Default::default(),
    });
    let node = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Pool(rtdb_adapter_server::data::service::PoolData {
        ingress: ingress.clone(),
        heads: unread_heads(None),
        successor: None,
    }), &[]).await;
    (writer, node, ingress)
}

fn tenant_read() -> proto::ReadRequest {
    proto::ReadRequest {
        database: "tenant".into(), identity: Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&super::support::database_id("tenant")))),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_head_read_on_a_node_that_does_not_write_its_database_answers_the_writer_s_latest_commit() {
    let (writer, node, ingress) = writer_and_counting_node().await;
    let mut sql = Client::connect_with_database(&writer.server, Some("rtdb:secret"), Some("tenant")).await;
    sql.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let committed = writer.seat("tenant").maintenance().applied_head().await.unwrap().cut().basis.position();
    assert!(committed > 0);
    let mut client = Data::connect(&node.server, Some("rtdb:secret")).await;

    let signed_head = proto::ReadRequest { signed_cut: Some(proto::SignedCutRequest::default()), ..tenant_read() };
    let proto::read_reply::Outcome::Page(page) = client.read_outcome(signed_head).await else {
        panic!("the writer answers a head read")
    };
    assert_eq!(page.cut.unwrap().position.unwrap(), committed, "a head read sees the writer's latest commit");
    let signed = page.signed_cut.expect("the writer signs its tip");
    let seal = logkeeper_contract::BatchSeal::decode(&signed.seal).unwrap();
    assert!(seal.last.0 >= committed && seal.commit.0 >= committed, "the signature reaches the answer's cut");
    let held = proto::ReadRequest {
        signed_cut: Some(proto::SignedCutRequest { held_segment: signed.segment_id.clone() }), ..tenant_read()
    };
    let proto::read_reply::Outcome::Page(page) = client.read_outcome(held).await else { panic!("the writer answers a head read") };
    let again = page.signed_cut.unwrap();
    assert!(again.genesis.is_empty() && !signed.genesis.is_empty(), "the caller holds the genesis");
    assert_eq!(again.seal, signed.seal, "one signature serves every read of one head");
    let sealed_head = proto::ReadRequest {
        require_cut_evidence: true, ..tenant_read()
    };
    if let proto::read_reply::Outcome::Page(page) = client.read_outcome(sealed_head).await {
        assert_eq!(page.cut.unwrap().position.unwrap(), committed, "a sealed head read sees the writer's latest commit");
    }
    sql.update("INSERT INTO docs (_id) VALUES (2)", None).await;
    let next = writer.seat("tenant").maintenance().applied_head().await.unwrap().cut().basis.position();
    let proto::read_reply::Outcome::Page(page) = client.read_outcome(tenant_read()).await else {
        panic!("the writer answers a head read")
    };
    assert_eq!(page.cut.unwrap().position.unwrap(), next, "the next head read sees the next commit");
    assert_eq!(ingress.replica_reads.load(std::sync::atomic::Ordering::SeqCst), 0, "no head read reaches a replica");
    assert!(ingress.writer_calls.load(std::sync::atomic::Ordering::SeqCst) >= 4);
    drop(client);
    node.stop().await;
    writer.stop().await;
}

#[tokio::test]
async fn without_read_indexes_epoch_bound_reads_stay_at_the_writer() {
    let (writer, node, ingress) = writer_and_counting_node().await;
    let epoch = writer.serving("tenant").placed().local_writer_epoch().await.unwrap();
    let head = writer.seat("tenant").maintenance().applied_head().await.unwrap().cut().basis.position();
    let mut client = Data::connect(&node.server, Some("rtdb:secret")).await;
    for request in [
        proto::ReadRequest { writer_epoch: Some(epoch), ..tenant_read() },
        proto::ReadRequest { writer_epoch: Some(epoch), selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(0)), ..tenant_read() },
        proto::ReadRequest { writer_epoch: Some(epoch), selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(head)), ..tenant_read() },
    ] {
        let outcome = client.read_outcome(request.clone()).await;
        assert!(matches!(outcome, proto::read_reply::Outcome::Page(_)), "the writer answers {request:?}: {outcome:?}");
    }
    assert_eq!(ingress.replica_reads.load(std::sync::atomic::Ordering::SeqCst), 0, "no epoch-bound read reaches a replica");
    assert_eq!(ingress.writer_calls.load(std::sync::atomic::Ordering::SeqCst), 3);

    let bounded = proto::ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(0)), ..tenant_read() };
    let _ = client.read(bounded).await;
    assert_eq!(ingress.replica_reads.load(std::sync::atomic::Ordering::SeqCst), 1, "a read bounded by its own min cut may");
    drop(client);
    node.stop().await;
    writer.stop().await;
}

async fn pin_feed(client: &mut Data, request: proto::PinFeedRequest) -> proto::pin_feed_reply::Outcome {
    let request = client.request(request);
    client.client.pin_feed(request).await.unwrap().into_inner().outcome.unwrap()
}

async fn start_feed_pin_fixture() -> Running {
    use rtdb_auth::{AuthConfig, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};

    let rights = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);
    let users = ["rtdb", "other"];
    let password = rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("feed-pin").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap());
    let auth = AuthConfig::UserList {
        users: users.into_iter().map(|user| (user.into(), password.clone())).collect(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: users.into_iter().map(|user| (user.into(), [("tenant".into(), PolicyGrant::rights(rights))].into())).collect(),
    };
    Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        super::support::Grpc { data: Some(DataRoutes::Catalog), auth: Some(auth), ..Default::default() }, &["tenant"],
    ).await
}

#[tokio::test]
async fn adapter_hold_is_recorded_on_its_database_and_one_naming_another_database_is_gone() {
    let running = start_feed_pin_fixture().await;
    let mut sql = Client::connect_with_database(&running.server, Some("rtdb:feed-pin"), Some("tenant")).await;
    let mut client = Data::connect(&running.server, Some("rtdb:feed-pin")).await;
    let seat = running.seat("tenant");
    let maintenance = seat.maintenance();
    let database = DatabaseId(running.database_id("tenant"));
    sql.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let first = maintenance.applied_head().await.unwrap().cut();
    let request = |database: DatabaseId| proto::PinFeedRequest {
        database: "tenant".into(), database_id: Bytes::copy_from_slice(&database.0), pin_id: Some(3), after: Some(first.basis.position()),
        until_micros: Some(first.system_time.0 + 60_000_000), pin_class: proto::PinClass::Read as i32, settlement: None, account: None,
    };
    let proto::pin_feed_reply::Outcome::Recorded(cut) = pin_feed(&mut client, request(database)).await else { panic!("expected a recorded hold") };
    assert_eq!(cut.database_id, Bytes::copy_from_slice(&database.0));
    assert_eq!(maintenance.applied_head().await.unwrap().meta.pins().count(), 1);
    let proto::pin_feed_reply::Outcome::Refusal(refusal) = pin_feed(&mut client, request(DatabaseId([18; 16]))).await else { panic!("expected a refusal") };
    assert!(matches!(refusal.reason, Some(proto::refusal::Reason::Gone(_))));
    let ended = proto::PinFeedRequest { pin_id: Some(4), until_micros: Some(first.system_time.0), ..request(database) };
    let proto::pin_feed_reply::Outcome::Refusal(refusal) = pin_feed(&mut client, ended).await else { panic!("expected a refusal") };
    let Some(proto::refusal::Reason::OutOfWindow(window)) = refusal.reason else { panic!("expected the window: {refusal:?}") };
    assert!(window.earliest_until_micros.unwrap() > first.system_time.0);
    running.stop().await;
}

async fn release_feed_pin(client: &mut Data, database: DatabaseId, pin_id: u64) -> proto::release_feed_pin_reply::Outcome {
    let request = client.request(proto::ReleaseFeedPinRequest { database: "tenant".into(), database_id: Bytes::copy_from_slice(&database.0), pin_id: Some(pin_id) });
    let reply = client.client.release_feed_pin(request).await.unwrap().into_inner();
    assert_eq!(reply.database_id, Bytes::copy_from_slice(&database.0));
    reply.outcome.unwrap()
}

#[tokio::test]
async fn adapter_unhold_releases_only_the_callers_pin_and_a_second_release_succeeds() {
    use proto::release_feed_pin_reply::Outcome::{Refusal, Released};

    let running = start_feed_pin_fixture().await;
    let mut sql = Client::connect_with_database(&running.server, Some("rtdb:feed-pin"), Some("tenant")).await;
    let mut owner = Data::connect(&running.server, Some("rtdb:feed-pin")).await;
    let mut other = Data::connect(&running.server, Some("other:feed-pin")).await;
    let seat = running.seat("tenant");
    let maintenance = seat.maintenance();
    let database = DatabaseId(running.database_id("tenant"));
    sql.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let first = maintenance.applied_head().await.unwrap().cut();
    let request = proto::PinFeedRequest {
        database: "tenant".into(), database_id: Bytes::copy_from_slice(&database.0), pin_id: Some(3), after: Some(first.basis.position()),
        until_micros: Some(first.system_time.0 + 60_000_000), pin_class: proto::PinClass::Read as i32, settlement: None, account: None,
    };
    let proto::pin_feed_reply::Outcome::Recorded(recorded) = pin_feed(&mut owner, request).await else { panic!("expected a recorded hold") };
    assert_eq!(maintenance.applied_head().await.unwrap().meta.pins().count(), 1);

    assert!(matches!(release_feed_pin(&mut owner, DatabaseId([18; 16]), 3).await,
        Refusal(proto::Refusal { reason: Some(proto::refusal::Reason::Gone(_)), .. })));
    assert_eq!(release_feed_pin(&mut other, database, 3).await, Released(proto::Empty {}));
    let held = maintenance.applied_head().await.unwrap();
    assert_eq!(held.meta.pins().count(), 1);
    assert!(held.applied_version().0 > recorded.position.unwrap(), "the other principal closed its own absent name");

    assert_eq!(release_feed_pin(&mut owner, database, 3).await, Released(proto::Empty {}));
    let released = maintenance.applied_head().await.unwrap();
    assert_eq!(released.meta.pins().count(), 0);
    assert!(released.applied_version().0 > recorded.position.unwrap());
    assert_eq!(release_feed_pin(&mut owner, database, 3).await, Released(proto::Empty {}));
    let closed = maintenance.applied_head().await.unwrap().applied_version();
    assert!(closed > released.applied_version(), "the absent close fences late acquisition");
    assert_eq!(release_feed_pin(&mut owner, database, 3).await, Released(proto::Empty {}));
    assert_eq!(maintenance.applied_head().await.unwrap().applied_version(), closed);
    running.stop().await;
}

/// A pool's lifecycle served through a real [`LifecycleDesk`](rtdb_cell::lifecycle::desk::LifecycleDesk) of the cell
/// `c` over in-memory control records, whose pool `p` is the act dispatcher below.
mod pool_desk {
    use std::sync::{Arc, Mutex};

    use rtdb_cell::lifecycle::desk::{
        ActDispatcher, LifecycleAct, LifecycleDesk, LifecycleRead, LifecycleReadAnswer,
    };
    use rtdb_cell_records::records::{ControlRecords, HistoryPolicy, LifecycleOutcome, RouteClaim};
    use rtdb_cell_records::name::DatabaseName;
    use rtdb_adapter_server::cell::lifecycle::PoolLifecycle;
    use rtdb_history::frame_facts::AlignedFacts;
    use rtdb_store::register::{Cell, Db, Pool, RegisterStore};
    use rtdb_value::error::Result;

    /// The pool `p` as the desk dispatches to it: a create binds its name and is born sealed, a drop ends the database,
    /// and the fork-time read answers a fixed window.
    pub struct AnsweringPool {
        records: ControlRecords,
        pub acts: Mutex<Vec<LifecycleAct>>,
        pub installations_at_control: Mutex<Vec<rtdb_cell::lifecycle::placement::InstallationCreate>>,
    }

    #[async_trait::async_trait]
    impl ActDispatcher for AnsweringPool {
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleOutcome> {
            self.acts.lock().unwrap().push(act.clone());
            match act {
                LifecycleAct::Create { name, db, .. } => {
                    self.records.bind_name(&Cell::new("c"), pool, name.as_str(), db, RouteClaim::Claim).await?;
                    Ok(LifecycleOutcome::Created { database: db, writer_epoch: 1, pool: pool.clone(), birth_bytes: created_birth(db.0) })
                }
                LifecycleAct::Drop { db, record, .. } => Ok(LifecycleOutcome::Dropped { database: db, end_position: 4, record }),
                other => panic!("unexpected act: {other:?}"),
            }
        }

        async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleReadAnswer> {
            match read {
                LifecycleRead::ForkTime { .. } => Ok(LifecycleReadAnswer::ForkTime {
                    lo_micros: 1_000,
                    hi_micros: 2_000,
                    policy_floor: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
                    effective_bounds: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
                }),
                other => panic!("unexpected read: {other:?}"),
            }
        }
        async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
        async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
    }

    struct TestPlacement(Arc<LifecycleDesk>, Arc<AnsweringPool>);

    #[async_trait::async_trait]
    impl rtdb_cell::lifecycle::placement::BirthPlacement for TestPlacement {
        async fn create(
            &self, order: &rtdb_cell_records::standing::ReceiptKey, request: rtdb_cell::lifecycle::placement::PlacedCreate,
            _: rtdb_cell::lifecycle::placed_caller::CallerProof,
        ) -> std::result::Result<LifecycleOutcome, rtdb_cell::lifecycle::desk::OrderRefused> {
            use rtdb_cell::lifecycle::desk::{CallerScope, LifecycleRequest};
            let caller = CallerScope::Control { principal: order.principal.clone() };
            let now = rtdb_effects::system::wall().now().as_millis();
            self.0.admit(&caller, order, now, LifecycleRequest::Create {
                statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
                founder: rtdb_cell::lifecycle::desk::FounderProvision::Declare {
                    stale_work_bound_micros: request.stale_work_bound_micros, id_chosen: false,
                },
                name: request.name, pool: Pool::new("p"), history_window: request.history_window,
                planned: request.database, custody: request.custody, class: request.class, census: request.census, custody_edep: request.custody_edep,
                audience: request.audience, ceilings: Default::default(),
            }).await
        }

        async fn create_installation(
            &self, order: &rtdb_cell_records::standing::ReceiptKey, request: rtdb_cell::lifecycle::placement::InstallationCreate,
        ) -> Result<LifecycleOutcome> {
            self.1.installations_at_control.lock().unwrap().push(request.clone());
            let pool = Pool::new("p");
            let now = rtdb_effects::system::wall().now().as_millis();
            request.admit(&self.0, pool, rtdb_store::register::NodeId::new("n"), order, now).await
        }

        async fn attach(
            &self, _: rtdb_cell::lifecycle::placement::PlacedAttach,
        ) -> std::result::Result<LifecycleOutcome, rtdb_cell::lifecycle::desk::OrderRefused> {
            panic!("unexpected fork attachment in the create/drop fixture")
        }
    }

    fn desk() -> (Arc<LifecycleDesk>, Arc<AnsweringPool>) {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Arc::new(AnsweringPool { records: records.clone(), acts: Mutex::default(), installations_at_control: Mutex::default() });
        let desk = Arc::new(LifecycleDesk::new(
            &rtdb_effects::system::effects(),
            Cell::new("c"), records, HistoryPolicy::default(), 60_000, pool.clone(),
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        ));
        (desk, pool)
    }

    /// The pool's lifecycle over a real desk, with the pool it dispatches to.
    pub fn lifecycle() -> (Arc<PoolLifecycle>, Arc<AnsweringPool>) {
        let (desk, pool) = desk();
        let placement = Arc::new(TestPlacement(Arc::clone(&desk), Arc::clone(&pool)));
        (Arc::new(PoolLifecycle::new(desk, Pool::new("p"), rtdb_effects::system::wall(), placement, &AlignedFacts)), pool)
    }

    #[tokio::test]
    async fn control_installation_refuses_a_receipt_for_another_actor() {
        use rtdb_cell::lifecycle::placement::InstallationCreate;
        use rtdb_domain::tenant::TenantSelector;

        let (desk, pool) = desk();
        let now = rtdb_effects::system::wall().now().as_millis();
        let actor = |issuer: &str| TenantSelector::Oidc { issuer: issuer.into(), subject: "operator".into() };
        let request = InstallationCreate {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            name: DatabaseName::parse("ledger").unwrap(), database: Db(uuid::Uuid::from_u128(8)), id_chosen: true, actor: actor("https://one.example"),
        };
        let order = rtdb_cell_records::standing::ReceiptKey {
            issued_at_millis: now, principal: rtdb_trust::actor::installation_principal(&actor("https://two.example")), key: "key".into(),
        };
        let error = request.admit(&desk, Pool::new("p"), rtdb_store::register::NodeId::new("n"), &order, now).await.unwrap_err();
        assert_eq!(error.code, rtdb_cell_records::errors::ACCESS_DENIED);
        assert!(pool.acts.lock().unwrap().is_empty());
    }

    /// The sealed birth of `database`, created at writer epoch 1 in the pool `p` of the cell `c`.
    fn created_birth(database: uuid::Uuid) -> Vec<u8> {
        use logkeeper_contract::{BatchSeal, CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Lsn, Member, NodeId, Predecessor, SegmentGenesis, Signer, Zone, chain_base, plain_root};
        use rtdb_history::lineage::Birth;
        use rtdb_value::coord::WriterEpoch;
        use rtdb_history::frame_header::{FrameHeader, FrameOpening};
        use rtdb_log::{sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
        let signer = Signer::from_seed(&[7; 32]);
        let db = DbId(u128::from_be_bytes(*database.as_bytes()));
        let members = (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)) }).collect();
        let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            db: DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db },
            feed_key: FeedKey::for_database(db),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty,
            members,
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        });
        let opening = FrameOpening {
            header: FrameHeader::Genesis { segment: genesis.id(),
                coordinates: Default::default(),
                digest: [3; 32],
                birth: Birth::Created { database: database.into(), writer_epoch: WriterEpoch(1), class: rtdb_history::lineage::DatabaseClass::Data, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) },
            },
            record_leaf: [5; 32],
        };
        let root = plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
        let birth = SealedBirth::from_batch(SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, vec![opening], logkeeper_contract::Replication::Standard).unwrap()).unwrap();
        birth.encode().unwrap()
    }
}

#[derive(Debug)]
struct Administrators;

impl rtdb_adapter_server::admin::installation::InstallationAdminAuthority for Administrators {
    fn authorize(&self, actor: &rtdb_domain::tenant::TenantSelector, action: rtdb_adapter_server::admin::installation::InstallationAdminAction<'_>) -> rtdb_value::error::Result<()> {
        assert!(matches!(actor, rtdb_domain::tenant::TenantSelector::Local { realm, subject, incarnation }
            if realm.as_str() == "c" && subject == "rtdb" && *incarnation == rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16])));
        assert!(matches!(action,
            rtdb_adapter_server::admin::installation::InstallationAdminAction::Create { installation: "ledger" } | rtdb_adapter_server::admin::installation::InstallationAdminAction::Delete { installation: "ledger" }));
        Ok(())
    }
}

#[tokio::test]
async fn installations_are_administered_through_the_lifecycle_desk_over_admin_grpc() {
    use rtdb_adapter_api::AdminClient;
    use rtdb_cell::lifecycle::desk::LifecycleAct;
    use rtdb_adapter_server::admin::AdminRoutes;

    let (lifecycle, pool) = pool_desk::lifecycle();
    let admin_routes = AdminRoutes { lifecycle: Some(lifecycle), authority: Some(Arc::new(Administrators)) };
    let auth = rtdb_auth::AuthConfig::UserList {
        users: [("rtdb".into(), rtdb_auth::LocalAccount::new(rtdb_auth::PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into()), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![rtdb_auth::MethodRule::any(rtdb_auth::Method::Password)],
        grants: [("rtdb".into(), [("*".into(), rtdb_auth::PolicyGrant::rights(
            rtdb_auth::RightSet::only(rtdb_auth::Right::Read).with(rtdb_auth::Right::Erase),
        ))].into())].into(),
    };
    let running = Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        Grpc { auth: Some(auth), admin: Some(admin_routes), ..Grpc::default() }, &["tenant"],
    ).await;
    let cell = Cell::connect(&running.server, Some("rtdb:fixture-password")).await;
    let channel = running.server.channel().await;
    let mut client = AdminClient::new(channel);

    let create = admin::CreateInstallationRequest { installation: "ledger".into(), database_id: Some(TENANT.0.to_vec()), statement: vec![0x5a; 32] };
    let created = client.create_installation(cell.request(create.clone())).await.unwrap().into_inner();
    let control = pool.installations_at_control.lock().unwrap().clone();
    let actor = rtdb_domain::tenant::TenantSelector::Local { realm: "c".to_owned().try_into().unwrap(), subject: "rtdb".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
    assert!(matches!(control.as_slice(), [request] if request.name.as_str() == "ledger" && request.database.0.as_bytes() == &TENANT.0 && request.actor == actor));
    assert_eq!(created, admin::Installation {
        installation: "ledger".into(), basis: None, database_id: TENANT.0.to_vec(),
        scope: Some(admin::ServingScope {
            r#ref: Some(admin::ScopeRef { database_id: TENANT.0.to_vec(), writer_epoch: 1 }),
            pool: "p".into(), cell: "c".into(),
        }),
    });
    let unnamed = client.delete_installation(cell.request(admin::DeleteInstallationRequest { installation: "ledger".into(), ..Default::default() }))
        .await.unwrap_err();
    assert_eq!(unnamed.code(), tonic::Code::InvalidArgument, "a drop names the writer it suspended");
    let deleted = client.delete_installation(cell.request(admin::DeleteInstallationRequest { installation: "ledger".into(), writer_epoch: 1, owed_counters_abandoned: true, holds: Some(rtdb_wire::admission::v1::HoldDecision { dropped_database_id: TENANT.0.to_vec(), listed_database_id: TENANT.0.to_vec(), hidden_restore_id: None, decision: Some(rtdb_wire::admission::v1::hold_decision::Decision::TargetOnly(Default::default())) }) }))
        .await.unwrap().into_inner();
    assert_eq!(deleted.installation, "ledger");
    let bound = i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    assert_eq!(deleted.unreadable_by_micros, Some(1_000 + bound), "the erasure deadline is the fork-time floor plus the legal bound");
    let proof = proto::Dropped::decode(deleted.proof.as_slice()).unwrap();
    assert_eq!((proof.database_id, proof.unreadable_by_micros), (Bytes::from_static(&TENANT.0), deleted.unreadable_by_micros));
    let acts = pool.acts.lock().unwrap().clone();
    assert!(matches!(acts.as_slice(), [LifecycleAct::Create { .. }, LifecycleAct::Drop { .. }]), "{acts:?}");

    let nil = admin::CreateInstallationRequest { database_id: Some(vec![0; 16]), ..create.clone() };
    assert_eq!(client.create_installation(cell.request(nil)).await.unwrap_err().code(), Code::InvalidArgument);
    for statement in [Vec::new(), vec![0; 32], vec![0x5a; 31]] {
        let unstated = admin::CreateInstallationRequest { statement, ..create.clone() };
        assert_eq!(client.create_installation(cell.request(unstated)).await.unwrap_err().code(), Code::InvalidArgument);
    }
    let anonymous = Cell::connect(&running.server, None).await;
    assert_eq!(client.create_installation(anonymous.request(create.clone())).await.unwrap_err().code(), Code::Unauthenticated);

    let mut flight = Client::connect_with_database(&running.server, Some("rtdb:fixture-password"), Some("tenant")).await;
    let refused = flight.action("rtdb.admin.v1.CreateInstallation", create.encode_to_vec().into()).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
    assert_eq!(pool.acts.lock().unwrap().len(), 2, "no refused call reached the pool");
    running.stop().await;
}

#[tokio::test]
async fn an_account_without_control_cannot_submit_cell_lifecycle_orders() {
    use rtdb_auth::{AuthConfig, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};

    let (lifecycle, pool) = pool_desk::lifecycle();
    let auth = AuthConfig::UserList {
        users: [("reader".into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("reader".into(), [("*".into(), PolicyGrant::rights(RightSet::only(Right::Read)))].into())].into(),
    };
    let running = Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        Grpc {
            cell: Some(CellRoutes { lifecycle: Some(lifecycle), ..CellRoutes::default() }),
            auth: Some(auth),
            ..Grpc::default()
        },
        &["tenant"],
    ).await;
    let create = proto::CreateRequest {
        name: "ledger".into(), pool_class: "installation".into(), retry_key: vec![7; 16].into(),
        database_id: Bytes::from_static(&TENANT.0), statement: Bytes::from_static(&[0x5a; 32]), class: proto::DatabaseClass::Data.into(), ..Default::default()
    };
    for credentials in [Some("reader:secret"), None] {
        let mut client = Cell::connect(&running.server, credentials).await;
        let refusal = client.client.create(client.request(create.clone())).await.unwrap_err();
        assert_eq!(refusal.code(), Code::Unauthenticated);
    }
    assert!(pool.acts.lock().unwrap().is_empty());
    running.stop().await;
}

#[tokio::test]
async fn installation_administration_without_a_grant_is_unimplemented_and_is_not_served_on_flight_sql() {
    use rtdb_adapter_api::AdminClient;
    use rtdb_adapter_server::admin::AdminRoutes;

    let running = Running::start_with_grpc(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        Grpc { admin: Some(AdminRoutes::default()), ..Grpc::default() }, &["tenant"],
    ).await;
    let cell = Cell::connect(&running.server, Some("rtdb:secret")).await;
    let channel = running.server.channel().await;
    let mut client = AdminClient::new(channel);
    let create = admin::CreateInstallationRequest { installation: "ledger".into(), database_id: None, statement: vec![0x5a; 32] };
    assert_eq!(client.create_installation(cell.request(create.clone())).await.unwrap_err().code(), Code::Unimplemented);

    let mut flight = Client::connect_with_database(&running.server, Some("rtdb:secret"), Some("tenant")).await;
    let refused = flight.action("rtdb.admin.v1.CreateInstallation", create.encode_to_vec().into()).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
    running.stop().await;
}

#[tokio::test]
async fn a_cell_lifecycle_action_is_unimplemented_where_no_lifecycle_route_is_served() {
    let running = Running::start_with_grpc(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        Grpc { cell: Some(CellRoutes::default()), ..Grpc::default() },
        &["tenant"],
    )
    .await;
    let mut client = Cell::connect(&running.server, Some("rtdb:secret")).await;
    let create = proto::CreateRequest { name: "ledger".into(), pool_class: "installation".into(), retry_key: vec![7; 16].into(), database_id: Bytes::from_static(&TENANT.0), statement: Bytes::from_static(&[0x5a; 32]), class: proto::DatabaseClass::Data.into(), ..Default::default() };
    let refused = client.client.create(client.request(create)).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
    assert!(decode_status_refusal(&refused).is_some(), "the refusal is typed");
    running.stop().await;
}

#[tokio::test]
async fn a_cell_directory_read_is_unimplemented_where_no_directory_route_is_served() {
    let running = Running::start_with_grpc(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        Grpc { cell: Some(CellRoutes::default()), ..Grpc::default() },
        &["tenant"],
    )
    .await;
    let mut client = Cell::connect(&running.server, Some("rtdb:secret")).await;
    let request = client.request(proto::GrantRootsRequest { pool: "p".into() });
    let refused = client.client.grant_roots(request).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
    assert!(decode_status_refusal(&refused).is_some(), "the refusal is typed");
    let mut anonymous = Cell::connect(&running.server, None).await;
    let request = anonymous.request(proto::GrantRootsRequest { pool: "p".into() });
    let refused = anonymous.client.grant_roots(request).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented, "the root set reads no credential: an anonymous call reaches the route");
    running.stop().await;
}

#[tokio::test]
async fn grant_roots_answers_without_credentials_and_serves_only_verification_material() {
    use rtdb_cell_records::grant_roots::{GrantRoots, GrantSource};
    use rtdb_store::register::{Cell as CellId, Pool, RegisterStore};
    use rtdb_trust::{
        access::{ASSIGNMENT_ROOT, AssignmentRoot},
        capability::{PoolSigner, RootCeiling, RootRegisterRead, RootRule},
        trust_roots::TrustRootFreshness,
    };

    let store = RegisterStore::in_memory();
    let cell = CellId::new("cell");
    let pool = Pool::new("pool");
    let seed = [9u8; 32];
    let assignment = AssignmentRoot::new(PoolSigner::new(1, &seed).slot().key().clone());
    let grants = GrantRoots::new(store.space().clone(), cell.clone());
    grants.install_test_epoch().await.unwrap();
    grants.genesis(&assignment).await.unwrap();
    let effects = rtdb_effects::system::effects();
    let source = GrantSource::new(rtdb_log::terminal_register::Registers::new(store.space().clone()), cell, pool);
    let freshness = Arc::new(TrustRootFreshness::new(Arc::clone(effects.monotonic())));
    freshness.install(source.current().await.unwrap(), rtdb_effects::HeldSince::now(effects.monotonic()));
    let heads = unread_heads(Some(PoolWatch::new("pool".into(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), freshness)));
    let running = Running::start_with_grpc(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        Grpc { cell: Some(CellRoutes { heads: Some(heads), ..CellRoutes::default() }), ..Grpc::default() }, &[],
    ).await;
    let mut client = Cell::connect(&running.server, None).await;
    let reply = client.client.grant_roots(proto::GrantRootsRequest { pool: "pool".into() }).await.unwrap().into_inner();
    let Some(proto::grant_roots_reply::Outcome::Roots(set)) = reply.outcome else { panic!("expected the public root set") };
    assert_eq!(set.version, 1);
    let [root] = set.roots.as_slice() else { panic!("{set:?}") };
    assert_eq!((root.root_id.as_str(), root.version), (ASSIGNMENT_ROOT, 1));
    assert_eq!(serde_json::from_slice::<RootRule>(&root.rule).unwrap(), RootRule::Single { key: assignment.key().clone() });
    assert_eq!(serde_json::from_slice::<RootCeiling>(&root.maximum_scope).unwrap(), AssignmentRoot::ceiling());
    assert!(!set.encode_to_vec().windows(seed.len()).any(|window| window == seed));
    running.stop().await;
}

#[tokio::test]
async fn signed_grant_root_rotation_through_a_tls_node_changes_the_rule_in_every_pool_once() {
    use std::time::{Duration, SystemTime};
    use rtdb_auth::{AuthConfig, Authenticator, Secret};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_cell::{control::{ControlHandler, ControlPlane}, peer::{self, Dialer, control_client::ControlLifecycleClient}};
    use rtdb_cell_records::{grant_roots::GrantSource, records::{ControlRecords, MemberRecord, MemberRole}};
    use rtdb_crypto::signed::Signed;
    use rtdb_effects::system;
    use rtdb_identity::{ClientDomain, NodeIdentity, NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority};
    use rtdb_grpc::admission::AdmissionLayer;
    use rtdb_store::register::{Cell as CellId, NodeId, Pool, RegisterStore};
    use rtdb_trust::{
        access::{ASSIGNMENT_ROOT, Access, AssignmentRoot},
        capability::{Chain, Coverage, Leaf, PoolSigner, RootRef, RootRule, RootTransition, RootVersions, SignerCustody, ThresholdRule},
        rights::{Right, RightSet},
        rotation::Rotation,
        trust_roots::follower::TrustRootFollower,
    };
    use rtdb_value::{timestamp::Timestamp};
    use rtdb_domain::{names::{NodeId as CertifiedNodeId, RootId}};
    use tokio_util::sync::CancellationToken;

    let effects = system::effects();
    let wall = effects.wall();
    let authority = LocalAuthority::serving(
        Arc::clone(wall), Duration::from_secs(60), UrnSubjectCodec::logkeeper(), ClientDomain::new("cell.test").unwrap(),
    ).unwrap();
    let cell = CellId::new("cell");
    let own = PoolAddress::new("cell", "pool-a").unwrap();
    let control_scope = PoolAddress::control("cell").unwrap();
    let subject = |scope| NodeSubject::member(CertifiedNodeId::new(uuid::Uuid::new_v4()).unwrap(), scope);
    let node = NodeIdentity::obtain(&authority.caller(subject(own.clone())), authority.trust(), SystemTime::now()).await.unwrap();
    let control = NodeIdentity::obtain(&authority.caller(subject(control_scope.clone())), authority.trust(), SystemTime::now()).await.unwrap();
    use rtdb_net::Network;
    let network = Arc::new(rtdb_net::MemoryNetwork::new(effects.monotonic().clone()));
    let control_listener = network.bind(rtdb_net::NetAddress::ephemeral_memory()).await.unwrap();
    let store = RegisterStore::in_memory();
    let records = ControlRecords::on(store.clone());
    let control_dialer = Dialer::new(network.clone(), control.clone(), Duration::from_secs(2), Arc::clone(wall)).unwrap();

    let write_member = |identity: &NodeIdentity, role| MemberRecord {
        node: NodeId::new(identity.node().to_string()),
        instance: uuid::Uuid::new_v4(),
        revision: None,
        zone: "zone-a".into(),
        role,
        expires_at_millis: wall.now().as_millis() + 60_000,
        utilization: 0.0,
        writer_append_capacity: None,
        placement_load: None,
        evidence: None,
    };
    use rtdb_cell_membership::membership::agent::{MembershipAgent, MembershipConfig, PresenceState, StatelessDrain};
    let control_member = MembershipAgent::new(
        effects.entropy().as_ref(),
        Arc::clone(effects.monotonic()), Arc::clone(wall), Pool::new(control_scope.pool()), NodeId::new(control.node().to_string()),
        "zone-a".into(), MemberRole::Control { addr: control_listener.local_addr().to_string() },
        rtdb_identity::PoolRole::Control,
        MembershipConfig::new(Duration::from_secs(60), Duration::from_secs(5)).unwrap(),
        records.clone(), Arc::new(StatelessDrain),
    ).unwrap();
    assert!(matches!(control_member.renew_once().await, PresenceState::Active { .. }));
    let (plane, appender) = ControlPlane::new(store.space().clone(), rtdb_log::scoped_head::HeadCensus::new(Arc::new(keyhome::MemoryKeyBucket::new("logkeeper"))), cell.clone(), control_dialer, control_member.instance(), &effects, rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, logkeeper_contract::ClockBounds::DEFAULT).unwrap();
    let node_member = write_member(&node, MemberRole::Node {
        writer_key: node.key_digest(), addr: "[::1]:1".into(), client: None, serves_cache: false,
        cache: None, schemas: Default::default(), draining: false,
    });
    let source_pool = Pool::new(own.pool());
    let key = records.member_key(&source_pool, &node_member.node).unwrap();
    records.members().create(&key, &node_member).await.unwrap();

    let (a, b, next) = (PoolSigner::new(1, &[1; 32]), PoolSigner::new(1, &[2; 32]), PoolSigner::new(1, &[3; 32]));
    let root_id = RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap();
    let ceiling = AssignmentRoot::ceiling();
    rtdb_cell_records::grant_roots::GrantRoots::new(store.space().clone(), cell.clone()).install_test_epoch().await.unwrap();
    plane.edit_grant_root(1, RootTransition::Register {
        id: root_id.clone(), ceiling: ceiling.clone(),
        rule: RootRule::Threshold(ThresholdRule::new(2, vec![a.slot().key().clone(), b.slot().key().clone()]).unwrap()),
    }).await.unwrap();
    let cancellation = CancellationToken::new();
    let appender = tokio::spawn(appender.run(cancellation.clone()));
    let peer = tokio::spawn(peer::serve(
        control_listener, Arc::default(), effects.monotonic().clone(), control, Arc::clone(wall),
        Arc::new(ControlHandler { plane: Arc::clone(&plane) }), cancellation.clone(),
    ));

    let local = Running::start(None, FlightTransport::default()).await;
    let auth = Authenticator::open(
        AuthConfig::SingleRootUser { password: Secret::new("secret") },
        MemoryBudget::new(64 << 20), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    struct NoPoolSigner;

    impl SignerCustody for NoPoolSigner {
        async fn stage(&self, _: u64) -> rtdb_value::error::Result<PoolSigner> { panic!("no pool signer") }
        async fn open(&self, _: u64) -> rtdb_value::error::Result<PoolSigner> { panic!("no pool signer") }
    }

    let mut serving_pools = Vec::new();
    for pool in [source_pool, Pool::new("pool-b")] {
        let source = GrantSource::new(rtdb_log::terminal_register::Registers::new(store.space().clone()), cell.clone(), pool.clone());
        let follower = TrustRootFollower::new(Arc::clone(effects.monotonic()), source, NoPoolSigner);
        let observation = follower.freshness();
        let task = tokio::spawn(follower.follow(cancellation.clone()));
        observation.for_version(RootVersions { cell: 1, signer: 0 }).await.unwrap();
        serving_pools.push((pool, observation, task));
    }
    let heads = unread_heads(Some(PoolWatch::new(own.pool().into(), Arc::clone(effects.monotonic()), Arc::clone(wall), Arc::clone(&serving_pools[0].1))));
    let node_dialer = Dialer::new(network.clone(), node.clone(), Duration::from_secs(2), Arc::clone(wall)).unwrap();
    let front = Arc::new(ControlLifecycleClient::new(records, node_dialer, Arc::clone(wall)));
    let (server, driver, listener) = super::support::bind_flight(
        FlightTransport::default(),
        FlightPorts::default(), super::pool_sessions(&local.node), Arc::clone(&auth), wall.clone(), Some(node.client_listener_config().unwrap()),
    ).await.unwrap();
    let admission = AdmissionLayer::new(
        auth, None, local.node.memory(), Arc::clone(effects.monotonic()), Arc::clone(wall), local.node.cancellation().child_token(), 8,
    );
    let service = rtdb_adapter_server::cell::service::CellService::new(
        CellRoutes { heads: Some(heads), control_lifecycle: Some(front), ..CellRoutes::default() }, None, Arc::clone(effects.monotonic()), Arc::clone(wall),
    );
    let mut router = rtdb_grpc::router::GrpcPathRouter::new(Arc::clone(effects.monotonic()));
    router.register_admitted(admission.admit(service));
    let serving = tokio::spawn(super::support::run_flight(server.clone(), driver, listener, router));

    let mut trusted = rustls::RootCertStore::empty();
    trusted.add(authority.root().clone()).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().unwrap().with_root_certificates(trusted).with_no_client_auth();
    tls.alpn_protocols = vec![b"h2".to_vec()];
    let tcp = rtdb_net::TcpNetwork::new(effects.monotonic().clone()).dial(server.address(), Duration::from_secs(2)).await.unwrap();
    let stream = tcp.secure_client("pool-a.cell.test".try_into().unwrap(), Arc::new(tls), Duration::from_secs(2)).await.unwrap();
    let channel = rtdb_grpc::client::channel(Channel::from_static("http://pool-a.cell.test"), stream).await.unwrap();
    let mut client = CellClient::new(channel);
    let response = client.grant_roots(proto::GrantRootsRequest { pool: own.pool().into() }).await.unwrap().into_inner();
    let Some(proto::grant_roots_reply::Outcome::Roots(before)) = response.outcome else { panic!("no public root set over TLS") };
    assert_eq!(before.version, 1);

    let next_rule = next.slot().rule();
    let rotation = Rotation {
        root_id: root_id.clone(), from_version: 1, ceiling: ceiling.clone(), rule: next_rule.clone(), signatures: vec![],
    };
    let signed = |rotation: &Rotation, signers: &[&PoolSigner]| proto::RotateGrantRootRequest {
        root_id: rotation.root_id.as_str().into(),
        from_version: rotation.from_version,
        maximum_scope: serde_json::to_vec(&rotation.ceiling).unwrap().into(),
        next_rule: serde_json::to_vec(&rotation.rule).unwrap().into(),
        signatures: signers.iter().map(|signer| {
            Signed::sign(&rotation.statement(&own.cell).unwrap(), *signer).unwrap().into_detached().unwrap().into()
        }).collect(),
    };
    use proto::{refusal::Reason, rotate_grant_root_reply::Outcome};
    let insufficient = client.rotate_grant_root(signed(&rotation, &[&a])).await.unwrap().into_inner();
    assert!(matches!(insufficient.outcome, Some(Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::GrantRootRotationNotAuthorized(_)))));
    assert_eq!(plane.grant_root_set().await.unwrap().version(), 1);
    let request = signed(&rotation, &[&a, &b]);
    let mut second_client = client.clone();
    let (applied, retry) = tokio::join!(
        client.rotate_grant_root(request.clone()), second_client.rotate_grant_root(request.clone()),
    );
    let after_commit = client.rotate_grant_root(request).await;
    for reply in [applied, retry, after_commit] {
        assert_eq!(reply.unwrap().into_inner().outcome, Some(Outcome::Rotated(proto::GrantRootRotated { set_version: 2, root_version: 2 })));
    }
    drop(second_client);
    let stale = Rotation { rule: a.slot().rule(), ..rotation };
    let stale = client.rotate_grant_root(signed(&stale, &[&a, &b])).await.unwrap().into_inner();
    assert!(matches!(stale.outcome, Some(Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::GrantRootRotationStale(detail)) if detail.current_root_version == Some(2))));
    assert_eq!(plane.grant_root_set().await.unwrap().version(), 2);

    let leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: own.cell, root: RootRef::Operator(root_id.clone()), root_version: 2, parent_digest: [0; 32],
        subject_key: [4; 32], coverage: Coverage::Cell, rights: RightSet::only(Right::Read),
        expires_at: Timestamp(60_000_000), access: Some(Access::READ),
    };
    let chain = Chain::single_leaf(leaf.cell.clone(), leaf.root.clone(), 2, Signed::sign(&leaf, &next).unwrap()).unwrap();
    for (pool, observation, _) in &serving_pools {
        observation.for_version(RootVersions { cell: 2, signer: 0 }).await.unwrap();
        let roots = observation.observed().unwrap();
        assert_eq!(roots.pool().as_str(), pool.as_str());
        assert_eq!(roots.roots().root(&root_id).unwrap().rule(), &next_rule);
        assert_eq!(chain.verify(&roots, leaf.subject_key, Timestamp(1)).unwrap(), leaf);
    }

    drop(client);
    server.shutdown();
    serving.await.unwrap().unwrap();
    local.stop().await;
    cancellation.cancel();
    peer.await.unwrap().unwrap();
    appender.await.unwrap();
    for (_, _, task) in serving_pools { task.await.unwrap(); }
}

mod writer_scope {
    use super::*;
    use proto::{changes_reply, read_reply, refusal::{Gone, Reason, WriterEpochStale}};
    use rtdb_database::attached::AttachmentGeneration;
    use rtdb_session::serving::Attachment;
    use rtdb_cell_due::due_store::DueStore;
    use crate::fixtures::hosted_cell::HostedCell;
    use rtdb_value::timestamp::Timestamp;
    use crate::fixtures::suspension;
    use uuid::Uuid;

    const DATABASE: Uuid = Uuid::from_bytes(TENANT.0);

    async fn start(cell: &HostedCell, registers: &DueStore) -> (Running, u64, Arc<Attachment>, Seat) {
        let running = Running::start_with_data(
            Some("secret"),
            FlightTransport::default(),
            FlightPorts::default(),
            DataRoutes::Catalog,
            &[],
        ).await;
        cell.create(DATABASE).await;
        let logs = cell.logs().with_storage(
            cell.storage().reattached(|ports| {
                ports.row_deadline_store = Some(registers.deadlines().clone());
                ports.census_fence_reader = Some(Arc::new(registers.control_records()));
            }),
        );
        let seat = Seat::new(logs.writer(DATABASE, 1).await.unwrap());
        let writer = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = writer.placed().local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(),
            Arc::clone(&writer),
            AttachmentGeneration { database: DATABASE.into(), writer_epoch: epoch },
            permit,
        ).await.unwrap();
        (running, epoch, writer, seat)
    }

    fn table() -> proto::Table {
        proto::Table { schema: "app".into(), name: "rows".into() }
    }

    /// Defines the typed table `app.rows` through the writer's own typed submit.
    async fn define(writer: &Attachment) {
        let cancellation = tokio_util::sync::CancellationToken::new();
        let bound = writer.placed().adapter_writer(&cancellation).await.unwrap();
        let binding = WriterBinding { database: TENANT, db_log: bound.db_log, epoch: WriterEpoch(bound.epoch) };
        let request = proto::SubmitRequest {
            database_id: Bytes::from_static(&TENANT.0),
            retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![3; 16].into())) }),
            mutations: vec![proto::Mutation {
                bound_debits: Vec::new(),
                op: Some(proto::mutation::Op::Define(proto::TableDef {
                    table: Some(table()), valid_mode: Some(proto::ValidMode::None as i32), expires: Some(false),
                    visible_by: Some(proto::table_def::VisibleBy::NoneNamed(proto::Empty {})),
                    placement: Some(proto::table_def::Placement::Home(proto::Empty {})), ..Default::default()
                })),
            }],
            within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
        };
        let submit = rtdb_adapter_server::protocol::lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        writer.placed().adapter_submit(bound.epoch, [0; 32], submit, None, DecisionVisibility::unrestricted(), &cancellation)
            .await.unwrap();
    }

    fn scope(epoch: u64) -> Option<proto::ServingScope> {
        Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: Bytes::from_static(&TENANT.0), writer_epoch: epoch }, "pool", "cell",
        ))
    }

    /// A read of `database` bound to the writer epoch `epoch`, answered in one reply.
    async fn scoped_read(client: &mut Data, database: &str, epoch: u64, request: proto::ReadRequest) -> read_reply::Outcome {
        client.read_outcome(proto::ReadRequest { database: database.into(), writer_epoch: Some(epoch), ..request }).await
    }

    /// The first answer past its registrations of a typed change feed of `tenant`, opened by `open` under no writer
    /// epoch, with one interest in every place of `app.rows` under the stream's own (configured) credentials and
    /// its own writer epoch `epoch`.
    async fn scoped_changes(client: &mut Data, epoch: u64, open: proto::ChangesOpen) -> changes_reply::Outcome {
        use proto::changes_command::Command;
        let open = proto::ChangesOpen { database: "tenant".into(), ..open };
        let interest = proto::Interest { id: Some(1), target: Some(proto::interest::Target::Selection(proto::Selection { table: Some(table()), ..Default::default() })) };
        let authority = proto::InterestAuthority { writer_epoch: Some(epoch), ..Default::default() };
        let registration = proto::RegisterInterest { interest: Some(interest), authority_handle: Some(1) };
        let (commands, received) = futures::channel::mpsc::unbounded();
        commands.unbounded_send(proto::ChangesCommand { command: Some(Command::Open(open)) }).unwrap();
        commands.unbounded_send(proto::ChangesCommand { command: Some(Command::RegisterAuthority(
            proto::RegisterAuthority { handle: Some(1), credential: Some(authority) },
        )) }).unwrap();
        commands.unbounded_send(proto::ChangesCommand { command: Some(Command::RegisterInterest(registration)) }).unwrap();
        let request = client.request(received);
        let mut replies = client.client.changes(request).await.unwrap().into_inner();
        loop {
            let outcome = replies.message().await.unwrap().expect("the feed answers").outcome.unwrap();
            if !matches!(outcome, changes_reply::Outcome::Registered(_) | changes_reply::Outcome::AuthorityRegistered(_)) {
                drop(commands);
                return outcome;
            }
        }
    }

    fn read() -> proto::ReadRequest {
        proto::ReadRequest { identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from_static(&TENANT.0))), record_answers: true, ..Default::default() }
    }

    /// A typed read: one count query over `app.rows`.
    fn typed_read() -> proto::ReadRequest {
        let count = proto::Query {
            predicate: Some(proto::Predicate { table: Some(table()), places: vec![Bytes::from_static(b"public")], ..Default::default() }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            staged: None,
            section_after: None,
        };
        proto::ReadRequest { queries: vec![count], ..read() }
    }

    fn typed_changes() -> proto::ChangesOpen {
        proto::ChangesOpen { database_id: Bytes::from_static(&TENANT.0), until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default() }
    }

    #[tokio::test]
    async fn writer_epoch_mismatch_refuses_typed_reads_retained_reads_and_typed_changes() {
        let registers = crate::fixtures::cell::registers();
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let (running, epoch, writer, _) = start(&cell, &registers).await;
        define(&writer).await;
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let stale = Reason::WriterEpochStale(WriterEpochStale { current_scope: scope(epoch) });
        for request in [
            read(),
            proto::ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(0)), require_cut_evidence: true, ..read() },
            typed_read(),
        ] {
            let reply = scoped_read(&mut client, "tenant", epoch + 1, request).await;
            assert!(matches!(reply, read_reply::Outcome::Refusal(refused) if refused.reason == Some(stale.clone())));
        }

        let reply = scoped_changes(&mut client, epoch + 1, typed_changes()).await;
        assert!(matches!(reply, changes_reply::Outcome::AuthorityRefused(proto::AuthorityRefused { handle: 1, refusal: Some(refused) })
            if refused.reason == Some(stale)), "the stale epoch refuses the interest, not the feed");
        let matching = scoped_read(&mut client, "tenant", epoch, typed_read()).await;
        assert!(matches!(matching, read_reply::Outcome::Page(page) if page.answers.len() == 1));
        running.stop().await;
    }

    #[tokio::test]
    async fn a_read_bound_to_a_retired_epoch_returns_gone_without_a_page() {
        let registers = crate::fixtures::cell::registers();
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let (running, epoch, _, seat) = start(&cell, &registers).await;
        let successor = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(
            rtdb_database::DatabaseHandle::open(
                std::sync::Arc::new(suspension::successor(&cell, DATABASE, 2, epoch).await),
            ),
            Arc::clone(&cell.memory),
        ).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let successor_epoch = cell.logs().head(DATABASE).await.unwrap().version.0;
        assert!(successor_epoch > epoch);
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant-resumed".into(),
            Arc::clone(&successor),
            AttachmentGeneration { database: DATABASE.into(), writer_epoch: successor_epoch },
            permit,
        ).await.unwrap();
        suspension::restrict_to_erasure(seat.maintenance()).await;
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let retired_reply = scoped_read(&mut client, "tenant-resumed", epoch, read()).await;
        let read_reply::Outcome::Refusal(refused) = retired_reply else { panic!("a retired epoch must never serve a page: {retired_reply:?}") };
        assert_eq!(refused.reason, Some(Reason::Gone(Gone { current_scope: scope(successor_epoch), ..Default::default() })));
        drop(successor);
        running.stop().await;
    }

    #[tokio::test]
    async fn a_suspended_scope_refuses_a_scoped_read_and_a_scoped_typed_change_poll() {
        let registers = crate::fixtures::cell::registers();
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let (running, epoch, writer, seat) = start(&cell, &registers).await;
        define(&writer).await;
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        seat.maintenance().set_history_window(std::time::Duration::from_secs(60)).await.unwrap();
        suspension::restrict_to_erasure(seat.maintenance()).await;
        let reply = scoped_read(&mut client, "tenant", epoch, typed_read()).await;
        assert!(matches!(reply, read_reply::Outcome::Refusal(refused) if matches!(refused.reason, Some(Reason::Suspended(_)))));
        let reply = scoped_changes(&mut client, epoch, typed_changes()).await;
        assert!(matches!(reply, changes_reply::Outcome::AuthorityRefused(proto::AuthorityRefused { handle: 1, refusal: Some(refused) })
            if matches!(refused.reason, Some(Reason::Suspended(_)))));
        running.stop().await;
    }

    #[tokio::test]
    async fn a_scoped_typed_change_page_valid_at_its_final_scope_check_is_delivered() {
        let registers = crate::fixtures::cell::registers();
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let (running, epoch, writer, _) = start(&cell, &registers).await;
        define(&writer).await;
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        assert!(matches!(scoped_changes(&mut client, epoch, typed_changes()).await, changes_reply::Outcome::Page(_)));
        running.stop().await;
    }
}

mod erase {
    use std::sync::Arc;

    use bytes::Bytes;
    use prost::Message;
    use rtdb_adapter_server::protocol::decode_status_refusal;
    use rtdb_adapter_server::protocol::proto::{self, erase_status_reply, read_reply, refusal::Reason, submit_reply};
    use rtdb_adapter_api::typed::rows as typed_rows;
    use rtdb_adapter_server::data::adapter::{AdapterIngress, FollowerFanout, ReadIndexRouting, ReaderTarget, WriterPurpose, WriterTarget};
use rtdb_grpc::origin::RequestOrigin;
use rtdb_auth::Principal;
use rtdb_adapter_server::data::service::DataRoutes;
    use rtdb_flight_sql::{FlightPorts, FlightTransport};
    use rtdb_database::attached::AttachmentGeneration;
    use rtdb_session::serving::Attachment;
    use crate::fixtures::hosted_cell::HostedCell;
    use rtdb_typed::model::{ColumnDef, ColumnType, Row, TableDef, TableName, ValidTime, Value};
    use rtdb_value::{coord::DatabaseId, timestamp::Timestamp};
    use uuid::Uuid;

    use super::super::Running;
    use super::{Data, DecisionVisibility, FlightServer, Seat};

    const DATABASE: Uuid = Uuid::from_u128(0x5254_4442_4552_4153);
    const PLACE: &[u8] = b"tenant";
    // The eight-byte Home prefix keeps these units on the fixture writer.

    const ERASED_UNIT: &[u8] = b"\xff\xff\xff\xff\xff\xff\xff\xfferased";
    const KEPT_UNIT: &[u8] = b"\xff\xff\xff\xff\xff\xff\xff\xffkept";
    const PRIVATE_UNIT: &[u8] = b"\xff\xff\xff\xff\xff\xff\xff\xffprivate";
    const OTHER_UNIT: &[u8] = b"\xff\xff\xff\xff\xff\xff\xff\xffother";

    fn definition() -> TableDef {
        TableDef {
            table: TableName { schema: "app".into(), name: "notes".into() },
            columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: Vec::new(),
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        }
    }

    fn table() -> proto::Table {
        proto::Table { schema: "app".into(), name: "notes".into() }
    }

    fn row(id: &[u8], unit: &[u8]) -> Row {
        Row {
            id: id.to_vec(),
            place: PLACE.to_vec(),
            units: [unit.to_vec()].into(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: [("text".to_owned(), Value::Utf8("held".into()))].into(),
        }
    }

    fn submit(retry: u8, mutations: Vec<proto::mutation::Op>, rows: Vec<proto::TableRows>) -> proto::SubmitRequest {
        proto::SubmitRequest {
            database_id: DATABASE.as_bytes().to_vec().into(),
            retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![retry; 16].into())) }),
            mutations: mutations.into_iter().map(|op| proto::Mutation { op: Some(op), bound_debits: Vec::new() }).collect(),
            rows,
            within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
        }
    }

    fn puts(retry: u8, rows: &[Row]) -> proto::SubmitRequest {
        let mutations = (0..rows.len()).map(|row| proto::mutation::Op::Put(proto::Put {
            table: Some(table()), row: Some(u32::try_from(row).unwrap()), terms: vec![], generation_units: vec![],
        })).collect();
        let arrow_ipc = typed_rows::encode(&definition(), rows, None).unwrap();
        submit(retry, mutations, vec![proto::TableRows { table: Some(table()), arrow_ipc }])
    }

    /// Defines `app.notes` and puts `rows` at one place.
    fn define_and_put(retry: u8, rows: &[Row]) -> proto::SubmitRequest {
        let definition = definition();
        let mut mutations = vec![proto::mutation::Op::Define(rtdb_adapter_api::typed::definition_to_wire(&definition, None))];
        mutations.extend((0..rows.len()).map(|index| proto::mutation::Op::Put(proto::Put {
            table: Some(table()), row: Some(u32::try_from(index).unwrap()), terms: vec![], generation_units: vec![],
        })));
        let encoded = typed_rows::encode(&definition, rows, None).unwrap();
        submit(retry, mutations, vec![proto::TableRows { table: Some(table()), arrow_ipc: encoded }])
    }

    fn erase(retry: u8, units: &[&[u8]]) -> proto::SubmitRequest {
        submit(retry, vec![proto::mutation::Op::Erase(proto::EraseUnits {
            generation_units: vec![], units: units.iter().map(|unit| Bytes::copy_from_slice(unit)).collect(),
            permit_digest: vec![7; 32].into(),
            spared: Some(proto::erase_units::Spared::NoHold(proto::Empty {})),
            requested_micros: None, listed: Some(units.len() as u64),
        })], vec![])
    }

    /// One submit session of `request` on `tenant`, bound to the writer epoch `epoch` when given.
    async fn submit_at(client: &mut Data, request: proto::SubmitRequest, epoch: Option<u64>) -> submit_reply::Outcome {
        let request = proto::SubmitRequest { database: "tenant".into(), bound: Some(proto::submit_request::Bound::of(epoch)), ..request };
        let replies = client.submit(vec![request]).await.unwrap();
        let [reply] = replies.as_slice() else { panic!("expected one Submit reply: {replies:?}") };
        reply.outcome.clone().unwrap()
    }

    async fn send(client: &mut Data, request: proto::SubmitRequest) -> submit_reply::Outcome {
        submit_at(client, request, None).await
    }

    async fn status(client: &mut Data, erasure: &Bytes) -> erase_status_reply::Outcome {
        let request = client.request(proto::EraseStatusRequest {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(), erasure: erasure.clone(),
            bound: Some(proto::erase_status_request::Bound::AnyEpoch(proto::Empty {})),
        });
        client.client.erase_status(request).await.unwrap().into_inner().outcome.unwrap()
    }

    /// Wakes the parked database and serves it as `tenant`.
    async fn attach(running: &Running, cell: &HostedCell) -> Seat {
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: epoch }, permit).await.unwrap();
        seat
    }

    /// How many rows of `app.notes` read at `at`, the head when `None`.
    async fn count(client: &mut Data, at: Option<u64>) -> u64 {
        count_with_edep(client, at).await.0
    }

    fn observed(version: u64) -> proto::EdepEvidence {
        proto::EdepEvidence { observation: Some(proto::edep_evidence::Observation::Base(version)) }
    }

    async fn count_with_edep(client: &mut Data, at: Option<u64>) -> (u64, Option<proto::EdepEvidence>) {
        let query = proto::Query {
            predicate: Some(proto::Predicate { table: Some(table()), places: vec![Bytes::from_static(PLACE)], ..Default::default() }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            staged: None,
            section_after: None,
        };
        let request = proto::ReadRequest {
            database: "tenant".into(), identity: Some(proto::read_request::Identity::DatabaseId(DATABASE.as_bytes().to_vec().into())), selector: at.map(rtdb_adapter_api::data::v1::read_request::Selector::At), queries: vec![query],
            ..Default::default()
        };
        let reply = client.read_outcome(request).await;
        let read_reply::Outcome::Page(page) = reply else { panic!("expected a read page: {reply:?}") };
        match page.answers.as_slice() {
            [proto::Answer { answer: Some(proto::answer::Answer::Count(count)), .. }] => (*count, page.edep_evidence),
            other => panic!("expected one count answer: {other:?}"),
        }
    }

    async fn start() -> Running {
        start_with_recorded_policy(false).await
    }

    async fn start_with_recorded_policy(recorded: bool) -> Running {
        use rtdb_auth::{AuthConfig, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};

        let password = rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap());
        let auth = AuthConfig::UserList {
            users: ["rtdb", "writer", "reader", "meter"].map(|user| (user.into(), password.clone())).into(),
            rules: vec![MethodRule::any(Method::Password)],
            grants: [
                ("rtdb".into(), [("*".into(), PolicyGrant::rights(RightSet::ALL.with(Right::Erase)))].into()),
                ("writer".into(), [("tenant".into(), PolicyGrant::rights(RightSet::DATABASE_ALL))].into()),
                ("reader".into(), [("tenant".into(), PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadProtected)))].into()),
                ("meter".into(), [("tenant".into(), PolicyGrant::rights(RightSet::only(Right::ReadFootprint)))].into()),
            ].into(),
        };
        let mut grpc = super::Grpc { data: Some(DataRoutes::Catalog), ..Default::default() };
        if recorded {
            use rtdb_domain::names::{CellName, PoolName};
            use rtdb_trust::{capability::{PoolRoots, RootSet, RootStream}, trust_roots::TrustRootFreshness};

            let realm = CellName::try_from("cell".to_owned()).unwrap();
            let pool = PoolName::try_from("pool".to_owned()).unwrap();
            let root_set = RootSet::genesis().record_policy(auth.policy_digest(&realm).unwrap()).unwrap();
            let monotonic = rtdb_effects::system::monotonic();
            let roots = Arc::new(TrustRootFreshness::new(monotonic.clone()));
            let recorded = PoolRoots::new(realm.clone(), pool, root_set, None)
                .in_stream(RootStream::new([9; 32], [9; 16]).unwrap());
            roots.install(recorded.clone(), rtdb_effects::HeldSince::now(&monotonic));
            grpc.configured_realm = Some(realm);
            grpc.trust_roots = Some(Arc::new(super::FixtureTrustRoots(roots, Some(recorded))));
        }
        grpc.auth = Some(auth);
        Running::start_with_grpc(None, FlightTransport::default(), FlightPorts::default(), grpc, &[]).await
    }

    #[tokio::test]
    async fn a_speculative_submit_streams_decided_and_refuses_a_basis_from_before_erasure() {
        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit).await.unwrap();
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let read = || proto::ReadRequest {
            database: "tenant".into(), identity: Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(DATABASE.as_bytes()))),
            selector: rtdb_adapter_api::typed::ReadAt::Speculative.to_wire(), ..Default::default()
        };
        let read_reply::Outcome::Page(page) = client.read_outcome(read()).await else { panic!("the seat publishes a snapshot") };
        let basis = page.speculative.unwrap();
        assert_eq!(basis.position, page.cut.unwrap().position.unwrap());
        assert!(page.evidence.is_none());
        let write = proto::SubmitRequest {
            database: "tenant".into(), basis_generation: basis.generation.clone(),
            ..define_and_put(1, &[row(b"a", ERASED_UNIT)])
        };
        let request = client.request(futures::stream::iter([write]));
        let mut replies = client.client.submit(request).await.unwrap().into_inner();
        let Some(submit_reply::Outcome::Decided(decided)) = replies.message().await.unwrap().unwrap().outcome else {
            panic!("the staged decision is the first frame")
        };
        let read_reply::Outcome::Page(page) = client.read_outcome(read()).await else { panic!("the seat publishes the decision") };
        let speculative = page.speculative.unwrap();
        assert_eq!(speculative.generation, decided.generation);
        assert_eq!(decided.generation, basis.generation);
        assert!(speculative.position >= decided.position);
        let Some(submit_reply::Outcome::Applied(applied)) = replies.message().await.unwrap().unwrap().outcome else {
            panic!("the terminal frame reports durability")
        };
        assert!(decided.position > basis.position);
        assert_eq!(decided.position, applied.cut.unwrap().position.unwrap());
        assert!(replies.message().await.unwrap().is_none());
        let write = proto::SubmitRequest { database: "tenant".into(), ..erase(2, &[ERASED_UNIT]) };
        cell.pass_writes();
        let request = client.request(futures::stream::iter([write]));
        let mut replies = client.client.submit(request).await.unwrap().into_inner();
        let Some(submit_reply::Outcome::Decided(decided)) = replies.message().await.unwrap().unwrap().outcome else {
            panic!("the serial erase emits progress after publishing its new generation")
        };
        let read_reply::Outcome::Page(page) = client.read_outcome(read()).await else { panic!("the seat publishes a fresh snapshot") };
        let speculative = page.speculative.unwrap();
        assert_eq!(speculative.generation, decided.generation);
        assert_ne!(speculative.generation, basis.generation);
        assert!(speculative.position >= decided.position);
        let Some(submit_reply::Outcome::Applied(erased)) = replies.message().await.unwrap().unwrap().outcome else { panic!("the erase applied") };
        assert_eq!(decided.position, erased.cut.as_ref().unwrap().position.unwrap());
        assert!(replies.message().await.unwrap().is_none());
        let stale = proto::SubmitRequest { basis_generation: basis.generation, ..define_and_put(3, &[]) };
        assert!(matches!(send(&mut client, stale).await, submit_reply::Outcome::Refusal(refused)
            if refused.effect() == proto::refusal::Effect::MayHaveApplied && matches!(refused.reason, Some(Reason::GenerationEnded(_)))));
        let read_reply::Outcome::Page(page) = client.read_outcome(read()).await else { panic!("the refused submit leaves the head available") };
        assert_eq!(page.cut.unwrap().position.unwrap(), erased.cut.unwrap().position.unwrap());
        running.stop().await;
    }

    #[tokio::test]
    async fn a_data_submit_replays_an_ended_basis_without_a_published_snapshot() {
        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: epoch }, permit).await.unwrap();
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let read = proto::ReadRequest {
            database: "tenant".into(), identity: Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(DATABASE.as_bytes()))),
            selector: rtdb_adapter_api::typed::ReadAt::Speculative.to_wire(), ..Default::default()
        };
        let read_reply::Outcome::Page(page) = client.read_outcome(read).await else { panic!("expected a live speculative page") };
        let write = proto::SubmitRequest { basis_generation: page.speculative.unwrap().generation, ..define_and_put(1, &[]) };
        let submit_reply::Outcome::Applied(applied) = send(&mut client, write.clone()).await else { panic!("expected the original applied receipt") };

        seat.handle().adapter_handoff(Some(epoch)).await.unwrap();
        assert!(!seat.handle().is_writer().await);
        let before = seat.maintenance().applied_head().await.unwrap().cut();
        let submit_reply::Outcome::Applied(replayed) = send(&mut client, write.clone()).await else { panic!("expected the retained applied receipt") };
        assert_eq!(replayed.cut, applied.cut);
        let vacant = proto::SubmitRequest { retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![2; 16].into())) }), ..write };
        assert!(matches!(send(&mut client, vacant).await, submit_reply::Outcome::Refusal(refused)
            if refused.effect() == proto::refusal::Effect::MayHaveApplied && matches!(refused.reason, Some(Reason::GenerationEnded(_)))));
        assert_eq!(seat.maintenance().applied_head().await.unwrap().cut(), before);
        running.stop().await;
    }

    #[tokio::test]
    async fn a_speculative_erase_on_an_open_scoped_submit_stream_rechecks_suspension() {
        let running = start().await;
        let registers = rtdb_cell_due::due_store::DueStore::in_memory();
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(registers.deadlines().clone());
            ports.census_fence_reader = Some(Arc::new(registers.control_records()));
        }));
        let seat = Seat::new(logs.writer(DATABASE, 1).await.unwrap());
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: epoch }, permit).await.unwrap();
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let read = proto::ReadRequest {
            database: "tenant".into(), identity: Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(DATABASE.as_bytes()))),
            writer_epoch: Some(epoch), selector: rtdb_adapter_api::typed::ReadAt::Speculative.to_wire(), ..Default::default()
        };
        let read_reply::Outcome::Page(page) = client.read_outcome(read).await else { panic!("expected a speculative page") };
        let basis = page.speculative.unwrap().generation;
        let on_session = |request| proto::SubmitRequest {
            database: "tenant".into(), bound: Some(proto::submit_request::Bound::of(Some(epoch))), basis_generation: basis.clone(), ..request
        };
        let (send, receive) = tokio::sync::mpsc::channel(1);
        let original = on_session(define_and_put(1, &[row(b"a", ERASED_UNIT)]));
        send.send(original.clone()).await.unwrap();
        let requests = futures::stream::unfold(receive, |mut receive| async {
            receive.recv().await.map(|request| (request, receive))
        });
        let request = client.request(requests);
        let mut replies = client.client.submit(request).await.unwrap().into_inner();
        assert!(matches!(replies.message().await.unwrap().unwrap().outcome, Some(submit_reply::Outcome::Decided(_))));
        let Some(submit_reply::Outcome::Applied(applied)) = replies.message().await.unwrap().unwrap().outcome else {
            panic!("expected the applied receipt")
        };

        crate::fixtures::suspension::restrict_to_erasure(seat.maintenance()).await;
        send.send(original).await.unwrap();
        let Some(submit_reply::Outcome::Applied(replayed)) = replies.message().await.unwrap().unwrap().outcome else {
            panic!("expected the applied receipt under the narrowed scope")
        };
        assert_eq!(replayed.cut, applied.cut);
        send.send(on_session(erase(2, &[ERASED_UNIT]))).await.unwrap();
        drop(send);
        let refused = replies.message().await.unwrap().unwrap().outcome;
        assert!(matches!(refused, Some(submit_reply::Outcome::Refusal(refused))
            if refused.effect() == proto::refusal::Effect::MayHaveApplied && matches!(refused.reason, Some(Reason::Suspended(_)))));
        running.stop().await;
    }

    /// An erase of an entry that only receipts carry would redact the answer of every request that depends on it.
    #[tokio::test]
    async fn no_erase_over_grpc_names_an_entry_of_a_receipt_in_either_arm() {
        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit).await.unwrap();
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let first = define_and_put(1, &[row(b"a", ERASED_UNIT)]);
        let submit_reply::Outcome::Applied(applied) = send(&mut client, first.clone()).await else { panic!("the put is recorded") };

        // The row is present, so the guard fails and the second arm is the one that would run.
        let absent = || proto::Guard { guard: Some(proto::guard::Guard::Absent(proto::Predicate {
            table: Some(table()), places: vec![Bytes::from_static(PLACE)], ..Default::default()
        })), answer_recipe: Default::default() };
        let entries = (0u8..4).map(|kind| [rtdb_value::unit_digest::RECEIPT_DEPENDENCY, &[kind]].concat())
            .chain([rtdb_fold_core::erasure::dependency::withheld(), rtdb_value::unit_digest::RECEIPT_DEPENDENCY.to_vec()]);
        for (index, entry) in entries.enumerate() {
            let retry = 10 + 3 * u8::try_from(index).unwrap();
            let alone = erase(retry, &[KEPT_UNIT, &entry]);
            let conditional = |retry, mutations, on_false| proto::SubmitRequest {
                alternative: Some(proto::Alternative {
                    condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![absent()] })), on_false,
                }),
                mutations, ..submit(retry, vec![], vec![])
            };
            let unselected = conditional(retry + 1, erase(0, &[&entry]).mutations, erase(0, &[KEPT_UNIT]).mutations);
            let selected = conditional(retry + 2, erase(0, &[KEPT_UNIT]).mutations, erase(0, &[&entry]).mutations);
            for request in [alone, unselected, selected] {
                let outcome = send(&mut client, request).await;
                assert!(matches!(&outcome, submit_reply::Outcome::Refusal(proto::Refusal {
                    reason: Some(Reason::InvalidMutation(invalid)), ..
                }) if invalid.mutation_index == 0), "{entry:?}: {outcome:?}");
            }
        }

        let submit_reply::Outcome::Applied(replayed) = send(&mut client, first).await else { panic!("the receipt still answers its retry") };
        assert_eq!(replayed.cut, applied.cut);
        assert_eq!(count(&mut client, None).await, 1, "no refused erase reached a row");
        running.stop().await;
    }

    #[tokio::test]
    async fn retained_place_census_guards_submit_and_publish_over_grpc() {
        use proto::{place_census_reply::Next, place_census_request::Start};
        use rtdb_typed::reservation::{ChargingLimits, StockLimit};
        use std::num::{NonZeroU32, NonZeroU64};

        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let stock = StockLimit { count: NonZeroU32::new(1).unwrap(), lease_micros: NonZeroU64::new(30_000_000).unwrap() };
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.reservation_policy = rtdb_writer::ReservationPolicy::Fixed(Some(ChargingLimits {
                attempt_lease_micros: stock.lease_micros, stock,
            }));
        }));
        let seat = Seat::new(logs.writer(DATABASE, 1).await.unwrap());
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: epoch }, permit).await.unwrap();
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        // A census answer fences its transport through that answer's grant.
        let place_census = async |body| {
            let mut reader = Data::connect(&running.server, Some("rtdb:secret")).await;
            let request = reader.request(body);
            reader.client.place_census(request).await.map(tonic::Response::into_inner)
        };
        let row_at = |place: &[u8], id: &[u8]| Row { place: place.to_vec(), units: Default::default(), ..row(id, b"") };
        assert!(matches!(send(&mut client, define_and_put(1, &[row_at(b"a", b"old"), row_at(b"b", b"live")])).await,
            submit_reply::Outcome::Applied(_)));
        let delete = submit(2, vec![proto::mutation::Op::DeleteRow(proto::Delete { row: Some(proto::RowId {
            table: Some(table()), place: Bytes::from_static(b"a"), id: Bytes::from_static(b"old"),
        }), units: Vec::new() })], vec![]);
        assert!(matches!(send(&mut client, delete).await, submit_reply::Outcome::Applied(_)));

        let census = |start| proto::PlaceCensusRequest {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(), writer_epoch: Some(epoch),
            table: Some(table()), limit: 1, start, pin_id: None,
        };
        for credentials in ["reader:secret", "meter:secret"] {
            let mut denied = Data::connect(&running.server, Some(credentials)).await;
            let request = denied.request(census(Some(Start::Continuation(Bytes::from_static(b"invalid")))));
            let status = denied.client.place_census(request).await.unwrap_err();
            let refusal = decode_status_refusal(&status).unwrap();
            assert!(matches!(refusal.reason.as_ref(), Some(Reason::Unauthorized(_))), "{refusal:?}");
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
            assert!(refusal.work.is_empty());
            assert!(refusal.edep_evidence.is_none());
        }
        let first = place_census(census(None)).await.unwrap();
        assert_eq!(first.places, [Bytes::from_static(b"a")]);
        let Some(Next::Continuation(continuation)) = first.next else { panic!("expected a continuation") };
        let mut bad = continuation.to_vec();
        bad[0] ^= 1;
        assert!(place_census(census(Some(Start::Continuation(bad.into())))).await.is_err());

        assert!(matches!(send(&mut client, puts(3, &[row_at(b"b", b"also-live")])).await, submit_reply::Outcome::Applied(_)));
        let last = place_census(census(Some(Start::Continuation(continuation)))).await.unwrap();
        assert_eq!(last.cut, first.cut);
        assert_eq!(last.places, [Bytes::from_static(b"b")]);
        let Some(Next::Witness(witness)) = last.next else { panic!("expected a publication witness") };
        let guard = proto::Guard { guard: Some(proto::guard::Guard::Witnessed(witness)), answer_recipe: Bytes::new() };
        let guarded = |retry| proto::SubmitRequest {
            guards: vec![guard.clone()], conditions: 1, ..puts(retry, &[row_at(b"b", b"guarded")])
        };
        assert!(matches!(submit_at(&mut client, guarded(4), Some(epoch)).await, submit_reply::Outcome::Applied(_)));
        assert!(matches!(send(&mut client, puts(5, &[row_at(b"c", b"new")])).await, submit_reply::Outcome::Applied(_)));
        let refused = submit_at(&mut client, guarded(6), Some(epoch)).await;
        assert!(matches!(refused, submit_reply::Outcome::Refusal(refused) if matches!(refused.reason, Some(Reason::AssertFailed(_)))));

        let target = proto::PublicationTarget {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(), bound: Some(proto::publication_target::Bound::WriterEpoch(epoch)),
            publication_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![7; 16].into())) }),
            incarnation: Some(proto::publication_target::Incarnation::of(None)),
        };
        let candidate = puts(7, &[row_at(b"b", b"staged")]);
        let request = client.request(proto::AdmitPublicationPartRequest {
            target: Some(target.clone()), part_name: Bytes::from_static(b"one"),
            cell: Some(proto::PublicationCell { location: Some(proto::publication_cell::Location::Home(proto::Empty {})) }),
            part: Some(proto::PublicationPart { mutations: candidate.mutations, rows: candidate.rows, ..Default::default() }),
            replaces: Some(proto::admit_publication_part_request::Replaces::of(None)), lease_until_micros: Some(STAGED_UNTIL_MICROS), ..Default::default()
        });
        let held = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let request = client.request(proto::PublishRequest {
            target: Some(target), manifest: held.manifest,
            terminal: Some(proto::PublicationPart { guards: vec![guard], conditions: 1, ..Default::default() }),
            within: Some(proto::HistoryWindow::open()), ..Default::default()
        });
        let refused = client.client.publish(request).await.unwrap().into_inner();
        assert!(matches!(refused.outcome, Some(submit_reply::Outcome::Refusal(refused)) if matches!(refused.reason, Some(Reason::AssertFailed(_)))));

        let anchor = seat.maintenance().applied_head().await.unwrap().cut();
        let request = proto::PinFeedRequest {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(),
            pin_id: Some(81), after: Some(anchor.basis.position()), until_micros: Some(anchor.system_time.0 + 60_000_000),
            pin_class: proto::PinClass::Read as i32, settlement: None, account: None,
        };
        assert!(matches!(super::pin_feed(&mut client, request).await, proto::pin_feed_reply::Outcome::Recorded(_)));
        let held_census = |start, limit| proto::PlaceCensusRequest { pin_id: Some(81), limit, ..census(start) };
        let first = place_census(held_census(None, 1)).await.unwrap();
        assert_eq!(first.places, [Bytes::from_static(b"a")]);
        let Some(Next::Continuation(cursor)) = first.next else { panic!("expected a held continuation") };
        let first_cut = first.cut.unwrap().position.unwrap();
        let prefix = proto::Guard {
            guard: Some(proto::guard::Guard::Witnessed(first.range_witness.unwrap())), answer_recipe: Bytes::new(),
        };
        assert!(matches!(send(&mut client, puts(8, &[row_at(b"d", b"transient")])).await, submit_reply::Outcome::Applied(_)));
        let delete = submit(9, vec![proto::mutation::Op::DeleteRow(proto::Delete { row: Some(proto::RowId {
            table: Some(table()), place: Bytes::from_static(b"d"), id: Bytes::from_static(b"transient"),
        }), units: Vec::new() })], vec![]);
        assert!(matches!(send(&mut client, delete).await, submit_reply::Outcome::Applied(_)));
        seat.maintenance().retained_root(None).await.unwrap();
        let tail = place_census(held_census(Some(Start::Continuation(cursor.clone())), 8)).await.unwrap();
        assert!(tail.cut.unwrap().position.unwrap() > first_cut);
        assert_eq!(tail.places, [Bytes::from_static(b"b"), Bytes::from_static(b"c"), Bytes::from_static(b"d")]);
        assert!(tail.next.is_none());
        let guarded = |retry| proto::SubmitRequest {
            guards: vec![prefix.clone()], conditions: 1, ..puts(retry, &[row_at(b"b", b"guarded")])
        };
        assert!(matches!(submit_at(&mut client, guarded(10), Some(epoch)).await, submit_reply::Outcome::Applied(_)));
        assert!(matches!(send(&mut client, puts(11, &[row_at(b"0", b"prefix")])).await, submit_reply::Outcome::Applied(_)));
        let offered = proto::SubmitRequest {
            reserve_dedicated_turn_before_micros: Some(anchor.system_time.0 + 45_000_000),
            ..guarded(12)
        };
        let refused = submit_at(&mut client, offered, Some(epoch)).await;
        let submit_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::AssertFailed(failed)), .. }) = refused else {
            panic!("expected a held range conflict");
        };
        let reservation = failed.dedicated_turn.unwrap();
        assert!(reservation.lease_micros > 0);
        seat.maintenance().retained_root(None).await.unwrap();
        let unrelated = puts(14, &[row_at(b"0", b"already occupied"), row_at(b"e", b"outside the reserved range")]);
        let unrelated = tokio::time::timeout(std::time::Duration::from_secs(10), submit_at(&mut client, unrelated, Some(epoch)))
            .await.expect("unrelated writes apply before the dedicated turn lapses");
        assert!(matches!(unrelated, submit_reply::Outcome::Applied(_)), "{unrelated:?}");
        // The new place extends the tail scanned before the unrelated write.
        let tail = place_census(held_census(Some(Start::Continuation(cursor)), 8)).await.unwrap();
        assert_eq!(tail.places, [Bytes::from_static(b"b"), Bytes::from_static(b"c"), Bytes::from_static(b"d"), Bytes::from_static(b"e")]);

        let target = proto::PublicationTarget {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(),
            bound: Some(proto::publication_target::Bound::WriterEpoch(epoch)), publication_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![81; 16].into())) }),
            incarnation: Some(proto::publication_target::Incarnation::of(None)),
        };
        let candidate = puts(13, &[row_at(b"0", b"already occupied by another row")]);
        let request = client.request(proto::AdmitPublicationPartRequest {
            target: Some(target.clone()), part_name: Bytes::from_static(b"held-range"),
            cell: Some(proto::PublicationCell { location: Some(proto::publication_cell::Location::Home(proto::Empty {})) }),
            part: Some(proto::PublicationPart { mutations: candidate.mutations, rows: candidate.rows, ..Default::default() }),
            replaces: Some(proto::admit_publication_part_request::Replaces::of(None)), lease_until_micros: Some(STAGED_UNTIL_MICROS), ..Default::default()
        });
        let staged = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let tail = proto::Guard {
            guard: Some(proto::guard::Guard::Witnessed(tail.range_witness.unwrap())), answer_recipe: Bytes::new(),
        };
        let request = client.request(proto::PublishRequest {
            target: Some(target), manifest: staged.manifest,
            terminal: Some(proto::PublicationPart { guards: vec![tail], conditions: 1, ..Default::default() }),
            within: Some(proto::HistoryWindow::open()), ..Default::default()
        });
        let published = client.client.publish(request).await.unwrap().into_inner();
        assert!(matches!(published.outcome, Some(submit_reply::Outcome::Applied(_))));

        let refreshed = place_census(held_census(None, 2)).await.unwrap();
        assert_eq!(refreshed.places, [Bytes::from_static(b"0"), Bytes::from_static(b"a")]);
        let retry = proto::SubmitRequest {
            guards: vec![proto::Guard {
                guard: Some(proto::guard::Guard::Witnessed(refreshed.range_witness.unwrap())), ..Default::default()
            }],
            conditions: 1,
            dedicated_turn: reservation.ticket,
            ..puts(15, &[row_at(b"0", b"reserved attempt")])
        };
        assert!(matches!(submit_at(&mut client, retry, Some(epoch)).await, submit_reply::Outcome::Applied(_)));
        running.stop().await;
    }

    #[tokio::test]
    async fn an_epoch_and_configured_principal_do_not_grant_private_transition_export() {
        use rtdb_typed::replication::observation::{Request, encode, relation};
        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(
            Arc::clone(seat.handle()), Arc::clone(&cell.memory),
        ).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().adapter_writer(&tokio_util::sync::CancellationToken::new()).await.unwrap().epoch;
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit,
        ).await.unwrap();
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let table = rtdb_typed::model::TableName::new("app", "records").unwrap();
        let selection = Request::Baseline {
            relations: vec![relation(&table, b"one")], dependencies: Default::default(),
        };
        let request = client.request(proto::ObserveTransitionsRequest {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(), writer_epoch: Some(epoch),
            selection: encode(&selection).unwrap().into(), nonce: Bytes::from_static(&[7; 32]),
        });
        let status = client.client.observe_transitions(request).await.unwrap_err();
        let refusal = decode_status_refusal(&status).unwrap();
        assert!(matches!(refusal.reason, Some(Reason::Forbidden(_) | Reason::Unauthorized(_))));
        running.stop().await;
    }

    #[tokio::test]
    async fn global_generations_read_at_the_publication_cut_after_the_head_advances() {
        use rtdb_typed::submit::GlobalRef;

        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().adapter_writer(&tokio_util::sync::CancellationToken::new()).await.unwrap().epoch;
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit,
        ).await.unwrap();

        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let key = b"selector";
        let write = |retry| submit(retry, vec![proto::mutation::Op::SetGlobal(proto::SetGlobal {
            key: Bytes::from_static(key), value_digest: vec![retry; 32].into(),
        })], vec![]);
        let target = proto::PublicationTarget {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(),
            bound: Some(proto::publication_target::Bound::WriterEpoch(epoch)), publication_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![1; 16].into())) }), incarnation: Some(proto::publication_target::Incarnation::of(None)),
        };
        let part = client.request(proto::AdmitPublicationPartRequest {
            target: Some(target.clone()), part_name: Bytes::from_static(b"global"),
            cell: Some(proto::PublicationCell { location: Some(proto::publication_cell::Location::Home(proto::Empty {})) }),
            part: Some(proto::PublicationPart { mutations: write(1).mutations, ..Default::default() }),
            replaces: Some(proto::admit_publication_part_request::Replaces::of(None)), lease_until_micros: Some(STAGED_UNTIL_MICROS), ..Default::default()
        });
        let staged = client.client.admit_publication_part(part).await.unwrap().into_inner();
        let publication = client.request(proto::PublishRequest { target: Some(target), manifest: staged.manifest, within: Some(proto::HistoryWindow::open()), ..Default::default() });
        let Some(submit_reply::Outcome::Applied(first)) = client.client.publish(publication).await.unwrap().into_inner().outcome
            else { panic!("published global edit") };
        let submit_reply::Outcome::Applied(second) = send(&mut client, write(2)).await else { panic!("second global edit") };
        let first = first.cut.unwrap();
        let second = second.cut.unwrap();
        let record = |name: &[u8]| rtdb_adapter_api::typed::global_ref_to_wire(&GlobalRef::Named(name.to_vec())).unwrap();
        let request = |at| proto::ReadGlobalGenerationsRequest {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(), writer_epoch: Some(epoch),
            at, records: vec![record(key), record(b"absent")],
        };
        let exact = client.request(request(first.position));
        let old = client.client.read_global_generations(exact).await.unwrap().into_inner();
        assert_eq!(old.cut, Some(first.clone()));
        assert_eq!(old.entries[0].generation, first.position);
        assert_eq!(old.entries[1].generation, None);
        assert!(old.evidence.as_ref().is_some_and(|evidence| evidence.frame.is_some()));

        let head = client.request(request(None));
        let current = client.client.read_global_generations(head).await.unwrap().into_inner();
        assert_eq!(current.cut, Some(second.clone()));
        assert_eq!(current.entries[0].generation, second.position);
        assert_eq!(old.incarnation, current.incarnation);
        running.stop().await;
    }

    /// Each count owns the connection fenced by its answer window. The
    /// publication channel remains available across the writes and retries.
    async fn publication_count(server: &FlightServer, at: Option<u64>) -> u64 {
        let mut reader = Data::connect(server, Some("rtdb:secret")).await;
        count(&mut reader, at).await
    }

    #[tokio::test]
    async fn both_publication_verbs_commit_keyed_layout_and_program_head_at_one_cut() {
        use std::sync::atomic::{AtomicI64, Ordering};
        use proto::reaction_edit::{Edit, Enroll, EnrollKeyed, Repartition, enroll::Members};
        use rtdb_cell_due::due_runner::CellDueReporter;
        use rtdb_store::register::Pool;

        let running = start().await;
        let time = Arc::new(AtomicI64::new(100));
        let cell = HostedCell::new(Arc::new({
            let time = Arc::clone(&time);
            move || Timestamp(time.fetch_add(20, Ordering::SeqCst))
        }));
        let registers = crate::fixtures::cell::registers();
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(registers.deadlines().clone());
            ports.due_reporter = Some(CellDueReporter::new(registers.clone(), rtdb_store::register::Cell::new("cell"), Pool::new("pool"), "reaction-test"));
        })).with_scoped_heads();
        logs.create(DATABASE).await.unwrap();
        let seat = Seat::new(logs.writer(DATABASE, 1).await.unwrap());
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().adapter_writer(&tokio_util::sync::CancellationToken::new()).await.unwrap().epoch;
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit,
        ).await.unwrap();

        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let database_id: Bytes = DATABASE.as_bytes().to_vec().into();
        let id: Bytes = Uuid::from_u128(74).as_bytes().to_vec().into();
        let reaction = |edit| proto::mutation::Op::Reaction(proto::ReactionEdit { edit: Some(edit) });
        let define = proto::mutation::Op::Define(rtdb_adapter_api::typed::definition_to_wire(&definition(), None));
        let enroll = reaction(Edit::EnrollKeyed(EnrollKeyed {
            enrollment: Some(Enroll { id: id.clone(), table: Some(table()), members: Some(Members::EveryPlace(proto::Empty {})), range: None }),
            key: Some(proto::ChangeKeySelector { by: Some(proto::change_key_selector::By::RowId(proto::Empty {})) }),
            lane_count: Some(1),
        }));
        assert!(matches!(send(&mut client, submit(1, vec![define, enroll], vec![])).await, submit_reply::Outcome::Applied(_)));

        let lookup = || proto::LookupReactionLayoutRequest {
            database: "tenant".into(), database_id: database_id.clone(), id: id.clone(), writer_epoch: Some(epoch),
        };
        let request = client.request(lookup());
        let initial = client.client.lookup_reaction_layout(request).await.unwrap().into_inner();
        assert_eq!(initial.lane_count, Some(1));
        assert_eq!(initial.layout_generation, initial.cut.as_ref().and_then(|cut| cut.position));
        assert_eq!(publication_count(&running.server, None).await, 0);

        let target = |retry| proto::PublicationTarget {
            database: "tenant".into(), database_id: database_id.clone(), bound: Some(proto::publication_target::Bound::WriterEpoch(epoch)),
            publication_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![retry; 16].into())) }), incarnation: Some(proto::publication_target::Incarnation::of(None)),
        };
        let stage = |retry, part| proto::AdmitPublicationPartRequest {
            target: Some(target(retry)), part_name: Bytes::from_static(b"program"),
            cell: Some(proto::PublicationCell { location: Some(proto::publication_cell::Location::Home(proto::Empty {})) }),
            part: Some(part), replaces: Some(proto::admit_publication_part_request::Replaces::of(None)), lease_until_micros: Some(STAGED_UNTIL_MICROS), ..Default::default()
        };
        let program = |retry, name, witness| {
            let new = Row { units: Default::default(), ..row(name, b"") };
            let write = puts(retry, &[new]);
            proto::PublicationPart {
                guards: vec![proto::Guard { guard: Some(proto::guard::Guard::Witnessed(witness)), ..Default::default() }],
                conditions: 1,
                mutations: write.mutations, rows: write.rows, ..Default::default()
            }
        };
        let repartition = |expected_generation, lane_count| proto::Mutation {
            op: Some(reaction(Edit::Repartition(Repartition { id: id.clone(), expected_generation, lane_count: Some(lane_count) }))),
            bound_debits: Vec::new(),
        };

        let request = client.request(stage(2, program(2, b"stale-program", initial.witness.clone())));
        let stale = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let mut first = program(3, b"unary-program", initial.witness.clone());
        first.mutations.push(repartition(initial.layout_generation, 2));
        let request = client.request(stage(3, first));
        let first = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let request = client.request(lookup());
        let before = client.client.lookup_reaction_layout(request).await.unwrap().into_inner();
        assert_eq!(before.layout_generation, initial.layout_generation);
        assert_eq!(publication_count(&running.server, None).await, 0);
        let publish = proto::PublishRequest {
            target: Some(target(3)), manifest: first.manifest, within: Some(proto::HistoryWindow::open()),
            require_keeper_quorum: true, ..Default::default()
        };
        let request = client.request(publish.clone());
        let Some(submit_reply::Outcome::Applied(applied)) = client.client.publish(request).await.unwrap().into_inner().outcome else {
            panic!("expected an applied unary publication");
        };
        assert!(!applied.commit.unwrap().held.is_empty());
        let unary_cut = applied.cut.unwrap();
        let request = client.request(publish);
        assert!(matches!(client.client.publish(request).await.unwrap().into_inner().outcome,
            Some(submit_reply::Outcome::Applied(applied)) if applied.cut.as_ref() == Some(&unary_cut)));
        let request = client.request(lookup());
        let second = client.client.lookup_reaction_layout(request).await.unwrap().into_inner();
        assert_eq!(second.layout_generation, unary_cut.position);
        assert_eq!(second.lane_count, Some(2));
        assert_eq!(publication_count(&running.server, unary_cut.position).await, 1);

        let request = client.request(proto::PublishRequest { target: Some(target(2)), manifest: stale.manifest, within: Some(proto::HistoryWindow::open()), ..Default::default() });
        let reply = client.client.publish(request).await.unwrap().into_inner();
        assert!(matches!(reply.outcome, Some(submit_reply::Outcome::Refusal(refused))
            if matches!(&refused.reason, Some(Reason::AssertFailed(failed)) if failed.guard_index == Some(0))));
        assert_eq!(publication_count(&running.server, None).await, 1);

        let request = client.request(stage(4, program(4, b"paged-program", second.witness)));
        let staged = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let request = client.request(lookup());
        let before = client.client.lookup_reaction_layout(request).await.unwrap().into_inner();
        assert_eq!(before.layout_generation, second.layout_generation);
        assert_eq!(publication_count(&running.server, None).await, 1);
        let publish = proto::PublishRequest {
            target: Some(target(4)), manifest: staged.manifest,
            terminal: Some(proto::PublicationPart { mutations: vec![repartition(second.layout_generation, 4)], ..Default::default() }),
            within: Some(proto::HistoryWindow::open()), ..Default::default()
        };
        let request = client.request(publish.clone());
        let mut pages = client.client.publish_pages(request).await.unwrap().into_inner();
        let reply = pages.message().await.unwrap().unwrap();
        assert!(pages.message().await.unwrap().is_none());
        let commitment = reply.commitment.unwrap();
        rtdb_adapter_api::evidence::publication::check_request(&commitment, &publish).unwrap();
        let decoded = rtdb_adapter_api::evidence::publication::open(&commitment, reply.payload).unwrap();
        let Some(submit_reply::Outcome::Applied(applied)) = decoded.outcome else { panic!("expected an applied paged publication"); };
        let paged_cut = applied.cut.unwrap();
        let request = client.request(lookup());
        let current = client.client.lookup_reaction_layout(request).await.unwrap().into_inner();
        assert_eq!(current.layout_generation, paged_cut.position);
        assert_eq!(current.lane_count, Some(4));
        assert_eq!(publication_count(&running.server, paged_cut.position).await, 2);
        let mut next = program(5, b"joined-program", current.witness.clone());
        next.mutations.push(repartition(current.layout_generation, 8));
        let request = client.request(stage(5, next));
        client.client.admit_publication_part(request).await.unwrap();
        let other = proto::AdmitPublicationPartRequest {
            part_name: Bytes::from_static(b"second"),
            ..stage(5, proto::PublicationPart {
                mutations: vec![repartition(current.layout_generation, 1)],
                ..Default::default()
            })
        };
        let request = client.request(other.clone());
        let competing = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let request = client.request(proto::PublishRequest {
            target: Some(target(5)), manifest: competing.manifest, within: Some(proto::HistoryWindow::open()), ..Default::default()
        });
        let error = client.client.publish(request).await.unwrap_err();
        let refusal = decode_status_refusal(&error).unwrap();
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        assert!(matches!(refusal.reason, Some(Reason::InvalidRequest(_))));
        let request = client.request(lookup());
        let unchanged = client.client.lookup_reaction_layout(request).await.unwrap().into_inner();
        assert_eq!(unchanged.layout_generation, current.layout_generation);
        assert_eq!(publication_count(&running.server, None).await, 2);

        let request = client.request(proto::AdmitPublicationPartRequest {
            replaces: Some(proto::admit_publication_part_request::Replaces::of(Some(competing.part_digest))),
            part: Some(proto::PublicationPart::default()),
            ..other
        });
        let repaired = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let request = client.request(proto::PublishRequest {
            target: Some(target(5)), manifest: repaired.manifest, within: Some(proto::HistoryWindow::open()), ..Default::default()
        });
        let Some(submit_reply::Outcome::Applied(applied)) = client.client.publish(request).await.unwrap().into_inner().outcome else {
            panic!("expected the repaired publication to apply");
        };
        let repaired_cut = applied.cut.unwrap();
        let request = client.request(lookup());
        let after = client.client.lookup_reaction_layout(request).await.unwrap().into_inner();
        assert_eq!(after.layout_generation, repaired_cut.position);
        assert_eq!(after.lane_count, Some(8));
        assert_eq!(publication_count(&running.server, repaired_cut.position).await, 3);
        running.stop().await;
    }

    #[tokio::test]
    async fn staged_publication_stays_invisible_and_retries_publish_and_abandon_over_grpc() {
        use std::{num::{NonZeroU32, NonZeroU64}, sync::atomic::{AtomicI64, Ordering}};
        use rtdb_typed::reservation::{ChargingLimits, StockLimit};

        let running = start_with_recorded_policy(true).await;
        let time = Arc::new(AtomicI64::new(10));
        let cell = HostedCell::new(Arc::new({
            let time = Arc::clone(&time);
            move || Timestamp(time.load(Ordering::SeqCst))
        }));
        cell.create(DATABASE).await;
        let registers = crate::fixtures::cell::registers();
        let stock = StockLimit { count: NonZeroU32::new(2).unwrap(), lease_micros: NonZeroU64::new(100_000).unwrap() };
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(registers.deadlines().clone());
            ports.census_fence_reader = Some(Arc::new(registers.control_records()));
            ports.reservation_policy = rtdb_writer::ReservationPolicy::Fixed(Some(ChargingLimits {
                attempt_lease_micros: stock.lease_micros, stock,
            }));
        }));
        let seat = Seat::new(logs.writer(DATABASE, 1).await.unwrap());
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().adapter_writer(&tokio_util::sync::CancellationToken::new()).await.unwrap().epoch;
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit,
        ).await.unwrap();

        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let define = proto::mutation::Op::Define(rtdb_adapter_api::typed::definition_to_wire(&definition(), None));
        let submit_reply::Outcome::Applied(_) = send(&mut client, submit(1, vec![define], vec![])).await else {
            panic!("table definition failed");
        };
        let target = |key| proto::PublicationTarget {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(),
            bound: Some(proto::publication_target::Bound::WriterEpoch(epoch)), publication_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![key; 16].into())) }),
            incarnation: Some(proto::publication_target::Incarnation::of(None)),
        };
        let stage = |publication, name: &'static [u8], row: Row| proto::AdmitPublicationPartRequest {
            target: Some(target(publication)),
            cell: Some(proto::PublicationCell { location: Some(proto::publication_cell::Location::Home(proto::Empty {})) }),
            part_name: Bytes::from_static(name),
            replaces: Some(proto::admit_publication_part_request::Replaces::of(None)),
            lease_until_micros: Some(STAGED_UNTIL_MICROS),
            part: Some(proto::PublicationPart {
                mutations: vec![proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::Put(proto::Put {
                    table: Some(table()), row: Some(0), terms: vec![], generation_units: vec![],
                })) }],
                rows: vec![proto::TableRows { table: Some(table()), arrow_ipc: typed_rows::encode(&definition(), &[row], None).unwrap() }],
                ..Default::default()
            }),
        };
        let unprotected = |id| Row { units: Default::default(), ..row(id, b"") };
        let protected = client.request(stage(2, b"protected", row(b"p", PRIVATE_UNIT)));
        let mut manifest = client.client.admit_publication_part(protected).await.unwrap().into_inner().manifest;
        for name in [b"a", b"b"] {
            let request = client.request(stage(2, name, unprotected(name)));
            let staged = client.client.admit_publication_part(request).await.unwrap().into_inner();
            assert_ne!(manifest, staged.manifest);
            manifest = staged.manifest;
        }
        assert_eq!(publication_count(&running.server, None).await, 0);

        use rtdb_wire::admission::v1::ClientAdmissionTag;
        let publish = proto::PublishRequest {
            target: Some(target(2)), manifest,
            client_admission_tag: Some(ClientAdmissionTag { version: 1, payload: vec![0xff, 0, 3] }),
            within: Some(proto::HistoryWindow::open()), ..Default::default()
        };
        let invalid = client.request(proto::PublishRequest {
            client_admission_tag: Some(ClientAdmissionTag { version: 2, payload: vec![1] }), ..publish.clone()
        });
        let status = client.client.publish(invalid).await.unwrap_err();
        let refusal = decode_status_refusal(&status).unwrap();
        assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied);
        assert!(matches!(refusal.reason, Some(Reason::ClientAdmissionTagInvalid(_))));
        let wrong = client.request(proto::PublishRequest { manifest: vec![0; 32].into(), ..publish.clone() });
        let failed = client.client.publish(wrong).await.unwrap_err();
        assert!(matches!(decode_status_refusal(&failed).unwrap().reason,
            Some(Reason::PublicationMoved(moved)) if moved.cause == proto::refusal::publication_moved::Cause::Manifest as i32));
        assert_eq!(publication_count(&running.server, None).await, 0);
        let mut cuts = Vec::new();
        for _ in 0..2 {
            let request = client.request(publish.clone());
            let reply = client.client.publish(request).await.unwrap().into_inner();
            let applied = match reply.outcome {
                Some(submit_reply::Outcome::Applied(applied)) => applied,
                other => panic!("expected an applied publication: {other:?}"),
            };
            cuts.push(applied.cut.unwrap());
        }
        assert_eq!(cuts[0], cuts[1]);
        let commit_version = cuts[0].position.unwrap();
        let read = proto::ReadRequest {
            database: "tenant".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(DATABASE.as_bytes().to_vec().into())),
            selector: Some(proto::read_request::Selector::At(commit_version)),
            queries: vec![proto::Query {
                predicate: Some(proto::Predicate { table: Some(table()), places: vec![Bytes::from_static(PLACE)], ..Default::default() }),
                shape: Some(proto::query::Shape::Rows(proto::query::Rows {
                    project: Some(proto::Projection { projection: Some(proto::projection::Projection::All(proto::Empty {})) }),
                    ..Default::default()
                })),
                staged: None,
                section_after: None,
            }],
            ..Default::default()
        };
        let mut reader = Data::connect(&running.server, Some("rtdb:secret")).await;
        let read_reply::Outcome::Page(page) = reader.read_outcome(read).await else { panic!("expected a read page") };
        drop(reader);
        let decoded = rtdb_adapter_api::typed::answer(&definition(), &page.answers[0]).unwrap();
        let rtdb_typed::query::Answer::Rows { rows, .. } = decoded.answer else { panic!("expected committed rows") };
        assert_eq!(rows.len(), 3);
        for (_, origin) in rows {
            assert_eq!(origin, rtdb_typed::read::AdapterOrigin::Committed { database: None, position: commit_version });
        }

        let changed_tag = proto::PublishRequest {
            client_admission_tag: Some(ClientAdmissionTag { version: 1, payload: vec![0xff, 0, 4] }), ..publish.clone()
        };
        let request = client.request(changed_tag.clone());
        let refused = client.client.publish(request).await.unwrap().into_inner();
        let Some(submit_reply::Outcome::Refusal(refusal)) = &refused.outcome else {
            panic!("the changed admission tag must be refused: {refused:?}");
        };
        assert!(matches!(refusal.reason, Some(Reason::KeyConflict(_))), "{refusal:?}");
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);

        let request = client.request(changed_tag.clone());
        let mut pages = client.client.publish_pages(request).await.unwrap().into_inner();
        let page = pages.message().await.unwrap().unwrap();
        let commitment = page.commitment.unwrap();
        rtdb_adapter_api::evidence::publication::check_request(&commitment, &changed_tag).unwrap();
        let paged = rtdb_adapter_api::evidence::publication::open(&commitment, page.payload).unwrap();
        assert_eq!(paged, refused);
        assert!(pages.message().await.unwrap().is_none());

        let manifest = publish.manifest.clone();
        let request = client.request(publish.clone());
        let mut pages = client.client.publish_pages(request).await.unwrap().into_inner();
        let first = pages.message().await.unwrap().unwrap();
        let commitment = first.commitment.unwrap();
        assert_eq!(first.offset, 0);
        assert_eq!(commitment.manifest, manifest);
        rtdb_adapter_api::evidence::publication::check_request(&commitment, &publish).unwrap();
        let reply = rtdb_adapter_api::evidence::publication::open(&commitment, first.payload).unwrap();
        assert!(matches!(reply.outcome, Some(submit_reply::Outcome::Applied(applied))
            if applied.cut.as_ref() == Some(&cuts[0])));
        assert!(pages.message().await.unwrap().is_none());

        let request = client.request(stage(3, b"c", unprotected(b"c")));
        let staged = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let publish = client.request(proto::PublishRequest {
            target: Some(target(3)),
            manifest: staged.manifest.clone(),
            terminal: Some(proto::PublicationPart { mutations: erase(3, &[PRIVATE_UNIT]).mutations, ..Default::default() }),
            within: Some(proto::HistoryWindow::open()), ..Default::default()
        });
        let status = client.client.publish(publish).await.unwrap_err();
        let refusal = decode_status_refusal(&status).unwrap();
        assert!(matches!(&refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == "publication-erase"));
        assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied);
        assert_eq!(publication_count(&running.server, Some(commit_version)).await, 3);
        assert_eq!(publication_count(&running.server, None).await, 3);
        let request = client.request(proto::AbandonRequest { target: Some(target(3)), manifest: staged.manifest });
        assert!(client.client.abandon(request).await.unwrap().into_inner().released_bytes > 0);

        let request = client.request(stage(4, b"d", unprotected(b"d")));
        let held = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let abandon = proto::AbandonRequest { target: Some(target(4)), manifest: held.manifest };
        let request = client.request(abandon.clone());
        let released = client.client.abandon(request).await.unwrap().into_inner();
        let request = client.request(abandon);
        assert!(released.released_bytes > 0);
        assert_eq!(client.client.abandon(request).await.unwrap().into_inner(), released);
        assert_eq!(publication_count(&running.server, None).await, 3);

        let mut guarded = stage(5, b"e", unprotected(b"e"));
        guarded.part.as_mut().unwrap().conditions = 1;
        guarded.part.as_mut().unwrap().guards = vec![proto::Guard {
            guard: Some(proto::guard::Guard::Absent(proto::Predicate {
                table: Some(table()), places: vec![Bytes::from_static(PLACE)], ..Default::default()
            })), ..Default::default()
        }];
        let request = client.request(guarded);
        let staged = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let offered = proto::PublishRequest {
            target: Some(target(5)), manifest: staged.manifest,
            reserve_dedicated_turn_before_micros: Some(200_000),
            within: Some(proto::HistoryWindow::open()), ..Default::default()
        };
        let request = client.request(offered);
        let reply = client.client.publish(request).await.unwrap().into_inner();
        let Some(submit_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::AssertFailed(failed)), .. })) = reply.outcome else {
            panic!("the first publish conflicts on its staged guard");
        };
        let grant = failed.dedicated_turn.unwrap();
        assert!(grant.lease_micros > 0);
        assert_eq!(publication_count(&running.server, None).await, 3);

        let replacement = proto::AdmitPublicationPartRequest { replaces: Some(proto::admit_publication_part_request::Replaces::of(Some(staged.part_digest))), ..stage(5, b"e", unprotected(b"e")) };
        let request = client.request(replacement);
        let staged = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let ticketed = proto::PublishRequest {
            target: Some(target(5)), manifest: staged.manifest, dedicated_turn: grant.ticket,
            within: Some(proto::HistoryWindow::open()), ..Default::default()
        };
        let request = client.request(ticketed.clone());
        let reply = client.client.publish(request).await.unwrap().into_inner();
        let Some(submit_reply::Outcome::Applied(applied)) = reply.outcome else { panic!("expected an applied publication") };
        let cut = applied.cut.unwrap();
        let frame = applied.frame.unwrap();
        assert_eq!(publication_count(&running.server, None).await, 4);

        assert!(matches!(send(&mut client, puts(6, &[unprotected(b"undone")])).await, submit_reply::Outcome::Applied(_)));
        let cap = cut.time_micros.unwrap();
        time.store(cap + 2_000, Ordering::SeqCst);
        logs.set_time(cap + 2_000);
        seat.maintenance().restore_to(Timestamp(cap)).await.unwrap();
        let head = seat.maintenance().applied_head().await.unwrap();
        let book = head.meta.reservation_register().clone();
        assert_eq!(head.meta.staging_root().charged_bytes(), 0);

        let publish_over = async |client: &mut Data, body: proto::PublishRequest, paged: bool| {
            let request = client.request(body.clone());
            if !paged {
                return client.client.publish(request).await.map(|response| response.into_inner());
            }
            let mut pages = client.client.publish_pages(request).await?.into_inner();
            let page = pages.message().await?.unwrap();
            let commitment = page.commitment.unwrap();
            rtdb_adapter_api::evidence::publication::check_request(&commitment, &body).unwrap();
            assert!(pages.message().await?.is_none());
            Ok(rtdb_adapter_api::evidence::publication::open(&commitment, page.payload).unwrap())
        };
        let vacant = proto::PublishRequest { target: Some(target(7)), ..ticketed.clone() };
        let stale_epoch = |body: &proto::PublishRequest| {
            let mut request = body.clone();
            request.target.as_mut().unwrap().writer_epoch = Some(epoch + 1);
            request
        };
        for paged in [false, true] {
            for retry in [ticketed.clone(), stale_epoch(&ticketed)] {
                let reply = publish_over(&mut client, retry, paged).await.unwrap();
                assert!(matches!(reply.outcome, Some(submit_reply::Outcome::Applied(replayed))
                    if replayed.cut.as_ref() == Some(&cut) && replayed.frame.as_ref() == Some(&frame)));
            }
            let refused = publish_over(&mut client, vacant.clone(), paged).await.unwrap_err();
            let refused = decode_status_refusal(&refused).unwrap();
            assert_eq!(refused.effect(), proto::refusal::Effect::MayHaveApplied);
            assert!(matches!(refused.reason, Some(Reason::Undone(undone)) if undone.cap.as_ref().is_some_and(|cap| cap.position == cut.position)));
            let refused = publish_over(&mut client, stale_epoch(&vacant), paged).await.unwrap_err();
            let refused = decode_status_refusal(&refused).unwrap();
            assert_eq!(refused.effect(), proto::refusal::Effect::MayHaveApplied);
            assert!(matches!(refused.reason, Some(Reason::Fenced(fenced)) if fenced.epoch == Some(epoch)));
        }
        assert_eq!(publication_count(&running.server, None).await, 4);
        let after = seat.maintenance().applied_head().await.unwrap();
        assert_eq!(after.cut(), head.cut());
        assert_eq!(after.meta.reservation_register(), &book);
        assert_eq!(after.meta.staging_root().charged_bytes(), 0);

        crate::fixtures::suspension::restrict_to_erasure(seat.maintenance()).await;
        for paged in [false, true] {
            let refused = publish_over(&mut client, ticketed.clone(), paged).await.unwrap_err();
            let refused = decode_status_refusal(&refused).unwrap();
            assert_eq!(refused.effect(), proto::refusal::Effect::MayHaveApplied);
            assert!(matches!(refused.reason, Some(Reason::Suspended(_))));
        }
        running.stop().await;
    }

    #[tokio::test]
    async fn stamped_submit_publish_and_erase_answer_the_admitted_cut_and_mask() {
        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().adapter_writer(&tokio_util::sync::CancellationToken::new()).await.unwrap().epoch;
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit,
        ).await.unwrap();

        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let home = rtdb_value::unit_digest::HOME_UNIT_PREFIX.to_be_bytes();
        let erased_unit = [home.as_slice(), b"erased"].concat();
        let kept_unit = [home.as_slice(), b"kept"].concat();
        let submit_reply::Outcome::Applied(written) = send(&mut client, proto::SubmitRequest {
            custody_edep: Some(11), ..define_and_put(1, &[row(b"a", &erased_unit)])
        }).await else { panic!("stamped Submit must apply"); };
        let written = written.cut.unwrap().position.unwrap();
        assert_eq!(count_with_edep(&mut client, Some(written)).await, (1, Some(observed(11))));

        let target = proto::PublicationTarget {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(),
            bound: Some(proto::publication_target::Bound::WriterEpoch(epoch)), publication_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![7; 16].into())) }), incarnation: Some(proto::publication_target::Incarnation::of(None)),
        };
        let definitions = definition();
        let data = typed_rows::encode(&definitions, &[row(b"b", &kept_unit)], None).unwrap();
        let request = client.request(proto::AdmitPublicationPartRequest {
            target: Some(target.clone()), part_name: Bytes::from_static(b"put"),
            cell: Some(proto::PublicationCell { location: Some(proto::publication_cell::Location::Home(proto::Empty {})) }),
            part: Some(proto::PublicationPart {
                mutations: vec![proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::Put(proto::Put {
                    table: Some(table()), row: Some(0), terms: vec![], generation_units: vec![],
                })) }],
                rows: vec![proto::TableRows { table: Some(table()), arrow_ipc: data }], ..Default::default()
            }),
            replaces: Some(proto::admit_publication_part_request::Replaces::of(None)), lease_until_micros: Some(STAGED_UNTIL_MICROS), ..Default::default()
        });
        let staged = client.client.admit_publication_part(request).await.unwrap().into_inner();
        let publish = proto::PublishRequest { target: Some(target), manifest: staged.manifest, custody_edep: Some(41), within: Some(proto::HistoryWindow::open()), ..Default::default() };
        let request = client.request(publish.clone());
        let Some(submit_reply::Outcome::Applied(published)) = client.client.publish(request).await.unwrap().into_inner().outcome
            else { panic!("stamped Publish must apply"); };
        let published = published.cut.unwrap().position.unwrap();
        assert_eq!(count_with_edep(&mut client, Some(written)).await, (1, Some(observed(11))));
        assert_eq!(count_with_edep(&mut client, Some(published)).await, (2, Some(observed(41))));

        let request = client.request(publish.clone());
        let Some(submit_reply::Outcome::Applied(replayed)) = client.client.publish(request).await.unwrap().into_inner().outcome
            else { panic!("a stamped Publish retry must answer"); };
        assert_eq!(replayed.cut.unwrap().position.unwrap(), published);
        let request = client.request(proto::PublishRequest { custody_edep: Some(42), ..publish });
        let conflict = client.client.publish(request).await.unwrap().into_inner().outcome;
        assert!(matches!(conflict, Some(submit_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::KeyConflict(_)), .. }))));

        let mut writer = Data::connect(&running.server, Some("writer:secret")).await;
        let request = writer.request(futures::stream::iter([proto::SubmitRequest {
            database: "tenant".into(), ..erase(2, &[&erased_unit])
        }]));
        let status = writer.client.submit(request).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(count_with_edep(&mut client, Some(published)).await, (2, Some(observed(41))));

        cell.pass_writes();
        let submit_reply::Outcome::Applied(erased) = send(&mut client, proto::SubmitRequest {
            custody_edep: Some(90), ..erase(2, &[&erased_unit])
        }).await else { panic!("stamped erase must apply"); };
        let erased = erased.cut.unwrap().position.unwrap();
        assert_eq!(count_with_edep(&mut client, Some(written)).await, (0, Some(observed(90))));
        assert_eq!(count_with_edep(&mut client, Some(erased)).await, (1, Some(observed(90))));

        let point = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(table()), places: vec![Bytes::from_static(PLACE)],
                filter: Some(proto::Filter {
                    filter: Some(proto::filter::Filter::Compare(proto::filter::Compare {
                        column: Some(proto::Column { column: Some(proto::column::Column::Id(proto::Empty {})) }),
                        op: Some(proto::CompareOp::Eq.into()),
                        value: Some(rtdb_adapter_api::typed::value_to_wire(&Value::Id(b"a".to_vec()))),
                    })),
                }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::PrimaryRows(proto::query::PrimaryRows { limit: 1, ..Default::default() })),
            ..Default::default()
        };
        let read = |queries| proto::ReadRequest {
            database: "tenant".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(DATABASE.as_bytes().to_vec().into())),
            selector: Some(proto::read_request::Selector::At(written)),
            queries, ..Default::default()
        };
        let read_reply::Outcome::Page(empty) = client.read_outcome(read(vec![point])).await else {
            panic!("masked key must answer its point read");
        };
        assert_eq!(empty.edep_evidence, Some(observed(90)));
        let decoded = rtdb_adapter_api::typed::answer(&definition(), &empty.answers[0]).unwrap();
        let rtdb_typed::query::Answer::Rows { rows, .. } = decoded.answer else {
            panic!("expected point rows");
        };
        assert!(rows.is_empty());

        let query = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "missing".into() }),
                places: vec![Bytes::from_static(PLACE)],
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            ..Default::default()
        };
        let reply = client.read_outcome(read(vec![query])).await;
        let read_reply::Outcome::Refusal(refused) = reply else { panic!("unknown table") };
        assert!(matches!(refused.reason, Some(Reason::UnknownTable(_))));
        assert_eq!(refused.edep_evidence, Some(observed(90)));

        let census = proto::PlaceCensusRequest {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(),
            writer_epoch: Some(epoch), table: Some(table()), limit: 1, start: Some(proto::place_census_request::Start::At(written)),
            ..Default::default()
        };
        let request = client.request(census.clone());
        let page = client.client.place_census(request).await.unwrap().into_inner();
        assert_eq!(page.edep_evidence, Some(observed(90)));
        let bad = client.request(proto::PlaceCensusRequest {
            table: Some(proto::Table { schema: "app".into(), name: "missing".into() }), ..census
        });
        let status = client.client.place_census(bad).await.unwrap_err();
        let refused = super::decode_status_refusal(&status).unwrap();
        assert!(matches!(refused.reason, Some(Reason::UnknownTable(_))));
        assert_eq!(refused.edep_evidence, Some(observed(90)));
        running.stop().await;
    }

    #[tokio::test]
    async fn a_typed_erase_by_unit_over_grpc_masks_exactly_the_unit_rows_at_every_cut_and_reports_its_purge() {
        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(),
            Arc::clone(&serving),
            AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 },
            permit,
        ).await.unwrap();

        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let written = match send(&mut client, define_and_put(1, &[row(b"a", ERASED_UNIT), row(b"b", ERASED_UNIT), row(b"c", KEPT_UNIT)])).await {
            submit_reply::Outcome::Applied(applied) => applied.cut.unwrap().position.unwrap(),
            other => panic!("the definition and puts apply: {other:?}"),
        };
        assert_eq!(count(&mut client, None).await, 3);

        cell.pass_writes();
        let (erased_at, erasure) = match send(&mut client, erase(2, &[ERASED_UNIT])).await {
            submit_reply::Outcome::Applied(applied) => {
                let [erasure] = applied.erasures.as_slice() else { panic!("one erasure id per erase: {applied:?}") };
                (applied.cut.unwrap().position.unwrap(), erasure.clone())
            }
            other => panic!("an erase by unit applies: {other:?}"),
        };
        assert!(erased_at > written);

        for at in [Some(written), Some(erased_at), None] {
            assert_eq!(count(&mut client, at).await, 1, "only the kept unit's row reads at {at:?}");
        }
        let recorded = crate::fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, erased_at).await;
        // The receipt is a line that never goes back once it is decided (`RTDB.System.Sim.settlementWatch`).
        let mut settlement = crate::storage_law::SettlementWatch::default();
        let mut observe = |state: &erase_status_reply::Outcome| {
            let verdict = match state {
                erase_status_reply::Outcome::Pending(_) => logkeeper_contract::Verdict::Pending,
                erase_status_reply::Outcome::Purged(_) => logkeeper_contract::Verdict::Decided("purged"),
                other => panic!("a recorded erase is pending or purged: {other:?}"),
            };
            settlement.observe("purge receipt", verdict).unwrap_or_else(|violation| panic!("{violation}"));
        };
        let accepted = status(&mut client, &erasure).await;
        observe(&accepted);
        match accepted {
            erase_status_reply::Outcome::Pending(pending) => {
                assert_eq!(pending.erased.map(|cut| (cut.position, cut.time_micros)), Some((Some(erased_at), Some(recorded.t_e.0))));
                assert_eq!(pending.erase_by_micros, recorded.erase_by.0, "the pending deadline is the one the ledger entry recorded");
            }
            other => panic!("an erase is pending until its erase job covers it: {other:?}"),
        }
        let sibling = Bytes::copy_from_slice(&rtdb_typed::submit::erasure_id(rtdb_value::coord::Version(erased_at), 1));
        assert!(matches!(status(&mut client, &sibling).await,
            erase_status_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::NoDecision(_)), .. })));
        let no_erase = Bytes::copy_from_slice(&rtdb_typed::submit::erasure_id(rtdb_value::coord::Version(written), 0));
        match status(&mut client, &no_erase).await {
            erase_status_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::NoDecision(_)), .. }) => {}
            other => panic!("a batch whose ledger records no erase has no erase status: {other:?}"),
        }

        seat.maintenance().retained_root(None).await.unwrap();
        let outcomes = cell.collector().run_erasures(DATABASE).await.unwrap();
        assert_eq!(outcomes.len(), 1, "{outcomes:?}");
        for outcome in outcomes.values() {
            assert!(outcome.audit == Some(Default::default()), "{outcome:?}");
        }
        let covered = status(&mut client, &erasure).await;
        observe(&covered);
        assert!(matches!(covered, erase_status_reply::Outcome::Pending(_)), "the log still holds the erased rows: {covered:?}");

        running.node.detach_local("tenant".into()).await.unwrap();
        seat.shutdown().await.unwrap();
        cell.settle_erase(DATABASE, erased_at).await;
        let _seat = attach(&running, &cell).await;
        let purged = status(&mut client, &erasure).await;
        observe(&purged);
        match purged.clone() {
            erase_status_reply::Outcome::Purged(receipt) => {
                assert_eq!(receipt.erasure, erasure);
                assert_eq!(receipt.erased.and_then(|cut| cut.position), Some(erased_at));
                assert_eq!(receipt.deadline_micros, recorded.erase_by.0, "the receipt states the deadline the ledger entry recorded");
                let settlement = receipt.durable_settlement.expect("hosted durable settlement");
                assert_eq!(settlement.key_shredded_positions, [erased_at]);
                let [member] = settlement.members.as_slice() else { panic!("expected only the issuer") };
                assert_eq!(member.database_id.as_ref(), DATABASE.as_bytes());
                assert_eq!(member.erase_position, erased_at);
                assert!(matches!(member.discharge,
                    Some(proto::purge_receipt::member_settlement::Discharge::CoveredThrough(through)) if through >= erased_at));
            }
            other => panic!("every review of the erase settled: {other:?}"),
        }
        cell.collector().run_erasures(DATABASE).await.unwrap();
        let again = status(&mut client, &erasure).await;
        observe(&again);
        assert_eq!(again, purged, "a published receipt is the answer from then on");
        settlement.settled().unwrap_or_else(|violation| panic!("{violation}"));
        assert!(matches!(status(&mut client, &sibling).await,
            erase_status_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::NoDecision(_)), .. })));
        for at in [Some(written), None] {
            assert_eq!(count(&mut client, at).await, 1, "the purge keeps the kept unit's row at {at:?}");
        }

        running.stop().await;
    }

    /// A row's key is part of what an erase removes. Its deadline is armed, then ended by the erase, and receipts list both, so the
    /// key passes through the row files, the receipts, the live deadline index and the folded deadline table.
    #[tokio::test]
    async fn no_object_left_after_a_purge_holds_the_key_of_an_erased_row_that_had_a_deadline() {
        const ERASED_KEY: &[u8] = b"kb7Qz-erased.person@example.test";
        const KEPT_KEY: &[u8] = b"wR3xM-staying.person@example.test";

        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit).await.unwrap();
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;

        let mut request = define_and_put(1, &[row(ERASED_KEY, ERASED_UNIT), row(KEPT_KEY, KEPT_UNIT)]);
        request.mutations.extend([ERASED_KEY, KEPT_KEY].map(|id| proto::Mutation {
            op: Some(proto::mutation::Op::RowDeadline(proto::RowDeadlineEdit {
                address: Some(proto::RowDeadlineAddress {
                    table: Some(table()), row_key: rtdb_value::place::row_key(PLACE, id).into(), purpose: "expire".into(),
                }),
                edit: Some(proto::row_deadline_edit::Edit::SetAtMicros(1_000_000)),
            })),
            bound_debits: Vec::new(),
        }));
        assert!(matches!(send(&mut client, request).await, submit_reply::Outcome::Applied(_)));
        seat.maintenance().retained_root(None).await.unwrap();
        assert!(!cell.objects_holding(ERASED_KEY).await.is_empty(), "the search finds a key that is stored");

        cell.pass_writes();
        let submit_reply::Outcome::Applied(applied) = send(&mut client, erase(2, &[ERASED_UNIT])).await
            else { panic!("the erase is recorded") };
        let [cancelled] = applied.cancelled_deadlines.as_slice() else { panic!("the erase ends one deadline: {applied:?}") };
        assert_eq!(cancelled.address.as_ref().unwrap().row_key, rtdb_value::place::row_key(PLACE, ERASED_KEY));
        let [erasure] = applied.erasures.as_slice() else { panic!("one erasure id per erase: {applied:?}") };
        seat.maintenance().retained_root(None).await.unwrap();
        let erased_at = applied.cut.unwrap().position.unwrap();
        running.node.detach_local("tenant".into()).await.unwrap();
        seat.shutdown().await.unwrap();
        cell.settle_erase(DATABASE, erased_at).await;
        let _seat = attach(&running, &cell).await;
        assert!(matches!(status(&mut client, erasure).await, erase_status_reply::Outcome::Purged(_)));

        assert_eq!(cell.objects_holding(ERASED_KEY).await, Default::default());
        assert!(!cell.objects_holding(KEPT_KEY).await.is_empty(), "the purge keeps the other row");
        running.stop().await;
    }

    #[tokio::test]
    async fn database_erase_status_stays_pending_with_coverage_while_a_regional_keyring_lags() {
        use std::{collections::BTreeSet, sync::{Mutex, atomic::{AtomicBool, Ordering}}};
        use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Tag, Versioning};
        use rtdb_erasure::progress::EraseProgressRecords;
        use rtdb_keys::{keyrings::{KeyringRegions, UnitKeyrings}, memory::ManualLeaseClock};
        use rtdb_typed::purge::ErasureState;
        use rtdb_value::coord::Cut;

        struct LaggingRecovery {
            bucket: keyhome::MemoryKeyBucket,
            existing: Mutex<BTreeSet<String>>,
            hold_updates: AtomicBool,
        }

        impl Objects for LaggingRecovery {
            fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
                self.bucket.get(path)
            }

            fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition)
                -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>>
            {
                Box::pin(async move {
                    if self.hold_updates.load(Ordering::SeqCst) {
                        if self.existing.lock().unwrap().contains(path) {
                            return Err(RegisterError::Busy);
                        }
                    } else {
                        self.existing.lock().unwrap().insert(path.to_owned());
                    }
                    self.bucket.put_if(path, bytes, condition).await
                })
            }
        }

        impl Bucket for LaggingRecovery {
            fn name(&self) -> &str { self.bucket.name() }

            fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> {
                self.bucket.versioning()
            }

            fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
                self.bucket.list(prefix)
            }
        }

        let recovery = Arc::new(LaggingRecovery {
            bucket: keyhome::MemoryKeyBucket::new("recovery"),
            existing: Mutex::default(),
            hold_updates: AtomicBool::new(false),
        });
        let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", Arc::new(keyhome::MemoryKeyBucket::new("serving")), recovery.clone(), keyhome::KeyRuntime::host())
            .await.unwrap();
        let lease = Arc::new(ManualLeaseClock::default());
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([41; 32]), rtdb_effects::system::entropy()));
        let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::with_clock(Arc::new(home), kms, lease.clone()));
        let keyrings = Arc::new(UnitKeyrings::with_clock(lineages, lease.clone()));
        let cell = HostedCell::with_keyrings(Arc::new(|| Timestamp(10)), lease, Arc::clone(&keyrings));
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let running = start().await;
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(), serving, AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 }, permit,
        ).await.unwrap();
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        assert!(matches!(send(&mut client, define_and_put(1, &[row(b"old", PRIVATE_UNIT), row(b"keep", OTHER_UNIT)])).await,
            submit_reply::Outcome::Applied(_)));
        seat.maintenance().retained_root(None).await.unwrap();
        cell.pass_writes();
        let submit_reply::Outcome::Applied(applied) = send(&mut client, erase(2, &[PRIVATE_UNIT])).await
            else { panic!("the erase is recorded") };
        let position = applied.cut.unwrap().position.unwrap();
        let erased = Cut::new(*DATABASE.as_bytes(), position);
        seat.maintenance().retained_root(None).await.unwrap();
        let head = seat.handle().applied_head().await.unwrap();

        recovery.hold_updates.store(true, Ordering::SeqCst);
        let collector = cell.collector();
        assert!(collector.run_erasures(DATABASE).await.is_err());
        let progress = EraseProgressRecords::new(cell.store().as_ref(), "test");
        let evidence = progress.evidence(DATABASE, position).await.unwrap();
        let mut lagging = false;
        for &ring in &evidence.keyrings {
            lagging |= keyrings.settle(ring).await.unwrap() == KeyringRegions::Behind;
        }
        assert!(lagging, "the pass actually left a regional copy behind");

        let mut error = collector.run_erasures(DATABASE).await.unwrap_err();
        for _ in 1..evidence.keyrings.len() {
            if error.code == rtdb_erasure::errors::ERASE_RECOVERY_BEHIND { break; }
            error = collector.run_erasures(DATABASE).await.unwrap_err();
        }
        assert_eq!(error.code, rtdb_erasure::errors::ERASE_RECOVERY_BEHIND, "{error}");
        let evidence = progress.evidence(DATABASE, position).await.unwrap();
        assert!(evidence.covered.contains_key(&DATABASE));
        assert!(!evidence.recovery_settled());
        assert!(matches!(seat.handle().erase_status(erased, &head).await.unwrap(),
            ErasureState::Pending { family_masked: true, .. }));

        recovery.hold_updates.store(false, Ordering::SeqCst);
        collector.run_erasures(DATABASE).await.unwrap();
        assert!(progress.evidence(DATABASE, position).await.unwrap().recovery_settled());
        assert!(matches!(seat.handle().erase_status(erased, &head).await.unwrap(),
            ErasureState::Pending { family_masked: true, .. }), "the log still holds the erased row");
        running.node.detach_local("tenant".into()).await.unwrap();
        seat.shutdown().await.unwrap();
        cell.settle_erase(DATABASE, position).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let head = seat.handle().applied_head().await.unwrap();
        assert!(matches!(seat.handle().erase_status(erased, &head).await.unwrap(),
            ErasureState::Purged { erased: purged, .. } if purged.basis == erased));
        running.stop().await;
    }

    /// Unrun. The fork is born after the erase, so its own ledger does not hold it. Asked through the server while its parent serves
    /// nowhere, it answers in the parent's name and sends the signed birth that leads there. A position below its birth without an
    /// erase has no decision.
    #[tokio::test]
    async fn a_fork_tells_an_erase_of_its_parent_with_the_birth_that_leads_there() {
        const FORK: Uuid = Uuid::from_u128(0x5254_4442_464f_524b);

        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let seat = attach(&running, &cell).await;
        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        let submit_reply::Outcome::Applied(written) = send(&mut client, define_and_put(1, &[row(b"a", ERASED_UNIT), row(b"c", KEPT_UNIT)])).await
            else { panic!("the definition and puts apply") };
        let written = written.cut.unwrap().position.unwrap();
        cell.pass_writes();
        let submit_reply::Outcome::Applied(erased) = send(&mut client, erase(2, &[ERASED_UNIT])).await else { panic!("the erase is recorded") };
        let (erased_at, erasure) = (erased.cut.unwrap().position.unwrap(), erased.erasures[0].clone());
        running.node.detach_local("tenant".into()).await.unwrap();
        seat.shutdown().await.unwrap();

        let parent = cell.writer(DATABASE, 1).await;
        parent.retained_root(None).await.unwrap();
        let parked = parent.park_cold().await.unwrap();
        parent.seal_parked(parked).await.unwrap();
        drop(parent);
        let parent = cell.storage().reader_database(DATABASE).await.unwrap();
        parent.load_newest_root().await.unwrap();
        crate::fixtures::lineage::adopt_native_fork(&cell, &parent, FORK, None).await;

        let fork = Seat::new(cell.writer(FORK, 1).await);
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(fork.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted("fork".into(), serving, AttachmentGeneration { database: FORK.into(), writer_epoch: epoch }, permit).await.unwrap();
        let mut ask = async |erasure: Bytes| {
            let request = client.request(proto::EraseStatusRequest {
                database: "fork".into(), database_id: FORK.as_bytes().to_vec().into(), erasure,
                bound: Some(proto::erase_status_request::Bound::AnyEpoch(proto::Empty {})),
            });
            client.client.erase_status(request).await.unwrap().into_inner()
        };

        let reply = ask(erasure).await;
        assert_eq!(reply.database_id.as_ref(), FORK.as_bytes(), "the reply is the fork's");
        let Some(erase_status_reply::Outcome::Pending(pending)) = &reply.outcome else { panic!("the erase is pending: {reply:?}") };
        let issued = pending.erased.as_ref().unwrap();
        assert_eq!((issued.database_id.as_ref(), issued.position), (DATABASE.as_bytes().as_slice(), Some(erased_at)), "the parent issued it");
        assert_eq!(reply.issuer_lineage.len(), 1, "one birth leads to the parent");

        let none = ask(Bytes::copy_from_slice(&rtdb_typed::submit::erasure_id(rtdb_value::coord::Version(written), 0))).await;
        assert!(!matches!(none.outcome, Some(erase_status_reply::Outcome::Pending(_) | erase_status_reply::Outcome::Purged(_))), "{none:?}");
        running.stop().await;
    }

    #[tokio::test]
    async fn while_suspended_an_erase_only_typed_submit_is_recorded_and_a_mixed_or_epoch_bound_one_is_refused_whole() {
        let running = start().await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let fence = {
            let initial = Attachment::new(rtdb_database::serving::HostedDatabase::new(rtdb_database::DatabaseHandle::open(std::sync::Arc::new(cell.writer(DATABASE, 1).await)), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
            let cancellation = tokio_util::sync::CancellationToken::new();
            let bound = initial.placed().adapter_writer(&cancellation).await.unwrap();
            let binding = rtdb_adapter_server::protocol::WriterBinding {
                database: DatabaseId(*DATABASE.as_bytes()),
                db_log: bound.db_log,
                epoch: rtdb_value::coord::WriterEpoch(bound.epoch),
            };
            let request = define_and_put(1, &[row(b"a", ERASED_UNIT), row(b"b", KEPT_UNIT)]);
            let lowered = rtdb_adapter_server::protocol::lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
            let (receipt, _) = initial.placed().adapter_submit(
                bound.epoch, [0; 32], lowered, None, DecisionVisibility::unrestricted(), &cancellation,
            ).await.unwrap();
            receipt.basis.position()
        };
        let suspended_writer = crate::fixtures::suspension::suspended(&cell, DATABASE, 1, fence).await;
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(rtdb_database::DatabaseHandle::open(std::sync::Arc::new(suspended_writer)), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let epoch = serving.placed().local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_attachment_open().unwrap().unwrap();
        running.node.attach_hosted(
            "tenant".into(),
            Arc::clone(&serving),
            AttachmentGeneration { database: DATABASE.into(), writer_epoch: epoch },
            permit,
        ).await.unwrap();

        let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
        match submit_at(&mut client, erase(9, &[ERASED_UNIT]), Some(epoch)).await {
            submit_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::Suspended(suspended)), .. }) => {
                assert_eq!(suspended.scope.and_then(|scope| scope.r#ref).map(|reference| reference.writer_epoch), Some(1));
                assert_eq!(suspended.fence_cut.and_then(|cut| cut.position), Some(fence));
            }
            other => panic!("an erase the suspended serving epoch sends is its output, and is refused: {other:?}"),
        }
        assert_eq!(count(&mut client, None).await, 2, "the refused erase never reached the writer: both rows still read");

        // An erase beside a write is a write: refused whole while suspended, and nothing of it reaches the writer.
        let mut mixed = erase(10, &[ERASED_UNIT]);
        mixed.mutations.push(proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::DeleteRow(proto::Delete { row: Some(proto::RowId {
            table: Some(table()), id: b"b".to_vec().into(), place: PLACE.to_vec().into(),
        }), units: Vec::new() })) });
        match send(&mut client, mixed).await {
            submit_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::Suspended(suspended)), .. }) => {
                assert_eq!(suspended.fence_cut.and_then(|cut| cut.position), Some(fence));
            }
            other => panic!("an erase beside a delete is a write, refused while suspended: {other:?}"),
        }
        assert_eq!(count(&mut client, None).await, 2, "the refused mixed submit never reached the writer: both rows still read");

        // Erasure stays recordable on a suspended database: an erase-only submit naming no writer epoch is recorded.
        cell.pass_writes();
        let erased_at = match send(&mut client, erase(11, &[ERASED_UNIT])).await {
            submit_reply::Outcome::Applied(applied) => {
                assert_eq!(applied.erasures.len(), 1, "one erasure id per erase: {applied:?}");
                applied.cut.unwrap().position.unwrap()
            }
            other => panic!("an erase-only submit is recorded while suspended: {other:?}"),
        };
        assert!(erased_at > fence, "the erase moves the head past the fence");
        for at in [Some(fence), Some(erased_at), None] {
            assert_eq!(count(&mut client, at).await, 1, "the row written before the suspension reads as erased at {at:?}");
        }

        // A submit with no primary mutation whose alternative erases only is erasure too: the writer classifies it by
        // the one function pool ingress wakes a parked suspended database by, so it is recorded while suspended.
        let present = proto::Guard { guard: Some(proto::guard::Guard::Absent(proto::Predicate {
            table: Some(table()), places: vec![Bytes::from_static(PLACE)], ..Default::default()
        })), answer_recipe: Default::default() };
        let alternative = proto::SubmitRequest {
            mutations: Vec::new(),
            alternative: Some(proto::Alternative {
                condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![present] })),
                on_false: erase(12, &[KEPT_UNIT]).mutations,
            }),
            ..erase(12, &[KEPT_UNIT])
        };
        cell.pass_writes();
        let alternative_at = match send(&mut client, alternative).await {
            submit_reply::Outcome::Applied(applied) => {
                assert!(applied.took_alternative, "the kept row is present, so the alternative erases: {applied:?}");
                assert_eq!(applied.erasures.len(), 1, "one erasure id for the alternative's erase: {applied:?}");
                applied.cut.unwrap().position.unwrap()
            }
            other => panic!("an erase-only alternative with no primary mutation is recorded while suspended: {other:?}"),
        };
        assert!(alternative_at > erased_at, "the alternative's erase moves the head");
        assert_eq!(count(&mut client, None).await, 0, "the kept row reads as erased");
        running.stop().await;
    }
}

#[tokio::test]
async fn every_data_rpc_refuses_a_request_without_an_egress_fence() {
    use rtdb_adapter_server::data::service::DataService;
    use tonic::{body::Body, server::NamedService};
    use tower::Service;

    let running = Running::start(None, FlightTransport::default()).await;
    let mut service = DataService::new(running.node.serving_catalog(), running.node.monotonic(), Arc::clone(running.node.clock()), DataRoutes::Catalog, None, std::time::Duration::from_secs(300));
    let contract = include_str!("../../../../proto/rtdb.data.v1.proto");
    let methods: Vec<_> = contract.lines()
        .filter_map(|line| line.trim_start().strip_prefix("rpc "))
        .map(|rpc| rpc.split_once('(').unwrap().0)
        .collect();
    assert!(!methods.is_empty());
    for method in methods {
        let request = http::Request::builder()
            .uri(format!("/{}/{method}", DataService::NAME))
            .body(Body::empty())
            .unwrap();
        let response = service.call(request).await.unwrap();
        let status = tonic::Status::from_header_map(response.headers()).unwrap();
        assert_eq!(status.code(), tonic::Code::PermissionDenied, "{method}");
        let failure = rtdb_wire::grpc::decode_status_anomaly(&status).unwrap();
        let keyed = matches!(method, "Submit" | "Publish" | "PublishPages");
        let expected = if keyed { rtdb_value::error::OutcomeEffect::MayHaveApplied } else { rtdb_value::error::OutcomeEffect::NotApplied };
        assert_eq!(failure.effect(), expected, "{method}");
        assert_eq!(failure.message.as_deref(), Some("The request has no answer-egress fence"));
    }
    running.stop().await;
}

#[path = "strict_scan.rs"]
mod strict_scan;

#[tokio::test]
async fn a_publish_refused_before_the_receipt_lookup_leaves_its_key_unsettled() {
    use proto::refusal::{Effect, Reason};

    let running = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Catalog, &["tenant"],
    ).await;
    let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
    let target = proto::PublicationTarget {
        database: "tenant".into(),
        database_id: running.database_id("tenant").to_vec().into(),
        bound: Some(proto::publication_target::Bound::WriterEpoch(running.seat("tenant").handle().adapter_writer().await.unwrap().epoch)),
        publication_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![1; 16].into())) }),
        incarnation: Some(proto::publication_target::Incarnation::of(None)),
    };
    let publish = |target| proto::PublishRequest { target: Some(target), manifest: vec![0; 32].into(), within: Some(proto::HistoryWindow::open()), ..Default::default() };
    let malformed = proto::PublishRequest {
        dedicated_turn: Some(proto::DedicatedTurnTicket::default()), ..publish(target.clone())
    };
    let rebound = publish(proto::PublicationTarget { database_id: vec![9; 16].into(), ..target.clone() });
    let unknown = publish(proto::PublicationTarget { database: "missing".into(), ..target });
    for (request, invalid) in [(malformed, true), (rebound, false), (unknown, false)] {
        let unary = client.request(request.clone());
        let unary = client.client.publish(unary).await.unwrap_err();
        let paged = client.request(request);
        let paged = match client.client.publish_pages(paged).await {
            Ok(response) => response.into_inner().message().await.unwrap_err(),
            Err(error) => error,
        };
        for error in [unary, paged] {
            let refusal = decode_status_refusal(&error).unwrap();
            assert_eq!(refusal.effect(), Effect::MayHaveApplied);
            assert!(refusal.appended_nothing);
            assert!(match refusal.reason {
                Some(Reason::InvalidRequest(_)) => invalid,
                Some(Reason::Gone(_)) => !invalid,
                _ => false,
            });
        }
    }
    running.stop().await;
}

#[tokio::test]
async fn a_submit_refused_before_the_receipt_lookup_leaves_the_applied_key_to_an_authorized_retry() {
    use proto::{refusal::{Effect, Reason}, submit_reply::Outcome};

    let running = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Catalog, &["tenant"],
    ).await;
    let submit = proto::SubmitRequest {
        database: "tenant".into(),
        database_id: running.database_id("tenant").to_vec().into(),
        retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![81; 16].into())) }),
        mutations: vec![proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::SetGlobal(proto::SetGlobal {
            key: Bytes::from_static(b"submit-once"), value_digest: Bytes::from_static(&[8; 32]),
        })) }],
        within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
    };
    let mut client = Data::connect(&running.server, Some("rtdb:secret")).await;
    // The caller lost this reply.
    let Some(Outcome::Applied(original)) = client.submit(vec![submit.clone()]).await.unwrap().pop().unwrap().outcome else {
        panic!("expected an applied Submit");
    };

    let mut stranger = Data::connect(&running.server, Some("rtdb:wrong")).await;
    let denied = stranger.submit(vec![submit.clone()]).await.unwrap_err();
    let vacant = proto::SubmitRequest {
        retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![82; 16].into())) }), ..submit.clone()
    };
    let denied_vacant = stranger.submit(vec![vacant]).await.unwrap_err();
    // An applied key and a vacant one refuse alike, so the refusal discloses no receipt.
    assert_eq!((denied.code(), denied.message(), denied.details()), (denied_vacant.code(), denied_vacant.message(), denied_vacant.details()));

    let mut skewed = client.request(stream::iter([submit.clone()]));
    skewed.metadata_mut().insert("x-rtdb-require", "typed.future".parse().unwrap());
    let skewed = match client.client.submit(skewed).await {
        Ok(replies) => replies.into_inner().message().await.unwrap_err(),
        Err(error) => error,
    };
    let unrouted = client.submit(vec![proto::SubmitRequest { database: "missing".into(), ..submit.clone() }]).await.unwrap_err();
    for (error, expected) in [(denied, 0), (skewed, 1), (unrouted, 2)] {
        let refusal = decode_status_refusal(&error).unwrap();
        assert_eq!(refusal.effect(), Effect::MayHaveApplied, "{refusal:?}");
        // The key applied under the first send, and each of these resends still appended nothing itself.
        assert!(refusal.appended_nothing, "{refusal:?}");
        assert!(match refusal.reason {
            Some(Reason::Unauthorized(_)) => expected == 0,
            Some(Reason::Unsupported(feature)) => expected == 1 && feature.feature == "typed.future",
            Some(Reason::Gone(_)) => expected == 2,
            _ => false,
        });
    }

    let Some(Outcome::Applied(replayed)) = client.submit(vec![submit]).await.unwrap().pop().unwrap().outcome else {
        panic!("expected the original Submit");
    };
    assert_eq!(replayed.cut, original.cut);
    running.stop().await;
}

#[tokio::test]
async fn a_refusal_that_appended_nothing_settles_a_first_send_and_not_a_key_two_processes_share() {
    use proto::{refusal::Effect, submit_reply::Outcome};

    let running = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::Catalog, &["tenant"],
    ).await;
    let submit = |key: u8| proto::SubmitRequest {
        database: "tenant".into(),
        database_id: running.database_id("tenant").to_vec().into(),
        retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![key; 16].into())) }),
        mutations: vec![proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::SetGlobal(proto::SetGlobal {
            key: Bytes::copy_from_slice(&[key]), value_digest: Bytes::from_static(&[8; 32]),
        })) }],
        within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
    };
    let mut first = Data::connect(&running.server, Some("rtdb:secret")).await;
    let mut second = Data::connect(&running.server, Some("rtdb:secret")).await;
    let position = |mut replies: Vec<proto::SubmitReply>| match replies.pop().unwrap().outcome {
        Some(Outcome::Applied(applied)) => applied.cut.unwrap().position.unwrap(),
        other => panic!("expected an applied Submit, not {other:?}"),
    };
    let refused = |reply: Result<Vec<proto::SubmitReply>, tonic::Status>| match reply {
        Ok(mut replies) => match replies.pop().unwrap().outcome {
            Some(Outcome::Refusal(refusal)) => refusal,
            other => panic!("expected a refusal, not {other:?}"),
        },
        Err(status) => decode_status_refusal(&status).unwrap(),
    };

    // The first send of a key names an epoch no writer holds. A later write is ordered before the key's first append.
    let refusal = refused(first.submit(vec![proto::SubmitRequest { bound: Some(proto::submit_request::Bound::of(Some(u64::MAX))), ..submit(91) }]).await);
    assert_eq!((refusal.effect(), refusal.appended_nothing), (Effect::MayHaveApplied, true));
    let later = position(first.submit(vec![submit(92)]).await.unwrap());
    assert!(position(first.submit(vec![submit(91)]).await.unwrap()) > later);

    // Two processes share a key: the refused one appended nothing, and the other applied the write.
    let applied = position(second.submit(vec![submit(93)]).await.unwrap());
    let refusal = refused(first.submit(vec![proto::SubmitRequest { database: "missing".into(), ..submit(93) }]).await);
    assert_eq!((refusal.effect(), refusal.appended_nothing), (Effect::MayHaveApplied, true));
    assert_eq!(position(first.submit(vec![submit(93)]).await.unwrap()), applied);
    running.stop().await;
}

#[tokio::test]
async fn publish_verbs_replay_on_the_serving_scope_at_the_writers_grant_boundary() {
    use proto::{refusal::{Effect, Reason}, submit_reply::Outcome};
    use rtdb_trust::rights::{Right, RightSet};
    use rtdb_value::error::{ForbiddenKind, Kind, OutcomeEffect};

    let rights = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);
    let mut fixture = strict_scan::ScanFixture::with_rights(1, rights).await;
    let epoch = fixture.seat.handle().adapter_writer().await.unwrap().epoch;
    let target = |key| proto::PublicationTarget {
        database: "tenant".into(), database_id: Bytes::from_static(&TENANT.0),
        bound: Some(proto::publication_target::Bound::WriterEpoch(epoch)), publication_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![key; 16].into())) }), incarnation: Some(proto::publication_target::Incarnation::of(None)),
    };
    let request = fixture.request(proto::AdmitPublicationPartRequest {
        target: Some(target(1)),
        cell: Some(proto::PublicationCell { location: Some(proto::publication_cell::Location::Home(proto::Empty {})) }),
        part_name: Bytes::from_static(b"global"),
        part: Some(proto::PublicationPart {
            mutations: vec![proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::SetGlobal(proto::SetGlobal {
                key: Bytes::from_static(b"publish-once"), value_digest: Bytes::from_static(&[8; 32]),
            })) }],
            ..Default::default()
        }),
        replaces: Some(proto::admit_publication_part_request::Replaces::of(None)), lease_until_micros: Some(STAGED_UNTIL_MICROS), ..Default::default()
    });
    let staged = fixture.data.admit_publication_part(request).await.unwrap().into_inner();
    let publish = proto::PublishRequest { target: Some(target(1)), manifest: staged.manifest, within: Some(proto::HistoryWindow::open()), ..Default::default() };
    let request = fixture.request(publish.clone());
    let original = fixture.data.publish(request).await.unwrap().into_inner();
    let Some(Outcome::Applied(applied)) = original.outcome else { panic!("expected an applied publication") };
    let cut = applied.cut.unwrap();
    let head = fixture.seat.maintenance().applied_head().await.unwrap();

    fixture.advance_writer_to_grant_expiry();
    let request = fixture.request(publish.clone());
    let replayed = fixture.data.publish(request).await.unwrap().into_inner();
    assert!(matches!(replayed.outcome, Some(Outcome::Applied(applied)) if applied.cut.as_ref() == Some(&cut)));
    let request = fixture.request(publish.clone());
    let mut pages = fixture.data.publish_pages(request).await.unwrap().into_inner();
    let page = pages.message().await.unwrap().unwrap();
    let commitment = page.commitment.unwrap();
    assert!(!commitment.seal.is_empty());
    rtdb_adapter_api::evidence::publication::check_request(&commitment, &publish).unwrap();
    let replayed = rtdb_adapter_api::evidence::publication::open(&commitment, page.payload).unwrap();
    assert!(matches!(replayed.outcome, Some(Outcome::Applied(applied)) if applied.cut.as_ref() == Some(&cut)));
    assert!(pages.message().await.unwrap().is_none());

    let vacant = proto::PublishRequest { target: Some(target(2)), ..publish };
    let request = fixture.request(vacant.clone());
    let unary = fixture.data.publish(request).await.unwrap_err();
    let request = fixture.request(vacant);
    let paged = match fixture.data.publish_pages(request).await {
        Ok(response) => response.into_inner().message().await.unwrap_err(),
        Err(error) => error,
    };
    for error in [unary, paged] {
        let refusal = decode_status_refusal(&error).unwrap();
        assert_eq!(refusal.effect(), Effect::MayHaveApplied);
        assert!(matches!(refusal.reason, Some(Reason::Unauthorized(_))));
        let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error).unwrap();
        assert_eq!(anomaly.effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(anomaly.kind, Kind::Forbidden(ForbiddenKind::PermissionDenied));
    }
    let after = fixture.seat.maintenance().applied_head().await.unwrap();
    assert_eq!(after.cut(), head.cut());
    assert_eq!(after.meta.staging_root().charged_bytes(), 0);
    assert_eq!(after.meta.named_generation(b"publish-once", after.cut().basis.version()), Some(head.cut().basis.version()));
    fixture.stop().await;
}
