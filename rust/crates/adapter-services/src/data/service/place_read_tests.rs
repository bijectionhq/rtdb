//! Reads of an account whose visibility is one place, through the admitted gRPC route.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
};

use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PolicyGrant, RightSet};
use rtdb_cell::seat::Seat;
use rtdb_database::{
    attached::{LocalAttachment, LocalCatalog},
    serving::{AttachmentAccess, HostedDatabase, ServingAttachment},
};
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_grpc::{admission::AdmissionLayer, origin::RequestOrigin, router::GrpcPathRouter};
use rtdb_read::{filter::{Predicate, ValidSelect}, query::{Answer, Projection, Query, Shape}};
use rtdb_submit::submit::{Mutation, PutRow, Submit, Term};
use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value};
use rtdb_storage_encoding::coord::LogId;
use rtdb_value::timestamp::Timestamp;
use tokio_util::sync::CancellationToken;
use tonic::body::Body;
use tower::Service;
use uuid::Uuid;

use super::*;
use rtdb_cell::test_support::hosted_cell::HostedCell;

const HOME: &[u8] = b"home";
const AWAY: &[u8] = b"away";
/// The credentials of `rtdb`, which reads and writes everything, and of `home`, which reads one place.
const OWNER: &str = "Basic cnRkYjo=";
const HOME_READER: &str = "Basic aG9tZTo=";

struct OneAttachment {
    generation: Arc<AttachmentGeneration>,
    placed: HostedDatabase,
    cancellation: CancellationToken,
}

impl LocalAttachment for OneAttachment {
    fn name(&self) -> &str { "orders" }
    fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { &self.generation }
    fn cancel(&self) { self.cancellation.cancel(); }
}

impl ServingAttachment for OneAttachment {
    fn placed(&self) -> &HostedDatabase { &self.placed }
}

#[derive(Clone)]
struct Channel {
    router: GrpcPathRouter,
    credentials: &'static str,
}

impl Service<http::Request<Body>> for Channel {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        <GrpcPathRouter as Service<http::Request<Body>>>::poll_ready(&mut self.router, cx)
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        let mut origin = RequestOrigin::default();
        origin.remote = Some(SocketAddr::from(([127, 0, 0, 1], 9)));
        request.extensions_mut().insert(origin);
        request.headers_mut().insert("authorization", self.credentials.parse().unwrap());
        self.router.call(request)
    }
}

fn definition() -> TableDef {
    TableDef {
        table: TableName::new("app", "rows").unwrap(),
        columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    }
}

fn put(place: &[u8], id: &[u8]) -> Mutation {
    Mutation::Put {
        table: definition().table,
        row: PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::from([("value".to_owned(), Term::Value(Value::Utf8("held".into())))]),
        },
    }
}

/// Reads the rows of `places` as an account of one place may ask it: without a witness.
fn read(database: DatabaseId, places: &[&[u8]]) -> rtdb_adapter_api::v1::QueryRequest {
    let query = Query {
        predicate: Predicate {
            table: definition().table,
            partition_in: places.iter().map(|place| place.to_vec()).collect::<BTreeSet<_>>(),
            partition_prefixes: Default::default(),
            valid: ValidSelect::All,
            filter: None,
        },
        shape: Shape::PrimaryRows { project: Projection::All, limit: 10, after: None, include_system_from: false },
        staged: Default::default(),
        section_after: None,
    };
    rtdb_adapter_api::v1::QueryRequest {
        database: "orders".into(),
        identity: Some(rtdb_adapter_api::v1::query_request::Identity::DatabaseId(to_wire(database))),
        queries: vec![rtdb_adapter_api::typed::query_to_wire(&query, None).unwrap()],
        unwitnessed: true,
        ..Default::default()
    }
}

/// The place and the id of each row that a read returns.
async fn rows(client: &mut RtdbClient<Channel>, request: rtdb_adapter_api::v1::QueryRequest) -> BTreeSet<(Vec<u8>, Vec<u8>)> {
    let mut replies = client.read(Request::new(request)).await.unwrap().into_inner();
    let mut read = BTreeSet::new();
    while let Some(reply) = replies.message().await.unwrap() {
        let Some(rtdb_adapter_api::v1::query_frame::Outcome::Page(page)) = reply.outcome else { panic!("expected a page, got {reply:?}") };
        assert!(page.evidence.is_none() && page.work.is_empty() && page.epochs.is_none() && page.signed_cut.is_none());
        for answer in &page.answers {
            assert!(answer.witness.is_none());
            let decoded = rtdb_adapter_api::typed::answer(&definition(), answer).unwrap();
            let Answer::Rows { rows, resume: None } = decoded.answer else { panic!("expected every row") };
            read.extend(rows.into_iter().map(|(row, _)| (row.key.prefix, row.key.suffix)));
        }
    }
    read
}

#[tokio::test]
async fn a_database_reader_selects_places_with_the_query_predicate() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let database = DatabaseId([47; 16]);
    let id = Uuid::from_bytes(database.0);
    cell.create(id).await;
    let seat = Seat::new(cell.logs().writer(id, 1).await.unwrap());
    let catalog = Arc::new(LocalCatalog::<OneAttachment>::new());
    catalog.insert_open(Arc::new(OneAttachment {
        generation: Arc::new(AttachmentGeneration { database: id.into(), writer_epoch: 1 }),
        placed: HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open),
        cancellation: CancellationToken::new(),
    })).unwrap();
    let service = RtdbService::new(
        catalog, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), DataRoutes::Catalog, None, Duration::from_secs(300),
    );
    let reads = RightSet::only(Right::Read);
    let home = PolicyGrant::rights(reads);
    let authenticator = Authenticator::open(
        AuthConfig::UserList {
            users: BTreeMap::new(),
            rules: vec![MethodRule::any(Method::Trust)],
            grants: [("rtdb", PolicyGrant::rights(RightSet::DATABASE_ALL)), ("home", home)]
                .map(|(user, grant)| (user.to_owned(), [("orders".to_owned(), grant)].into())).into(),
        },
        Arc::clone(&cell.memory), rtdb_effects::system::monotonic(), None,
    ).await.unwrap();
    let admission = AdmissionLayer::new(
        authenticator, None, &cell.memory, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
        CancellationToken::new(), 16,
    );
    let mut router = GrpcPathRouter::new(rtdb_effects::system::monotonic());
    router.register_admitted(admission.admit(service));
    let mut owner = RtdbClient::new(Channel { router: router.clone(), credentials: OWNER });
    let mut reader = RtdbClient::new(Channel { router, credentials: HOME_READER });

    let submit = Submit {
        blinding: None,
        database_id: LogId::of(database).bytes(),
        retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(),
        guards: vec![],
        ops: vec![Mutation::Define(definition()), put(HOME, b"h1"), put(HOME, b"h2"), put(AWAY, b"a1")],
        within: None,
    };
    let body = rtdb_adapter_api::typed::submit_to_wire(&submit, database, "orders", None, None).unwrap();
    let receipt = owner.transact(Request::new(body)).await.unwrap().into_inner();
    assert!(matches!(receipt.outcome, Some(rtdb_adapter_api::v1::receipt::Outcome::Applied(_))));
    let row = |place: &[u8], id: &[u8]| (place.to_vec(), id.to_vec());
    let at_home = BTreeSet::from([row(HOME, b"h1"), row(HOME, b"h2")]);
    let everywhere = at_home.iter().cloned().chain([row(AWAY, b"a1")]).collect::<BTreeSet<_>>();
    assert_eq!(rows(&mut owner, read(database, &[HOME, AWAY])).await, everywhere, "the second place holds a row");
    assert_eq!(rows(&mut reader, read(database, &[HOME])).await, at_home);

    assert_eq!(rows(&mut reader, read(database, &[AWAY])).await, BTreeSet::from([row(AWAY, b"a1")]));
    assert_eq!(rows(&mut reader, read(database, &[HOME, AWAY])).await, everywhere);
    drop(seat);
}
