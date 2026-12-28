#![recursion_limit = "256"]

mod fixtures;
#[allow(dead_code)]
#[path = "flight_support/multi.rs"]
mod flight_support;
#[path = "noninterference/observations.rs"]
mod observations;
#[path = "noninterference/admin.rs"]
mod admin;
#[path = "noninterference/health.rs"]
mod health;
#[path = "noninterference/cell.rs"]
mod cell_visibility;
#[allow(dead_code)]
#[path = "wire_support/mod.rs"]
mod wire;

use std::{collections::{BTreeMap, HashMap}, sync::Arc, time::Duration};

use arrow_array::{ArrayRef, BinaryArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_flight::sql::{CommandGetCatalogs, CommandGetTables, CommandStatementQuery};
use flight_support::{Grpc, Native, Running, database_id, pool_sessions};
use observations::{Flight, Refusal, authenticated, data_read, native_query, pg_query};
use rtdb_adapter_api::{RtdbClient, v1::tables as data, typed};
use rtdb_adapter_services::data::service::DataRoutes;
use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};
use rtdb_cell::seat::Seat;
use rtdb_history::attachment::{placement::AttachmentGeneration, tenant_access::TenantAccess, access::AttachmentAccess};
use rtdb_database::serving::HostedDatabase;
use rtdb_native_api::grpc::NativeClient;
use rtdb_plan::SystemCatalog;
use rtdb_session::serving::Attachment;
use rtdb_typed_model::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Row, TableDef, TableName, ValidTime};
use rtdb_domain::scope::ScopeGrant;
use rtdb_wire::v1::sql as native;
use tokio::task::JoinHandle;
use tonic::transport::Channel;

const MAIN: &str = "rtdb";
const OTHER: &str = "other_database";
const TENANT: &str = "tenant_b_database";
const READER: &str = "tenant_a";
const CATALOG_READER: &str = "tenant_a_catalog";
const OWNER: &str = "operator";
const TENANT_B: &str = "tenant_b";
const PASSWORD: &str = "noninterference-fixture";
// Cost 4 keeps the fixture's per-request native and Data logins inexpensive.
const PASSWORD_HASH: &str = "$2y$04$yKv7X0d3H3/pNL7DB8mRGunFRdW9xgMm.k6cAkRL0eqZ0fA5afGiu";
const TLS_NAME: &str = "authz-fixture.test";

type PgClient = wire::Client<rtdb_net::NetStream>;
const GOVERNED: &str = "governed_rows";
const TYPED_PUBLIC: &str = "typed_public";
const TYPED_GOVERNED: &str = "typed_governed";
const TYPED_PLACE_GOVERNED: &str = "typed_place_governed";
const TYPED_TEXT_INDEX: &str = "by_body";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Difference {
    HiddenLabels,
    OtherDatabase,
    OtherAccount,
    OtherTenant,
    TenantExists,
}

fn auth_config() -> AuthConfig {
    let password = rtdb_auth::LocalAccount::new(PasswordHash::BCrypt(PASSWORD_HASH.into()), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap());
    let read = RightSet::only(Right::Read);
    let write = read.with(Right::Write).with(Right::ReadProtected);
    let grant = |right| PolicyGrant::rights(right);
    AuthConfig::UserList {
        users: [OWNER, READER, CATALOG_READER, TENANT_B]
            .into_iter()
            .map(|user| (user.into(), password.clone()))
            .collect(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [
            (OWNER.into(), [("*".into(), grant(write))].into()),
            (
                READER.into(),
                [
                    (
                        MAIN.into(),
                        PolicyGrant::scoped(
                            read.with(Right::ReadProtected),
                            ScopeGrant {
                                read: [b"private-a".to_vec(), b"one".to_vec()].into(),
                                write: Default::default(),
                            },
                        ),
                    ),
                    (TENANT.into(), grant(read.with(Right::ReadProtected))),
                ]
                .into(),
            ),
            (CATALOG_READER.into(), [(MAIN.into(), grant(read.with(Right::ReadProtected)))].into()),
            (TENANT_B.into(), [(TENANT.into(), grant(write))].into()),
        ]
        .into(),
    }
}

struct World {
    running: Running,
    pg: wire::Served,
    pg_task: JoinHandle<rtdb_value::error::Result<()>>,
    pg_tls: Arc<rustls::ClientConfig>,
    grpc: Channel,
    tenant: Option<Seat>,
}

impl World {
    async fn start(difference: Difference, varied: bool) -> Self {
        Self::start_in_cell(difference, varied, std::convert::identity).await
    }

    async fn start_in_cell(
        difference: Difference, varied: bool, configure_cell: fn(fixtures::hosted_cell::HostedCell) -> fixtures::hosted_cell::HostedCell,
    ) -> Self {
        let mut auth = auth_config();
        if difference == Difference::OtherAccount && !varied {
            let AuthConfig::UserList { users, grants, .. } = &mut auth else { unreachable!() };
            assert!(users.remove(TENANT_B).is_some());
            assert!(grants.remove(TENANT_B).is_some());
        }
        let running = Running::start_with_grpc_in_cell(
            None,
            Default::default(),
            Default::default(),
            Grpc {
                auth: Some(auth.clone()),
                data: Some(DataRoutes::Catalog),
                native: Some(Native::default()),
                ..Default::default()
            },
            &[],
            configure_cell,
        )
        .await;
        let auth = Authenticator::open(auth, running.node.memory().clone(), running.node.monotonic(), None)
            .await
            .unwrap();
        let (pg_front, pg_tls) = pg_tls();
        let (pg, pg_task) = wire::listen(
            Default::default(), wire::Front::Tls(pg_front), pool_sessions(&running.node), auth, None, running.node.memory().clone(),
        ).await;
        let grpc = running.server.channel().await;
        let mut world = Self { running, pg, pg_task, pg_tls, grpc, tenant: None };
        world.seed_main(difference == Difference::HiddenLabels && varied).await;
        if difference == Difference::OtherDatabase {
            world.running.attach(OTHER).await;
            world.seed_private(OTHER, varied).await;
        }
        if difference == Difference::OtherTenant || (difference == Difference::TenantExists && varied) {
            world.attach_tenant().await;
            world.seed_private(TENANT, varied).await;
            world.seed_data(TENANT, TENANT_B, TYPED_PUBLIC, TypedVisibility::Public, varied).await;
        }
        world
    }

    async fn attach_tenant(&mut self) {
        let id = uuid::Uuid::from_bytes(database_id(TENANT));
        self.running.cell.create(id).await;
        let seat = Seat::new(self.running.cell.writer(id, 2).await);
        let realm = rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap();
        let identities = rtdb_domain::tenant::DatabaseAudience::for_local(realm.clone(), TENANT_B, rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap();
        let access = AttachmentAccess::from_birth(realm, TenantAccess::restricted(identities, Default::default()));
        let attachment = Arc::new(Attachment::new(
            HostedDatabase::new(Arc::clone(seat.handle()), self.running.cell.memory.clone())
                .with_attachment_access(access)
                .with_capability_scope("pool".into(), id.as_bytes().to_vec()),
        ));
        let permit = self.running.node.try_reserve_attachment_open().unwrap().unwrap();
        self.running
            .node
            .attach_hosted(TENANT.into(), attachment, AttachmentGeneration { database: id.into(), writer_epoch: 2 }, permit)
            .await
            .unwrap();
        self.tenant = Some(seat);
    }

    async fn seed_main(&self, hidden: bool) {
        let mut writer = self.pg_client(OWNER, MAIN).await;
        apply(&mut writer, "CREATE TABLE visible_rows (_id BIGINT, body TEXT, divisor BIGINT)").await;
        apply(&mut writer, "INSERT INTO visible_rows (_id, body, divisor) VALUES (1, 'visible report', 2)").await;
        // Both worlds seed the same search projection before any governed rows arrive.
        apply(&mut writer, "CREATE SEARCH INDEX by_body ON governed_rows (body)").await;

        // Native declares the required label and keeps the schema identical in both worlds.
        use arrow_schema::{DataType, Field, Schema};
        let schema = Schema::new(vec![
            Field::new("_id", DataType::Int64, false),
            Field::new("label", DataType::Binary, false),
            Field::new("body", DataType::Utf8, true),
            Field::new("divisor", DataType::Int64, true),
            Field::new("hidden_only", DataType::Utf8, true),
        ]);
        let arrow_schema_ipc = rtdb_ipc::write_schema_message(&schema).unwrap();
        let mut rows = vec![protected_row(1, b"private-a", "one report", 1, None)];
        if hidden {
            rows.push(protected_row(2, b"private-b", "report report report", 0, Some("hidden_only")));
        }
        let mut native = NativeClient::new(self.grpc.clone());
        let reply = native
            .transact(authenticated(
                OWNER,
                rtdb_adapter_api::v1::TransactRequest {
                    within: flight_support::any_time(),
                    database: MAIN.into(),
                    retry_identity: flight_support::native_retry_key(3),
                    mutations: vec![
                        rtdb_adapter_api::v1::tables::Mutation {
                            op: Some(rtdb_adapter_api::v1::tables::mutation::Op::Declare(native::Declare {
                                table: format!("public.{GOVERNED}"),
                                change: Some(native::declare::Change::Schema(native::Schema { arrow_schema_ipc })),
                            })),
                        },
                        rtdb_adapter_api::v1::tables::Mutation {
                            op: Some(rtdb_adapter_api::v1::tables::mutation::Op::Declare(native::Declare {
                                table: format!("public.{GOVERNED}"),
                                change: Some(native::declare::Change::Visibility(native::Visibility {
                                    column: "label".into(),
                                })),
                            })),
                        },
                        rtdb_adapter_api::v1::tables::Mutation {
                            op: Some(rtdb_adapter_api::v1::tables::mutation::Op::PutRows(native::Put {
                                table: format!("public.{GOVERNED}"),
                                rows,
                                if_absent: Some(false),
                            })),
                        },
                    ],
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(matches!(reply.outcome, Some(rtdb_adapter_api::v1::receipt::Outcome::Then(_))), "{reply:?}");

        self.seed_data(MAIN, OWNER, TYPED_PUBLIC, TypedVisibility::Public, false).await;
        self.seed_data(MAIN, OWNER, TYPED_GOVERNED, TypedVisibility::Label, hidden).await;
        self.seed_data(MAIN, OWNER, TYPED_PLACE_GOVERNED, TypedVisibility::Place, hidden).await;
        self.running.flush(MAIN).await;
    }

    async fn seed_private(&self, database: &str, extra: bool) {
        let user = if database == TENANT { TENANT_B } else { OWNER };
        let mut writer = self.pg_client(user, database).await;
        apply(&mut writer, "INSERT INTO visible_rows (_id, body) VALUES (11, 'private report')").await;
        if extra {
            apply(
                &mut writer,
                "INSERT INTO visible_rows (_id, body, private_only) VALUES (12, 'second private report', 99)",
            )
            .await;
        }
        let frames = writer.query("SELECT _id FROM visible_rows ORDER BY _id").await;
        assert_eq!(wire::rows(&frames).len(), if extra { 2 } else { 1 }, "{frames:?}");
    }

    async fn seed_data(&self, database: &str, user: &str, name: &str, visibility: TypedVisibility, extra: bool) {
        let definition = typed_definition(name, visibility);
        let (column, retry_key, visible_label, hidden_place, hidden_label) = match visibility {
            TypedVisibility::Public => (None, 1, None, b"two", None),
            TypedVisibility::Label => (Some("label"), 2, Some(&b"private-a"[..]), b"one", Some(&b"private-b"[..])),
            TypedVisibility::Place => (Some("_key_prefix"), 6, None, b"two", None),
        };
        let mut rows = vec![typed_text_row(1, b"one", visible_label, "one report")];
        if extra {
            rows.push(typed_text_row(2, hidden_place, hidden_label, "second private report"));
        }
        let ops = std::iter::once(data::mutation::Op::Define(typed::definition_to_wire(&definition, column)))
            .chain((0..rows.len()).map(|index| {
                data::mutation::Op::Put(data::Put {
                    table: Some(table(name)),
                    row: Some(index.try_into().unwrap()),
                    terms: vec![],
                    scope_keys: vec![],
                })
            }));
        let body = rtdb_adapter_api::v1::TransactRequest {
            database: database.into(),
            database_id: database_id(database).to_vec().into(),
            retry_identity: Some(data::RetryKey { kind: Some(data::retry_key::Kind::Perpetual(vec![retry_key; 16].into())) }),
            mutations: ops.map(|op| data::Mutation { op: Some(op) }).collect(),
            rows: vec![data::TableRows {
                table: Some(table(name)),
                arrow_ipc: typed::rows::encode(&definition, &rows, None).unwrap(),
            }],
            within: Some(data::HistoryWindow::open()), bound: Some(rtdb_adapter_api::v1::transact_request::Bound::of(None)), incarnation: Some(rtdb_adapter_api::v1::transact_request::Incarnation::of(None)), ..Default::default()
        };
        self.commit_data(user, body).await;
    }

    async fn append_ranked_row(&self, id: u8, label: &'static [u8], place: &[u8], body: &str) {
        let reply = NativeClient::new(self.grpc.clone()).transact(authenticated(OWNER, rtdb_adapter_api::v1::TransactRequest {
            within: flight_support::any_time(),
            database: MAIN.into(),
            retry_identity: flight_support::native_retry_key(id + 16),
            mutations: vec![rtdb_adapter_api::v1::tables::Mutation { op: Some(rtdb_adapter_api::v1::tables::mutation::Op::PutRows(native::Put {
                table: format!("public.{GOVERNED}"),
                rows: vec![protected_row(i64::from(id), label, body, 1, None)],
                if_absent: Some(false),
            })) }],
            ..Default::default()
        })).await.unwrap().into_inner();
        assert!(matches!(reply.outcome, Some(rtdb_adapter_api::v1::receipt::Outcome::Then(_))), "{reply:?}");

        let definition = typed_definition(TYPED_GOVERNED, TypedVisibility::Label);
        self.commit_data(OWNER, rtdb_adapter_api::v1::TransactRequest {
            database: MAIN.into(),
            database_id: database_id(MAIN).to_vec().into(),
            retry_identity: Some(data::RetryKey { kind: Some(data::retry_key::Kind::Perpetual(vec![id + 32; 16].into())) }),
            mutations: vec![data::Mutation {
                op: Some(data::mutation::Op::Put(data::Put {
                    table: Some(table(TYPED_GOVERNED)), row: Some(0), ..Default::default()
                })),

            }],
            rows: vec![data::TableRows {
                table: Some(table(TYPED_GOVERNED)),
                arrow_ipc: typed::rows::encode(&definition, &[typed_text_row(id, place, Some(label), body)], None).unwrap(),
            }],
            within: Some(data::HistoryWindow::open()), bound: Some(rtdb_adapter_api::v1::transact_request::Bound::of(None)), incarnation: Some(rtdb_adapter_api::v1::transact_request::Incarnation::of(None)), ..Default::default()
        }).await;
    }

    async fn commit_data(&self, user: &str, body: rtdb_adapter_api::v1::TransactRequest) {
        let mut client = RtdbClient::new(self.grpc.clone());
        let request = authenticated(user, body);
        let receipt = client.transact(request).await.unwrap().into_inner();
        assert!(matches!(receipt.outcome, Some(rtdb_adapter_api::v1::receipt::Outcome::Applied(_))));
    }

    async fn sealed_ranked_page(&self, queries: Vec<data::Query>) -> data::ReadPage {
        use fixtures::sealed::{CellLogs, register_database, seal_with_hold};
        use rtdb_adapter_services::cell::heads::route::NodeHeads;
        use rtdb_adapter_services::verbs;
        use rtdb_cell::head_access::HeadAccess;
        use rtdb_cell::maintenance::due_store::DueStore;
        use rtdb_store::register::{Cell, Db, Pool};
        use rtdb_value::timestamp::Timestamp;

        let database = Db(self.running.uuid(MAIN));
        let seat = self.running.seat(MAIN);
        let at = seat.maintenance().applied_head().await.unwrap().cut().basis.position();
        let parked = seat.maintenance().park_cold().await.unwrap();
        assert!(matches!(parked.value, logkeeper_proto::Head::Sealed { .. }));
        self.running.detach(MAIN).await;
        let cell = &self.running.cell;
        cell.logs().set_time(500_000_000);
        let logs = Arc::new(CellLogs(cell.logs().clone()));
        let registers = DueStore::in_memory();
        register_database(&registers, MAIN, database).await;
        seal_with_hold(&logs, &registers, MAIN, database, Db(uuid::Uuid::from_u128(123)), None,
            Some(Timestamp(1_000_000_000))).await;
        let heads = NodeHeads::new(HeadAccess::new(registers, logs, None, Cell::new("cell")),
            &rtdb_frame_evidence::frame_facts::AlignedFacts, rtdb_adapter_services::cell::heads::collaborators::CellHeadsCollaborators {
        sealed_changes_reader: Some(crate::fixtures::sealed::sealed_changes_reader(cell)), ..Default::default()
    });
        let auth = Authenticator::open(auth_config(), self.running.node.memory().clone(), self.running.node.monotonic(), None)
            .await.unwrap();
        let bound = heads.bind(auth.verify_password(READER, PASSWORD).await.unwrap(), None);
        let request = rtdb_adapter_services::protocol::decode::data::DecodedRead::try_from(&rtdb_adapter_api::v1::QueryRequest {
            identity: Some(rtdb_adapter_api::v1::query_request::Identity::DatabaseId(bytes::Bytes::copy_from_slice(database.0.as_bytes()))),
            selector: Some(rtdb_adapter_api::v1::query_request::Selector::At(at)),
            queries,
            ..Default::default()
        }).unwrap().into_sealed().unwrap();
        let reply = verbs::sealed_read(&bound, request).await.unwrap().expect("the reader has the archive");
        let reply = reply.reply().clone();
        let Some(rtdb_adapter_api::v1::query_frame::Outcome::Page(page)) = reply.outcome else { panic!("expected a sealed page: {reply:?}") };
        page
    }

    async fn pg_client(&self, user: &str, database: &str) -> PgClient {
        pg_startup(&self.pg, &self.pg_tls, user, database)
            .await
            .unwrap_or_else(|error| panic!("{user} could not open {database}: {:?}", wire::error_fields(&error)))
    }

    async fn stop(self) {
        self.pg.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.pg_task).await.unwrap().unwrap().unwrap();
        if let Some(seat) = self.tenant {
            self.running.node.detach_local(TENANT.into()).await.unwrap();
            seat.shutdown().await.unwrap();
        }
        self.running.stop().await;
    }
}

fn pg_tls() -> (Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>) {
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    let keys = rcgen::generate_simple_self_signed(vec![TLS_NAME.to_owned()]).unwrap();
    let cert = keys.cert.der().clone();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(keys.signing_key.serialize_der()));
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (
        Arc::new(server),
        Arc::new(client),
    )
}

async fn pg_startup(
    server: &wire::Served,
    tls: &Arc<rustls::ClientConfig>,
    user: &str,
    database: &str,
) -> Result<PgClient, Vec<u8>> {
    use rtdb_net::Network as _;

    let timeout = Duration::from_secs(10);
    let network = rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic());
    let stream = network.dial(server.address(), timeout).await.unwrap();
    let stream = stream.secure_client(TLS_NAME.try_into().unwrap(), tls.clone(), timeout).await.unwrap();
    PgClient::startup_on(stream, user, database, Some(PASSWORD), None).await
}

async fn apply(client: &mut PgClient, sql: &str) {
    let frames = client.query(sql).await;
    assert!(!wire::tags(&frames).contains(&b'E'), "{sql}: {frames:?}");
    assert!(wire::tags(&frames).contains(&b'C'), "{sql}: {frames:?}");
}

fn protected_row(id: i64, label: &'static [u8], body: &str, divisor: i64, extra: Option<&str>) -> native::Row {
    let mut cells = HashMap::from([
        ("_id".into(), scalar(Arc::new(Int64Array::from(vec![id])))),
        ("_valid_from".into(), scalar(Arc::new(Int64Array::from(vec![0])))),
        ("label".into(), scalar(Arc::new(BinaryArray::from_vec(vec![label])))),
        ("body".into(), scalar(Arc::new(StringArray::from(vec![body])))),
        ("divisor".into(), scalar(Arc::new(Int64Array::from(vec![divisor])))),
    ]);
    if let Some(extra) = extra {
        cells.insert(extra.into(), scalar(Arc::new(StringArray::from(vec!["outside the admitted view"]))));
    }
    native::Row { cells, ..Default::default() }
}

fn scalar(value: ArrayRef) -> native::Cell {
    let batch = RecordBatch::try_from_iter([("value", value)]).unwrap();
    let bytes = rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    native::Cell { value: Some(native::cell::Value::ArrowIpc(bytes)) }
}

fn table(name: &str) -> data::Table {
    data::Table { schema: "app".into(), name: name.into() }
}

#[derive(Clone, Copy)]
enum TypedVisibility {
    Public,
    Place,
    Label,
}

fn typed_definition(name: &str, visibility: TypedVisibility) -> TableDef {
    let mut columns = vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }];
    if matches!(visibility, TypedVisibility::Label) {
        columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    }
    TableDef {
        table: TableName::new("app", name).unwrap(),
        columns,
        indexes: (!matches!(visibility, TypedVisibility::Public)).then(|| IndexDef {
            name: TYPED_TEXT_INDEX.into(),
            kind: IndexKind::Text { column: "body".into(), analyzer: Default::default(), filter_fields: Vec::new() },
        }).into_iter().collect(),
        valid_mode: false.into(),
        expires: false,
        primary_key: vec!["_id".into()], partition_by: None,
    }
}

fn typed_text_row(id: u8, place: &[u8], label: Option<&[u8]>, body: &str) -> Row {
    use rtdb_typed_model::model::Value;

    let mut columns = BTreeMap::from([("body".into(), Value::Utf8(body.into()))]);
    if let Some(label) = label {
        columns.insert("label".into(), Value::Binary(label.to_vec()));
    }
    Row {
        id: vec![id],
        place: place.to_vec(),
        units: Default::default(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns,
    }
}

fn typed_query(name: &str, shape: data::query::Shape) -> data::Query {
    data::Query {
        predicate: Some(data::Predicate {
            table: Some(table(name)),
            partition_in: vec![bytes::Bytes::from_static(b"one"), bytes::Bytes::from_static(b"two")],
            ..Default::default()
        }),
        shape: Some(shape),
        ..Default::default()
    }
}

fn typed_count(name: &str) -> data::Query {
    typed_query(name, data::query::Shape::Count(data::Empty {}))
}

fn typed_rows(name: &str) -> data::Query {
    typed_query(name, data::query::Shape::PrimaryRows(data::query::PrimaryRows { limit: 16, ..Default::default() }))
}

fn tables(catalog: Option<&str>) -> CommandGetTables {
    CommandGetTables { catalog: catalog.map(str::to_owned), include_schema: true, ..Default::default() }
}

fn sql(query: &str) -> CommandStatementQuery {
    CommandStatementQuery { query: query.into(), transaction_id: None }
}

#[derive(Clone, Copy)]
enum Expected {
    Rows(usize),
    Answer,
    Refusal,
    Either,
}

impl Expected {
    fn check_rows(self, count: usize, probe: &str) {
        match self {
            Self::Rows(expected) => assert_eq!(count, expected, "{probe}: row count"),
            Self::Answer => assert!(count > 0, "{probe}: expected result rows"),
            Self::Refusal => panic!("{probe}: expected a refusal"),
            Self::Either => {}
        }
    }

    fn accepts_refusal(self) -> bool {
        matches!(self, Self::Refusal | Self::Either)
    }
}

struct SqlPair {
    pg: [PgClient; 2],
    flight: [Flight; 2],
    grpc: [Channel; 2],
}

impl SqlPair {
    async fn new(left: &World, right: &World) -> Self {
        let mut left_flight = Flight::login(left.grpc.clone(), READER).await;
        let mut right_flight = Flight::login(right.grpc.clone(), READER).await;
        assert!(left_flight.select_catalog(MAIN).await.unwrap().errors.is_empty());
        assert!(right_flight.select_catalog(MAIN).await.unwrap().errors.is_empty());
        Self {
            pg: [left.pg_client(READER, MAIN).await, right.pg_client(READER, MAIN).await],
            flight: [left_flight, right_flight],
            grpc: [left.grpc.clone(), right.grpc.clone()],
        }
    }

    async fn compare(&mut self, query: &str, ordered: bool, expected: Expected) {
        let [left, right] = &mut self.pg;
        let before = pg_query(left, query, ordered).await;
        let after = pg_query(right, query, ordered).await;
        assert_eq!(before, after, "pgwire {query}");
        let tags = wire::tags(&before.frames);
        if tags.contains(&b'E') {
            assert!(expected.accepts_refusal(), "pgwire {query}: {before:?}");
        } else {
            assert!(wire::tags(&before.description).contains(&b'T'), "pgwire Describe {query}");
            assert!(tags.contains(&b'C'), "pgwire {query}: {before:?}");
            expected.check_rows(wire::rows(&before.frames).len(), query);
        }

        let [left, right] = &mut self.flight;
        let before = left.observe(sql(query)).await;
        let after = right.observe(sql(query)).await;
        compare_flight(before, after, ordered, expected, query);

        let [left, right] = &self.grpc;
        let before = native_query(left.clone(), READER, MAIN, query).await;
        let after = native_query(right.clone(), READER, MAIN, query).await;
        match (before, after) {
            (Ok(before), Ok(after)) => {
                let probe = format!("native {query}");
                before.rows.assert_equal(&after.rows, ordered, &probe);
                assert_eq!(before.trailer, after.trailer, "{probe}: query trailer");
                expected.check_rows(before.rows.len(), &probe);
            }
            (Err(before), Err(after)) if expected.accepts_refusal() => {
                assert_eq!(before, after, "native {query}")
            }
            (before, after) => panic!("native {query}: {before:?} versus {after:?}"),
        }
    }
}

fn compare_flight(
    before: Result<observations::FlightResult, Refusal>,
    after: Result<observations::FlightResult, Refusal>,
    ordered: bool,
    expected: Expected,
    probe: &str,
) {
    match (before, after) {
        (Ok(before), Ok(after)) => {
            before.rows.assert_equal(&after.rows, ordered, probe);
            assert_eq!(before.total_records, after.total_records, "{probe}: FlightInfo.total_records");
            assert_eq!(before.total_bytes, after.total_bytes, "{probe}: FlightInfo.total_bytes");
            assert_eq!(before.ordered, after.ordered, "{probe}: FlightInfo.ordered");
            expected.check_rows(before.rows.len(), probe);
        }
        (Err(before), Err(after)) if expected.accepts_refusal() => {
            assert_eq!(before, after, "Flight {probe}")
        }
        (before, after) => panic!("Flight {probe}: {before:?} versus {after:?}"),
    }
}

async fn compare_sql(left: &World, right: &World) {
    let mut pair = SqlPair::new(left, right).await;
    for (query, expected) in [
        ("SELECT * FROM visible_rows ORDER BY _id", 1),
        ("SELECT _id, 100 / divisor AS result FROM visible_rows ORDER BY _id", 1),
        ("SELECT COUNT(*) AS n, MIN(divisor) AS least, MAX(divisor) AS most FROM visible_rows", 1),
        ("SELECT COUNT(*) AS n, MIN(divisor) AS least, MAX(divisor) AS most FROM governed_rows", 1),
        ("SELECT _id, 100 / divisor AS result FROM governed_rows ORDER BY _id", 1),
        ("SELECT * FROM governed_rows ORDER BY _id", 1),
        (
            "SELECT _id, SEARCH_SCORE(body, 'report') AS score FROM governed_rows WHERE MATCH(body, 'report') ORDER BY score, _id",
            1,
        ),
    ] {
        pair.compare(query, true, Expected::Rows(expected)).await;
    }
    for query in [
        "EXPLAIN SELECT * FROM governed_rows WHERE divisor = 0",
        "EXPLAIN SELECT SEARCH_SCORE(body, 'report') FROM governed_rows WHERE MATCH(body, 'report')",
    ] {
        pair.compare(query, true, Expected::Answer).await;
    }
    for query in [
        "SELECT 100 / (divisor - 2) FROM visible_rows",
        "SELECT * FROM visible_rows WHERE _id = 'bad'::BIGINT",
        "SELEC * FROM visible_rows",
    ] {
        pair.compare(query, true, Expected::Refusal).await;
    }

    for relation in SystemCatalog::rtdb().entries() {
        let (schema, name) = relation.name();
        let table = format!("{schema}.{name}");
        let query = match relation.id {
            rtdb_plan::SystemRelationId::MetricsTimers
            | rtdb_plan::SystemRelationId::MetricsGauges
            | rtdb_plan::SystemRelationId::MetricsCounters => {
                pair.compare(&format!("SELECT * FROM {table} LIMIT 0"), false, Expected::Rows(0)).await;
                format!("SELECT name, tags FROM {table}")
            }
            _ => format!("SELECT * FROM {table}"),
        };
        pair.compare(&query, false, Expected::Either).await;
    }

    let [left, right] = &mut pair.flight;
    compare_flight(
        left.observe(tables(None)).await,
        right.observe(tables(None)).await,
        false,
        Expected::Answer,
        "GetTables with embedded schemas",
    );
}

async fn compare_typed(left: &World, right: &World) {
    let id = database_id(MAIN);
    let describe = |name| data::Query {
        shape: Some(data::query::Shape::Describe(data::Describe { table: Some(table(name)) })),
        ..Default::default()
    };
    for queries in [
        vec![typed_rows(TYPED_PUBLIC), typed_count(TYPED_PUBLIC)],
        vec![typed_rows(TYPED_GOVERNED), typed_count(TYPED_GOVERNED)],
        vec![typed_rows(TYPED_PLACE_GOVERNED), typed_count(TYPED_PLACE_GOVERNED)],
        vec![typed_rows("missing_relation")],
        vec![describe(TYPED_GOVERNED), describe(TYPED_PLACE_GOVERNED)],
    ] {
        let before = data_read(left.grpc.clone(), READER, MAIN, id, queries.clone()).await.unwrap_err();
        let after = data_read(right.grpc.clone(), READER, MAIN, id, queries).await.unwrap_err();
        before.assert_no_data_visibility();
        assert_eq!(before, after, "scoped Data.Read refuses before any protected calculation");
    }
}

async fn compare_catalogs(left: &World, right: &World) {
    let mut left = Flight::login(left.grpc.clone(), READER).await;
    let mut right = Flight::login(right.grpc.clone(), READER).await;
    let before = left.observe(CommandGetCatalogs {}).await.unwrap();
    let after = right.observe(CommandGetCatalogs {}).await.unwrap();
    before.rows.assert_equal(&after.rows, false, "GetCatalogs for attachment-bound sessions");
    let catalogs = before
        .rows
        .batches
        .iter()
        .flat_map(|batch| batch.column(0).as_any().downcast_ref::<StringArray>().unwrap().iter())
        .collect::<Vec<_>>();
    assert_eq!(catalogs, [Some(MAIN)]);
    for name in [OTHER, TENANT] {
        let before = left.select_catalog(name).await.unwrap();
        let after = right.select_catalog(name).await.unwrap();
        assert_eq!(before, after, "SetSessionOptions {name}");
        assert_eq!(before.errors.len(), 1);
        assert_eq!(before.errors["catalog"].value, 2);
        compare_flight(
            left.observe(tables(Some(name))).await,
            right.observe(tables(Some(name))).await,
            false,
            Expected::Rows(0),
            "GetTables for an invisible catalog",
        );
    }
}

async fn check_two_worlds(difference: Difference) {
    let left = World::start(difference, false).await;
    let right = World::start(difference, true).await;
    compare_sql(&left, &right).await;
    compare_typed(&left, &right).await;
    compare_catalogs(&left, &right).await;
    left.stop().await;
    right.stop().await;
}

fn score_bytes(rows: &observations::ArrowRows, column: &str) -> Vec<[u8; 8]> {
    let index = rows.schema.index_of(column).unwrap();
    rows.batches.iter().flat_map(|batch| {
        batch.column(index).as_any().downcast_ref::<Float64Array>().unwrap().iter()
            .map(|score| score.expect("a ranked hit has a score").to_be_bytes())
    }).collect()
}

fn assert_typed_score_bytes(page: &data::ReadPage, expected: [u8; 8]) -> Vec<[u8; 8]> {
    let [literal, pattern, fused] = page.answers.as_slice() else { panic!("expected three ranked answers: {page:?}") };
    for answer in [literal, pattern] {
        let Some(data::answer::Answer::Ranked(rows)) = &answer.answer else { panic!("expected a text answer: {answer:?}") };
        let rows = observations::ArrowRows::from_ipc(&rows.arrow_ipc);
        assert_eq!(score_bytes(&rows, "_score"), [expected], "Data text score");
    }
    let Some(data::answer::Answer::Fused(answer)) = &fused.answer else { panic!("expected fusion: {fused:?}") };
    assert_eq!(answer.hits.len(), 2);
    answer.hits.iter().map(|hit| hit.score.unwrap().to_be_bytes()).collect()
}

#[tokio::test]
async fn hidden_only_inserts_leave_scoped_ranked_score_bytes_identical() {
    let scoped_heads = fixtures::hosted_cell::HostedCell::with_scoped_heads;
    let left = World::start_in_cell(Difference::HiddenLabels, false, scoped_heads).await;
    let right = World::start_in_cell(Difference::HiddenLabels, false, scoped_heads).await;
    for world in [&left, &right] {
        world.append_ranked_row(3, b"private-a", b"one", "extra").await;
    }
    right.append_ranked_row(4, b"private-b", b"two", "report report report classified filler").await;
    right.append_ranked_row(5, b"private-b", b"one", "report in the admitted place").await;
    for world in [&left, &right] {
        world.running.flush(MAIN).await;
    }

    use rtdb_text::score::weights::{contribution, idf};
    let expected = contribution(idf(2, 1), Some(1.5), 1, 2).to_be_bytes();
    let mut sql_pair = SqlPair::new(&left, &right).await;
    for probe in ["report", "rep*"] {
        let query = format!("SELECT SEARCH_SCORE(body, '{probe}') AS score FROM governed_rows \
            WHERE MATCH(body, '{probe}') ORDER BY score DESC LIMIT 1");
        let [before, after] = &mut sql_pair.pg;
        for pg in [before, after] {
            pg.parse("", &query, &[]).await;
            pg.bind_formats("", "", &[1]).await;
            pg.execute("", 0).await;
            pg.send(b'S', &[]).await;
            let frames = pg.through(b'Z').await;
            assert!(!wire::tags(&frames).contains(&b'E'), "{query}: {frames:?}");
            assert_eq!(wire::rows(&frames), vec![vec![Some(expected.to_vec())]], "pgwire {query}");
        }
        let [before, after] = &mut sql_pair.flight;
        for flight in [before, after] {
            let result = flight.observe(sql(&query)).await.unwrap();
            assert_eq!(score_bytes(&result.rows, "score"), [expected], "Flight SQL {query}");
        }
        for channel in &sql_pair.grpc {
            let result = native_query(channel.clone(), READER, MAIN, &query).await.unwrap();
            assert_eq!(score_bytes(&result.rows, "score"), [expected], "native SQL {query}");
        }
    }
    drop(sql_pair);

    let text = |query: &str| data::query::Text { index: TYPED_TEXT_INDEX.into(), query: query.into(), limit: 16, ..Default::default() };
    let control_sql = "SELECT SEARCH_SCORE(body, 'one') AS score FROM governed_rows WHERE MATCH(body, 'one')";
    let mut control_query = typed_query(TYPED_GOVERNED, data::query::Shape::Text(text("one")));
    control_query.predicate.as_mut().unwrap().partition_in = vec![bytes::Bytes::from_static(b"one")];
    let mut unrestricted_sql = Vec::new();
    let mut unrestricted_typed = Vec::new();
    for world in [&left, &right] {
        let result = native_query(world.grpc.clone(), CATALOG_READER, MAIN, control_sql).await.unwrap();
        let scores = score_bytes(&result.rows, "score");
        assert_eq!(scores.len(), 1);
        unrestricted_sql.push(scores[0]);

        let replies = data_read(world.grpc.clone(), CATALOG_READER, MAIN, database_id(MAIN), vec![control_query.clone()])
            .await.unwrap();
        let [reply] = replies.as_slice() else { panic!("expected one unrestricted Data.Read page: {replies:?}") };
        let Some(rtdb_adapter_api::v1::query_frame::Outcome::Page(page)) = &reply.outcome else { panic!("expected a page: {reply:?}") };
        let [answer] = page.answers.as_slice() else { panic!("expected one unrestricted text answer: {page:?}") };
        let Some(data::answer::Answer::Ranked(rows)) = &answer.answer else { panic!("expected a text answer: {answer:?}") };
        let scores = score_bytes(&observations::ArrowRows::from_ipc(&rows.arrow_ipc), "_score");
        assert_eq!(scores.len(), 1);
        unrestricted_typed.push(scores[0]);
    }
    assert_ne!(unrestricted_sql[0], unrestricted_sql[1], "hidden rows change the unrestricted SQL corpus");
    assert_ne!(unrestricted_typed[0], unrestricted_typed[1], "the hidden row in place one changes its unrestricted typed corpus");

    let fuse = data::Query {
        shape: Some(data::query::Shape::Fuse(data::query::Fuse {
            components: ["report", "extra"].map(|probe| data::query::fuse::Component {
                table: Some(table(TYPED_GOVERNED)),
                partition_in: vec![bytes::Bytes::from_static(b"one"), bytes::Bytes::from_static(b"two")],
                project: Some(data::Projection {
                    projection: Some(data::projection::Projection::All(data::Empty {})),
                }),
                rank: Some(data::query::fuse::component::Rank::Text(text(probe))),
                weight: Some(1.0),
                ..Default::default()
            }).into(),
            limit: 16,
            ..Default::default()
        })),
        ..Default::default()
    };
    let queries = vec![
        typed_query(TYPED_GOVERNED, data::query::Shape::Text(text("report"))),
        typed_query(TYPED_GOVERNED, data::query::Shape::Text(text("rep*"))),
        fuse,
    ];
    let mut fused_scores = Vec::new();
    for world in [&left, &right] {
        let refusal = data_read(world.grpc.clone(), READER, MAIN, database_id(MAIN), queries.clone()).await.unwrap_err();
        refusal.assert_no_data_visibility();
        let sealed = world.sealed_ranked_page(queries.clone()).await;
        fused_scores.push(assert_typed_score_bytes(&sealed, expected));
    }
    assert_eq!(fused_scores[0], fused_scores[1], "fusion scores of a sealed database");
    left.stop().await;
    right.stop().await;
}

#[tokio::test]
async fn hidden_label_and_place_rows_do_not_change_wire_observations() {
    check_two_worlds(Difference::HiddenLabels).await;
}

#[tokio::test]
async fn rows_in_an_ungranted_database_do_not_change_wire_observations() {
    check_two_worlds(Difference::OtherDatabase).await;
}

#[tokio::test]
async fn rows_in_another_tenant_do_not_change_wire_observations() {
    check_two_worlds(Difference::OtherTenant).await;
}

#[tokio::test]
async fn flight_bound_session_tenant_refusals_match_an_absent_database() {
    let absent = World::start(Difference::TenantExists, false).await;
    let present = World::start(Difference::TenantExists, true).await;
    let mut left = Flight::login(absent.grpc.clone(), READER).await;
    let mut right = Flight::login(present.grpc.clone(), READER).await;
    let query = "SELECT * FROM visible_rows";
    assert_eq!(
        left.observe_on(sql(query), Some(TENANT)).await.unwrap_err(),
        right.observe_on(sql(query), Some(TENANT)).await.unwrap_err(),
        "Flight SQL catalog-targeted statement",
    );
    compare_catalogs(&absent, &present).await;
    present.stop().await;
    absent.stop().await;
}

#[tokio::test]
async fn native_tenant_refusal_matches_an_absent_database() {
    let absent = World::start(Difference::TenantExists, false).await;
    let present = World::start(Difference::TenantExists, true).await;
    let query = "SELECT * FROM visible_rows";
    assert_eq!(native_query(present.grpc.clone(), TENANT_B, TENANT, query).await.unwrap().rows.len(), 2);
    let absent_result = native_query(absent.grpc.clone(), READER, TENANT, query).await.unwrap_err();
    let denied_result = native_query(present.grpc.clone(), READER, TENANT, query).await.unwrap_err();
    assert_eq!(absent_result, denied_result);
    present.stop().await;
    absent.stop().await;
}

#[tokio::test]
async fn data_tenant_refusal_matches_an_absent_database() {
    let absent = World::start(Difference::TenantExists, false).await;
    let present = World::start(Difference::TenantExists, true).await;
    let id = database_id(TENANT);
    let left = data_read(absent.grpc.clone(), READER, TENANT, id, vec![typed_count(TYPED_PUBLIC)]).await;
    let right = data_read(present.grpc.clone(), READER, TENANT, id, vec![typed_count(TYPED_PUBLIC)]).await;
    let owner = data_read(present.grpc.clone(), TENANT_B, TENANT, id, vec![typed_count(TYPED_PUBLIC)]).await.unwrap();
    let Some(rtdb_adapter_api::v1::query_frame::Outcome::Page(page)) = &owner[0].outcome else {
        panic!("tenant owner must read its rows")
    };
    assert_eq!(page.answers[0].answer, Some(data::answer::Answer::Count(2)));
    let refused = left.unwrap_err();
    refused.assert_no_data_work();
    assert_eq!(refused, right.unwrap_err());
    present.stop().await;
    absent.stop().await;
}

#[tokio::test]
async fn restricted_catalog_projects_the_visible_schema() {
    let left = World::start(Difference::HiddenLabels, false).await;
    let right = World::start(Difference::HiddenLabels, true).await;
    let mut pair = SqlPair::new(&left, &right).await;
    pair.compare(
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'visible_rows' ORDER BY column_name",
        true,
        Expected::Rows(7),
    )
    .await;
    for query in [
        "SELECT table_name FROM information_schema.tables WHERE table_name = 'governed_rows'",
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'governed_rows'",
    ] {
        pair.compare(query, false, Expected::Rows(0)).await;
    }
    drop(pair);
    left.stop().await;
    right.stop().await;
}

#[tokio::test]
async fn hidden_writes_do_not_change_reported_metric_values() {
    let left = World::start(Difference::HiddenLabels, false).await;
    let right = World::start(Difference::HiddenLabels, true).await;
    let mut pair = SqlPair::new(&left, &right).await;
    for query in [
        "SELECT * FROM xt.metrics_gauges",
        "SELECT * FROM xt.metrics_counters",
        "SELECT name, tags, count FROM xt.metrics_timers",
    ] {
        pair.compare(query, false, Expected::Rows(0)).await;
    }
    drop(pair);
    left.stop().await;
    right.stop().await;
}

#[path = "noninterference/open.rs"]
mod open;
