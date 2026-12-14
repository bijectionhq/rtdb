
use rtdb_value::ordered::StructFields;
use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_session::PreparedSql;
use rtdb_auth::{AuthUser, AuthUsers};
use rtdb_plan::{Scan, SystemRelation, SystemRelationId};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{time::Interval, error::Result, id::TableRef, timestamp::Timestamp, position::{TransactionKey, TxId}, value::Value};
use tokio_util::sync::CancellationToken;

fn context(with_runtime: bool, document: Option<StructFields<Value>>) -> Arc<QueryContext> {
    let memory = MemoryBudget::new(1 << 28);
    let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    if let Some(document) = document {
        let mut tx = TransactionBuffer::new(state.value().snapshot(), TransactionKey { tx_id: TxId(0), system_time: Timestamp(1) }, Arc::clone(&memory)).unwrap();
        tx.put(TableRef::new("public", "docs"), document, Interval::from_micros(0, i64::MAX).unwrap()).unwrap();
        state.apply(&tx.stage().unwrap()).unwrap();
    }
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let mut catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), database)])).unwrap();
    if with_runtime {
        let runtime = Arc::new(Runtime(Arc::clone(&memory)));
        catalog = catalog.with_system_providers(rtdb_query::SystemProviders {
            auth: Some(Arc::clone(&runtime) as Arc<dyn SystemRelation>),
            metrics: Some(runtime),
        });
    }
    QueryContext::new(catalog, memory, Timestamp(10), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions { batch_rows: 2, ..Default::default() }, &CancellationToken::new()).unwrap()
}
struct Runtime(Arc<MemoryBudget>);
impl AuthUsers for Runtime {
    fn users(&self) -> Result<CatalogRows<AuthUser>> { Ok(CatalogRows::new(vec![AuthUser { name: "alice".into(), superuser: false }], self.0.reserve(4096)?)) }
    fn is_superuser(&self, user: &str) -> bool { user == "rtdb" }
}
impl CatalogMetrics for Runtime {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let gauge = |name: &str, database: &str, value| CatalogMetric::Gauge {
            name: name.into(), tags: BTreeMap::from([("database".into(), database.into())]), unit: None, value,
        };
        let mut rows = vec![
            gauge("local", "rtdb", 2.0),
            gauge("foreign", "other", 3.0),
            gauge("process", "", 4.0),
        ];
        for (database, observations) in [("rtdb", 2), ("other", 3)] {
            let tags = BTreeMap::from([("database".into(), database.into())]);
            rows.push(CatalogMetric::Timer {
                name: "rtdb.replica.family.process".into(),
                tags: tags.clone(),
                count: observations,
                total_ns: 20.0,
                percentiles_ns: [10.0; 6],
                mean_ns: Some(10),
                max_ns: Some(10),
                p75_ns: None,
                p95_ns: None,
                p99_ns: None,
                p999_ns: None,
            });
            rows.push(CatalogMetric::Counter {
                name: "fixture.database".into(),
                tags,
                count: observations as f64,
            });
        }
        rows.push(CatalogMetric::Counter {
            name: "fixture.process".into(),
            tags: BTreeMap::new(),
            count: 4.0,
        });
        Ok(CatalogRows::new(rows, self.0.reserve(4096)?))
    }
}
#[async_trait]
impl SystemRelation for Runtime {
    async fn open(
        &self,
        id: SystemRelationId,
        scan: &Scan,
        memory: &Arc<MemoryBudget>,
        batch_rows: usize,
    ) -> Result<rtdb_columnar::BoxBatchCursor> {
        let memberships = match id {
            SystemRelationId::PgRoles | SystemRelationId::PgAuthMembers => Some(CatalogRows::new(vec![
                ("alice".into(), "reader".into()),
                ("rtdb".into(), "alice".into()),
                ("member\u{ff21}".into(), "role\u{ff21}".into()),
                ("member\u{10400}".into(), "role\u{10400}".into()),
            ], self.0.reserve(4096)?)),
            _ => None,
        };
        struct VecCursor(std::vec::IntoIter<rtdb_columnar::ColumnBatch>);
        #[async_trait]
        impl rtdb_columnar::BatchCursor for VecCursor {
            async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> { Ok(self.0.next()) }
        }
        let batches = rtdb_session::node_runtime::build_auth_batches(id, scan, memory, batch_rows, self, memberships)?;
        Ok(Box::new(VecCursor(batches.into_iter())))
    }
}
async fn query(context: &Arc<QueryContext>, sql: &str) -> Vec<Vec<Value>> {
    let prepared = PreparedSql::prepare(sql, context, Default::default()).unwrap();
    let mut cursor = prepared.open_query(Arc::clone(context), vec![]).await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let schema = batch.as_record_batch().schema();
        for row in 0..batch.as_record_batch().num_rows() { rows.push(schema.fields().iter().enumerate().map(|(column, field)| read_value(field, batch.as_record_batch().column(column).as_ref(), row).unwrap()).collect()); }
    }
    rows
}

#[tokio::test]
async fn information_schema_pg_namespace_has_stable_catalog_oids() {
    let context = context(false, None);
    assert_eq!(query(&context, "SELECT oid, nspname, nspowner, nspacl FROM pg_namespace ORDER BY nspname").await, vec![
        vec![Value::I32(1_293_199_410), Value::Utf8("information_schema".into()), Value::I32(1_529_305_405), Value::Null],
        vec![Value::I32(8_633_665), Value::Utf8("pg_catalog".into()), Value::I32(1_529_305_405), Value::Null],
        vec![Value::I32(2_119_235_542), Value::Utf8("public".into()), Value::I32(1_529_305_405), Value::Null],
        vec![Value::I32(1_998_037_642), Value::Utf8("xt".into()), Value::I32(1_529_305_405), Value::Null],
    ]);
}

#[tokio::test]
async fn information_schema_npgsql_get_schema_columns_query_joins_type_descriptors() {
    let context = context(false, Some(StructFields::from([("_id".into(), Value::I64(1)), ("s".into(), Value::Utf8("a".into())), ("ints".into(), Value::list(vec![Value::I64(1), Value::I64(2)]))])));
    assert_eq!(query(&context, "SELECT column_name, format_type(typ.oid, NULL) AS data_type FROM information_schema.columns JOIN pg_namespace AS ns ON ns.nspname = udt_schema JOIN pg_type AS typ ON typ.typnamespace = ns.oid AND typname = udt_name WHERE table_name = 'docs' AND column_name NOT IN ('_system_from', '_system_to', '_valid_from', '_valid_to') ORDER BY column_name").await,
        vec![vec![Value::Utf8("_id".into()), Value::Utf8("bigint".into())], vec![Value::Utf8("ints".into()), Value::Utf8("bigint[]".into())], vec![Value::Utf8("s".into()), Value::Utf8("text".into())]]);
    assert_eq!(query(&context, "SELECT character_set_catalog, character_set_schema, collation_catalog FROM information_schema.columns WHERE table_name = 'docs' AND column_name = 's'").await, vec![vec![Value::Null, Value::Null, Value::Null]]);
    assert_eq!(query(&context, "SELECT xt_type FROM information_schema.columns WHERE table_name = 'docs' AND column_name = '_valid_to'").await, vec![vec![Value::Utf8("[:? :instant]".into())]]);
}

#[tokio::test]
async fn catalog_roles_share_a_namespace_and_sort_login_names_before_granted_roles() {
    let context = context(true, None);
    assert_eq!(query(&context, "SELECT rolname, rolsuper, rolcanlogin FROM pg_roles").await, vec![
        vec![Value::Utf8("alice".into()), Value::Bool(false), Value::Bool(true)],
        vec![Value::Utf8("member\u{10400}".into()), Value::Bool(false), Value::Bool(true)],
        vec![Value::Utf8("member\u{ff21}".into()), Value::Bool(false), Value::Bool(true)],
        vec![Value::Utf8("rtdb".into()), Value::Bool(true), Value::Bool(true)],
        vec![Value::Utf8("reader".into()), Value::Bool(false), Value::Bool(false)],
        vec![Value::Utf8("role\u{10400}".into()), Value::Bool(false), Value::Bool(false)],
        vec![Value::Utf8("role\u{ff21}".into()), Value::Bool(false), Value::Bool(false)],
    ]);
    assert_eq!(query(&context, "SELECT passwd IS NULL AS redacted FROM pg_user").await, vec![vec![Value::Bool(true)]]);
}

#[tokio::test]
async fn sql_timers_and_counters_hide_other_databases() {
    let context = context(true, None);
    assert_eq!(
        query(&context, "SELECT name, count FROM xt.metrics_timers ORDER BY name, count").await,
        [vec![Value::Utf8("rtdb.replica.family.process".into()), Value::I64(2)]],
    );
    assert_eq!(
        query(&context, "SELECT name, count FROM xt.metrics_counters ORDER BY name, count").await,
        [
            vec![Value::Utf8("fixture.database".into()), Value::F64(2.0)],
            vec![Value::Utf8("fixture.process".into()), Value::F64(4.0)],
        ],
    );
}

#[tokio::test]
async fn metrics_tags_stream_as_arrow_and_declared_empty_catalogs_keep_their_schemas() {
    let missing = context(false, None);
    let context = context(true, None);
    let gauge = |name: &str, database: &str, value| vec![
        Value::Utf8(name.into()),
        Value::Map { entries: vec![(Value::Utf8("database".into()), Value::Utf8(database.into()))], sorted: false },
        Value::F64(value),
    ];
    assert_eq!(query(&context, "SELECT name, tags, value FROM xt.metrics_gauges ORDER BY name").await,
        vec![gauge("local", "rtdb", 2.0), gauge("process", "", 4.0)]);
    let prepared = PreparedSql::prepare("SELECT classid, refobjid FROM pg_depend", &context, Default::default()).unwrap();
    assert_eq!(prepared.prepared_schema().unwrap().len(), 2);
    assert!(query(&context, "SELECT * FROM pg_depend").await.is_empty());
    let prepared = PreparedSql::prepare("SELECT usename FROM pg_user", &missing, Default::default()).unwrap();
    let mut cursor = prepared.open_query(missing, vec![]).await.unwrap();
    assert_eq!(cursor.next_batch().await.unwrap_err().code.name, "rtdb.query/catalog-runtime-unavailable");
}

#[tokio::test]
async fn hidden_temporal_fields_bind_explicitly_and_stay_out_of_aliased_wildcards() {
    let context = context(false, Some(StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(2))])));
    assert_eq!(query(&context, "SELECT d.* FROM docs AS d(_id, v)").await, vec![vec![Value::I64(1), Value::I64(2)]]);
    assert_eq!(query(&context, "SELECT _system_from FROM docs FOR ALL SYSTEM_TIME").await, vec![vec![Value::Timestamp { value: 1, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) }]]);
    assert_eq!(query(&context, "SELECT _system_from, _valid_to FROM docs FOR ALL SYSTEM_TIME").await, vec![vec![Value::Timestamp { value: 1, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) }, Value::Null]]);
}

#[tokio::test]
async fn catalog_column_ordinals_put_internal_names_first_and_compare_utf16_within_each_group() {
    let document = StructFields::from([
        ("_id".into(), Value::I64(1)),
        ("alpha".into(), Value::I64(2)),
        ("zeta".into(), Value::I64(3)),
        ("\u{ff21}".into(), Value::I64(4)),
        ("\u{10400}".into(), Value::I64(5)),
    ]);
    let context = context(false, Some(document));
    let expected = ["_id", "_system_from", "_system_to", "_valid_from", "_valid_to", "alpha", "zeta", "\u{10400}", "\u{ff21}"]
        .into_iter().enumerate()
        .map(|(index, name)| vec![Value::Utf8(name.into()), Value::I32(index as i32 + 1)])
        .collect::<Vec<_>>();
    assert_eq!(query(&context,
        "SELECT column_name, ordinal_position FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'docs' ORDER BY ordinal_position"
    ).await, expected);
    assert_eq!(query(&context,
        "SELECT attname, attnum FROM pg_attribute JOIN pg_class ON attrelid = oid
         WHERE relname = 'docs' ORDER BY attnum"
    ).await, expected);
}

#[tokio::test]
async fn pg_type_discovers_native_float_array_element_types() {
    let context = context(false, None);
    assert_eq!(query(&context,
        "SELECT e.oid AS element_oid, a.oid AS array_oid, a.typname, a.typelem FROM pg_type e
         JOIN pg_type a ON e.typarray = a.oid
         WHERE e.oid IN (700, 701) ORDER BY element_oid"
    ).await, [
        vec![Value::I32(700), Value::I32(1021), Value::Utf8("_float4".into()), Value::I32(700)],
        vec![Value::I32(701), Value::I32(1022), Value::Utf8("_float8".into()), Value::I32(701)],
    ]);
}

#[tokio::test]
async fn information_schema_select_star_projects_columns_in_alphabetical_order() {
    let context = context(false, None);
    let projected = |sql| {
        PreparedSql::prepare(sql, &context, Default::default()).unwrap()
            .prepared_schema().unwrap().fields().iter().map(|field| field.name.clone()).collect::<Vec<_>>()
    };
    assert_eq!(
        projected("SELECT * FROM information_schema.key_column_usage LIMIT 5"),
        ["column_name", "constraint_catalog", "constraint_name", "constraint_schema", "ordinal_position", "position_in_unique_constraint", "table_catalog", "table_name", "table_schema"],
    );
    assert_eq!(
        projected("SELECT * FROM information_schema.table_constraints LIMIT 5"),
        ["constraint_catalog", "constraint_name", "constraint_schema", "constraint_type", "initially_deferred", "is_deferrable", "table_catalog", "table_name", "table_schema"],
    );
    assert_eq!(
        projected("SELECT * FROM information_schema.tables LIMIT 0"),
        ["table_catalog", "table_name", "table_schema", "table_type"],
    );
}
