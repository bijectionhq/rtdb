use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::read_value;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_format::trie::TrieConfig;
use rtdb_plan::{Binder,Catalog,Expr,NamedExpr,QualifiedTable,Relation,RelationNode,Schema,TableBinding,TemporalFilter};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use super::dml::{self, Lowered, RowKind, RowWrite};
use rtdb_sql::PrepareOptions;
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::position::{TransactionKey, TxId};
use {rtdb_value::{error::Result, time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, logical::{LogicalType, ScalarType}, ordered::StructFields, value::Value}};
use rtdb_storage_encoding::value::Value as V;
use tokio_util::sync::CancellationToken;

struct EmptyCatalog;
impl Catalog for EmptyCatalog {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self,_: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self,_: &str) -> Result<Vec<TableBinding>> { Ok(vec![]) }
}

#[test]
fn patch_lowering_preserves_direct_endpoint_forms_and_rejects_scalar_operators() {
    for clause in ["","FOR VALID_TIME FROM NULL TO NULL","FOR VALID_TIME FROM CURRENT_TIMESTAMP","FOR VALID_TIME FROM NOW()","FOR VALID_TIME FROM CURRENT_TIMESTAMP() TO NOW()","FOR VALID_TIME FROM DATE '2020-01-01' TO TIMESTAMP '2021-01-01Z'","FOR VALID_TIME FROM $1 TO $2"] {
        let sql = format!("PATCH INTO docs {clause} RECORDS {{_id: 1, v: 2}}");
        let Lowered::Rows(RowWrite { input, kind: RowKind::Patch { .. }, .. }) = lower_sql(&sql,&EmptyCatalog,&PrepareOptions::default()).unwrap_or_else(|error| panic!("{sql}: {error:?}")) else { panic!() };
        assert_eq!(input.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(),["doc","_valid_from","_valid_to"],"{sql}");
    }
    for bound in ["FALSE","CURRENT_TIMESTAMP(6)","CURRENT_DATE","COALESCE($1, TIMESTAMP '2020-01-01Z')","CAST('2020-01-01Z' AS TIMESTAMP)","CAST(CURRENT_TIMESTAMP AS TIMESTAMP WITH TIME ZONE)","CAST(NOW() AS TIMESTAMP)","'2020-01-01Z'","1","TIMESTAMP '2020-01-01Z' + INTERVAL '1' DAY"] {
        let sql = format!("PATCH INTO docs FOR VALID_TIME FROM {bound} RECORDS {{_id: 1, v: 2}}");
        assert_eq!(lower_sql(&sql,&EmptyCatalog,&PrepareOptions::default()).unwrap_err().code.name,"rtdb.plan/patch-endpoint","{sql}");
    }
}

#[test]
fn a_patch_of_supplied_iids_still_fills_valid_time_gaps() {
    fn gaps(input: &Relation) -> usize {
        let here = usize::from(matches!(input.node(), RelationNode::PatchGaps { .. }));
        here + input.children().iter().map(|child|gaps(child)).sum::<usize>()
    }
    let Lowered::Rows(RowWrite { table, input, kind: RowKind::Patch { .. }, .. }) = lower_sql("PATCH INTO docs RECORDS {_id: 1, v: 2}",&EmptyCatalog,&PrepareOptions::default()).unwrap() else { panic!() };
    let mut binder = Binder::after(input.schema()).unwrap();
    let doc = input.schema().fields().iter().find(|field| field.name == "doc").unwrap().clone();
    let iid = Expr::Literal(Value::FixedSizeBinary(vec![0; 16]));
    let supplied = Arc::new(input.project(vec![
        NamedExpr { field: binder.field("_iid",None,iid.data_type()).unwrap(), expr: iid },
        NamedExpr { field: binder.field("doc",None,doc.data_type.clone()).unwrap(), expr: doc.expression() },
    ]).unwrap());
    let RowWrite { input, kind: RowKind::Put { read_at: None }, .. } = dml::patch(table,supplied,TemporalFilter::All,None,&EmptyCatalog).unwrap() else { panic!() };
    assert_eq!(gaps(&input),1);
    assert_eq!(input.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(),["_valid_from","_valid_to","doc"]);
}

#[test]
fn patch_all_valid_time_is_rejected() {
    for clause in ["FOR ALL VALID_TIME", "FOR VALID_TIME ALL"] {
        let sql = format!("PATCH INTO docs {clause} RECORDS {{_id: 1}}");
        let error = lower_sql(&sql, &EmptyCatalog, &PrepareOptions::default()).unwrap_err();
        assert_eq!(error.code.name, "rtdb.sql/sql-error");
        assert_eq!(error.message.as_deref(), Some("Invalid temporal clause for RECORDS"));
    }
    assert!(rtdb_sql::parse_in("SELECT * FROM docs FOR ALL VALID_TIME", &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok());
}

fn lower_sql(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<Lowered> {
    lower_sql_in(sql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

fn lower_sql_in(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions, memory: &Arc<MemoryBudget>) -> rtdb_value::error::Result<Lowered> {
    dml::statement(rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, memory)?.statement)
}

/// The catalog the binding tests bind against: `public` tables of four typed columns.
struct Docs;
impl Catalog for Docs {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into(), "archive".into()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        Ok((name.table.schema == "public").then(|| TableBinding::new(name.clone(), Some(if name.database == "xtdb" { 16384 } else { 20000 }), StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("region".into(), LogicalType::Scalar(ScalarType::Utf8)),
            ("price".into(), LogicalType::Scalar(ScalarType::I64)),
            ("ExactName".into(), LogicalType::Scalar(ScalarType::Bool)),
        ]))))
    }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

#[test]
fn patch_records_null_valid_time_4448_patches_over_all_valid_time() {
    let mutation = lower_sql_in("PATCH INTO foo FOR PORTION OF VALID_TIME FROM NULL TO NULL RECORDS {_id: 1, price: 42}", &Docs, &PrepareOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
    let Lowered::Rows(RowWrite { input, kind: RowKind::Patch { .. }, .. }) = mutation else { panic!("Expected patch plan") };
    assert_eq!(input.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["doc", "_valid_from", "_valid_to"]);
    let mut bounds = Vec::new();
    for expr in input.expressions() {
        expr.visit(&mut |expr| { if let Expr::Literal(Value::Timestamp { value, .. }) = expr { bounds.push(*value); } });
    }
    assert_eq!(bounds, [i64::MIN, i64::MAX]);
}

#[test]
fn sql_writes_carry_no_iid_for_the_resolver_to_derive() {
    for sql in ["INSERT INTO foo (_id, price) VALUES (1, 2)", "UPDATE foo SET price = 3 WHERE _id = 1", "PATCH INTO foo RECORDS {_id: 1, price: 4}"] {
        let Lowered::Rows(RowWrite { input, kind: RowKind::Put { .. } | RowKind::Patch { .. }, .. }) = lower_sql_in(sql, &Docs, &PrepareOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap() else { panic!("{sql} writes documents") };
        assert!(input.schema().fields().iter().all(|field| field.name != "_iid"), "{sql}");
        let mut calls = false;
        for expr in input.expressions() { expr.visit(&mut |expr| { if matches!(expr, Expr::Call { dispatch, .. } if dispatch.scalar_id().canonical_name() == "_iid") { calls = true; } }); }
        assert!(!calls, "{sql}");
    }
}

#[test]
fn update_subqueries_preserve_target_fields_without_persisting_apply_helpers() {
    let mutation = lower_sql_in("UPDATE foo AS f SET price = (SELECT f.price + 1) WHERE EXISTS (SELECT 1 WHERE f._id = 1)", &Docs, &PrepareOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
    let Lowered::Rows(RowWrite { input, kind: RowKind::Put { .. }, .. }) = mutation else { panic!("expected put mutation") };
    let RelationNode::Project { expressions, .. } = input.node() else { panic!("expected canonical projection") };
    let Expr::RowCopy(fields) = &expressions.iter().find(|expression| expression.field.name == "doc").unwrap().expr else { panic!("expected document") };
    assert_eq!(fields.iter().map(|field| field.name.as_str()).collect::<BTreeSet<_>>(), BTreeSet::from(["_id", "ExactName", "price", "region"]));
}

#[test]
fn an_update_s_put_names_the_field_each_row_was_read_at_and_an_insert_s_names_none() {
    let put = |sql: &str| {
        let Lowered::Rows(RowWrite { input, kind: RowKind::Put { read_at }, .. }) = lower_sql_in(sql, &Docs, &PrepareOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap() else { panic!("{sql} puts") };
        (input, read_at)
    };
    let (update, read_at) = put("UPDATE foo SET price = 3 WHERE _id = 1");
    let read_at = read_at.expect("an update's put names the field its rows were read at");
    let fields = update.schema().fields();
    assert_eq!(fields.len(), 4, "{fields:?}");
    assert_eq!(fields[3].id, read_at, "the read-at field follows the put's valid time and document");
    assert_eq!(fields[3].data_type, LogicalType::Scalar(ScalarType::FixedSizeBinary(16)), "it holds the iid the row was read at");
    assert_eq!(fields[..3].iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["_valid_from", "_valid_to", "doc"]);
    let (insert, read_at) = put("INSERT INTO foo (_id, price) VALUES (1, 2)");
    assert_eq!(read_at, None, "an insert moves no row");
    assert_eq!(insert.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["_valid_from", "_valid_to", "doc"]);
}

#[test]
fn update_evaluates_each_set_expression_once_per_row() {
    fn count_calls(relation: &Relation, target: &str) -> usize {
        let mut count = 0;
        for expr in relation.expressions() {
            expr.visit(&mut |expr| {
                if matches!(expr, Expr::Call { dispatch, .. } if dispatch.scalar_id().canonical_name() == target) {
                    count += 1;
                }
            });
        }
        count + relation.children().into_iter().map(|child| count_calls(child, target)).sum::<usize>()
    }
    let mutation = lower_sql_in("UPDATE foo SET region = CAST(GEN_RANDOM_UUID() AS TEXT) WHERE _id = 1", &Docs, &PrepareOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
    let Lowered::Rows(RowWrite { input, kind: RowKind::Put { .. }, .. }) = mutation else { panic!("expected put mutation") };
    assert_eq!(count_calls(&input, "gen_random_uuid"), 1, "SET RHS must be evaluated once before change detection and projection");
}

fn period_context(timezone: &str) -> Arc<QueryContext> {
    let memory = MemoryBudget::new(1 << 27);
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let mut first = TransactionBuffer::new(state.value().snapshot(), TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) }, Arc::clone(&memory)).unwrap();
    first.put(TableRef::new("public", "foo"), StructFields::from([("_id".into(), V::I64(1)), ("v".into(), V::Utf8("old".into()))]), Interval::new(Timestamp(10), Timestamp(30)).unwrap()).unwrap();
    first.put(TableRef::new("public", "bar"), StructFields::from([("_id".into(), V::I64(2)), ("v".into(), V::Utf8("bar".into()))]), Interval::new(Timestamp(20), Timestamp::MAX).unwrap()).unwrap();
    first.put(TableRef::new("xt", "txs"), StructFields::from([("_id".into(), V::I64(3))]), Interval::new(Timestamp(10), Timestamp(30)).unwrap()).unwrap();
    first.put(TableRef::new("xt", "events"), StructFields::from([("_id".into(), V::I64(4))]), Interval::new(Timestamp(10), Timestamp(30)).unwrap()).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    let mut second = TransactionBuffer::new(state.value().snapshot(), TransactionKey { tx_id: TxId(1), system_time: Timestamp(200) }, Arc::clone(&memory)).unwrap();
    second.put(TableRef::new("public", "foo"), StructFields::from([("_id".into(), V::I64(1)), ("v".into(), V::Utf8("new".into()))]), Interval::new(Timestamp(10), Timestamp(30)).unwrap()).unwrap();
    state.apply(&second.stage().unwrap()).unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, memory, Timestamp(25), timezone, rtdb_domain::scope::ScopeFilter::Database, QueryOptions { batch_rows: 1, ..Default::default() }, &CancellationToken::new()).unwrap()
}

async fn collect_rows(relation: Arc<Relation>, context: Arc<QueryContext>) -> Result<(Schema, Vec<Vec<V>>)> {
    let schema = relation.schema().clone();
    let mut cursor = PreparedQuery::new(relation)?.execute(context, vec![]).await?;
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        let batch = page.as_record_batch();
        for row in 0..batch.num_rows() {
            rows.push(batch.schema().fields().iter().zip(batch.columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    Ok((schema, rows))
}

#[tokio::test]
async fn dated_inserts_claim_only_their_inputs_and_observe_the_session_zone() -> Result<()> {
    use rtdb_storage_encoding::logical::TimeUnit;
    let zone = "America/New_York";
    let context = period_context(zone);
    let options = PrepareOptions { default_timezone: zone.into(), ..PrepareOptions::default() };
    let bounds = "DATE '2020-03-08', TIMESTAMP '2020-03-09 00:00:00'";
    for (source, tables) in [
        (format!("VALUES (1, {bounds})"), BTreeSet::new()),
        (format!("SELECT _id, {bounds} FROM foo"), BTreeSet::from([TableRef::new("public", "foo")])),
    ] {
        let sql = format!("INSERT INTO dated (_id, _valid_from, _valid_to) {source}");
        let Lowered::Rows(RowWrite { input, .. }) = lower_sql(&sql, &context.catalog, &options)? else { panic!("expected insert") };
        let query = PreparedQuery::new(Arc::clone(&input))?;
        let claim = query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&[]));
        let regions = claim.regions().expect("a temporal cast should not claim the entire database");
        assert_eq!(regions.iter().map(|region| region.table().clone()).collect::<BTreeSet<_>>(), tables);
        let rows = collect_rows(input, Arc::clone(&context)).await?.1;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], V::instant(1_583_643_600_000_000, TimeUnit::Microsecond, "UTC"));
        assert_eq!(rows[0][1], V::instant(1_583_726_400_000_000, TimeUnit::Microsecond, "UTC"));
    }
    Ok(())
}

#[tokio::test]
async fn insert_without_returning_keeps_the_renamed_columns_of_each_copied_document() {
    let context = period_context("UTC");
    for sql in [
        "INSERT INTO foo (_id,v) VALUES (-1,'first'), (2,'second')",
        "INSERT INTO foo (_id,v) SELECT * FROM (VALUES (-1,'first'), (2,'second')) AS t(id,name)",
    ] {
        let lowered = lower_sql(sql, &context.catalog, &PrepareOptions::default()).unwrap();
        let Lowered::Rows(RowWrite { input, returning: None, .. }) = lowered else { panic!("expected insert") };
        let rows = collect_rows(input, Arc::clone(&context)).await.unwrap().1;
        assert_eq!(rows.len(), 2);
        for (row, (id, value)) in rows.iter().zip([(-1, "first"), (2, "second")]) {
            let V::Struct(doc) = &row[2] else { panic!("expected document") };
            assert_eq!(doc, &BTreeMap::from([("_id".into(), V::I64(id)), ("v".into(), V::Utf8(value.into()))]));
        }
    }
}

#[tokio::test]
async fn dml_period_names_keep_physical_null_scan_and_never_become_document_fields() {
    let context = period_context("UTC");
    let mutation = lower_sql("UPDATE foo SET v=LOWER(_valid_time)", &context.catalog, &PrepareOptions::default()).unwrap();
    let Lowered::Rows(RowWrite { input, kind: RowKind::Put { .. }, .. }) = mutation else { panic!("Expected put") };
    let rows = collect_rows(input, Arc::clone(&context)).await.unwrap().1;
    let V::Struct(doc) = &rows[0][2] else { panic!("Expected document") };
    assert_eq!(doc, &BTreeMap::from([("_id".into(), V::I64(1)), ("v".into(), V::Null)]));
    assert!(lower_sql("ERASE FROM foo WHERE _valid_time IS NULL", &context.catalog, &PrepareOptions::default()).is_err());
    let Lowered::Rows(RowWrite { input, kind: RowKind::Delete, .. }) = lower_sql("DELETE FROM foo WHERE _valid_time IS NULL", &context.catalog, &PrepareOptions::default()).unwrap() else { panic!("Expected delete") };
    assert_eq!(collect_rows(input, context).await.unwrap().1.len(), 1);
}

#[test]
fn a_catalog_statement_lowers_as_bound_and_a_query_is_no_transaction_statement() {
    let Lowered::Catalog(rtdb_plan::Ddl::CreateOrderedIndex { name, columns, .. }) = lower_sql("CREATE INDEX by_price ON foo (price)", &Docs, &PrepareOptions::default()).unwrap()
    else { panic!("a catalog statement lowers as bound") };
    assert_eq!((name.as_str(), columns), ("by_price", vec!["price".to_owned()]));
    assert!(matches!(lower_sql("ASSERT TRUE", &Docs, &PrepareOptions::default()).unwrap(), Lowered::Assert { .. }));
    assert_eq!(lower_sql("SELECT 1", &Docs, &PrepareOptions::default()).unwrap_err().code.name, "rtdb.sql/invalid-sql-tx-op");
}
