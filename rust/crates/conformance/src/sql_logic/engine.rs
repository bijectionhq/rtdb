use async_trait::async_trait;
use regex::Regex;
use rtdb_columnar::{estimate_read_value_bytes, read_value};
use rtdb_budget::memory::MemoryReservation;
use rtdb_session::node_runtime::{Node, NodeOptions, NodeServices};
use rtdb_session::connection::NativeSessionService;
use rtdb_cell::PlacementAt;
use rtdb_session::serving::Attachment;
use rtdb_auth::{Clock, DatabaseAccess, SessionIdentity};
use rtdb_session::connection::NativeSession;
use rtdb_testkit::placed::TestCell;
use rtdb_session::connection::AutonomousTxOptions;
use rtdb_plan::{Catalog, CatalogUser, CatalogUsers, Identifier, QualifiedTable, Statement, TableBinding};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::PreparedQuery;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_tx::{Documents, TxOp};
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType, ScalarType, TimeUnit}, id::TableRef, timestamp::Timestamp, value::Value};
use serde_json::{Value as Json, json};
use sqlparser::{ast, dialect::GenericDialect, parser::Parser};
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_value::ordered::StructFields;
use super::{Error, Options, Record, format};

mod dependencies;

struct Identity;
impl TransactionAuthorization for Identity { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
#[async_trait]
impl SessionIdentity for Identity {
    fn user(&self) -> Option<&str> { None }
    async fn revalidate(&self, _: Timestamp) -> Result<()> { Ok(()) }
    fn authorize_database(&self, _: &str, _: DatabaseAccess) -> Result<()> { Ok(()) }
}
struct RuntimeCatalog;
impl CatalogUsers for RuntimeCatalog {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { true }
}
impl CatalogMetrics for RuntimeCatalog {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
}
/// The one clock the node and the cell's writer read: from 2020-01-01, a millisecond on at each reading.
struct TickClock(AtomicI64);
impl TickClock { fn tick(&self) -> Timestamp { Timestamp(self.0.fetch_add(1000, Ordering::SeqCst)) } }
impl Clock for TickClock { fn now(&self) -> Timestamp { self.tick() } }

const DATABASE: uuid::Uuid = uuid::Uuid::from_u128(0x534c_545f_6c6f_6769_63);

/// A node serving `xtdb`, a Multi writer placed on an in-memory test cell.
pub(crate) struct Running { pub node: Node, owner: tokio::task::JoinHandle<Result<()>>, pub(crate) serving: Arc<Attachment>, _cell: TestCell }
impl Running {
    pub async fn open() -> std::result::Result<Self, Error> {
        Self::open_with_clock(Arc::new(TickClock(AtomicI64::new(1_577_836_800_000_000))), "Europe/London").await
    }

    pub(crate) async fn open_with_clock(clock: Arc<dyn Clock>, timezone: &str) -> std::result::Result<Self, Error> {
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || clock.now())
        });
        cell.create(DATABASE).await;
        let serving = Arc::new(Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(cell.writer(DATABASE, 1).await), Arc::clone(&cell.memory)).with_writer_gate());
        let options = NodeOptions { default_timezone: timezone.into(), ..NodeOptions::default() };
        let services = NodeServices { clock: clock.clone(),
            ..rtdb_host::node_assembly::local_services(Arc::new(Identity), Arc::new(RuntimeCatalog), Arc::new(RuntimeCatalog), &rtdb_metrics::ProcessClock) };
        let (node, driver) = rtdb_host::node_assembly::open(options, services).await?;
        let owner = tokio::spawn(driver.run());
        let permit = node.try_reserve_placed_open()?.ok_or_else(|| gap("A fresh node has no placed open slot"))?;
        let placement = PlacementAt { database: DATABASE, version: 1, segment: 0 };
        node.attach_multi("xtdb".into(), Arc::clone(&serving), placement, permit).await?;
        Ok(Self { node, owner, serving, _cell: cell })
    }

    pub(crate) fn session(&self) -> Result<NativeSession<NativeSessionService<Node>>> {
        self.node.session("xtdb", Arc::new(Identity))
    }
    pub async fn close(self) -> std::result::Result<(), Error> {
        let closed = self.serving.close_writer().await.map_err(Error::from);
        self.node.shutdown();
        let joined = match self.owner.await { Ok(result) => result.map_err(Error::from), Err(error) => Err(Error::from(error)) };
        super::combine(joined, closed)
    }
}

#[derive(Clone)]
pub(super) enum Bookkeeping { Ready { tables: BTreeMap<String, Vec<String>>, views: BTreeMap<String, String> }, Nil }
impl Default for Bookkeeping {
    fn default() -> Self { Self::Ready { tables: BTreeMap::new(), views: BTreeMap::new() } }
}
impl Bookkeeping {
    fn validate_size(&self) -> Result<()> {
        let Self::Ready { tables, views } = self else { return Ok(()); };
        let sizes = tables.iter().flat_map(|(name, columns)| std::iter::once(name.len() + 256).chain(columns.iter().map(|column| column.len() + 64)))
            .chain(views.iter().map(|(name, query)| name.len().saturating_add(query.len()).saturating_add(256)));
        let bytes = sizes.fold(0usize, usize::saturating_add);
        if bytes > 16 * 1024 * 1024 { Err(gap("Synthetic bookkeeping exceeds retained size limit")) } else { Ok(()) }
    }
}
pub(super) struct Engine { node: Node, session: NativeSession<NativeSessionService<Node>>, pub state: Bookkeeping }
impl Engine {
    pub fn new(node: Node) -> Result<Self> { Ok(Self { session: node.session("xtdb", Arc::new(Identity))?, node, state: Bookkeeping::default() }) }
    pub fn valid(&self) -> bool { matches!(self.state, Bookkeeping::Ready { .. }) }
    async fn submit(&mut self, operation: TxOp) -> Result<()> {
        let result = self.session.state_mut().execute_tx(vec![operation.into()], AutonomousTxOptions::default()).await?;
        if result.committed() { Ok(()) } else { Err(result.error().cloned().unwrap_or_else(|| Anomaly::fault("xtdb/tx-aborted", "Transaction aborted"))) }
    }
    pub async fn statement(&mut self, sql: &str, options: &Options) -> Result<(Bookkeeping, &'static str)> {
        let mut next = self.state.clone();
        if Regex::new(r"(?is)^\s*CREATE\s+(UNIQUE\s+)?INDEX\s+(\w+)\s+ON\s+(\w+)\s*\((.+)\)\s*$").expect("constant regex").is_match(sql) {
            return Ok((next, "ignored_index"));
        }
        if options.direct_sql {
            self.submit(TxOp::Sql { sql: sql.into(), args: None }).await?;
            return Ok((next, "direct_sql"));
        }
        let Bookkeeping::Ready { tables, views } = &mut next else { return Err(gap("Synthetic statement requires an available engine")); };
        if let Some(captures) = Regex::new(r"(?is)^\s*CREATE\s+TABLE\s+(\w+)\s*\((.+)\)\s*$").expect("constant regex").captures(sql) {
            if !sql.starts_with("CREATE TABLE") && !captures[2].split(',').any(|column| column.split_whitespace().count() > 1) {
                return Ok((Bookkeeping::Nil, "unhandled_visitor_returns_nil"));
            }
            let name = captures[1].to_owned();
            if tables.contains_key(&name) { return Err(Anomaly::incorrect("rtdb.conformance/slt-assertion", "Synthetic table already exists")); }
            tables.insert(name, captures[2].split(',').filter_map(|column| column.split_whitespace().next().map(str::to_owned)).collect());
            next.validate_size()?;
            return Ok((next, "synthetic_create_table"));
        }
        if let Some(captures) = Regex::new(r"(?is)^\s*CREATE\s+VIEW\s+(\w+)\s+AS\s+(.+)\s*$").expect("constant regex").captures(sql) {
            let name = captures[1].to_owned();
            if views.contains_key(&name) { return Err(Anomaly::incorrect("rtdb.conformance/slt-assertion", "Synthetic view already exists")); }
            views.insert(name, captures[2].to_owned());
            next.validate_size()?;
            return Ok((next, "synthetic_create_view"));
        }
        if sql.starts_with("CREATE TABLE") || sql.starts_with("CREATE VIEW") {
            return Err(Anomaly::incorrect("rtdb.conformance/slt-create-record", "Synthetic CREATE regex did not produce a record"));
        }
        let mut statements = Parser::parse_sql(&GenericDialect {}, sql).map_err(|error| Anomaly::incorrect("xtdb.sql/parse-error", error.to_string()))?;
        if statements.len() != 1 { return Err(gap("Non-direct parser produced other than one statement")); }
        let ast::Statement::Insert(insert) = statements.remove(0) else {
            return Ok((Bookkeeping::Nil, "unhandled_visitor_returns_nil"));
        };
        let Some(query) = &insert.source else { return Err(gap("Non-direct INSERT has no source")); };
        let ast::SetExpr::Values(values) = query.body.as_ref() else {
            self.submit(TxOp::Sql { sql: sql.into(), args: None }).await?;
            return Ok((next, "insert_subquery_sql"));
        };
        let ast::TableObject::TableName(name) = &insert.table else { return Err(gap("Non-direct INSERT target is not a named table")); };
        let name = object_name(name)?;
        let columns = if insert.columns.is_empty() { tables.get(&name).cloned().unwrap_or_default() }
            else { insert.columns.iter().map(object_name).collect::<Result<Vec<_>>>()? };
        let mut documents = Vec::new();
        for row in &values.rows {
            let expressions = row.expressions();
            if expressions.len() == 1 && columns.len() != 1 { return Err(Anomaly::incorrect("rtdb.conformance/slt-assertion", "Single-expression insert requires exactly one synthetic column")); }
            let mut document = StructFields::from([("_id".into(), Value::Uuid(*uuid::Uuid::new_v4().as_bytes()))]);
            for (column, expression) in columns.iter().zip(expressions) { document.insert(Identifier::unquoted(column).normalized(), literal(expression)?); }
            documents.push(document);
        }
        self.submit(TxOp::PutDocs { table: TableRef::new("public", name), documents: Documents::new(documents, self.node.memory())?, valid_from: None, valid_to: None }).await?;
        Ok((next, "synthetic_insert_documents"))
    }
    pub async fn query(&mut self, record: &Record, variables: &BTreeMap<String, Option<String>>, options: &Options) -> Result<(Json, Vec<Arc<MemoryReservation>>)> {
        let mut basis = self.session.state_mut().read_basis().await?;
        basis.timezone = "UTC".into();
        if let Some(Some(value)) = variables.get("CURRENT_TIMESTAMP") {
            basis.current_time = rtdb_value::instant_text::Instant::parse_iso(value)?;
        }
        let token = self.session.state().cancellation().child_token();
        let context = self.session.query_context_at(&basis, &token).await?;
        let sql = record.sql.as_deref().unwrap_or("");
        let catalog = HiddenIdCatalog { delegate: &context.catalog, hide: !options.direct_sql };
        let mut prepared = rtdb_sql::prepare_in(sql, &catalog, &rtdb_sql::PrepareOptions { default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..rtdb_sql::PrepareOptions::default() }, &context.memory)?;
        let Statement::Query(relation) = prepared.statement else { return Err(Anomaly::incorrect("xtdb/not-a-query", "Statement is not a query")); };
        let relation = if options.direct_sql { relation } else { dependencies::restore_dependencies_in(&relation, &context.catalog, &context.memory)? };
        prepared.statement = Statement::Query(relation);
        let mut cursor = PreparedQuery::from_prepared(prepared, &context.memory)?.execute(context.clone(), vec![]).await?;
        let mut bytes = cursor.schema().fields().iter().try_fold(8192usize, |bytes, field| {
            let field = field.data_type.retained_bytes()?.checked_add(field.name.len()).and_then(|bytes| bytes.checked_mul(32)).ok_or_else(|| gap("SLT schema size overflow"))?;
            bytes.checked_add(field).ok_or_else(|| gap("SLT schema size overflow"))
        })?;
        if bytes > options.max_result_bytes { return Err(gap("SLT schema exceeded configured byte retention limit")); }
        let mut charges: Vec<Arc<MemoryReservation>> = vec![context.memory.reserve(bytes)?];
        let schema = cursor.schema().fields().iter().map(|field| json!({"name":field.name,"type":field.data_type})).collect::<Vec<_>>();
        let mut rows = Vec::new();
        let mut actual_values = 0usize;
        let types = record.type_string.as_deref().unwrap_or("").as_bytes();
        while let Some(batch) = cursor.next_batch().await? {
            let batch = batch.batch();
            for row in 0..batch.num_rows() {
                if rows.len() >= options.max_rows { return Err(gap("SLT result exceeded configured row retention limit")); }
                let mut output = Vec::with_capacity(types.len().min(batch.num_columns()));
                let mut retained = output.capacity().checked_mul(std::mem::size_of::<String>()).and_then(|bytes| bytes.checked_add(64)).ok_or_else(|| gap("SLT row size overflow"))?;
                actual_values += batch.num_columns();
                for ((kind, field), array) in types.iter().zip(batch.schema().fields()).zip(batch.columns()) {
                    // Reading and formatting are charged for the cell alone; only its formatted text is retained.
                    let _read = context.memory.reserve(estimate_read_value_bytes(field, array.as_ref(), row)?.checked_mul(8).ok_or_else(|| gap("SLT row size overflow"))?)?;
                    let value = read_value(field, array.as_ref(), row)?;
                    let bound = format::allocation_bound(*kind, &value)?;
                    let _formatting = context.memory.reserve(bound.checked_mul(4).ok_or_else(|| gap("SLT formatted size overflow"))?)?;
                    let text = format::cell(*kind, &value, bound)?;
                    retained = retained.checked_add(text.capacity()).ok_or_else(|| gap("SLT result size overflow"))?;
                    output.push(text);
                }
                bytes = bytes.checked_add(retained).ok_or_else(|| gap("SLT result size overflow"))?;
                if bytes > options.max_result_bytes { return Err(gap("SLT result exceeded configured byte retention limit")); }
                charges.push(context.memory.reserve(retained)?);
                rows.push(output);
            }
        }
        let row_count = rows.len();
        let result = format::finish(rows, record.sort.as_deref().unwrap_or("nosort"))?;
        Ok((json!({"text":result,"rows":row_count,"values":actual_values,"schema":schema,
                  "basis":{"current_time_micros":basis.current_time.as_micros()?.0,"timezone":"UTC","snapshot_token":basis.resume_token.as_deref()}}), charges))
    }
}

struct HiddenIdCatalog<'a> { delegate: &'a dyn Catalog, hide: bool }
impl HiddenIdCatalog<'_> { fn filter(&self, mut binding: TableBinding) -> TableBinding { if self.hide { binding.columns.remove("_id"); } binding } }
impl Catalog for HiddenIdCatalog<'_> {
    fn default_database(&self) -> &str { self.delegate.default_database() }
    fn databases(&self) -> BTreeSet<String> { self.delegate.databases() }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(self.delegate.table(name)?.map(|binding| self.filter(binding))) }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> { Ok(self.delegate.tables(database)?.into_iter().map(|binding| self.filter(binding)).collect()) }
}

fn object_name(name: &ast::ObjectName) -> Result<String> {
    let parts = name.0.iter().map(|part| part.as_ident().map(|identifier| Identifier { text: identifier.value.clone(), quoted: identifier.quote_style.is_some() }.normalized()).ok_or_else(|| gap("Non-identifier object name"))).collect::<Result<Vec<_>>>()?;
    Ok(parts.join("."))
}
fn literal(expression: &ast::Expr) -> Result<Value> {
    match expression {
        ast::Expr::Value(value) => match &value.value {
            ast::Value::Null => Ok(Value::Null), ast::Value::Boolean(value) => Ok(Value::Bool(*value)),
            ast::Value::Number(value, _) => if value.contains(['.', 'e', 'E']) { value.parse().map(Value::F64).map_err(|_| gap("Invalid floating literal")) } else { value.parse().map(Value::I64).map_err(|_| gap("Integer literal exceeds pinned long range")) },
            ast::Value::SingleQuotedString(value) => Ok(Value::Utf8(value.clone())),
            ast::Value::DollarQuotedString(value) => Ok(Value::Utf8(value.value.clone())),
            ast::Value::HexStringLiteral(value) => {
                if value.len() % 2 != 0 { return Err(Anomaly::incorrect("xtdb.sql/parse-error", "Odd-length binary literal")); }
                (0..value.len()).step_by(2).map(|index| u8::from_str_radix(&value[index..index + 2], 16).map_err(|_| Anomaly::incorrect("xtdb.sql/parse-error", "Invalid binary literal"))).collect::<Result<Vec<_>>>().map(Value::Binary)
            }
            _ => Err(gap("Unqualified synthetic insert literal")),
        },
        ast::Expr::Nested(expression) => literal(expression),
        ast::Expr::UnaryOp { op: ast::UnaryOperator::Plus, expr } => literal(expr),
        ast::Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr } => {
            if let ast::Expr::Value(value) = expr.as_ref() {
                if matches!(&value.value, ast::Value::Number(value, _) if value == "9223372036854775808") { return Ok(Value::I64(i64::MIN)); }
            }
            match literal(expr)? { Value::I64(value) => value.checked_neg().map(Value::I64).ok_or_else(|| gap("Synthetic negation overflow")), Value::F64(value) => Ok(Value::F64(-value)), _ => Err(expression_data_error()) }
        }
        ast::Expr::Array(array) => array.elem.iter().map(literal).collect::<Result<Vec<_>>>().map(Value::list),
        ast::Expr::Dictionary(fields) => fields.iter().map(|field| Ok((Identifier { text: field.key.value.clone(), quoted: field.key.quote_style.is_some() }.normalized(), literal(&field.value)?))).collect::<Result<StructFields<_>>>().map(Value::Struct),
        ast::Expr::TypedString(value) => {
            let data_type = match value.data_type.to_string().to_uppercase().as_str() {
                "DATE" => ScalarType::DateDay,
                "TIME" => ScalarType::Time { unit: TimeUnit::Nanosecond, bit_width: 64 },
                "TIMESTAMP" => ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: None },
                "UUID" => ScalarType::Uuid,
                _ => return Err(gap("Unqualified synthetic typed string")),
            };
            let ast::Value::SingleQuotedString(value) = &value.value.value else { return Err(gap("Unqualified synthetic typed string form")); };
            rtdb_expr::cast(&Value::Utf8(value.clone()), &LogicalType::Scalar(data_type), "Europe/London")
        }
        ast::Expr::BinaryOp { .. } | ast::Expr::Function(_) | ast::Expr::Cast { .. } | ast::Expr::UnaryOp { .. } => Err(expression_data_error()),
        _ => Err(gap("Unqualified synthetic INSERT expression-data form")),
    }
}
fn expression_data_error() -> Anomaly { Anomaly::unsupported("rtdb.conformance/slt-symbol-value", "Pinned synthetic insert stores an unevaluated expression list whose Symbol has no Arrow value type") }
pub(super) fn gap(message: &str) -> Anomaly { Anomaly::unsupported("rtdb.conformance/slt-harness-gap", message) }

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn synthetic_literal_translation_does_not_evaluate_arithmetic() {
        let statements = Parser::parse_sql(&GenericDialect {}, "INSERT INTO t VALUES(NULL,-102,TRUE,'101',104.5)").unwrap();
        let ast::Statement::Insert(insert) = &statements[0] else { panic!() };
        let ast::SetExpr::Values(values) = insert.source.as_ref().unwrap().body.as_ref() else { panic!() };
        assert_eq!(values.rows[0].expressions().iter().map(literal).collect::<Result<Vec<_>>>().unwrap(), vec![Value::Null, Value::I64(-102), Value::Bool(true), Value::Utf8("101".into()), Value::F64(104.5)]);
        let statements = Parser::parse_sql(&GenericDialect {}, "INSERT INTO t VALUES(100+4)").unwrap();
        let ast::Statement::Insert(insert) = &statements[0] else { panic!() };
        let ast::SetExpr::Values(values) = insert.source.as_ref().unwrap().body.as_ref() else { panic!() };
        assert_eq!(literal(&values.rows[0].expressions()[0]).unwrap_err().code, "rtdb.conformance/slt-symbol-value");
    }
    #[test] fn synthetic_bookkeeping_has_a_retained_size_limit() {
        assert!(Bookkeeping::default().validate_size().is_ok());
        let state = Bookkeeping::Ready { tables: BTreeMap::new(), views: BTreeMap::from([("v".into(), "x".repeat(16 * 1024 * 1024))]) };
        assert_eq!(state.validate_size().unwrap_err().code, "rtdb.conformance/slt-harness-gap");
        assert!(Bookkeeping::Nil.validate_size().is_ok());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn empty_query_results_retain_and_limit_schema_allocations() {
        let running = Running::open().await.unwrap();
        let mut engine = Engine::new(running.node.clone()).unwrap();
        let record: Record = serde_json::from_value(json!({"type":"query","sql":"SELECT 1 AS value WHERE FALSE","type_string":"I","sort":"nosort"})).unwrap();
        let mut options = Options { direct_sql: true, decorrelate: true, query_limit: None, max_rows: 10, max_result_bytes: 1 };
        let small = engine.query(&record, &BTreeMap::new(), &options).await;
        options.max_result_bytes = 1024 * 1024;
        let large = engine.query(&record, &BTreeMap::new(), &options).await;
        drop(engine);
        running.close().await.unwrap();
        assert_eq!(small.unwrap_err().code, "rtdb.conformance/slt-harness-gap");
        let (result, charges) = large.unwrap();
        assert_eq!(result["rows"], 0);
        assert_eq!(result["schema"].as_array().unwrap().len(), 1);
        assert!(charges.iter().map(|charge| charge.bytes()).sum::<usize>() >= 8192);
        drop(result);
        drop(charges);
    }
}
