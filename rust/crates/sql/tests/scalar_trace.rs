use std::{collections::BTreeMap, sync::Arc, time::Duration};

use arrow_schema::DataType;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{read_value, to_field};
use rtdb_effects::{Effects, deterministic::{DeterministicEffects, FaultPlan, Seed}};
use rtdb_lang::errors::DIVISION_BY_ZERO;
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, NamedExpr, PreparedStatement, Relation, RelationNode, Schema};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, Observation, PreparedQuery, QueryContext, QueryHost, QueryOptions, ReadSettings};
use rtdb_sql::PrepareOptions;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::Result, errors::OVERFLOW_ERROR, timestamp::Timestamp}, rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug)]
enum Output {
    Rows,
    Columns,
}

const OUTPUTS: [Output; 2] = [Output::Rows, Output::Columns];

fn context(effects: &Effects) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(
        Arc::new(BufferPool::in_memory(1 << 20, Arc::clone(effects.monotonic()))),
        rtdb_query::open_source,
    );
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let cancel = CancellationToken::new();
    QueryContext::hosted(
        catalog,
        QueryHost::of_effects(effects),
        Observation::unobserved(),
        ReadSettings::at(Timestamp(0), "UTC", rtdb_query::Asker::in_public(Some("xtdb")), rtdb_domain::scope::ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)),
        MemoryBudget::new(1 << 26),
        QueryOptions::default(),
        &cancel,
        &cancel,
    ).unwrap()
}

fn sql(source: &str, ctx: &QueryContext) -> Result<PreparedStatement> {
    rtdb_sql::prepare_in(source, &rtdb_xtql::Xtql, &ctx.catalog, &PrepareOptions::default(), &ctx.memory)
}

#[derive(Debug, PartialEq, Eq)]
struct Layout {
    physical: DataType,
    nullable: bool,
}

impl Layout {
    const BOOL: Self = Self { physical: DataType::Boolean, nullable: false };
    const NULLABLE_BOOL: Self = Self { physical: DataType::Boolean, nullable: true };
    const NULL: Self = Self { physical: DataType::Null, nullable: true };

    fn of(field: &arrow_schema::Field) -> Self {
        Self { physical: field.data_type().clone(), nullable: field.is_nullable() }
    }
}

struct Trace {
    described: Layout,
    executing: Layout,
    rows: Vec<Value>,
    elapsed: Duration,
}

async fn observe(
    ctx: &Arc<QueryContext>,
    statement: PreparedStatement,
    arguments: Vec<Value>,
    output: Output,
    effects: &Effects,
) -> Result<Trace> {
    let start = effects.monotonic().now();
    let query = PreparedQuery::from_prepared(statement, &ctx.memory)?;
    let described = query.result_schema(ctx.binding())?;
    let [field] = described.schema().fields() else { panic!("one described field") };
    let described = Layout::of(&to_field(&field.name, &field.data_type)?);

    let mut cursor = match output {
        Output::Rows => query.execute(Arc::clone(ctx), arguments).await?,
        Output::Columns => query.execute_columns(Arc::clone(ctx), arguments).await?,
    };
    let [field] = cursor.runtime_schema().fields() else { panic!("one execution field") };
    let executing = Layout::of(&to_field(&field.name, &field.data_type)?);
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        let batch = page.as_record_batch();
        let schema = batch.schema();
        let field = schema.field(0);
        assert_eq!(Layout::of(field), executing);
        for row in 0..batch.num_rows() {
            rows.push(read_value(field, batch.column(0).as_ref(), row)?);
        }
    }
    Ok(Trace { described, executing, rows, elapsed: effects.monotonic().now().saturating_duration_since(start) })
}

#[test]
fn membership_schema_is_independent_of_reached_values_and_candidate_family() {
    let runtime = DeterministicEffects::new(Seed(4), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async move {
        let ctx = context(&effects);
        for (source, layout, rows) in [
            ("SELECT 1 IN (1)", Layout::BOOL, vec![Value::Bool(true)]),
            ("SELECT NULL IN (1)", Layout::NULL, vec![Value::Null]),
            ("SELECT NULL NOT IN (1)", Layout::NULL, vec![Value::Null]),
            ("SELECT 1 IN (NULL,NULL)", Layout::NULLABLE_BOOL, vec![Value::Null]),
            ("SELECT 1 NOT IN (2,NULL)", Layout::NULLABLE_BOOL, vec![Value::Null]),
            ("SELECT ARRAY[1,NULL] IN (ARRAY[1,2])", Layout::NULLABLE_BOOL, vec![Value::Null]),
            ("SELECT 1 IN (1,2,3,4,5,6,7,8)", Layout::BOOL, vec![Value::Bool(true)]),
            ("SELECT 1 IN (1,2,3,4,5,6,7,8,9)", Layout::NULLABLE_BOOL, vec![Value::Bool(true)]),
            ("SELECT 1 IN (ROW(1))", Layout::NULLABLE_BOOL, vec![Value::Bool(true)]),
            ("SELECT 1 IN ((SELECT 1))", Layout::NULLABLE_BOOL, vec![Value::Bool(true)]),
            ("SELECT 1 IN ((SELECT 1 WHERE FALSE))", Layout::NULLABLE_BOOL, vec![Value::Bool(false)]),
            ("SELECT 1 NOT IN (((SELECT 1 WHERE FALSE)))", Layout::NULLABLE_BOOL, vec![Value::Bool(true)]),
            ("SELECT 1 IN (SELECT 1 WHERE FALSE)", Layout::NULLABLE_BOOL, vec![Value::Bool(false)]),
            ("SELECT x IN (SELECT x) FROM (VALUES (1)) t(x)", Layout::NULLABLE_BOOL, vec![Value::Bool(true)]),
            ("SELECT x IN (1) FROM (VALUES (1)) t(x) WHERE FALSE", Layout::BOOL, vec![]),
        ] {
            for output in OUTPUTS {
                let trace = observe(&ctx, sql(source, &ctx).unwrap(), vec![], output, &effects).await.unwrap();
                assert_eq!(trace.described, layout, "{source} {output:?}");
                assert_eq!(trace.executing, layout, "{source} {output:?}");
                assert_eq!(trace.rows, rows, "{source} {output:?}");
                assert_eq!(trace.elapsed, Duration::ZERO, "{source} {output:?}");
            }
        }
        assert_eq!(ctx.memory.used_bytes(), 0);
    });
}

#[test]
fn membership_finalizes_parameter_types_separately_for_describe_and_execute() {
    let runtime = DeterministicEffects::new(Seed(8), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async move {
        let ctx = context(&effects);
        for (candidates, unknown, declared, supplied_null) in [
            ("1", Layout::NULL, Layout::BOOL, Layout::NULL),
            ("1,2", Layout::NULLABLE_BOOL, Layout::BOOL, Layout::NULLABLE_BOOL),
        ] {
            let source = format!("SELECT $1 IN ({candidates})");
            for output in OUTPUTS {
                for (parameter_types, described) in [
                    (BTreeMap::new(), &unknown),
                    (BTreeMap::from([(0, LogicalType::Scalar(ScalarType::I64))]), &declared),
                ] {
                    let options = PrepareOptions { parameter_types, ..Default::default() };
                    for (argument, executing, row) in [
                        (Value::I64(1), &Layout::BOOL, Value::Bool(true)),
                        (Value::Null, &supplied_null, Value::Null),
                    ] {
                        let prepared = rtdb_sql::prepare_in(&source, &rtdb_xtql::Xtql, &ctx.catalog, &options, &ctx.memory).unwrap();
                        let trace = observe(&ctx, prepared, vec![argument], output, &effects).await.unwrap();
                        assert_eq!(&trace.described, described, "{source} {output:?}");
                        assert_eq!(&trace.executing, executing, "{source} {output:?}");
                        assert_eq!(trace.rows, [row], "{source} {output:?}");
                    }
                }
            }
        }
    });
}

#[test]
fn a_long_list_stops_at_an_equal_candidate_as_a_short_one_does() {
    let runtime = DeterministicEffects::new(Seed(5), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async move {
        let ctx = context(&effects);
        let candidate = "COALESCE(NULLIF(PG_SLEEP(1.0),NULL),9)";
        for prefix in ["1,2,3,4,5,6,7", "1,2,3,4,5,6,7,8"] {
            let source = format!("SELECT 1 IN ({prefix},{candidate})");
            for output in OUTPUTS {
                let trace = observe(&ctx, sql(&source, &ctx).unwrap(), vec![], output, &effects).await.unwrap();
                assert_eq!(trace.rows, [Value::Bool(true)], "{source} {output:?}");
                assert_eq!(trace.elapsed, Duration::ZERO, "{source} {output:?}");
            }
        }
        assert!(sql("SELECT 1 IN (1,ABS())", &ctx).is_err());
        assert!(sql("SELECT 1 IN (1,(SELECT 2))", &ctx).is_err());

        let source = "SELECT 1 IN ((SELECT n FROM (VALUES (1),(2)) t(n)))";
        for output in OUTPUTS {
            let trace = observe(&ctx, sql(source, &ctx).unwrap(), vec![], output, &effects).await.unwrap();
            assert_eq!(trace.rows, [Value::Bool(true)], "{source} {output:?}");
        }
    });
}

#[test]
fn sql_and_xtql_keep_scalar_controls_and_selected_effect_payloads() {
    let runtime = DeterministicEffects::new(Seed(6), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async move {
        let ctx = context(&effects);
        for (sql_source, xtql_expr, rows, elapsed) in [
            ("SELECT POWER(1 / 0,NULL)", "(power (/ 1 0) nil)", vec![Value::Null], Duration::ZERO),
            ("SELECT NULLIF(PG_SLEEP(0.005),1 / 0)", "(nullif (sleep (cast \"PT0.005S\" #xt/type [:duration :milli])) (/ 1 0))", vec![Value::Null], Duration::from_millis(5)),
        ] {
            let xtql_source = format!("(-> (rel [{{}}] []) (return {{:v {xtql_expr}}}))");
            for output in OUTPUTS {
                let xtql = rtdb_xtql::compile_in(&xtql_source, &ctx.catalog, &Default::default(), &ctx.memory).unwrap();
                let sql = observe(&ctx, sql(sql_source, &ctx).unwrap(), vec![], output, &effects).await.unwrap();
                let xtql = observe(&ctx, xtql, vec![], output, &effects).await.unwrap();
                assert_eq!(sql.rows, rows, "{sql_source} {output:?}");
                assert_eq!(xtql.rows, rows, "{xtql_source} {output:?}");
                assert_eq!(sql.elapsed, elapsed, "{sql_source} {output:?}");
                assert_eq!(xtql.elapsed, elapsed, "{xtql_source} {output:?}");
            }
        }

        let source = "SELECT CASE WHEN x = 0 THEN 1 / 0 ELSE 1 END FROM (VALUES (0),(1)) t(x)";
        for output in OUTPUTS {
            let prepared = PreparedQuery::from_prepared(sql(source, &ctx).unwrap(), &ctx.memory).unwrap();
            assert!(prepared.result_schema(ctx.binding()).is_ok());
            let mut cursor = match output {
                Output::Rows => prepared.execute(Arc::clone(&ctx), vec![]).await,
                Output::Columns => prepared.execute_columns(Arc::clone(&ctx), vec![]).await,
            }.unwrap();
            let error = cursor.next_batch().await.err().expect("first pull reaches division");
            assert_eq!(error.code, DIVISION_BY_ZERO, "{source} {output:?}");
        }
    });
}

#[test]
fn current_projection_can_change_the_first_error_with_page_width() {
    let runtime = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async move {
        let ctx = context(&effects);
        let literal = |value| Expr::Literal(Value::I64(value));
        let field = |id, name: &str| Field {
            id: ColumnId(id),
            name: name.into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let input = field(0, "x");
        let rows = [vec![literal(0)], vec![literal(1)]];
        for (page_width, expected) in [(1, DIVISION_BY_ZERO), (2, OVERFLOW_ERROR)] {
            let pages = rows.chunks(page_width).map(|page| page.to_vec()).collect();
            let source = Arc::new(Relation::new(Schema::new(vec![input.clone()]).unwrap(), RelationNode::LiteralPages { pages }).unwrap());
            let projected = source.project(vec![
                NamedExpr {
                    field: field(1, "a"),
                    expr: Expr::Case {
                        branches: vec![(Expr::binary(BinaryOp::Eq, input.expression(), literal(0)), literal(0))],
                        otherwise: Box::new(Expr::binary(BinaryOp::Add, input.expression(), literal(i64::MAX))),
                    },
                },
                NamedExpr {
                    field: field(2, "b"),
                    expr: Expr::binary(BinaryOp::Divide, literal(1), input.expression()),
                },
            ]).unwrap();
            let query = PreparedQuery::new(Arc::new(projected)).unwrap();
            let mut cursor = query.execute_columns(Arc::clone(&ctx), vec![]).await.unwrap();
            let failure = cursor.next_batch().await.err().expect("failing projection");
            assert_eq!(failure.code, expected, "page width {page_width}");
        }
    });
}
