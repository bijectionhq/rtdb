
use rtdb_storage_encoding::ordered::StructFields;
use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_plan::{ExplainMode, Statement};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::position::{TransactionKey, TxId};
use {rtdb_value::{time::Interval, error::Result, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, value::Value}};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 27), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap()
}

fn multiple_query_tails_context() -> Arc<QueryContext> {
    let partition = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let time = Timestamp(100);
    let mut transaction = TransactionBuffer::new(
        partition.value().snapshot(),
        TransactionKey { tx_id: TxId(0), system_time: time },
        MemoryBudget::new(1 << 27),
    ).unwrap();
    for (id, v) in [(1, 1), (2, 1), (3, 2), (4, 3), (5, 4)] {
        transaction.put(
            TableRef::new("public", "foo"),
            StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::I64(v))]),
            Interval::ALL,
        ).unwrap();
    }
    partition.apply(&transaction.stage().unwrap()).unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(partition.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(
        catalog, MemoryBudget::new(1 << 27), time, "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(),
        &CancellationToken::new(),
    ).unwrap()
}
async fn collect(context: &Arc<QueryContext>, prepared: rtdb_plan::PreparedStatement) -> Result<Vec<Vec<Value>>> {
    let query = PreparedQuery::from_prepared(prepared, &context.memory)?;
    let mut cursor = query.execute(Arc::clone(context), vec![]).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() {
            rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    Ok(rows)
}
async fn sql(context: &Arc<QueryContext>, query: &str) -> Result<Vec<Vec<Value>>> {
    collect(context, prepare(query, &context.catalog, &PrepareOptions::default()).unwrap()).await
}

#[tokio::test]
async fn group_by_set_quantifier_is_ignored() {
    let context = multiple_query_tails_context();
    let expected = vec![
        vec![Value::I64(1), Value::I64(2)], vec![Value::I64(2), Value::I64(1)],
        vec![Value::I64(3), Value::I64(1)], vec![Value::I64(4), Value::I64(1)],
    ];
    for quantifier in ["", "ALL ", "DISTINCT "] {
        for query in [
            format!("SELECT v, COUNT(*) AS n FROM foo GROUP BY {quantifier}v ORDER BY v"),
            format!("FROM foo GROUP BY {quantifier}v SELECT v, COUNT(*) AS n ORDER BY v"),
        ] {
            assert_eq!(sql(&context, &query).await.unwrap(), expected, "{query}");
        }
    }
    let error = prepare("SELECT v FROM foo GROUP BY ALL", &context.catalog, &PrepareOptions::default()).unwrap_err();
    assert_eq!((error.category(), error.code.name), (rtdb_value::error::AnomalyCategory::Incorrect, "rtdb.sql/sql-error"));
}

#[tokio::test]
async fn multiple_query_tails() {
    let context = multiple_query_tails_context();
    let cases = [
        ("FROM foo
          SELECT v, COUNT(*) AS v_count
          ORDER BY v",
         vec!["v", "v_count"], vec![vec![1, 2], vec![2, 1], vec![3, 1], vec![4, 1]]),
        ("FROM foo
          SELECT v, COUNT(*) AS v_count
          SELECT v_count, COUNT(*) AS freq
          ORDER BY v_count",
         vec!["v_count", "freq"], vec![vec![1, 3], vec![2, 1]]),
        ("FROM foo
          SELECT v, COUNT(*) AS v_count
          SELECT v
          ORDER BY v_count, v",
         vec!["v"], vec![vec![2], vec![3], vec![4], vec![1]]),
        ("FROM foo
          SELECT _id, ROW_NUMBER () OVER (PARTITION BY v ORDER BY _id) row_num
          WHERE row_num = 1
          SELECT _id
          ORDER BY _id",
         vec!["_id"], vec![vec![1], vec![3], vec![4], vec![5]]),
    ];
    for (source, names, rows) in cases {
        let prepared = prepare(source, &context.catalog, &PrepareOptions::default()).unwrap();
        let Statement::Query(relation) = &prepared.statement else { panic!("Expected a query") };
        assert_eq!(relation.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), names, "{source}");
        let rows = rows.into_iter().map(|row| row.into_iter().map(Value::I64).collect::<Vec<_>>()).collect::<Vec<_>>();
        assert_eq!(collect(&context, prepared).await.unwrap(), rows, "{source}");
    }
}

#[tokio::test]
async fn inferred_group_keys_include_outer_columns_demanded_by_projection_subqueries() {
    let context = multiple_query_tails_context();
    let rows = sql(&context, "SELECT (SELECT f.v) AS v, SUM(f._id) AS n FROM foo AS f ORDER BY v").await.unwrap();
    let expected = [(1, 3), (2, 3), (3, 4), (4, 5)].into_iter()
        .map(|(value, total)| vec![Value::I64(value), Value::I64(total)]).collect::<Vec<_>>();
    assert_eq!(rows, expected);
}

#[test]
fn empty_grouping_sets_fail_as_the_reference_plan_does() {
    let context = context();
    for query in ["SELECT COUNT(*) AS n FROM (VALUES (1), (2)) t(x) GROUP BY ()", "SELECT 1 AS n FROM (VALUES (1)) t(x) GROUP BY ()",
        "SELECT x, COUNT(*) AS n FROM (VALUES (1), (2)) t(x) GROUP BY x, ()"] {
        let error = prepare(query, &context.catalog, &PrepareOptions::default()).unwrap_err();
        assert_eq!((error.code.name, error.message.as_deref()), ("rtdb.sql/invalid-query-plan", Some("internal error conforming query plan")), "{query}");
    }
    assert_eq!(prepare("SELECT x, COUNT(*) AS n FROM (VALUES (1)) t(x) GROUP BY ()", &context.catalog, &PrepareOptions::default()).unwrap_err().code.name, "rtdb.plan/column-not-found",
        "an empty grouping set leaves no group key to infer");
}

#[tokio::test]
async fn inferred_group_keys_include_having_windows_and_wildcards() {
    let context = context();
    for (source, expected) in [
        ("SELECT COUNT(*) AS n FROM (VALUES(1),(1),(2)) t(v) HAVING v > 0 ORDER BY n",
         vec![vec![1], vec![2]]),
        ("SELECT COUNT(*) AS n, ROW_NUMBER() OVER (ORDER BY v) AS r FROM (VALUES(1),(1),(2)) t(v) ORDER BY r",
         vec![vec![2, 1], vec![1, 2]]),
        ("SELECT *, COUNT(*) AS n FROM (VALUES(1),(1),(2)) t(v) ORDER BY v",
         vec![vec![1, 2], vec![2, 1]]),
        ("SELECT * EXCLUDE (v) RENAME (v AS w), COUNT(*) AS n FROM (VALUES (1),(1),(2)) AS t(v) ORDER BY n",
         vec![vec![1], vec![2]]),
    ] {
        let expected = expected.into_iter().map(|row| row.into_iter().map(Value::I64).collect::<Vec<_>>()).collect::<Vec<_>>();
        assert_eq!(sql(&context, source).await.unwrap(), expected, "{source}");
    }
}
fn aggregate_forms(rows: &[Vec<Value>]) -> Vec<String> {
    rows.iter().filter_map(|row| row[2].field("aggregates").filter(|value| !matches!(value, Value::Null))).flat_map(|value| {
        let Value::List(aggregates) = value else { panic!("Expected aggregate forms") };
        aggregates.iter().map(|value| {
            let Value::List(pair) = value.as_ref() else { panic!("Expected output/form pair") };
            let cell = pair.get(1).unwrap();
            let Value::Utf8(form) = cell.as_ref() else { panic!("Expected printed form") }; form.clone()
        })
    }).collect()
}

#[tokio::test]
async fn sql_aggregate_aliases_share_a_factory_and_percentile_literals_keep_their_types() {
    let context = context();
    let forms = aggregate_forms(&sql(&context, "EXPLAIN SELECT BOOL_AND(v), EVERY(v), BOOL_OR(v) FROM (VALUES (TRUE),(FALSE)) t(v)").await.unwrap());
    assert_eq!(forms.iter().filter(|form| form.starts_with("(every ")).count(), 2, "{forms:?}");
    assert_eq!(forms.iter().filter(|form| form.starts_with("(bool_or ")).count(), 1, "{forms:?}");
    assert_eq!(sql(&context, "SELECT BOOL_AND(v), EVERY(v), BOOL_OR(v) FROM (VALUES (TRUE),(FALSE)) t(v)").await.unwrap(), [vec![Value::Bool(false), Value::Bool(false), Value::Bool(true)]]);
    for (fraction, spelling, expected) in [("1", "1", 20), ("1.0", "1.0", 20)] {
        let query = format!("SELECT PERCENTILE_DISC({fraction}) WITHIN GROUP (ORDER BY v) FROM (VALUES (10),(20)) t(v)");
        let forms = aggregate_forms(&sql(&context, &format!("EXPLAIN {query}")).await.unwrap());
        assert!(forms[0].starts_with(&format!("(percentile_disc {spelling} [")), "{forms:?}");
        assert_eq!(sql(&context, &query).await.unwrap(), [vec![Value::I64(expected)]]);
    }
    let query = "SELECT PERCENTILE_DISC(-1) WITHIN GROUP (ORDER BY v) FROM (VALUES (10),(20)) t(v)";
    assert!(aggregate_forms(&sql(&context, &format!("EXPLAIN {query}")).await.unwrap())[0].starts_with("(percentile_disc -1 ["));
    let error = sql(&context, query).await.unwrap_err();
    assert_eq!((error.code.name, error.message.as_deref()), ("rtdb.query-operators/percentile-fraction-out-of-range", Some("percentile fraction must be between 0 and 1, got: -1.0")));
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn computed_aggregate_inputs_and_array_order_keys_run_before_filter_masks() {
    let context = context();
    for expression in ["SUM(1 / n)", "ARRAY_AGG(n ORDER BY 1 / n)"] {
        let query = format!("SELECT {expression} FILTER (WHERE FALSE) FROM (VALUES (0)) t(n)");
        assert!(sql(&context, &query).await.is_err(), "{query}");
        let empty = format!("SELECT {expression} FILTER (WHERE FALSE) FROM (SELECT n FROM (VALUES (0)) t(n) WHERE FALSE) t");
        assert_eq!(sql(&context, &empty).await.unwrap(), [vec![Value::Null]], "{empty}");
    }
    let explained = sql(&context, "EXPLAIN SELECT SUM(1 / n) FILTER (WHERE FALSE) FROM (VALUES (0)) t(n)").await.unwrap();
    let forms = aggregate_forms(&explained);
    assert!(forms[0].starts_with("(sum _aggregate_in_"));
    assert!(!forms[0].contains("(/ "));
    assert!(explained.iter().any(|row| matches!(row[2].field("project"), Some(Value::Utf8(form)) if form.contains("(/ 1 "))));
    assert_eq!(context.memory.used_bytes(), 0); assert_eq!(context.spill_bytes(), 0);
}

#[test]
fn sql_does_not_invent_aggregate_factories_or_modifiers_absent_from_the_pinned_grammar() {
    let context = context();
    for expression in ["ANY(v)", "SOME(v)", "VARIANCE(v)", "STDDEV(v)", "BOOL_AND(DISTINCT v)", "ARRAY_AGG(DISTINCT v)", "SUM(v ORDER BY v)"] {
        assert!(prepare(&format!("SELECT {expression} FROM (VALUES (1)) t(v)"), &context.catalog, &PrepareOptions::default()).is_err(), "{expression}");
    }
}

fn aggregate_nodes(relation: &rtdb_plan::Relation) -> Vec<&rtdb_plan::AggregateExpr> {
    let mut output = match relation.node() { rtdb_plan::RelationNode::Aggregate { aggregates, .. } => aggregates.iter().collect(), _ => Vec::new() };
    for child in relation.children() { output.extend(aggregate_nodes(child)); }
    output
}

#[test]
fn identical_aggregate_occurrences_have_independent_inputs_and_output_fields() {
    let context = context();
    let prepared = prepare("SELECT SUM(ABS(n)) AS a, SUM(ABS(n)) AS b FROM (VALUES (1)) t(n) HAVING SUM(ABS(n)) >= 0", &context.catalog, &PrepareOptions::default()).unwrap();
    let Statement::Query(relation) = prepared.statement else { panic!("Expected query") };
    let aggregates = aggregate_nodes(&relation);
    assert_eq!(aggregates.len(), 3);
    let outputs = aggregates.iter().map(|aggregate| aggregate.field.id).collect::<std::collections::BTreeSet<_>>();
    let inputs = aggregates.iter().map(|aggregate| match aggregate.argument.as_ref().unwrap() {
        rtdb_plan::Expr::Column { id, .. } => *id, _ => panic!("Expected projected aggregate input"),
    }).collect::<std::collections::BTreeSet<_>>();
    assert_eq!(outputs.len(), 3); assert_eq!(inputs.len(), 3);
    let rtdb_plan::RelationNode::Project { expressions, .. } = relation.node() else { panic!("Expected projection") };
    assert_ne!(expressions[0].expr, expressions[1].expr);
}

#[tokio::test]
async fn repeated_aggregate_occurrences_in_nested_expressions_having_and_explain_remain_distinct() {
    let context = context();
    let query = "SELECT SUM(v) AS a, SUM(v) + SUM(v) AS b, COUNT(*) AS c, COUNT(*) AS d FROM (VALUES (1),(2)) t(v) HAVING SUM(v) > 0";
    assert_eq!(sql(&context, query).await.unwrap(), [vec![Value::I64(3), Value::I64(6), Value::I64(2), Value::I64(2)]]);
    assert_eq!(aggregate_forms(&sql(&context, &format!("EXPLAIN {query}")).await.unwrap()).len(), 6);
    let query = "SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY v) AS a, PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY v) AS b FROM (VALUES (1),(2)) t(v)";
    assert_eq!(aggregate_forms(&sql(&context, &format!("EXPLAIN {query}")).await.unwrap()).len(), 2);
    assert_eq!(sql(&context, query).await.unwrap(), [vec![Value::I64(1), Value::I64(1)]]);
    assert_eq!(context.memory.used_bytes(), 0); assert_eq!(context.spill_bytes(), 0);
}

#[tokio::test]
async fn xtql_factory_aliases_explain_the_canonical_aggregate_and_quantifier() {
    let context = context();
    for name in ["sum_all", "sum-all", "sum-distinct", "array_agg", "array-agg", "array-agg-distinct", "array_agg-distinct", "row-count", "row_count", "SUM_ALL", "sUm-DiStInCt", "ArRaY_aGg-DiStInCt", "RoW-CoUnT"] {
        let normalized = name.to_ascii_lowercase().replace('-', "_");
        let args = if normalized.starts_with("row") { "" } else { " v" };
        let source = format!("(-> (rel [{{:v 1}} {{:v 1}}] [v]) (aggregate {{:result ({name}{args})}}))");
        let mut prepared = rtdb_xtql::compile_in(&source, &context.catalog, &rtdb_xtql::CompileOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
        let (factory, expected) = match normalized.as_str() {
            "sum_all" => ("sum", Value::I64(2)),
            "row_count" => ("row-count", Value::I64(2)),
            "sum_distinct" => ("sum_distinct", Value::I64(1)),
            "array_agg" => ("array-agg", Value::list(vec![Value::I64(1), Value::I64(1)])),
            "array_agg_distinct" => ("array-agg_distinct", Value::list(vec![Value::I64(1)])),
            _ => unreachable!(),
        };
        assert_eq!(collect(&context, prepared.clone()).await.unwrap(), [vec![expected]], "{name}");
        let Statement::Query(relation) = prepared.statement else { panic!("Expected query") };
        prepared.statement = Statement::Explain { relation, mode: ExplainMode::Plan };
        let forms = aggregate_forms(&collect(&context, prepared).await.unwrap());
        assert_eq!(forms[0].trim_start_matches('(').split([' ', ')']).next(), Some(factory), "{name}: {forms:?}");
    }
    for name in ["average", "any", "vec_agg_distinct", "bool_and_all", "var_pop_distinct"] {
        let source = format!("(-> (rel [{{:v 1}}] [v]) (aggregate {{:result ({name} v)}}))");
        assert!(rtdb_xtql::compile_in(&source, &context.catalog, &rtdb_xtql::CompileOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_err(), "{name}");
    }
}

#[tokio::test]
async fn group_by_a_select_alias_groups_by_its_expression_unless_an_input_column_has_the_name() {
    let context = context();
    assert_eq!(sql(&context, "SELECT UPPER(c) AS cat, COUNT(*) AS cnt FROM (VALUES ('a'),('a'),('b')) t(c) GROUP BY cat ORDER BY cat").await.unwrap(),
        [vec![Value::Utf8("A".into()), Value::I64(2)], vec![Value::Utf8("B".into()), Value::I64(1)]]);
    assert!(prepare("SELECT c AS d, COUNT(*) AS cnt FROM (VALUES ('a', 1)) t(c, d) GROUP BY d", &context.catalog, &PrepareOptions::default()).is_err());
    assert_eq!(context.memory.used_bytes(), 0);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

#[tokio::test]
async fn spatial_aggregates_bind_binary_results_and_explain_their_modifiers() {
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
    let context = context();
    let query = "SELECT ST_Extent(DISTINCT ST_MakePoint(n, 0)) AS bounds,
                        ST_Collect(ST_MakePoint(n, 0) ORDER BY n) FILTER (WHERE n > 1) AS members
                 FROM (VALUES (2),(1)) t(n)";
    let prepared = prepare(query, &context.catalog, &PrepareOptions::default()).unwrap();
    let Statement::Query(relation) = prepared.statement else { panic!("Expected query") };
    let aggregates = aggregate_nodes(&relation);
    assert_eq!(aggregates.len(), 2);
    for aggregate in aggregates {
        assert_eq!(aggregate.field.data_type, LogicalType::Scalar(ScalarType::Binary).maybe());
    }
    let forms = aggregate_forms(&sql(&context, &format!("EXPLAIN {query}")).await.unwrap());
    assert!(forms.iter().any(|form| form.starts_with("(st_extent_distinct ")), "{forms:?}");
    assert!(forms.iter().any(|form| form.starts_with("(st_collect ") && form.contains(":order-specs") && form.contains(":filter")), "{forms:?}");
    assert_eq!(sql(&context, query).await.unwrap(), sql(&context,
        "SELECT ST_GeomFromText('LINESTRING(1 0,2 0)'), ST_GeomFromText('GEOMETRYCOLLECTION(POINT(2 0))')").await.unwrap());
    for invalid in [
        "ST_Extent(1)", "ST_Collect('text')", "ST_Extent(*)", "ST_Collect()", "ST_Extent(g, g)",
        "ST_Extent(g ORDER BY g)", "ST_Collect(DISTINCT g ORDER BY g)", "ST_Collect(ALL g ORDER BY g)",
        "ST_Union(1)", "ST_Union(*)", "ST_Union()", "ST_Union(g ORDER BY g)",
        "ST_Union(g, g) FILTER (WHERE TRUE)", "ST_Union(DISTINCT g, g)", "ST_Union(g, g, g)",
    ] {
        let text = format!("SELECT {invalid} FROM (SELECT ST_MakePoint(0, 0) AS g) AS shapes");
        assert!(prepare(&text, &context.catalog, &PrepareOptions::default()).is_err(), "{invalid}");
    }
}

#[tokio::test]
async fn sql_st_union_dispatches_one_arg_aggregate_and_two_arg_scalar() {
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
    let context = context();
    let agg_query = "SELECT ST_Union(DISTINCT ST_GeomFromText(w)) FILTER (WHERE keep) AS dissolved
                     FROM (VALUES
                        ('POLYGON((0 0,2 0,2 2,0 2,0 0))', TRUE),
                        ('POLYGON((1 1,3 1,3 3,1 3,1 1))', TRUE),
                        ('POLYGON((10 10,11 10,11 11,10 11,10 10))', FALSE)
                     ) t(w, keep)";
    let prepared = prepare(agg_query, &context.catalog, &PrepareOptions::default()).unwrap();
    let Statement::Query(relation) = prepared.statement else { panic!("Expected query") };
    let aggregates = aggregate_nodes(&relation);
    assert_eq!(aggregates.len(), 1);
    assert_eq!(aggregates[0].field.data_type, LogicalType::Scalar(ScalarType::Binary).maybe());
    let forms = aggregate_forms(&sql(&context, &format!("EXPLAIN {agg_query}")).await.unwrap());
    assert!(forms.iter().any(|form| form.starts_with("(st_union_distinct ") && form.contains(":filter")), "{forms:?}");
    let scalar_query = "SELECT ST_Union(
                            ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'),
                            ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))')
                        )";
    assert_eq!(sql(&context, agg_query).await.unwrap(), sql(&context, scalar_query).await.unwrap());
    // Two-arg scalar wrapping a one-arg aggregate in the same SELECT, plus two-arg scalar in WHERE.
    let combined = "SELECT ST_GeometryType(ST_Union(ST_Union(g), ST_MakePoint(5, 5)))
                    FROM (VALUES (ST_MakePoint(1, 1)), (ST_MakePoint(1, 1))) t(g)
                    WHERE NOT ST_IsEmpty(ST_Union(g, g))";
    assert_eq!(sql(&context, combined).await.unwrap(), [vec![Value::Utf8("ST_MultiPoint".into())]]);
    // One-arg ST_Union in WHERE is rejected as an aggregate.
    assert!(prepare(
        "SELECT g FROM (SELECT ST_MakePoint(0, 0) AS g) t WHERE NOT ST_IsEmpty(ST_Union(g))",
        &context.catalog, &PrepareOptions::default(),
    ).is_err());
}

#[tokio::test]
async fn sql_st_makeline_and_new_spatial_surface_functions() {
    let context = context();
    // 1-arg ordered ST_MakeLine aggregate + 2-arg scalar ST_MakeLine alongside each other.
    let makeline_query = "SELECT
        ST_AsText(ST_MakeLine(ST_MakePoint(x, y) ORDER BY ord)) AS ordered_line,
        ST_AsText(ST_MakeLine(DISTINCT ST_MakePoint(x, y)) FILTER (WHERE ord = 1)) AS single_pt_line,
        ST_MakeLine(ST_MakePoint(x, y)) FILTER (WHERE FALSE) AS filtered_empty
        FROM (VALUES (3, 2, 0), (1, 0, 0), (2, 1, 1), (4, 2, 0)) t(ord, x, y)";
    let forms = aggregate_forms(&sql(&context, &format!("EXPLAIN {makeline_query}")).await.unwrap());
    assert!(forms.iter().any(|form| form.starts_with("(st_makeline ") && form.contains(":order-specs")), "{forms:?}");
    assert_eq!(sql(&context, makeline_query).await.unwrap(), [vec![
        Value::Utf8("LINESTRING(0 0,1 1,2 0)".into()),
        Value::Utf8("LINESTRING EMPTY".into()),
        Value::Null,
    ]]);

    // 2-arg scalar ST_MakeLine in SELECT and WHERE, and 1-arg ST_MakeLine rejected in WHERE.
    assert_eq!(sql(&context, "SELECT ST_AsText(ST_MakeLine(ST_MakePoint(0, 0), ST_MakePoint(1, 2)))").await.unwrap(),
        [vec![Value::Utf8("LINESTRING(0 0,1 2)".into())]]);
    assert!(prepare(
        "SELECT g FROM (SELECT ST_MakePoint(0, 0) AS g) t WHERE NOT ST_IsEmpty(ST_MakeLine(g))",
        &context.catalog, &PrepareOptions::default(),
    ).is_err());
    for invalid in [
        "ST_MakeLine(1)", "ST_MakeLine(*)", "ST_MakeLine()",
        "ST_MakeLine(DISTINCT g ORDER BY g)", "ST_MakeLine(ALL g ORDER BY g)",
        "ST_MakeLine(g, g) FILTER (WHERE TRUE)", "ST_MakeLine(DISTINCT g, g)", "ST_MakeLine(g, g, g)",
    ] {
        let text = format!("SELECT {invalid} FROM (SELECT ST_MakePoint(0, 0) AS g) AS shapes");
        assert!(prepare(&text, &context.catalog, &PrepareOptions::default()).is_err(), "{invalid}");
    }

    // ST_Relate (2-arg and 3-arg), ST_Azimuth, ST_Project, ST_PointOnSurface,
    // ST_ConvexHull, ST_LineInterpolatePoint, ST_LineLocatePoint, and full-globe ST_Extent.
    let surface = "SELECT
        ST_Relate(ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'), ST_MakePoint(1, 1)),
        ST_Relate(ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'), ST_MakePoint(1, 1), 'T*****FF*'),
        ABS(ST_Azimuth(ST_MakePoint(0, 0), ST_Project(ST_MakePoint(0, 0), 10000, 90)) - 90) < 1e-6,
        ST_Contains(
            ST_GeomFromText('POLYGON((0 0,4 0,4 4,3 4,3 1,1 1,1 4,0 4,0 0))'),
            ST_PointOnSurface(ST_GeomFromText('POLYGON((0 0,4 0,4 4,3 4,3 1,1 1,1 4,0 4,0 0))'))
        ),
        ST_Covers(
            ST_ConvexHull(ST_GeomFromText('POLYGON((0 0,4 0,4 4,3 4,3 1,1 1,1 4,0 4,0 0))')),
            ST_GeomFromText('POLYGON((0 0,4 0,4 4,3 4,3 1,1 1,1 4,0 4,0 0))')
        ),
        ABS(ST_LineLocatePoint(
            ST_GeomFromText('LINESTRING(0 0,10 0)'),
            ST_LineInterpolatePoint(ST_GeomFromText('LINESTRING(0 0,10 0)'), 0.25)
        ) - 0.25) < 1e-6,
        ST_GeometryType(ST_Extent(ST_MakeEnvelope(-180, -90, 180, 90)))
        FROM (VALUES (1)) t(n)";
    assert_eq!(sql(&context, surface).await.unwrap(), [vec![
        Value::Utf8("0F2FF1FF2".into()),
        Value::Bool(true),
        Value::Bool(true),
        Value::Bool(true),
        Value::Bool(true),
        Value::Bool(true),
        Value::Utf8("ST_GeometryCollection".into()),
    ]]);
}
