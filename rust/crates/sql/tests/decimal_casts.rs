use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{decimal_text::DecimalValue, logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 24), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap()
}

async fn query(sql: &str) -> Result<(LogicalType, Value)> {
    let context = context();
    let Statement::Query(relation) = prepare(sql, &context.catalog, &PrepareOptions::default())?.statement else { panic!("expected query") };
    let data_type = relation.schema().fields()[0].data_type.clone();
    let mut cursor = PreparedQuery::new(relation)?.execute(context, Vec::new()).await?;
    let batch = cursor.next_batch().await?.unwrap();
    assert_eq!(batch.as_record_batch().num_rows(), 1);
    let value = read_value(&batch.as_record_batch().schema().fields()[0], batch.as_record_batch().column(0).as_ref(), 0)?;
    assert!(cursor.next_batch().await?.is_none());
    Ok((data_type, value))
}

fn decimal(coefficient: i128, precision: i32, scale: i32, bit_width: u16) -> Value {
    let width = usize::from(bit_width / 8);
    let mut bytes = vec![if coefficient < 0 { 255 } else { 0 }; width];
    bytes[width - 16..].copy_from_slice(&coefficient.to_be_bytes());
    Value::Decimal(DecimalValue::new(bytes, precision, scale, bit_width).unwrap())
}

#[tokio::test]
async fn decimal_casting_preserves_original_values_precision_scale_and_width_assertions() {
    for (sql, coefficient, precision, scale, bit_width) in [
        ("SELECT 301.02::DECIMAL(5, 2) AS v", 30102, 5, 2, 128),
        ("SELECT 301.02::DECIMAL(5, 1) AS v", 3010, 5, 1, 128),
        ("SELECT 301.02::DECIMAL(6, 3) AS v", 301020, 6, 3, 128),
        ("SELECT 301.02::DECIMAL(5) AS v", 301, 5, 0, 128),
        ("SELECT 301.02::DECIMAL AS v", 301020000000, 64, 9, 256),
        ("SELECT '301.02'::DECIMAL AS v", 301020000000, 64, 9, 256),
        ("SELECT '301.02'::NUMERIC(33, 2) AS v", 30102, 33, 2, 256),
        ("SELECT '301.02'::DEC(32, 2) AS v", 30102, 32, 2, 128),
        ("SELECT ('301.02'::DECIMAL(5, 2))::DECIMAL AS v", 30102, 5, 2, 128),
        ("SELECT '0.001'::DECIMAL(1, 3) AS v", 1, 1, 3, 128),
    ] {
        assert_eq!(query(sql).await.unwrap(), (LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }), decimal(coefficient, precision, scale, bit_width)), "{sql}");
    }
    assert!(query("SELECT '301.02'::DECIMAL(65) AS v").await.is_err());
}

#[tokio::test]
async fn explicit_decimal_cast_rounds_a_half_away_from_zero_and_preserves_nulls() {
    for (text, coefficient) in [("1.245", 125), ("1.255", 126), ("1.2449", 124), ("-1.245", -125), ("-1.255", -126), ("-1.2449", -124), ("-0.005", -1), ("0.004", 0)] {
        assert_eq!(query(&format!("SELECT '{text}'::DECIMAL(5, 2)")).await.unwrap().1, decimal(coefficient, 5, 2, 128));
        assert_eq!(query(&format!("SELECT '{text}'::DECIMAL(9, 4)::DECIMAL(5, 2)")).await.unwrap().1, decimal(coefficient, 5, 2, 128));
    }
    let below_half = "0.0049999999999999999999999999999999";
    assert_eq!(query(&format!("SELECT '{below_half}'::DECIMAL(5, 2)")).await.unwrap().1, decimal(0, 5, 2, 128));
    assert_eq!(query(&format!("SELECT '{below_half}'::DECIMAL(9, 4)::DECIMAL(5, 2)")).await.unwrap().1, decimal(1, 5, 2, 128));
    assert_eq!(query("SELECT '2.5'::DECIMAL(2, 1)::DECIMAL(1, 0)").await.unwrap().1, decimal(3, 1, 0, 128));
    assert_eq!(query("SELECT '9.4'::DECIMAL(2, 1)::DECIMAL(1, 0)").await.unwrap().1, decimal(9, 1, 0, 128));
    assert!(query("SELECT '9.5'::DECIMAL(2, 1)::DECIMAL(1, 0)").await.is_err());
    let long = format!("SELECT '{}1.2{}'::DECIMAL(5, 2)", "0".repeat(300), "5".repeat(300));
    assert_eq!(query(&long).await.unwrap().1, decimal(126, 5, 2, 128));
    assert_eq!(query("SELECT '-12.5e1'::DECIMAL(5, 2)").await.unwrap().1, decimal(-12_500, 5, 2, 128));
    assert_eq!(query("SELECT '125e-3'::DECIMAL(5, 2)").await.unwrap().1, decimal(13, 5, 2, 128));
    assert_eq!(query("SELECT '9e-1000'::DECIMAL(5, 2)").await.unwrap().1, decimal(0, 5, 2, 128));
    assert!(query(&format!("SELECT '{}'::DECIMAL(5, 2)", "9".repeat(300))).await.is_err());
    assert_eq!(query("SELECT NULL::DECIMAL(5, 2)").await.unwrap(), (LogicalType::Null, Value::Null));
    assert_eq!(query("SELECT NULL::DECIMAL(0, 3)").await.unwrap(), (LogicalType::Null, Value::Null));
    assert!(query("SELECT 1000::DECIMAL(3)").await.is_err());
    assert!(query("SELECT 1::DECIMAL(0)").await.is_err());
    assert!(query("SELECT 1::DECIMAL(3, -1)").await.is_err());
}

#[tokio::test]
async fn a_decimal_reaches_an_integer_and_its_negation_without_a_double() {
    for (sql, expected) in [
        ("SELECT '9007199254740993'::DECIMAL(20, 0)::BIGINT AS v", 9_007_199_254_740_993),
        ("SELECT '0.99999999999999999'::DECIMAL(20, 17)::BIGINT AS v", 1),
        ("SELECT '-1.99999999999999999'::DECIMAL(20, 17)::BIGINT AS v", -2),
        ("SELECT '9223372036854775807'::DECIMAL(20, 0)::BIGINT AS v", i64::MAX),
    ] {
        assert_eq!(query(sql).await.unwrap().1, Value::I64(expected), "{sql}");
    }
    assert!(query("SELECT '9223372036854775808'::DECIMAL(20, 0)::BIGINT AS v").await.is_err());
    for (sql, coefficient) in [
        ("SELECT -('900719925474099.31'::DECIMAL(20, 2)) AS v", -90_071_992_547_409_931),
        ("SELECT ABS('-900719925474099.31'::DECIMAL(20, 2)) AS v", 90_071_992_547_409_931),
        ("SELECT ABS('900719925474099.31'::DECIMAL(20, 2)) AS v", 90_071_992_547_409_931),
    ] {
        assert_eq!(query(sql).await.unwrap(), (LogicalType::Scalar(ScalarType::Decimal { precision: 20, scale: 2, bit_width: 128 }), decimal(coefficient, 20, 2, 128)), "{sql}");
    }
}

#[tokio::test]
async fn array_decimal_casts_apply_options_and_preserve_element_nulls() {
    assert_eq!(query("SELECT ARRAY['1.245', NULL, '1.255']::DECIMAL(5,2)[]").await.unwrap(),
        (LogicalType::list(LogicalType::Scalar(ScalarType::Decimal { precision: 5, scale: 2, bit_width: 128 }).maybe()), Value::list(vec![decimal(125, 5, 2, 128), Value::Null, decimal(126, 5, 2, 128)])));
    assert_eq!(query("SELECT '{1.245,NULL,1.255}'::DECIMAL(5,2)[]").await.unwrap().1,
        Value::list(vec![decimal(125, 5, 2, 128), Value::Null, decimal(126, 5, 2, 128)]));
}

#[tokio::test]
async fn unqualified_decimal_cast_preserves_mixed_decimal_union_metadata() {
    let context = context();
    let sql = "SELECT v::DECIMAL FROM (VALUES ('1.25'::DECIMAL(4,2)), ('1.234'::DECIMAL(5,3))) AS t(v)";
    let Statement::Query(relation) = prepare(sql, &context.catalog, &PrepareOptions::default()).unwrap().statement else { panic!("Expected query") };
    let expected = [decimal(125, 4, 2, 128), decimal(1234, 5, 3, 128)];
    assert_eq!(relation.schema().fields()[0].data_type, LogicalType::join_all(&expected.iter().map(Value::logical_type).collect::<Vec<_>>()));
    let mut cursor = PreparedQuery::new(relation).unwrap().execute(context, Vec::new()).await.unwrap();
    let mut actual = Vec::new();
    while let Some(page) = cursor.next_batch().await.unwrap() {
        for row in 0..page.as_record_batch().num_rows() { actual.push(read_value(page.as_record_batch().schema().field(0), page.as_record_batch().column(0).as_ref(), row).unwrap()); }
    }
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn decimal_casts_retain_signed32_scale_and_round_result_metadata() {
    for (sql, coefficient, precision, scale) in [
        ("SELECT '1E-1000'::DECIMAL(32,1000)", 1, 32, 1000),
        ("SELECT '1E-2147483647'::DECIMAL(32,2147483647)", 1, 32, i32::MAX),
        ("SELECT '0'::DECIMAL(1,2147483647)", 0, 1, i32::MAX),
        ("SELECT ROUND('1.25E-1000'::DECIMAL(32,1002),1001)", 13, 32, 1001),
        ("SELECT ROUND('1.25'::DECIMAL(32,2))", 1, 32, 0),
    ] {
        assert_eq!(query(sql).await.unwrap(), (LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width: 128 }), decimal(coefficient, precision, scale, 128)), "{sql}");
    }
    for (sql, coefficient, precision, scale) in [
        ("SELECT FLOOR('1.25'::DECIMAL(32,2))", 1, 32, 0),
        ("SELECT FLOOR('-1.25'::DECIMAL(3,2))", -2, 3, 0),
        ("SELECT CEIL('1.25'::DECIMAL(3,2))", 2, 3, 0),
        ("SELECT CEIL('-1.25'::DECIMAL(3,2))", -1, 3, 0),
        ("SELECT CEILING('0.9'::DECIMAL(1,1))", 1, 1, 0),
        ("SELECT ROUND('-2.5'::DECIMAL(2,1))", -3, 2, 0),
        ("SELECT ROUND('9.99'::DECIMAL(3,2), 4)", 99_900, 5, 4),
        ("SELECT ROUND('9.99'::DECIMAL(3,2), 1)", 100, 3, 1),
        ("SELECT ROUND(CAST(32767 AS SMALLINT), 2)", 3_276_700, 7, 2),
        ("SELECT FLOOR('90071992547409.93'::DECIMAL(20,2))", 90071992547409, 20, 0),
        ("SELECT CEIL('9007199254740993'::DECIMAL(20,0))", 9007199254740993, 20, 0),
        ("SELECT FLOOR('-1E-1000'::DECIMAL(32,1000))", -1, 32, 0),
    ] {
        assert_eq!(query(sql).await.unwrap(), (LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width: 128 }), decimal(coefficient, precision, scale, 128)), "{sql}");
    }
    assert_eq!(query("SELECT FLOOR(v) FROM (VALUES ('1.25'::DECIMAL(3,2)), (NULL)) t(v) WHERE v IS NULL").await.unwrap().1, Value::Null);
    assert!(query("SELECT '1'::DECIMAL(32,2147483647)").await.is_err());
    assert!(query("SELECT '0'::DECIMAL(32,2147483648)").await.is_err());
    let context = context();
    assert!(prepare("SELECT ROUND('1.25'::DECIMAL(32,2), ?)", &context.catalog, &PrepareOptions::default()).is_err());
    assert_eq!(query("SELECT ROUND('1.25'::DECIMAL(32,2), 46)").await.unwrap().0, LogicalType::Scalar(ScalarType::Decimal { precision: 76, scale: 46, bit_width: 256 }));
    let refused = prepare("SELECT ROUND('1.25'::DECIMAL(32,2), 47)", &context.catalog, &PrepareOptions::default()).err().unwrap();
    assert_eq!(refused.code.name, "rtdb.lang/unsupported-precision");
}

#[tokio::test]
async fn decimal_aggregates_use_bounded_full_scale_values() {
    assert_eq!(query("SELECT SUM(v) FROM (VALUES ('1E-1000'::DECIMAL(32,1000)), ('2E-1000'::DECIMAL(32,1000))) t(v)").await.unwrap().1, decimal(3, 38, 1000, 128));
    assert_eq!(query("SELECT AVG(v) FROM (VALUES ('1E-2147483647'::DECIMAL(32,2147483647)), ('2E-2147483647'::DECIMAL(32,2147483647))) t(v)").await.unwrap().1, Value::F64(0.0));
}

#[tokio::test]
async fn a_decimal_sum_declares_every_digit_that_its_width_holds() {
    let source = "(SELECT SUM(v) AS s FROM (VALUES ('9'::DECIMAL(1,0)), ('9'::DECIMAL(1,0))) t(v)) sums";
    let total = decimal(18, 38, 0, 128);
    let (declared, value) = query(&format!("SELECT s AS renamed FROM {source}")).await.unwrap();
    assert_eq!((declared, value), (total.logical_type().maybe(), total.clone()));
    for (projection, expected) in [
        ("CAST(s AS DECIMAL)", total.clone()), ("COALESCE(s, NULL)", total.clone()), ("CASE WHEN true THEN s ELSE NULL END", total.clone()),
        ("ARRAY[s]", Value::list(vec![total.clone()])), ("s::DECIMAL(2,0)", decimal(18, 2, 0, 128)), ("CAST(s AS TEXT)", Value::Utf8("18".into())),
        ("s + '0'::DECIMAL(1,0)", decimal(18, 64, 0, 256)), ("COALESCE(s, NULL) > 0", Value::Bool(true)),
    ] {
        assert_eq!(query(&format!("SELECT {projection} FROM {source}")).await.unwrap().1, expected, "{projection}");
    }
    assert!(query(&format!("SELECT CAST(s AS DECIMAL(1,0)) FROM {source}")).await.is_err());
    let negative = source.replace("'9'", "'-9'");
    assert_eq!(query(&format!("SELECT ARRAY[s] FROM {negative}")).await.unwrap().1, Value::list(vec![decimal(-18, 38, 0, 128)]));
    let wide = "SELECT SUM(v) FROM (VALUES ('9'::DECIMAL(33,0)), (NULL), ('9'::DECIMAL(33,0))) t(v)";
    assert_eq!(query(wide).await.unwrap().1, decimal(18, 76, 0, 256));
    let grouped = "SELECT SUM(DISTINCT v) FROM (VALUES (1, '9.5'::DECIMAL(2,1)), (1, '9.5'::DECIMAL(2,1)), (1, '1.5'::DECIMAL(2,1))) t(k, v) GROUP BY k";
    assert_eq!(query(grouped).await.unwrap().1, decimal(110, 38, 1, 128));
}

#[tokio::test]
async fn a_decimal_product_quotient_and_remainder_are_exact_at_their_declared_type() {
    for (left, operator, right, coefficient, precision, scale, bit_width) in [
        ("'19.99'::DECIMAL(10, 2)", "*", "3", 5997, 32, 2, 128),
        ("'123456789012345.67'::DECIMAL(17, 2)", "*", "'1.07'::DECIMAL(3, 2)", 1_320_987_642_432_098_669, 32, 4, 128),
        ("'-0.1'::DECIMAL(2, 1)", "*", "'0.2'::DECIMAL(2, 1)", -2, 32, 2, 128),
        ("'1234567890123456789012345678.9012345678'::DECIMAL(38, 10)", "*", "10", 123_456_789_012_345_678_901_234_567_890_123_456_780, 64, 10, 256),
        ("'1'::DECIMAL(1, 0)", "/", "3", 333_333, 32, 6, 128),
        ("'2'::DECIMAL(1, 0)", "/", "'-3'::DECIMAL(1, 0)", -666_667, 32, 6, 128),
        ("'-1'::DECIMAL(1, 0)", "/", "2000000", -1, 32, 6, 128),
        ("'1'::DECIMAL(1, 0)", "/", "2000001", 0, 32, 6, 128),
        ("'0'::DECIMAL(5, 2)", "/", "'-7'::DECIMAL(5, 2)", 0, 32, 6, 128),
        ("'-9223372036854775808'::BIGINT", "*", "'-1'::DECIMAL(1, 0)", 9_223_372_036_854_775_808, 32, 0, 128),
        ("'10.00'::DECIMAL(10, 2)", "/", "'4.0000'::DECIMAL(10, 4)", 25_000_000, 32, 7, 128),
        ("'-7.50'::DECIMAL(5, 2)", "%", "2", -150, 5, 2, 128),
        ("'7.50'::DECIMAL(5, 2)", "%", "-2", 150, 5, 2, 128),
        ("1000000007", "%", "'3.33'::DECIMAL(3, 2)", 134, 3, 2, 128),
        ("'12345678901234567890123456789012345678'::DECIMAL(38, 0)", "%", "'0.7'::DECIMAL(1, 1)", 6, 39, 1, 256),
    ] {
        let mut queries = vec![
            format!("SELECT {left} {operator} {right} AS v"),
            format!("SELECT l {operator} r AS v FROM (VALUES ({left}, {right})) t(l, r)"),
            format!("SELECT CASE WHEN l IS NOT NULL THEN l {operator} r END AS v FROM (VALUES ({left}, {right})) t(l, r)"),
        ];
        if operator == "%" { queries.push(format!("SELECT MOD(l, r) AS v FROM (VALUES ({left}, {right})) t(l, r)")); }
        let expected = decimal(coefficient, precision, scale, bit_width);
        for sql in queries {
            let (data_type, value) = query(&sql).await.unwrap();
            assert_eq!(value, expected, "{sql}");
            assert!(data_type == expected.logical_type() || data_type == expected.logical_type().maybe(), "{sql}: {data_type:?}");
        }
    }
}

#[tokio::test]
async fn an_aggregate_and_a_predicate_over_a_decimal_product_see_the_exact_number() {
    let rows = "(VALUES ('90071992547409.93'::DECIMAL(17, 2), 100), ('0.01'::DECIMAL(17, 2), 1), (NULL::DECIMAL(17, 2), 1)) t(price, pieces)";
    assert_eq!(query(&format!("SELECT SUM(price * pieces) AS v FROM {rows}")).await.unwrap().1, decimal(900_719_925_474_099_301, 38, 2, 128));
    assert_eq!(query(&format!("SELECT COUNT(*) AS v FROM {rows} WHERE price * pieces = '9007199254740993.00'::DECIMAL(18, 2)")).await.unwrap().1, Value::I64(1));
    assert_eq!(query(&format!("SELECT COUNT(*) AS v FROM {rows} WHERE price * pieces = '9007199254740992.00'::DECIMAL(18, 2)")).await.unwrap().1, Value::I64(0));
}

#[tokio::test]
async fn a_decimal_result_past_its_digits_is_refused_and_a_double_operand_gives_a_double() {
    let widest = format!("'{}'::DECIMAL(64, 0)", "9".repeat(64));
    let narrow = format!("'{}'::DECIMAL(32, 0)", "9".repeat(32));
    for sql in [format!("SELECT {widest} * 2 AS v"), format!("SELECT {widest} / 1 AS v"), format!("SELECT {narrow} * 2 AS v"),
        format!("SELECT l * r AS v FROM (VALUES ({narrow}, 2)) t(l, r)")] {
        assert_eq!(query(&sql).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR, "{sql}");
    }
    for sql in ["SELECT '1.5'::DECIMAL(5, 2) / 0 AS v", "SELECT '0'::DECIMAL(5, 2) % '0.00'::DECIMAL(5, 2) AS v", "SELECT MOD(1, '0'::DECIMAL(1, 0)) AS v"] {
        assert_eq!(query(sql).await.unwrap_err().code, rtdb_lang::errors::DIVISION_BY_ZERO, "{sql}");
    }
    for real in ["DOUBLE PRECISION", "REAL"] {
        assert_eq!(query(&format!("SELECT '1.5'::DECIMAL(5, 2) * '2'::{real} AS v")).await.unwrap(), (LogicalType::Scalar(ScalarType::F64), Value::F64(3.0)));
    }
    assert_eq!(query("SELECT 7 / 2 AS v").await.unwrap().1, Value::I64(3));
    assert_eq!(query("SELECT '1.5'::DECIMAL(5, 2) * NULL AS v").await.unwrap().1, Value::Null);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

/// (Unrun.)
#[tokio::test]
async fn decimal_arithmetic_is_exact_and_has_the_planned_type() {
    for (expression, coefficient, precision, scale, bit_width) in [
        ("'1.10'::DECIMAL(5, 2) * '1.10'::DECIMAL(5, 2)", 12_100, 32, 4, 128),
        ("'9007199254740993'::DECIMAL(16, 0) * 3", 27_021_597_764_222_979, 32, 0, 128),
        ("2 * '-0.5'::DECIMAL(40, 1)", -10, 64, 1, 256),
        ("'2.00'::DECIMAL(3, 2) / 3", 666_667, 32, 6, 128),
        ("'-2.00'::DECIMAL(3, 2) / 3", -666_667, 32, 6, 128),
        ("'0.000001'::DECIMAL(7, 6) / 2", 5, 32, 7, 128),
        ("'0.000001'::DECIMAL(7, 6) / 20", 1, 32, 7, 128),
        ("'-0.000001'::DECIMAL(7, 6) / 20", -1, 32, 7, 128),
        ("'0.000001'::DECIMAL(7, 6) / 21", 0, 32, 7, 128),
        ("'7.25'::DECIMAL(5, 2) % 2", 125, 5, 2, 128),
        ("'-7.25'::DECIMAL(5, 2) % 2", -125, 5, 2, 128),
        ("MOD('7.25'::DECIMAL(5, 2), 2)", 125, 5, 2, 128),
        ("'-7.25'::DECIMAL(5, 2) / '-0.5'::DECIMAL(40, 1)", 14_500_000, 64, 6, 256),
        ("'1'::DECIMAL(40, 0) / '30000000000000000000000000000000000000'::DECIMAL(38, 0)", 0, 64, 6, 256),
        ("'1.5'::DECIMAL(40, 1) - '1.25'::DECIMAL(3, 2)", 25, 64, 2, 256),
        ("-('1.50'::DECIMAL(40, 2))", -150, 40, 2, 256),
        // The sum is past INTEGER, and the rest has the planned type all the same.
        ("(CAST(2000000000 AS INTEGER) + CAST(2000000000 AS INTEGER)) % '7.00'::DECIMAL(5, 2)", 300, 5, 2, 128),
        ("MOD(CAST(30000 AS SMALLINT) + CAST(30000 AS SMALLINT), '7.00'::DECIMAL(5, 2))", 300, 5, 2, 128),
    ] {
        assert_eq!(query(&format!("SELECT {expression} AS v")).await.unwrap(),
            (LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }), decimal(coefficient, precision, scale, bit_width)), "{expression}");
    }
    assert_eq!(query("SELECT '0.1'::DECIMAL(2, 1) * '0.1'::DECIMAL(2, 1) = '0.01'::DECIMAL(3, 2) AS v").await.unwrap().1, Value::Bool(true));
    let nines = "9".repeat(32);
    for overflowing in [
        format!("'{nines}'::DECIMAL(32, 0) + 1"),
        "'99999999999999999999'::DECIMAL(20, 0) * '99999999999999999999'::DECIMAL(20, 0)".to_owned(),
    ] {
        assert_eq!(query(&format!("SELECT {overflowing} AS v")).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR, "{overflowing}");
    }
    for refused in ["'1'::DECIMAL(3, 0) / 0", "'1'::DECIMAL(3, 0) % 0"] {
        assert_eq!(query(&format!("SELECT {refused} AS v")).await.unwrap_err().code.name, "rtdb.lang/division-by-zero", "{refused}");
    }
}
