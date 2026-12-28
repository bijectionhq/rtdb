use std::{collections::BTreeMap, sync::Arc};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::read_value;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::PrepareOptions;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::{logical::TimeUnit, value::Value}};
use tokio_util::sync::CancellationToken;

async fn answer(expression: &str, arguments: Vec<Value>) -> Result<Value> {
    first(&format!("SELECT {expression} AS v"), arguments).await
}

async fn first(source: &str, arguments: Vec<Value>) -> Result<Value> {
    let memory = MemoryBudget::new(1 << 24);
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
    let options = PrepareOptions { parameter_types: arguments.iter().map(|value| rtdb_columnar::execution_type(&value.logical_type())).enumerate().collect(), ..PrepareOptions::default() };
    let statement = rtdb_sql::prepare_in(source, &rtdb_xtql::Xtql, &context.catalog, &options, &memory)?.statement;
    let Statement::Query(relation) = statement else { panic!("expected query") };
    let mut cursor = PreparedQuery::new(relation)?.execute(context, arguments).await?;
    let batch = cursor.next_batch().await?.unwrap();
    let value = read_value(&batch.as_record_batch().schema().fields()[0], batch.as_record_batch().column(0).as_ref(), 0)?;
    Ok(value)
}

#[tokio::test]
async fn a_float_cast_to_an_integer_takes_the_nearest_and_a_half_goes_to_the_even_one() {
    for (number, expected) in [("2.7", 3), ("2.2", 2), ("0.5", 0), ("1.5", 2), ("2.5", 2), ("32766.5", 32766)] {
        for source in ["REAL", "DOUBLE PRECISION"] {
            for (sign, expected) in [("", expected), ("-", -expected)] {
                let number = format!("CAST('{sign}{number}' AS {source})");
                assert_eq!(answer(&format!("CAST({number} AS SMALLINT)"), vec![]).await.unwrap(), Value::I16(expected), "{number}");
                assert_eq!(answer(&format!("CAST({number} AS INTEGER)"), vec![]).await.unwrap(), Value::I32(i32::from(expected)), "{number}");
                assert_eq!(answer(&format!("CAST({number} AS BIGINT)"), vec![]).await.unwrap(), Value::I64(i64::from(expected)), "{number}");
            }
        }
    }
    assert_eq!(answer("CAST(? AS INTEGER)", vec![Value::F64(2.7)]).await.unwrap(), Value::I32(3));
    assert_eq!(answer("CAST(ARRAY[2.7, -2.7] AS INTEGER[])", vec![]).await.unwrap(), Value::list(vec![Value::I32(3), Value::I32(-3)]));
}

#[tokio::test]
async fn the_range_of_an_integer_is_judged_after_the_rounding() {
    assert_eq!(answer("CAST(32767.4 AS SMALLINT)", vec![]).await.unwrap(), Value::I16(i16::MAX));
    assert_eq!(answer("CAST(-32768.5 AS SMALLINT)", vec![]).await.unwrap(), Value::I16(i16::MIN));
    for refused in ["CAST(32767.5 AS SMALLINT)", "CAST(-32768.6 AS SMALLINT)", "CAST(2147483647.5 AS INTEGER)", "CAST(9223372036854775807.0 AS BIGINT)",
        "CAST(1e30 AS BIGINT)", "CAST(1e39 AS BIGINT)", "CAST(CAST(1e300 AS DOUBLE PRECISION) AS INTEGER)"] {
        assert_eq!(answer(refused, vec![]).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR, "{refused}");
    }
}

#[tokio::test]
async fn a_decimal_cast_to_an_integer_takes_the_nearest_and_a_half_goes_away_from_zero() {
    for (number, expected) in [("2.7", 3), ("2.2", 2), ("0.5", 1), ("1.5", 2), ("2.5", 3), ("0.49", 0)] {
        for (sign, expected) in [("", expected), ("-", -expected)] {
            let number = format!("CAST('{sign}{number}' AS DECIMAL(10, 2))");
            assert_eq!(answer(&format!("CAST({number} AS SMALLINT)"), vec![]).await.unwrap(), Value::I16(expected), "{number}");
            assert_eq!(answer(&format!("CAST({number} AS INTEGER)"), vec![]).await.unwrap(), Value::I32(i32::from(expected)), "{number}");
            assert_eq!(answer(&format!("CAST({number} AS BIGINT)"), vec![]).await.unwrap(), Value::I64(i64::from(expected)), "{number}");
        }
    }
    for (number, expected) in [("9223372036854775807.4", Some(i64::MAX)), ("9223372036854775807.5", None), ("-9223372036854775808.4", Some(i64::MIN)), ("-9223372036854775808.5", None)] {
        let answered = answer(&format!("CAST(CAST('{number}' AS DECIMAL(20, 1)) AS BIGINT)"), vec![]).await;
        assert_eq!(answered.map_err(|error| error.code), expected.map(Value::I64).ok_or(rtdb_value::errors::OVERFLOW_ERROR), "{number}");
    }
}

#[tokio::test]
async fn a_cast_to_real_refuses_a_value_that_it_cannot_hold() {
    for sign in ["", "-"] {
        for refused in ["CAST('{}1e39' AS REAL)", "CAST('{}1e-50' AS REAL)", "CAST(CAST('{}1e39' AS DOUBLE PRECISION) AS REAL)", "CAST(CAST('{}1e-50' AS DOUBLE PRECISION) AS REAL)",
            "CAST(CAST('{}1000000000000000000000000000000000000000' AS DECIMAL(40, 0)) AS REAL)", "CAST(ARRAY[CAST('{}1e39' AS DOUBLE PRECISION)] AS REAL[])"] {
            let refused = refused.replace("{}", sign);
            assert_eq!(answer(&refused, vec![]).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR, "{refused}");
        }
    }
    assert_eq!(answer("CAST('3.4028235e38' AS REAL)", vec![]).await.unwrap(), Value::F32(f32::MAX));
    assert_eq!(answer("CAST('-1e-45' AS REAL)", vec![]).await.unwrap(), Value::F32(-f32::from_bits(1)));
    assert_eq!(answer("CAST('-Infinity' AS REAL)", vec![]).await.unwrap(), Value::F32(f32::NEG_INFINITY));
    assert_eq!(answer("CAST(CAST('Infinity' AS DOUBLE PRECISION) AS REAL)", vec![]).await.unwrap(), Value::F32(f32::INFINITY));
}

#[tokio::test]
async fn the_digits_of_a_temporal_type_cut_every_source_off() {
    let instant = |value| Value::instant(value, TimeUnit::Microsecond, "UTC");
    let local = |value| Value::timestamp(value, TimeUnit::Microsecond, None).unwrap();
    let day = 86_400_000_000;
    for (expression, expected) in [
        ("CAST(TIMESTAMP '1970-01-02 00:00:01.234567' AS TIMESTAMP(3))", local(day + 1_234_000)),
        ("CAST(TIMESTAMP '1970-01-02 00:00:01.234567' AS TIMESTAMP(0))", local(day + 1_000_000)),
        ("CAST(TIMESTAMP '1970-01-02 00:00:01.234567' AS TIMESTAMP(6))", local(day + 1_234_567)),
        ("CAST(TIMESTAMP '1969-12-31 23:59:59.999999' AS TIMESTAMP(3))", local(-1_000)),
        ("CAST(TIMESTAMP '1970-01-02 00:00:01.234567' AS TIMESTAMP(3) WITH TIME ZONE)", instant(day + 1_234_000)),
        ("CAST(TIMESTAMP '1970-01-02 00:00:01.999999Z' AS TIMESTAMP(3))", local(day + 1_999_000)),
        ("CAST(DATE '1970-01-02' AS TIMESTAMP(3))", local(day)),
        ("CAST(TIME '00:00:01.234567' AS TIME(2))", Value::Time { value: 1_230_000, unit: TimeUnit::Microsecond, bit_width: 64 }),
        ("CAST(TIMESTAMP '1970-01-02 00:00:01.234567' AS TIME(2))", Value::Time { value: 1_230_000, unit: TimeUnit::Microsecond, bit_width: 64 }),
        ("CAST(DURATION 'PT1.987654S' AS DURATION(1))", Value::Duration { value: 1_900_000, unit: TimeUnit::Microsecond }),
        ("CAST(DURATION 'PT-1.987654S' AS DURATION(1))", Value::Duration { value: -1_900_000, unit: TimeUnit::Microsecond }),
        ("CAST(1.987654 AS DURATION(1))", Value::Duration { value: 1_900_000, unit: TimeUnit::Microsecond }),
        ("CAST('PT-1.987654S' AS DURATION(1))", Value::Duration { value: -1_900_000, unit: TimeUnit::Microsecond }),
    ] {
        assert_eq!(answer(expression, vec![]).await.unwrap(), expected, "{expression}");
    }
}

#[tokio::test]
async fn an_integer_with_a_real_is_computed_as_a_double() {
    let real = |text: &str| format!("CAST('{text}' AS REAL)");
    for (sign, factor) in [("", 1.0), ("-", -1.0)] {
        let integer = format!("CAST({sign}16777217 AS INTEGER)");
        assert_eq!(answer(&format!("{integer} + {}", real("0")), vec![]).await.unwrap(), Value::F64(factor * 16_777_217.0));
        assert_eq!(answer(&format!("{} - {integer}", real("0")), vec![]).await.unwrap(), Value::F64(-factor * 16_777_217.0));
        assert_eq!(answer(&format!("{integer} * {}", real("1")), vec![]).await.unwrap(), Value::F64(factor * 16_777_217.0));
        assert_eq!(answer(&format!("{integer} / {}", real("2")), vec![]).await.unwrap(), Value::F64(factor * 8_388_608.5));
        for remainder in [format!("{integer} % {}", real("16777216")), format!("MOD({integer}, {})", real("16777216"))] {
            assert_eq!(answer(&remainder, vec![]).await.unwrap(), Value::F64(factor), "{remainder}");
        }
    }
    let widest = format!("CAST(2147483647 AS INTEGER) + {}", real("0.5"));
    assert_eq!(answer(&widest, vec![]).await.unwrap(), Value::F64(2_147_483_647.5));
    assert_eq!(answer("? + CAST(0 AS REAL)", vec![Value::I32(16_777_217)]).await.unwrap(), Value::F64(16_777_217.0));
    assert_eq!(answer("CAST(1 AS SMALLINT) + CAST('0.5' AS REAL)", vec![]).await.unwrap(), Value::F64(1.5));
    assert_eq!(answer("CAST(1 AS INTEGER) + CAST(NULL AS REAL)", vec![]).await.unwrap(), Value::Null);
    assert_eq!(answer("CAST('0.1' AS REAL) + CAST('0.2' AS REAL)", vec![]).await.unwrap(), Value::F32(0.1 + 0.2));
}

#[tokio::test]
async fn a_sum_of_decimals_and_integers_is_the_exact_decimal() {
    let sales = "(VALUES (TRUE, CAST('10.25' AS DECIMAL(10, 2))), (FALSE, CAST('99.99' AS DECIMAL(10, 2))), (TRUE, CAST('-0.50' AS DECIMAL(10, 2)))) AS sales(paid, price)";
    let expected = |sum: &str| format!("SELECT {sum} = CAST('{{}}' AS DECIMAL(40, 2)) AS v FROM {sales}");
    for (sum, total) in [
        ("SUM(CASE WHEN paid THEN price ELSE 0 END)", "9.75"),
        ("SUM(CASE WHEN paid THEN price ELSE -7 END)", "2.75"),
        ("SUM(CASE WHEN paid THEN price ELSE 9223372036854775807 END)", "9223372036854775816.75"),
        ("SUM(CASE WHEN paid THEN price ELSE CAST(-32768 AS SMALLINT) END)", "-32758.25"),
        ("SUM(CASE WHEN paid THEN price WHEN NOT paid THEN NULL ELSE 0 END)", "9.75"),
        ("SUM(price)", "109.74"),
    ] {
        assert_eq!(first(&expected(sum).replace("{}", total), vec![]).await.unwrap(), Value::Bool(true), "{sum}");
    }
    let Value::Decimal(total) = first(&format!("SELECT SUM(CASE WHEN paid THEN price ELSE 0 END) AS v FROM {sales}"), vec![]).await.unwrap() else { panic!("expected a decimal") };
    assert_eq!((total.scale, total.bit_width), (2, 128));
}

#[tokio::test]
async fn the_sign_of_an_unsigned_argument_is_an_integer() {
    for (argument, negated, size) in [
        (Value::U8(100), Value::I8(-100), Value::I8(100)),
        (Value::U16(30_000), Value::I16(-30_000), Value::I16(30_000)),
        (Value::U32(16_777_217), Value::I32(-16_777_217), Value::I32(16_777_217)),
        (Value::U64((1 << 53) + 1), Value::I64(-(1 << 53) - 1), Value::I64((1 << 53) + 1)),
    ] {
        assert_eq!(answer("-?", vec![argument.clone()]).await.unwrap(), negated);
        assert_eq!(answer("ABS(?)", vec![argument.clone()]).await.unwrap(), size);
        assert_eq!(answer("ABS(-?)", vec![argument]).await.unwrap(), size);
    }
    assert_eq!(answer("-?", vec![Value::U64(1 << 63)]).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR);
}

#[tokio::test]
async fn an_infinity_is_written_as_the_word_that_reads_back() {
    let text = |text: &str| Value::Utf8(text.into());
    for (expression, expected) in [
        ("CAST('Infinity'::DOUBLE AS TEXT)", "Infinity"), ("CAST('-Infinity'::REAL AS VARCHAR)", "-Infinity"),
        ("CAST('NaN'::DOUBLE AS TEXT)", "NaN"), ("CAST(0.5::DOUBLE AS TEXT)", "0.5"), ("CONCAT('x', '-Infinity'::DOUBLE)", "x-Infinity"),
        ("FORMAT('%s %L', 'Infinity'::DOUBLE, 'Infinity'::REAL)", "Infinity 'Infinity'"),
    ] {
        assert_eq!(answer(expression, vec![]).await.unwrap(), text(expected), "{expression}");
    }
    assert_eq!(answer("(SELECT ARRAY_AGG(CAST(v AS TEXT) ORDER BY i) FROM (VALUES (1, 'Infinity'::DOUBLE), (2, 0.5::DOUBLE), (3, '-Infinity'::DOUBLE)) AS t(i, v))", vec![]).await.unwrap(),
        Value::list(vec![text("Infinity"), text("0.5"), text("-Infinity")]));
}

#[tokio::test]
async fn a_finite_sum_outside_the_range_is_refused_and_an_infinite_input_answers() {
    let sum = |ty: &str, values: [&str; 3], group: &str| format!(
        "SELECT SUM(v) AS s FROM (VALUES (1, '{}'::{ty}), (1, '{}'::{ty}), (1, '{}'::{ty})) AS t(g, v){group}", values[0], values[1], values[2]);
    for group in ["", " GROUP BY g"] {
        for (ty, most) in [("DOUBLE", "1.7976931348623157e308"), ("REAL", "3.4028235e38")] {
            for sign in ["", "-"] {
                let most = format!("{sign}{most}");
                let error = first(&sum(ty, [&most, &most, "0"], group), vec![]).await.unwrap_err();
                assert_eq!(error.code, rtdb_value::errors::OVERFLOW_ERROR, "{ty} {most}");
            }
            assert!(first(&sum(ty, [most, most, &format!("-{most}")], group), vec![]).await.is_ok(), "{ty}");
        }
        assert_eq!(first(&sum("DOUBLE", ["Infinity", "1", "2"], group), vec![]).await.unwrap(), Value::F64(f64::INFINITY));
        assert_eq!(first(&sum("REAL", ["-Infinity", "1", "2"], group), vec![]).await.unwrap(), Value::F32(f32::NEG_INFINITY));
    }
}

/// (Unrun.)
#[tokio::test]
async fn small_integers_compute_in_the_wider_of_their_types_and_refuse_what_it_does_not_hold() {
    let small = |number: i32| format!("CAST({number} AS SMALLINT)");
    let over = |expression: String| format!("SELECT {expression} AS v FROM (VALUES ({}, {}), ({}, {})) AS t (a, b)", small(-32_768), small(-1), small(7), small(2));
    assert_eq!(first(&over("a + b + CAST(1 AS SMALLINT)".into()), vec![]).await.unwrap(), Value::I16(i16::MIN));
    assert_eq!(first(&over("a % b".into()), vec![]).await.unwrap(), Value::I16(0));
    assert_eq!(first(&over("a / CAST(2 AS SMALLINT)".into()), vec![]).await.unwrap(), Value::I16(-16_384));
    assert_eq!(first(&over("a + CAST(-1 AS INTEGER)".into()), vec![]).await.unwrap(), Value::I32(-32_769));
    for expression in ["a + b", "a / b", "a * b"] {
        assert_eq!(first(&over(expression.into()), vec![]).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR, "{expression}");
    }
    assert_eq!(answer(&format!("{} + {}", small(1), small(2)), vec![]).await.unwrap(), Value::I16(3));
}

/// (Unrun.)
#[tokio::test]
async fn a_cast_of_a_computed_integer_is_asked_only_for_a_pair_that_joins() {
    let joined = |id: i32| format!("SELECT COUNT(*) AS v FROM (SELECT id, x + x AS c FROM (VALUES (1, CAST(2000000000 AS INTEGER))) AS a (id, x)) AS s \
        JOIN (VALUES ({id})) AS b (id) ON b.id = s.id WHERE CAST(s.c AS INTEGER) > 0");
    assert_eq!(first(&joined(2), vec![]).await.unwrap(), Value::I64(0));
    assert_eq!(first(&joined(1), vec![]).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR);
}

/// (Unrun.)
#[tokio::test]
async fn an_extremum_of_a_computed_integer_is_asked_only_for_the_groups_of_the_row() {
    let largest = |id: i32| format!("SELECT (SELECT MAX(s.c) FROM (SELECT k, CAST(x AS INTEGER) + CAST(x AS INTEGER) AS c FROM (VALUES (1, 2000000000), (2, 5)) AS t (k, x)) AS s \
        WHERE s.k = o.id GROUP BY s.k) AS v FROM (VALUES ({id})) AS o (id)");
    assert_eq!(first(&largest(2), vec![]).await.unwrap(), Value::I32(10));
    assert_eq!(first(&largest(1), vec![]).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR);
}

/// (Unrun.)
#[tokio::test]
async fn greatest_and_least_give_the_common_type_whichever_argument_wins() {
    for (function, a, b, expected) in [
        ("GREATEST", "CAST(5 AS INTEGER)", "CAST(3 AS BIGINT)", Value::I64(5)),
        ("GREATEST", "CAST(3 AS BIGINT)", "CAST(5 AS INTEGER)", Value::I64(5)),
        ("LEAST", "CAST(1 AS INTEGER)", "CAST('2.5' AS DOUBLE PRECISION)", Value::F64(1.0)),
        ("LEAST", "CAST(1 AS INTEGER)", "CAST(NULL AS BIGINT)", Value::I64(1)),
        ("GREATEST", "DATE '1970-01-02'", "TIMESTAMP '1970-01-01 00:00:00'",
            Value::timestamp(86_400_000_000, TimeUnit::Microsecond, None).unwrap()),
    ] {
        assert_eq!(answer(&format!("{function}({a}, {b})"), vec![]).await.unwrap(), expected, "{function}({a}, {b})");
        assert_eq!(first(&format!("SELECT {function}(a, b) AS v FROM (VALUES ({a}, {b}), ({a}, {b})) AS t (a, b)"), vec![]).await.unwrap(),
            expected, "columns of {function}({a}, {b})");
    }
}

/// (Unrun.)
#[tokio::test]
async fn an_integer_is_judged_where_it_leaves_and_within_a_list_and_a_record_too() {
    let of = |x: i32, expression: &str| format!("SELECT {expression} AS v FROM (VALUES (CAST({x} AS INTEGER)), (CAST({x} AS INTEGER))) AS t (x)");
    for (expression, expected) in [
        ("ARRAY[x*x*x*x*x/x]", Value::list(vec![Value::I32(96_059_601)])),
        ("ARRAY[ARRAY[x*x*x*x*x/x], ARRAY[x]]", Value::list(vec![Value::list(vec![Value::I32(96_059_601)]), Value::list(vec![Value::I32(99)])])),
        ("CASE WHEN x > 0 THEN x*x*x*x*x/x ELSE 'none' END", Value::I32(96_059_601)),
        ("GREATEST(x*x*x*x*x, x) / x", Value::I32(96_059_601)),
        ("LEAST(-x*x*x*x*x, x) / x", Value::I32(-96_059_601)),
    ] {
        assert_eq!(first(&of(99, expression), vec![]).await.unwrap(), expected, "{expression}");
    }
    for expression in ["ARRAY[x + x]", "CASE WHEN x > 0 THEN x + x ELSE 'none' END", "GREATEST(x + x, x)"] {
        assert_eq!(first(&of(2_000_000_000, expression), vec![]).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR, "{expression}");
    }
    let grouped = "SELECT COUNT(*) AS v FROM (SELECT x + x AS c FROM (VALUES (CAST(2000000000 AS INTEGER)), (CAST(-147483648 AS INTEGER))) AS t (x) GROUP BY x + x) AS s";
    assert_eq!(first(grouped, vec![]).await.unwrap(), Value::I64(2));
    let joined = "SELECT COUNT(*) AS v FROM (SELECT x + x AS c FROM (VALUES (CAST(2000000000 AS INTEGER))) AS t (x)) AS s JOIN (VALUES (CAST(-294967296 AS INTEGER))) AS b (y) ON s.c = b.y";
    assert_eq!(first(joined, vec![]).await.unwrap(), Value::I64(0));
}

/// (Unrun.)
#[tokio::test]
async fn the_least_and_the_greatest_judge_only_the_integer_that_they_return() {
    let of = |function: &str| format!("SELECT {function}(x + x) AS v FROM (VALUES (CAST(2000000000 AS INTEGER)), (CAST(1 AS INTEGER))) AS t (x)");
    assert_eq!(first(&of("MIN"), vec![]).await.unwrap(), Value::I32(2));
    assert_eq!(first(&of("MAX"), vec![]).await.unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR);
}

#[tokio::test]
async fn float_precision_casts_select_f32_or_f64_and_refuse_invalid_precision() {
    assert_eq!(answer("CAST('1.000000000000001' AS FLOAT(24))", vec![]).await.unwrap(), Value::F32(1.0));
    assert_eq!(answer("CAST('1.000000000000001' AS FLOAT(25))", vec![]).await.unwrap(), Value::F64(1.000000000000001));
    assert_eq!(answer("CAST('1.000000000000001' AS FLOAT(53))", vec![]).await.unwrap(), Value::F64(1.000000000000001));
    assert_eq!(answer("CAST('1.000000000000001' AS FLOAT)", vec![]).await.unwrap(), Value::F64(1.000000000000001));
    for invalid in ["CAST(1 AS FLOAT(0))", "CAST(1 AS FLOAT(54))", "CAST(1 AS FLOAT(999))"] {
        assert_eq!(answer(invalid, vec![]).await.unwrap_err().code, rtdb_lang::errors::UNSUPPORTED_PRECISION, "{invalid}");
    }
}
