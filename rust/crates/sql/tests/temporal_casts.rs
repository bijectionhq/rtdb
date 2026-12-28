use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType, TimeUnit as U}, value::Value as V}, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

async fn query(source: &str, timezone: &str) -> Result<(LogicalType,V)> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(),database)]))?;
    let context = QueryContext::new(catalog, MemoryBudget::new(1 << 26), Timestamp(0), timezone, rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new())?;
    let options = PrepareOptions { default_timezone: timezone.into(), ..Default::default() };
    let prepared = PreparedQuery::from_prepared(prepare(source,&context.catalog,&options)?,&context.memory)?;
    let declared = prepared.schema().fields()[0].data_type.clone();
    let mut cursor = prepared.execute(context,Vec::new()).await?;
    let batch = cursor.next_batch().await?.unwrap();
    let value = read_value(batch.as_record_batch().schema().field(0),batch.as_record_batch().column(0).as_ref(),0)?;
    assert_eq!(cursor.runtime_schema().fields()[0].data_type,declared);
    assert!(cursor.next_batch().await?.is_none());
    Ok((declared,value))
}

#[tokio::test]
async fn temporal_precision_survives_sql_binding_and_arrow_execution() {
    for (source, expected) in [
        ("SELECT CAST('05:34:56.123456789' AS TIME(7))",V::Time { value: 20_096_123_456_700, unit: U::Nanosecond, bit_width: 64 }),
        ("SELECT CAST('PT13M56.123456789S' AS DURATION(7))",V::Duration { value: 836_123_456_700, unit: U::Nanosecond }),
        ("SELECT CAST('1970-01-01T00:00:00.123456789+01:30' AS TIMESTAMP(8))",V::timestamp(123_456_780, U::Nanosecond, None).unwrap()),
        ("SELECT CAST('1970-01-01T00:00:00.123456789+01:30' AS TIMESTAMP(8) WITH TIME ZONE)",V::instant(-5_399_876_543_220, U::Nanosecond, "America/New_York")),
        ("SELECT CAST('1970-01-01T00:00:00Z' AS TIME WITH TIME ZONE)",V::instant(0, U::Microsecond, "America/New_York")),
        ("XTQL $$(-> (rel [{}] []) (return {:v (cast-tstz \"1970-01-01Z\")}))$$",V::instant(0, U::Microsecond, "America/New_York")),
    ] { assert_eq!(query(source,"America/New_York").await.unwrap(),(expected.logical_type(),expected)); }
    assert_eq!(query("SELECT CAST('01:02:03' AS TIME(10))","UTC").await.unwrap_err().code.name,"rtdb.lang/invalid-fractional-precision");
    for refused in ["CAST(NULL AS TIME(10))", "CAST(TIME '01:02:03' AS TIME(10))", "CAST(TIMESTAMP '2020-01-01 00:00:00' AS TIMESTAMP(10))", "CAST(DURATION 'PT1S' AS DURATION(10))"] {
        assert_eq!(query(&format!("SELECT {refused}"),"UTC").await.unwrap_err().code.name,"rtdb.lang/invalid-fractional-precision","{refused}");
    }
    assert_eq!(query("SELECT CAST(DURATION 'PT1S' AS DURATION(99999999999999999999))","UTC").await.unwrap_err().code.name,"rtdb.sql/sql-error");
}

/// `query` compares the planned type of the column with the one that it is written in. (Unrun.)
#[tokio::test]
async fn the_clock_is_planned_in_the_zone_that_its_value_has() {
    for zone in ["UTC", "America/New_York"] {
        let expected = V::instant(0, U::Microsecond, zone);
        for source in ["SELECT CURRENT_TIMESTAMP", "SELECT NOW()", "SELECT CASE WHEN true THEN CURRENT_TIMESTAMP END"] {
            assert_eq!(query(source, zone).await.unwrap().1, expected, "{source}");
        }
    }
}

#[tokio::test]
async fn a_date_has_no_time_cast() {
    let error = query("SELECT CAST(DATE '2020-01-05' AS TIME) AS ts", "UTC").await.unwrap_err();
    assert_eq!(error.code.name, "rtdb.lang/cast-error");
    assert!(error.message.as_deref().unwrap().starts_with("Unsupported cast: "), "{error:?}");
}

#[tokio::test]
async fn explicit_date_casts_and_implicit_timestamp_and_date_comparisons_report_invalid_text() {
    let mut errors = Vec::new();
    for sql in [
        "SELECT CAST('not-a-date' AS DATE)",
        "SELECT DATE '2020-01-01' >= 'not-a-date'",
    ] {
        let error = query(sql, "UTC").await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.lang/invalid-temporal-string", "{sql}");
        assert_eq!(error.context["s"], "not-a-date", "{sql}");
        assert_eq!(error.context["date-type"], "date", "{sql}");
        errors.push(error);
    }
    assert_eq!(errors[0], errors[1]);
    let timestamp = query("SELECT TIMESTAMP '2020-01-01T00:00Z' >= 'not-a-timestamp'", "UTC").await.unwrap_err();
    assert_eq!(timestamp.code.name, "rtdb.sql/invalid-date-time");
    assert_eq!(timestamp.context["timestamp"], "not-a-timestamp");
}

#[tokio::test]
async fn malformed_timestamp_casts_report_the_accepted_prefix() {
    for (input, display, index) in [
        ("2021-10-21 12", "2021-10-21T12", 10),
        ("2021-10-21T12:34:", "2021-10-21T12:34:", 16),
        ("2021-10-21T12:34:56.1234567890", "2021-10-21T12:34:56.1234567890", 29),
        ("2021-10-21T12:34:56+01:0", "2021-10-21T12:34:56+01:0", 22),
        ("2021-10-21T12:34:56[Invalid/Zone]", "2021-10-21T12:34:56[Invalid/Zone]", 19),
        ("2021-10-21T12:34Z 😀", "2021-10-21T12:34ZT😀", 17),
    ] {
        for target in ["TIMESTAMP", "TIMESTAMPTZ"] {
            let error = query(&format!("SELECT CAST('{input}' AS {target})"), "UTC").await.unwrap_err();
            assert_eq!(error.code.name, "rtdb.sql/invalid-date-time");
            assert_eq!(error.message.as_deref(), Some(format!(
                "invalid timestamp: Text '{display}' could not be parsed, unparsed text found at index {index}",
            ).as_str()));
            assert_eq!(error.context["timestamp"], input);
        }
    }
    let error = query("SELECT CAST('2021-1-21' AS TIMESTAMP)", "UTC").await.unwrap_err();
    assert_eq!(error.message.as_deref(), Some("invalid timestamp: Text '2021-1-21' could not be parsed at index 5"));
    let error = query("SELECT CAST('2021-10-21T25:00' AS TIMESTAMP)", "UTC").await.unwrap_err();
    assert_eq!(error.message.as_deref(), Some(
        "invalid timestamp: Text '2021-10-21T25:00' could not be parsed: Invalid value for HourOfDay (valid values 0 - 23): 25",
    ));
}

#[tokio::test]
async fn duration_literals_keep_every_digit_and_casts_keep_microseconds() {
    for (source, micros) in [
        ("SELECT DURATION 'P1D' as duration", 86_400_000_000),
        ("SELECT DURATION 'PT1H' as duration", 3_600_000_000),
        ("SELECT DURATION 'P1DT2H' as duration", 93_600_000_000),
        ("SELECT DURATION 'P-1DT2H' as duration", -79_200_000_000),
        ("SELECT 'PT-0.123456789S'::DURATION", -123_456),
        ("SELECT CAST(2.01 AS DURATION)", 2_010_000),
        ("SELECT CAST(-4.02 AS DURATION)", -4_020_000),
        ("SELECT CAST(8396932.406053 AS DURATION)", 8_396_932_406_053),
        ("SELECT CAST(CAST(2.01 AS REAL) AS DURATION)", 2_010_000),
    ] {
        let value = V::Duration { value: micros, unit: U::Microsecond };
        assert_eq!(query(source, "UTC").await.unwrap(), (value.logical_type(), value), "{source}");
    }
    let value = V::Duration { value: -123_456_789, unit: U::Nanosecond };
    assert_eq!(query("SELECT DURATION 'PT-0.123456789S'", "UTC").await.unwrap(), (value.logical_type(), value));
    assert!(query("SELECT DURATION 'P200000DT0.000000001S'", "UTC").await.is_err());
}

#[tokio::test]
async fn keyword_literals_accept_one_optional_leading_colon() {
    for spelling in ["in progress", "::example", ""] {
        let refused = query(&format!("SELECT KEYWORD '{spelling}'"), "UTC").await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb.value/invalid-keyword", "a literal takes the spellings a cast takes: {spelling:?}");
    }
    let (ty, value) = query("SELECT KEYWORD ':example' = KEYWORD 'example'", "UTC").await.unwrap();
    assert_eq!((ty, value), (LogicalType::Scalar(ScalarType::Bool), V::Bool(true)));
}

#[tokio::test]
async fn interval_sql_qualifiers_keep_source_dependent_output_types() {
    for (source, expected) in [
        ("SELECT CAST('1-10' AS INTERVAL YEAR TO MONTH)",V::IntervalYearMonth(22)),
        ("SELECT CAST('1 10:10:10.111111111' AS INTERVAL DAY TO SECOND(7))",V::IntervalMonthDayNano { months: 0, days: 1, nanoseconds: 36_610_111_111_100 }),
        ("SELECT CAST('1.123456789' AS INTERVAL SECOND(0))",V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 1_000_000_000 }),
        ("SELECT CAST(3 AS INTERVAL DAY)",V::IntervalMonthDayMicro { months: 0, days: 3, nanoseconds: 0 }),
        ("SELECT CAST(CAST('PT36H10M10.111111S' AS DURATION(6)) AS INTERVAL DAY TO SECOND(4))",V::IntervalMonthDayMicro { months: 0, days: 1, nanoseconds: 43_810_111_100_000 }),
    ] { assert_eq!(query(source,"UTC").await.unwrap(),(expected.logical_type(),expected)); }
    assert_eq!(query("SELECT CAST(3 AS INTERVAL DAY TO SECOND)","UTC").await.unwrap_err().code.name,"rtdb.lang/attempting-to-cast-int-to-multi-field-interval");
    assert_eq!(query("SELECT CAST('1970-01-01T00:00:00' AS TIMESTAMPTZ)","UTC").await.unwrap_err().code.name,"rtdb.lang/invalid-temporal-string");
    assert_eq!(query("SELECT CAST('1970-01-01Z' AS TIMESTAMPTZ)","Europe/Paris").await.unwrap().0,LogicalType::Scalar(ScalarType::Timestamp { unit: U::Microsecond, timezone: Some("Europe/Paris".into()) }));
}

#[tokio::test]
async fn an_interval_and_its_text_have_one_result() {
    for (text, interval, qualifier, expected) in [
        ("-0 0:0:1.5", "PT-1.5S", "DAY TO SECOND(0)", V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: -1_000_000_000 }),
        ("0 0:0:1.5", "PT1.5S", "DAY TO SECOND(0)", V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 1_000_000_000 }),
        ("-0:0:0.999999", "PT-0.999999S", "HOUR TO SECOND(3)", V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: -999_000_000 }),
        ("-1.5", "PT-1.5S", "SECOND(0)", V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: -1_000_000_000 }),
        ("1.123456789", "PT1.123456789S", "SECOND(4)", V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 1_123_400_000 }),
        ("1 30", "P1DT30H", "DAY TO HOUR", V::IntervalMonthDayMicro { months: 0, days: 2, nanoseconds: 21_600_000_000_000 }),
        ("-1 30", "-P1DT30H", "DAY TO HOUR", V::IntervalMonthDayMicro { months: 0, days: -2, nanoseconds: -21_600_000_000_000 }),
        ("0 23:60", "PT23H60M", "DAY TO MINUTE", V::IntervalMonthDayMicro { months: 0, days: 1, nanoseconds: 0 }),
        ("-0 47:59:59.9", "PT-47H-59M-59.9S", "DAY TO SECOND(0)", V::IntervalMonthDayMicro { months: 0, days: -1, nanoseconds: -86_399_000_000_000 }),
        ("30:0:0", "P1DT6H", "HOUR TO SECOND(0)", V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 108_000_000_000_000 }),
        ("-0:0.9", "PT-0.9S", "MINUTE TO SECOND(0)", V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 0 }),
        ("-2:0.25", "PT-2M-0.25S", "MINUTE TO SECOND(1)", V::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: -120_200_000_000 }),
        ("-1 10:10:10.111111111", "-P1DT10H10M10.111111111S", "DAY TO SECOND(7)",
            V::IntervalMonthDayNano { months: 0, days: -1, nanoseconds: -36_610_111_111_100 }),
    ] {
        for source in [format!("'{text}'"), format!("INTERVAL '{interval}'")] {
            let answer = query(&format!("SELECT CAST({source} AS INTERVAL {qualifier})"), "UTC").await.unwrap();
            assert_eq!(answer, (expected.logical_type(), expected.clone()), "{source} {qualifier}");
        }
    }
}

#[tokio::test]
async fn interval_overflow_uses_the_same_diagnostic_for_arithmetic_and_casts() {
    for sql in [
        "SELECT INTERVAL '1' HOUR * 2147483647",
        "SELECT INTERVAL '1' MONTH * 4294967297",
        "SELECT INTERVAL '1' DAY * 4294967297",
        "SELECT CAST(INTERVAL '200000' DAY AS INTERVAL HOUR)",
        "SELECT CAST('PT3000000H' AS INTERVAL)",
    ] {
        let error = query(sql, "UTC").await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.lang/overflow-error", "{sql}");
        assert_eq!(error.message.as_deref(), Some("data exception - overflow error"), "{sql}");
    }
}

/// A NULL or an absent row does not hide it. (Unrun.)
#[test]
fn an_operator_or_a_cast_that_nothing_computes_is_refused_where_it_is_written() {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    for (expression, code) in [
        ("DATE '2020-01-01' * 2", "rtdb.lang/function-type-mismatch"),
        ("DATE '2020-01-01' + 1", "rtdb.lang/function-type-mismatch"),
        ("TIME '01:00:00' + TIME '01:00:00'", "rtdb.lang/function-type-mismatch"),
        ("INTERVAL '1' DAY / 2", "rtdb.lang/function-type-mismatch"),
        ("INTERVAL '1' DAY * 1.5e0", "rtdb.lang/function-type-mismatch"),
        ("- DATE '2020-01-01'", "rtdb.lang/function-type-mismatch"),
        ("~ DATE '2020-01-01'", "rtdb.lang/function-type-mismatch"),
        ("CASE WHEN false THEN DATE '2020-01-01' END * 2", "rtdb.lang/function-type-mismatch"),
        ("CAST(DATE '2020-01-01' AS INTEGER)", "rtdb.lang/cast-error"),
        ("CAST(CASE WHEN false THEN TIME '01:00:00' END AS DATE)", "rtdb.lang/cast-error"),
        ("CAST(TRUE AS INTERVAL DAY)", "rtdb.lang/cast-error"),
        ("CAST(CASE WHEN false THEN 1.5e0 END AS INTERVAL DAY TO SECOND)", "rtdb.lang/cast-error"),
        ("CAST(DATE '2020-01-01' AS INTERVAL YEAR)", "rtdb.lang/cast-error"),
    ] {
        let error = prepare(&format!("SELECT {expression}"), &catalog, &PrepareOptions::default()).unwrap_err();
        assert_eq!(error.code.name, code, "{expression}");
        assert_eq!(error.context["position"], serde_json::json!(8), "{expression}");
    }
}

/// (Unrun.)
#[tokio::test]
async fn dates_times_and_durations_have_the_sums_and_differences_of_the_table() {
    let day = 86_400_000_000;
    for (expression, expected) in [
        ("DATE '1970-01-31' + INTERVAL '1' MONTH", V::timestamp(58 * day, U::Microsecond, None).unwrap()),
        ("DATE '1970-01-02' - DURATION 'PT1S'", V::timestamp(day - 1_000_000, U::Microsecond, None).unwrap()),
        ("INTERVAL '3' MONTH - INTERVAL '1' MONTH", V::IntervalYearMonth(2)),
        ("DURATION 'PT3S' - DURATION 'PT1S'", V::Duration { value: 2_000_000, unit: U::Microsecond }),
        ("TIME '01:00:01' - TIME '01:00:03'", V::Duration { value: -2_000_000, unit: U::Microsecond }),
    ] {
        assert_eq!(query(&format!("SELECT {expression}"), "America/New_York").await.unwrap(), (expected.logical_type(), expected), "{expression}");
    }
}

#[tokio::test]
async fn interval_casts_validate_the_bound_qualifier() {
    for (start, end, message) in [
        ("MINUTE", "HOUR", "Interval end field must have less significance than the start field."),
        ("YEAR", "DAY", "If YEAR specified as the interval start field, MONTH must be the end field."),
        ("MONTH", "SECOND", "MONTH is not permitted as the interval start field."),
    ] {
        let sql = format!("SELECT CAST('11:10' AS INTERVAL {start} TO {end})");
        let error = query(&sql, "UTC").await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.lang/invalid-interval-units", "{sql}");
        assert_eq!(error.message.as_deref(), Some(message), "{sql}");
        assert_eq!(error.context["start-unit"], start);
        assert_eq!(error.context["end-unit"], end);
    }
}

#[tokio::test]
async fn unqualified_interval_literals_keep_their_prepared_and_vector_types() {
    for (text, expected) in [
        ("P",V::IntervalYearMonth(0)),
        ("PT",V::IntervalYearMonth(0)),
        ("P1Y",V::IntervalYearMonth(12)),
        ("P1Y-2M3D",V::IntervalMonthDayMicro { months: 10,days: 3,nanoseconds: 0 }),
        ("PT5H6M12.912S",V::IntervalMonthDayMicro { months: 0,days: 0,nanoseconds: 18_372_912_000_000 }),
        ("PT5H-6M-12.912S",V::IntervalMonthDayMicro { months: 0,days: 0,nanoseconds: 17_627_088_000_000 }),
        ("P1Y3DT12H52S",V::IntervalMonthDayMicro { months: 12,days: 3,nanoseconds: 43_252_000_000_000 }),
        ("P1Y10M3DT12H52S",V::IntervalMonthDayMicro { months: 22,days: 3,nanoseconds: 43_252_000_000_000 }),
        ("P1W",V::IntervalMonthDayMicro { months: 0,days: 7,nanoseconds: 0 }),
        ("-P1Y2DT3S",V::IntervalMonthDayMicro { months: -12,days: -2,nanoseconds: -3_000_000_000 }),
        ("PT0.000000001S",V::IntervalMonthDayNano { months: 0,days: 0,nanoseconds: 1 }),
        ("PT-0.000000001S",V::IntervalMonthDayNano { months: 0,days: 0,nanoseconds: -1 }),
        ("P0D",V::IntervalYearMonth(0)),
        ("P1DT0.000001S",V::IntervalMonthDayMicro { months: 0,days: 1,nanoseconds: 1000 }),
        ("1 year 2 months",V::IntervalYearMonth(14)),
        ("-30 day",V::IntervalMonthDayMicro { months: 0,days: -30,nanoseconds: 0 }),
        ("30 day",V::IntervalMonthDayMicro { months: 0,days: 30,nanoseconds: 0 }),
        ("prefix 2 days suffix",V::IntervalMonthDayMicro { months: 0,days: 2,nanoseconds: 0 }),
        ("2days",V::IntervalMonthDayMicro { months: 0,days: 2,nanoseconds: 0 }),
        ("PT0.S",V::IntervalYearMonth(0)),
        ("-P-1Y-2DT-3S",V::IntervalMonthDayMicro { months: 12,days: 2,nanoseconds: 3_000_000_000 }),
        ("P-2147483648D",V::IntervalMonthDayMicro { months: 0,days: i32::MIN,nanoseconds: 0 }),
        ("P306783378W",V::IntervalMonthDayMicro { months: 0,days: 2_147_483_646,nanoseconds: 0 }),
        ("1 day -1 day",V::IntervalYearMonth(0)),
        ("PT-0.S",V::IntervalYearMonth(0)),
        ("P1Y-12M",V::IntervalYearMonth(0)),
        ("P1DT",V::IntervalMonthDayMicro { months: 0,days: 1,nanoseconds: 0 }),
        ("1 SECOND",V::IntervalMonthDayMicro { months: 0,days: 0,nanoseconds: 1_000_000_000 }),
        ("0.5 second",V::IntervalMonthDayMicro { months: 0,days: 0,nanoseconds: 5_000_000_000 }),
        ("year1day",V::IntervalMonthDayMicro { months: 0,days: 1,nanoseconds: 0 }),
        ("1\u{b}day",V::IntervalMonthDayMicro { months: 0,days: 1,nanoseconds: 0 }),
    ] {
        assert_eq!(query(&format!("SELECT INTERVAL '{text}'"),"UTC").await.unwrap(),(expected.logical_type(),expected),"{text}");
    }
    assert_eq!(query("SELECT INTERVAL - 'P1D'","UTC").await.unwrap(),(LogicalType::Scalar(ScalarType::IntervalMonthDayMicro),V::IntervalMonthDayMicro { months: 0,days: -1,nanoseconds: 0 }));
}

#[tokio::test]
async fn range_accepts_the_original_unqualified_interval_stride() {
    let timestamps = [1_577_836_800_000_000,1_577_923_200_000_000,1_578_009_600_000_000].into_iter()
        .map(|value| V::timestamp(value, U::Microsecond, None).unwrap()).collect();
    let expected = V::list(timestamps);
    assert_eq!(query("SELECT RANGE(DATE '2020-01-01',DATE '2020-01-04',INTERVAL 'P1D')","UTC").await.unwrap(),(expected.logical_type(),expected));
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
