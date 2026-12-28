use std::{collections::BTreeMap,sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_plan::{Expr,Statement};
use rtdb_query::{CatalogSnapshot,DatabaseSnapshot,PreparedQuery,QueryContext,QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use {rtdb_storage_encoding::{logical::{LogicalType as L, ScalarType as S, TimeUnit as U}, value::Value as V}, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

fn context(zone: &str) -> Arc<QueryContext> {
    let partition = PartitionState::empty(TrieConfig::new(32,32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(partition.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    QueryContext::new(catalog,MemoryBudget::new(1 << 27),Timestamp(0),zone, rtdb_domain::scope::ScopeFilter::Database,QueryOptions::default(),&CancellationToken::new()).unwrap()
}
async fn query(source: &str,zone: &str) -> Result<Vec<Vec<V>>> {
    let context = context(zone);
    let options = PrepareOptions { default_timezone: zone.into(),..Default::default() };
    let Statement::Query(relation) = prepare(source,&context.catalog,&options)?.statement else { panic!() };
    let mut cursor = PreparedQuery::new(relation)?.execute(context,vec![]).await?;let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() { rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field,array)|read_value(field,array.as_ref(),row)).collect::<Result<_>>()?); }
    }
    Ok(rows)
}

#[tokio::test]
async fn sql_extract_and_trunc_normalize_fields_and_execute_real_projection() {
    assert_eq!(query("SELECT EXTRACT(WEEK FROM DATE '2021-01-01'),EXTRACT(DOW FROM DATE '2021-01-01') AS test_output_2,DATE_TRUNC(month,DATE '2024-03-19'),DATE_TRUNC('year',DATE '2024-03-19') AS test_output_4","UTC").await.unwrap(),[vec![V::I32(53),V::I32(5),V::DateDay(19783),V::DateDay(19723)]]);
    // The century that EXTRACT gives of 2026 is the 21st, which starts in 2001. (Unrun.)
    assert_eq!(query("SELECT DATE_TRUNC(MILLENNIUM,DATE '2000-06-01'),DATE_TRUNC(CENTURY,DATE '2026-12-25') AS b","UTC").await.unwrap(),[vec![V::DateDay(-353_920),V::DateDay(11_323)]]);
    assert_eq!(query("SELECT DATE_TRUNC(DECADE,DATE '2026-12-25')","UTC").await.unwrap(),[vec![V::DateDay(18_262)]]);
    assert_eq!(query("SELECT AGE(DATE '2024-01-01',DATE '2023-01-01')","UTC").await.unwrap(),[vec![V::IntervalMonthDayMicro { months: 12,days: 0,nanoseconds: 0 }]]);
    for (end, start, months, days, hours) in [
        ("2020-09-08 06:00:00", "2019-09-08 12:00:00", 11, 30, 18),
        ("2020-09-08 12:00:00", "2019-09-08 12:00:00", 12, 0, 0),
        ("2024-03-31 06:00:00", "2024-01-31 12:00:00", 1, 30, 18),
        ("2020-09-10 06:00:00", "2019-09-08 12:00:00", 12, 1, 18),
    ] {
        let sql = format!("SELECT AGE(TIMESTAMP '{end}',TIMESTAMP '{start}')");
        assert_eq!(query(&sql,"UTC").await.unwrap(),[vec![V::IntervalMonthDayMicro { months,days,nanoseconds: hours * 3_600_000_000_000 }]],"{sql}");
    }
    for (end, start, days, nanoseconds) in [
        ("2020-01-01 00:00:00", "2020-01-01 23:59:59.5", 0, -86_399_500_000_000),
        ("2020-01-05 00:00:00.5", "2020-01-08 00:00:00", -2, -86_399_500_000_000),
    ] {
        let sql = format!("SELECT AGE(TIMESTAMP '{end}',TIMESTAMP '{start}')");
        assert_eq!(query(&sql,"UTC").await.unwrap(),[vec![V::IntervalMonthDayMicro { months: 0,days,nanoseconds }]],"{sql}");
    }
}

#[tokio::test]
async fn sql_date_bin_starts_at_or_before_the_source() {
    // The bins have the zone of their origin, which is the epoch in UTC where none is given.
    for (arguments, seconds, zone) in [
        ("INTERVAL '15' MINUTE,TIMESTAMP '1969-12-31T23:50:00Z'", -900, "UTC"),
        ("INTERVAL '15' MINUTE,TIMESTAMP '1969-12-31T23:45:00Z'", -900, "UTC"),
        ("INTERVAL '15' MINUTE,TIMESTAMP '1970-01-01T00:16:00Z'", 900, "UTC"),
        ("INTERVAL '1' HOUR,TIMESTAMP '1970-01-01T00:20:00Z',TIMESTAMP '1970-01-01T02:30:00Z'", -1_800, "Z"),
    ] {
        assert_eq!(query(&format!("SELECT DATE_BIN({arguments})"),"UTC").await.unwrap(),
            [vec![V::instant(seconds * 1_000_000, U::Microsecond, zone)]], "{arguments}");
    }
    for (stride, code) in [
        ("INTERVAL '0' MINUTE", "rtdb.lang/division-by-zero"),
        ("INTERVAL '-15' MINUTE", "rtdb.lang/invalid-argument"),
    ] {
        let error = query(&format!("SELECT DATE_BIN({stride},TIMESTAMP '1970-01-01T00:16:00Z')"),"UTC").await.unwrap_err();
        assert_eq!(error.code.name, code, "{stride}");
    }
}

#[tokio::test]
async fn extract_of_second_and_epoch_keeps_the_fraction() {
    let decimal = |coefficient: i128, precision: i32, scale: i32| V::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new(
        coefficient.to_be_bytes().to_vec(), precision, scale, 128,
    ).unwrap());
    for (source, second, epoch) in [
        ("TIMESTAMP '1970-01-01T00:01:05.25'", decimal(5_250_000, 8, 6), decimal(65_250_000, 19, 6)),
        ("TIMESTAMP '1969-12-31T23:59:59.5Z'", decimal(59_500_000, 8, 6), decimal(-500_000, 19, 6)),
        ("CAST('1970-01-01T00:00:01.000000001' AS TIMESTAMP(9))", decimal(1_000_000_001, 11, 9), decimal(1_000_000_001, 19, 9)),
    ] {
        assert_eq!(query(&format!("SELECT EXTRACT(SECOND FROM {source}) AS s, EXTRACT(EPOCH FROM {source}) AS e"),"UTC").await.unwrap(),
            [vec![second, epoch]], "{source}");
    }
    assert_eq!(query("SELECT EXTRACT(SECOND FROM CAST(NULL AS TIMESTAMP)) AS s, EXTRACT(MINUTE FROM TIMESTAMP '1970-01-01T00:01:05.25') AS m","UTC").await.unwrap(),
        [vec![V::Null, V::I32(1)]]);
}

/// A literal is held in microseconds, and in nanoseconds only where it names a part of one.
#[tokio::test]
async fn a_timestamp_literal_keeps_its_nanoseconds() {
    let first = |value| [vec![V::Bool(value)]];
    let late = "TIMESTAMP '1970-01-01T00:00:00.000001999Z'";
    assert_eq!(query(&format!("SELECT {late} > TIMESTAMP '1970-01-01T00:00:00.000001Z'"), "UTC").await.unwrap(), first(true));
    assert_eq!(query(&format!("SELECT EPOCH_NANOS_BE({late}) = X('00000000000007cf')"), "UTC").await.unwrap(), first(true));
    assert!(query("SELECT TIMESTAMP '9000-01-01T00:00:00.000000001Z'", "UTC").await.is_err());
}

#[tokio::test]
async fn epoch_nanos_be_refuses_an_instant_outside_the_nanosecond_range() {
    let bytes = |nanos: i64| [vec![V::Binary(nanos.to_be_bytes().to_vec())]];
    assert_eq!(query("SELECT EPOCH_NANOS_BE(TIMESTAMP '2262-04-11T23:47:16.854775Z')", "UTC").await.unwrap(), bytes(i64::MAX - 807));
    assert_eq!(query("SELECT EPOCH_NANOS_BE(TIMESTAMP '1969-12-31T23:59:59.999999Z')", "UTC").await.unwrap(), bytes(-1_000));
    for instant in ["2262-04-11T23:47:16.854776Z", "1677-09-21T00:12:43.145224Z"] {
        let error = query(&format!("SELECT EPOCH_NANOS_BE(TIMESTAMP '{instant}')"), "UTC").await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.lang/overflow-error", "{instant}");
    }
}

#[tokio::test]
async fn a_period_holds_an_instant_before_1970_by_the_microsecond_that_holds_it() {
    let before = "TIMESTAMP '1969-12-31T23:59:59.999999999Z'";
    let sql = format!("SELECT PERIOD({before}, TIMESTAMP '1970-01-01T00:00Z') CONTAINS {before}, \
        PERIOD(TIMESTAMP '1970-01-01T00:00Z', TIMESTAMP '1970-01-02T00:00Z') CONTAINS {before}");
    assert_eq!(query(&sql, "UTC").await.unwrap(), [vec![V::Bool(true), V::Bool(false)]]);
}

#[tokio::test]
async fn a_period_places_a_local_timestamp_in_the_session_zone_as_it_places_a_date() {
    let days = "PERIOD(DATE '2020-01-01',DATE '2020-01-02')";
    for predicate in [
        format!("{days} EQUALS PERIOD(TIMESTAMP '2020-01-01 00:00:00',TIMESTAMP '2020-01-02 00:00:00')"),
        format!("{days} CONTAINS TIMESTAMP '2020-01-01 23:00:00'"),
        format!("NOT ({days} CONTAINS TIMESTAMP '2020-01-02 00:00:00')"),
    ] {
        assert_eq!(query(&format!("SELECT {predicate}"),"Asia/Tokyo").await.unwrap(),[vec![V::Bool(true)]],"{predicate}");
    }
}

#[tokio::test]
async fn subtracting_a_date_column_and_literal_returns_signed_days() {
    let sql = "SELECT d - DATE '1970-01-01' AS diff, DATE '1970-01-01' - d AS reverse_diff FROM (VALUES (DATE '1969-12-31')) v(d)";
    assert_eq!(query(sql, "UTC").await.unwrap(), [vec![V::I32(-1), V::I32(1)]]);
}

#[tokio::test]
async fn sql_range_bins_lower_period_bounds_and_support_lazy_cardinality() {
    assert_eq!(query("SELECT CARDINALITY(RANGE_BINS(INTERVAL '15' MINUTE,PERIOD(TIMESTAMP '2020-01-01T00:13Z',TIMESTAMP '2020-01-01T00:38Z')))","UTC").await.unwrap(),[vec![V::I32(3)]]);
    let year = "SELECT CARDINALITY(RANGE_BINS(INTERVAL '1' SECOND,PERIOD(TIMESTAMP '2000-01-01T00:00Z',TIMESTAMP '2001-01-01T00:00Z')))";
    assert_eq!(query(year, "UTC").await.unwrap(), [vec![V::I32(31_622_400)]]);
    assert_eq!(query("SELECT CARDINALITY(RANGE_BINS(INTERVAL '1' SECOND,PERIOD(TIMESTAMP '2020-01-01T00:00Z',NULL)))","UTC").await.unwrap(),[vec![V::Null]]);
}

#[tokio::test]
async fn range_bins_fields_allow_underscore_names_on_parenthesized_values() {
    let sql = "SELECT (b.bin)._weight FROM UNNEST(RANGE_BINS(INTERVAL 'P30D', PERIOD(DATE '2024-01-01', DATE '2024-06-01'))) b(bin)";
    let rows = query(sql, "UTC").await.unwrap();
    assert_eq!(rows, [0.1118421052631579, 0.19736842105263158, 0.19736842105263158, 0.19736842105263158, 0.19736842105263158, 0.09868421052631579]
        .map(|weight| vec![V::F64(weight)]));
    assert_eq!(query("SELECT ({_field: 1})._field", "UTC").await.unwrap(), [vec![V::I64(1)]]);
}

#[tokio::test]
async fn timestamp_type_qualifiers_accept_both_time_zone_spellings() {
    for form in [
        "TIMESTAMP WITH TIMEZONE '2021-10-21T12:34:00+01:00'",
        "TIMESTAMP WITHOUT TIMEZONE '2021-10-21T12:34:00+01:00'",
        "CAST('2021-10-21T12:34:00+01:00' AS TIMESTAMP(3) WITH TIMEZONE)",
        "CAST('2021-10-21T12:34:00+01:00' AS TIMESTAMP(3) WITHOUT TIMEZONE)",
    ] {
        let query_single = format!("SELECT {form}");
        let query_multiple = query_single.replace("TIMEZONE", "TIME ZONE");
        assert_eq!(query(&query_single, "UTC").await.unwrap(), query(&query_multiple, "UTC").await.unwrap());
    }
}

#[tokio::test]
async fn now_uses_the_query_clock_in_each_form() {
    let rows = query("SELECT NOW, now(), Now(3), CURRENT_TIMESTAMP(3), t.\"now\" FROM (VALUES (1)) t(\"now\")", "UTC").await.unwrap();
    let timestamp = |unit| V::instant(0, unit, "UTC");
    assert_eq!(rows, [vec![timestamp(U::Microsecond), timestamp(U::Microsecond), timestamp(U::Millisecond), timestamp(U::Millisecond), V::I64(1)]]);
}

#[tokio::test]
async fn sql_clock_aliases_capture_zone_metadata_at_command_preparation() {
    let rows = query("SELECT CURRENT_DATE,LOCAL_DATE,CURRENT_TIME(0),LOCALTIME(0),CURRENT_TIMESTAMP(0),LOCALTIMESTAMP(0),CURRENT_TIMEZONE","+05:45").await.unwrap();
    assert_eq!(rows,[vec![V::DateDay(0),V::DateDay(0),V::Time { value: 0,unit: U::Second,bit_width: 32 },V::Time { value: 20700,unit: U::Second,bit_width: 32 },V::instant(0, U::Second, "+05:45"),V::timestamp(20700, U::Second, None).unwrap(),V::Utf8("+05:45".into())]]);
    let context = context("UTC");
    for zone in ["UTC","Europe/Paris"] {
        let Statement::Query(relation) = prepare("SELECT NOW() AS n",&context.catalog,&PrepareOptions { default_timezone: zone.into(),..Default::default() }).unwrap().statement else { panic!() };
        assert_eq!(relation.schema().fields()[0].data_type,L::Scalar(S::Timestamp { unit: U::Microsecond,timezone: Some(zone.into()) }));
    }
}

#[test]
fn sql_temporal_admission_rejects_dynamic_fields_zones_and_nonliteral_strides() {
    let context = context("UTC");
    for expression in ["DATE_TRUNC('DAY',TIMESTAMP '2020-01-01', 'UTC')","DATE_TRUNC(1,DATE '2020-01-01')","EXTRACT(EPOCH FROM DATE '2020-01-01')","DATE_BIN(15,TIMESTAMP '2020-01-01T00:00Z')","CURRENT_DATE(3)","CURRENT_TIMESTAMP(1+1)","RANGE_BINS(INTERVAL '1' DAY)"] {
        assert!(prepare(&format!("SELECT {expression}"),&context.catalog,&PrepareOptions::default()).is_err(),"{expression}");
    }
    let Statement::Query(relation) = prepare("SELECT DATE_TRUNC('MoNtH',DATE '2020-03-10')",&context.catalog,&PrepareOptions::default()).unwrap().statement else { panic!() };
    let mut found = false;
    for expression in relation.expressions() { expression.visit(&mut |expression| if let Expr::Call { dispatch,args,.. } = expression { if dispatch.scalar_id() == rtdb_plan::ScalarId::DateTrunc { assert_eq!(args[0],Expr::Literal(V::Utf8("MONTH".into())));found = true; } }); }
    assert!(found);
}

#[test]
fn query_setting_syntax_retains_temporal_functions_as_unevaluated_values() {
    let context = context("UTC");
    for expression in ["CURRENT_TIMESTAMP(9)","LOCALTIME(3)","CURRENT_TIMEZONE()","DATE_TRUNC(month,DATE '2024-03-19')","DATE_BIN(INTERVAL '1' DAY,TIMESTAMP '2024-01-01T00:00Z')","RANGE_BINS(INTERVAL '1' DAY,PERIOD(TIMESTAMP '2024-01-01T00:00Z',TIMESTAMP '2024-01-02T00:00Z'))","EXTRACT(YEAR FROM $1)"] {
        let prepared = prepare(&format!("SETTING CLOCK_TIME={expression} SELECT 1"),&context.catalog,&PrepareOptions::default()).unwrap();
        assert!(matches!(prepared.settings.clock_time,Some(rtdb_plan::SettingValue::Unevaluated { .. })),"{expression}");
    }
}

#[test]
fn temporal_sql_grammar_is_identical_in_query_and_setting_expressions() {
    let context = context("UTC");
    for expression in ["CURRENT_TIMESTAMP(-1)","CURRENT_TIMESTAMP(+1)","CURRENT_TIMESTAMP(NULL)","CURRENT_TIMESTAMP(1+1)","CURRENT_TIMESTAMP(1.0)","CURRENT_TIMESTAMP($1)","CURRENT_TIME()","LOCALTIME()","LOCALTIMESTAMP()","DATE_TRUNC(\"month\",NULL)","DATE_TRUNC(DOW,NULL)","DATE_TRUNC(day,NULL,NULL)","DATE_TRUNC(day,NULL,$1)","EXTRACT(MILLISECOND FROM NULL)","EXTRACT(CENTURY FROM NULL)","EXTRACT(YEAR,NULL)","EXTRACT('YEAR' FROM NULL)","EXTRACT(\"YEAR\" FROM NULL)"] {
        for source in [format!("SELECT {expression}"),format!("SETTING SNAPSHOT_TIME={expression} SELECT 1")] {
            assert!(prepare(&source,&context.catalog,&PrepareOptions::default()).is_err(),"{source}");
        }
    }
    for expression in ["NOW","NOW()","NOW(3)","CURRENT_TIMESTAMP()","CURRENT_TIME","LOCALTIME(9)","LOCALTIMESTAMP(0)","DATE_TRUNC('DOW',NULL)","DATE_TRUNC(NANOSECOND,NULL)","DATE_TRUNC(day,NULL,'UTC')","EXTRACT(EPOCH FROM NULL)"] {
        for source in [format!("SELECT {expression}"),format!("SETTING SNAPSHOT_TIME={expression} SELECT 1")] {
            prepare(&source,&context.catalog,&PrepareOptions::default()).unwrap();
        }
    }
}

#[test]
fn sql_extract_does_not_demand_a_monomorphic_null_sleep_payload() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let monotonic = Arc::clone(det.effects().monotonic());
    det.block_on(async move {
        let start = monotonic.now();
        assert_eq!(query("SELECT EXTRACT(YEAR FROM PG_SLEEP(1))","UTC").await.unwrap(),[vec![V::Null]]);
        assert_eq!(monotonic.now(),start);
    });
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

#[tokio::test]
async fn a_time_zone_field_exists_only_in_a_value_with_an_offset() {
    let zoned = "TIMESTAMP '2020-01-01T00:00:00-03:30'";
    assert_eq!(query(&format!("SELECT EXTRACT(TIMEZONE_HOUR FROM {zoned}) AS h, EXTRACT(TIMEZONE_MINUTE FROM {zoned}) AS m"),"UTC").await.unwrap(),
        [vec![V::I32(-3), V::I32(-30)]]);
    for source in ["TIMESTAMP '2020-01-01T00:00:00'", "DATE '2020-01-01'"] {
        for field in ["TIMEZONE_HOUR", "TIMEZONE_MINUTE"] {
            let error = query(&format!("SELECT EXTRACT({field} FROM {source})"),"Asia/Tokyo").await.unwrap_err();
            assert_eq!(error.code.name, "rtdb.lang/invalid-field", "{field} {source}");
        }
    }
}
