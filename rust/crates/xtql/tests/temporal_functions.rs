mod common;

use std::collections::BTreeSet;
use common::evaluate_async;
use rtdb_plan::{Catalog,QualifiedTable,RelationNode,Statement,TableBinding};
use {rtdb_storage_encoding::{logical::{LogicalType as L, ScalarType as S, TimeUnit as U}, value::Value as V}, rtdb_value::error::Result};
use rtdb_xtql::{CompileOptions};

struct Empty;
impl Catalog for Empty {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self,_: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self,_: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}
async fn project(source: &str,zone: &str) -> (L,V) {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {source}}}))");
    let Statement::Query(relation) = compile(&source,&Empty,&CompileOptions { default_timezone: zone.into(),..Default::default() }).unwrap().statement else { panic!() };
    let RelationNode::Project { input,expressions } = relation.node() else { panic!() };
    let expression = &expressions[0].expr;
    let env = common::TestEnv::in_timezone(zone);
    (expression.data_type(),evaluate_async(expression,input.schema(),&[],&env.eval()).await.unwrap())
}

#[tokio::test]
async fn xtql_temporal_functions_share_scalar_units_and_lazy_bin_readers() {
    assert_eq!(project("(extract \"WEEK\" #xt/date \"2021-01-01\")","UTC").await.1,V::I32(53));
    assert_eq!(project("(date-trunc \"MONTH\" #xt/date \"2024-03-19\")","UTC").await.1,V::DateDay(19783));
    assert_eq!(project("(age #xt/date \"2024-01-01\" #xt/date \"2023-01-01\")","UTC").await.1,V::IntervalMonthDayMicro { months: 12,days: 0,nanoseconds: 0 });
    assert_eq!(project("(cardinality (range-bins #xt/interval \"PT15M\" #xt/zoned-date-time \"2020-01-01T00:13Z\" #xt/zoned-date-time \"2020-01-01T00:38Z\"))","UTC").await.1,V::I32(3));
    assert_eq!(project("(date-bin 15 -10 0)","UTC").await.1,V::I64(-15));
    assert_eq!(project("(current-timezone)","Europe/Paris").await.1,V::Utf8("Europe/Paris".into()));
    assert_eq!(project("(current-timestamp 0)","Europe/Paris").await,(L::Scalar(S::Timestamp { unit: U::Second,timezone: Some("Europe/Paris".into()) }),V::instant(0, U::Second, "Europe/Paris")));
    assert_eq!(project("(localtimestamp 0)","Europe/Paris").await.1,V::timestamp(3600, U::Second, None).unwrap());
}

/// The range ends one nanosecond past 40 microseconds, so a third bin holds that nanosecond.
#[tokio::test]
async fn xtql_range_bins_keep_the_end_of_a_range_inside_a_microsecond() {
    let bins = |end: &str| format!("(range-bins #xt/interval \"PT0.000020S\" #xt/zoned-date-time \"1970-01-01T00:00Z\" (cast \"1970-01-01T00:00:{end}Z\" #xt/type [:timestamp-tz :nano \"UTC\"]))");
    let (_, V::List(list)) = project(&bins("00.000040001"), "UTC").await else { panic!("a list") };
    let weights = (0..list.len()).map(|index| match list.get(index).unwrap().as_ref() {
        V::Struct(fields) => fields.get("_weight").cloned().unwrap(),
        other => panic!("{other:?}"),
    }).collect::<Vec<_>>();
    assert_eq!(weights, [V::F64(20_000.0 / 40_001.0), V::F64(20_000.0 / 40_001.0), V::F64(1.0 / 40_001.0)]);
    assert_eq!(project(&format!("(cardinality {})", bins("00.000000001")), "UTC").await.1, V::I32(1));
    assert_eq!(project(&format!("(cardinality {})", bins("00.000040")), "UTC").await.1, V::I32(2));
}

#[tokio::test]
async fn a_literal_keeps_its_nanoseconds_or_is_refused() {
    let instant = |value, unit| V::instant(value, unit, "UTC");
    for (source, expected) in [
        ("#xt/instant \"1970-01-01T00:00:00.000000001Z\"", instant(1, U::Nanosecond)),
        ("#xt/instant \"1969-12-31T23:59:59.999999999Z\"", instant(-1, U::Nanosecond)),
        ("#inst \"1970-01-01T00:00:00.000001Z\"", instant(1, U::Microsecond)),
        ("#xt/zoned-date-time \"1970-01-01T00:00:01.000000001Z\"", V::instant(1_000_000_001, U::Nanosecond, "Z")),
        ("#xt/date-time \"1970-01-01T00:00:00.0000019\"", V::timestamp(1_900, U::Nanosecond, None).unwrap()),
        ("#xt/duration \"PT-0.123456789S\"", V::Duration { value: -123_456_789, unit: U::Nanosecond }),
        ("#xt/duration \"P1DT0.5S\"", V::Duration { value: 86_400_500_000, unit: U::Microsecond }),
        ("(+ #xt/instant \"1970-01-01T00:00:00.000000001Z\" #xt/duration \"PT0.000000001S\")", instant(2, U::Nanosecond)),
    ] {
        assert_eq!(project(source, "UTC").await, (expected.logical_type(), expected), "{source}");
    }
    for refused in [
        "#xt/instant \"9000-01-01T00:00:00.000000001Z\"",
        "#xt/duration \"P200000DT0.000000001S\"",
        "#xt/tstz-range [\"1970-01-01T00:00:00.000000001Z\" nil]",
        "#xt/tstz-range [#xt/instant \"1970-01-01T00:00:00.000000001Z\" nil]",
        "#xt/tstz-range [\"1970-01-01T00:00:00Z\" \"1970-01-01T00:00:00Z\"]",
        "#xt/tstz-range [\"1970-01-02T00:00:00Z\" \"1970-01-01T00:00:00Z\"]",
    ] {
        let source = format!("(-> (rel [{{}}] []) (return {{:v {refused}}}))");
        assert!(compile(&source, &Empty, &CompileOptions::default()).is_err(), "{refused}");
    }
}

#[test]
fn xtql_temporal_fields_keep_case_and_literal_requirements() {
    for expression in ["(extract \"year\" #xt/date \"2024-01-01\")","(current-time 1.5)","(date-trunc \"DAY\" #xt/date \"2024-01-01\" \"UTC\")"] {
        assert!(compile(&format!("(-> (rel [{{}}] []) (return {{:v {expression}}}))"),&Empty,&CompileOptions::default()).is_err(),"{expression}");
    }
}

#[tokio::test]
async fn xtql_clock_uses_the_exact_execution_instant() {
    let Statement::Query(relation) = compile("(-> (rel [{}] []) (return {:v (current-timestamp 9)}))",&Empty,&CompileOptions::default()).unwrap().statement else { panic!() };
    let RelationNode::Project { input,expressions } = relation.node() else { panic!() };
    let env = common::TestEnv::utc().with_instant(rtdb_storage_encoding::instant_text::Instant::new(0,999).unwrap());
    assert_eq!(evaluate_async(&expressions[0].expr,input.schema(),&[],&env.eval()).await.unwrap(),V::instant(999, U::Nanosecond, "UTC"));
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
