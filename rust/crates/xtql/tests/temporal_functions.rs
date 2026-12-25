mod common;

use std::collections::BTreeSet;
use common::evaluate_async;
use rtdb_plan::{Catalog,QualifiedTable,RelationNode,Statement,TableBinding};
use rtdb_value::{logical::{LogicalType as L, ScalarType as S, TimeUnit as U}, error::Result, value::Value as V};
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
    let env = common::TestEnv::utc().with_instant(rtdb_value::instant_text::Instant::new(0,999).unwrap());
    assert_eq!(evaluate_async(&expressions[0].expr,input.schema(),&[],&env.eval()).await.unwrap(),V::instant(999, U::Nanosecond, "UTC"));
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
