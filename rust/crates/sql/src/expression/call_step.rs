//! Scalar and aggregate identities chosen by SQL syntax and catalog resolution.

use super::expression_step::{Visibility, name_allowed};
use super::lowering_step::OrdinaryAggregate as Ordinary;
use rtdb_lang::{Resolved, ScalarId as B, TableFnId};
use rtdb_plan::{AggregateOp as Op, PercentileKind};
use rtdb_sql_syntax::ast::{NiladicFunction as N, PeriodPredicateKind as P};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// COUNT(*) has a separate argument rule. SQL SUM must retain its overflow semantics.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Count <==> (kind is Count),
    out is SqlSum <==> (kind is Sum),
    out is Average <==> (kind is Average),
    out is Min <==> (kind is Min),
    out is Max <==> (kind is Max),
    out is ArrayAgg <==> (kind is Array),
    out is Every <==> (kind is Every),
    out is Any <==> (kind is Any),
    out is VariancePopulation <==> (kind is VariancePopulation),
    out is VarianceSample <==> (kind is VarianceSample),
    out is StddevPopulation <==> (kind is StddevPopulation),
    out is StddevSample <==> (kind is StddevSample),
))]
pub(super) fn aggregate_operator<F>(kind: Ordinary) -> Op<F> {
    match kind {
        Ordinary::Count => Op::Count,
        Ordinary::Sum => Op::SqlSum,
        Ordinary::Average => Op::Average,
        Ordinary::Min => Op::Min,
        Ordinary::Max => Op::Max,
        Ordinary::Array => Op::ArrayAgg,
        Ordinary::Every => Op::Every,
        Ordinary::Any => Op::Any,
        Ordinary::VariancePopulation => Op::VariancePopulation,
        Ordinary::VarianceSample => Op::VarianceSample,
        Ordinary::StddevPopulation => Op::StddevPopulation,
        Ordinary::StddevSample => Op::StddevSample,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "percentile_cont"@ { Some(PercentileKind::Continuous) }
        else if name@ == "percentile_disc"@ { Some(PercentileKind::Discrete) }
        else { None },
    out is None <==> (name@ != "percentile_cont"@ && name@ != "percentile_disc"@),
))]
pub(super) fn percentile_named(name: &str) -> Option<PercentileKind> {
    if name == "percentile_cont" { return Some(PercentileKind::Continuous); }
    if name == "percentile_disc" { return Some(PercentileKind::Discrete); }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn aggregate_names_reach_the_planned_factory() {
    use super::lowering_step::aggregate_named;
    for (name, op) in [
        ("sum", Op::SqlSum), ("count", Op::Count), ("array_agg", Op::ArrayAgg),
        ("every", Op::Every), ("bool_and", Op::Every), ("bool_or", Op::Any),
        ("var_pop", Op::VariancePopulation), ("var_samp", Op::VarianceSample),
        ("stddev_pop", Op::StddevPopulation), ("stddev_samp", Op::StddevSample),
    ] {
        assert_eq!(aggregate_named(name).map(aggregate_operator::<()>), Some(op));
        assert_eq!(percentile_named(name), None);
    }
    assert_eq!(percentile_named("percentile_disc"), Some(PercentileKind::Discrete));
    assert_eq!(percentile_named("percentile_cont"), Some(PercentileKind::Continuous));
    assert_eq!(percentile_named("pg_catalog.percentile_disc"), None);
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Series {
    Range,
    GenerateSeries,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ScalarName {
    Builtin(B),
    Series(Series),
    PgSleep,
    PgSleepFor,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn uri_part(id: B) -> bool {
    id is UriScheme || id is UriUserInfo || id is UriHost || id is UriPort
        || id is UriPath || id is UriQuery || id is UriFragment
}

pub(super) open spec fn visibility_of(id: B) -> Visibility {
    if id is BitAnd || id is BitOr || id is BitXor || id is BitNot || id is BitShiftLeft || id is BitShiftRight
        || id is CurrentUser || id is Like || id is Ilike || id is LikeRegex
        || id is Double || id is MetaDouble || id is DistinctFrom || id is Compare || id is CompareNullsFirst
        || id is CompareNullsLast || id is GetField || id is IsTrue || id is IsFalse || id is Sleep || id is Random
        || id is PeriodContains || id is PeriodEquals || id is PeriodStrictlyContains || id is PeriodStrictlyOverlaps
        || id is PeriodPrecedes || id is PeriodStrictlyPrecedes || id is PeriodImmediatelyPrecedes
        || id is PeriodSucceeds || id is PeriodStrictlySucceeds || id is PeriodImmediatelySucceeds
        || id is PeriodLeads || id is PeriodStrictlyLeads || id is PeriodImmediatelyLeads
        || id is PeriodLags || id is PeriodStrictlyLags || id is PeriodImmediatelyLags {
        Visibility::Hidden
    } else if id is Coalesce || id is Length || uri_part(id) {
        Visibility::Plain
    } else if id is CurrentSchema {
        Visibility::Unquoted
    } else if id is Version || id is CurrentSchemas || id is CurrentDatabase
        || id is Abs || id is Log10 || id is Sinh || id is Cosh || id is Tanh || id is Mod
        || id is FormatType || id is ColDescription || id is PgIndexamHasProperty {
        Visibility::Public
    } else {
        Visibility::Unqualified
    }
}

pub(super) open spec fn from_catalog(answer: Option<Resolved>, quoted: bool, parts: usize) -> Option<ScalarName> {
    match answer {
        Some(Resolved::Table(TableFnId::Range)) if !quoted => Some(ScalarName::Series(Series::Range)),
        Some(Resolved::Table(TableFnId::GenerateSeries)) if !quoted => Some(ScalarName::Series(Series::GenerateSeries)),
        Some(Resolved::Scalar(id)) => {
            let visible = match visibility_of(id) {
                Visibility::Hidden => false,
                Visibility::Plain => !quoted && parts == 1,
                Visibility::Unquoted => !quoted,
                Visibility::Unqualified => parts == 1,
                Visibility::Public => true,
            };
            if visible { Some(ScalarName::Builtin(id)) } else { None }
        },
        _ => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == uri_part(id)))]
pub(super) fn uri_component(id: B) -> bool {
    matches!(id, B::UriScheme | B::UriUserInfo | B::UriHost | B::UriPort | B::UriPath | B::UriQuery | B::UriFragment)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == visibility_of(id)))]
fn visibility(id: B) -> Visibility {
    if id.is_bitwise() { return Visibility::Hidden; }
    if uri_component(id) { return Visibility::Plain; }
    match id {
        B::CurrentUser | B::Like | B::Ilike | B::LikeRegex
        | B::Double | B::MetaDouble | B::DistinctFrom | B::Compare | B::CompareNullsFirst
        | B::CompareNullsLast | B::GetField | B::IsTrue | B::IsFalse | B::Sleep | B::Random
        | B::PeriodContains | B::PeriodEquals | B::PeriodStrictlyContains | B::PeriodStrictlyOverlaps
        | B::PeriodPrecedes | B::PeriodStrictlyPrecedes | B::PeriodImmediatelyPrecedes
        | B::PeriodSucceeds | B::PeriodStrictlySucceeds | B::PeriodImmediatelySucceeds
        | B::PeriodLeads | B::PeriodStrictlyLeads | B::PeriodImmediatelyLeads
        | B::PeriodLags | B::PeriodStrictlyLags | B::PeriodImmediatelyLags => Visibility::Hidden,
        B::Coalesce | B::Length => Visibility::Plain,
        B::CurrentSchema => Visibility::Unquoted,
        B::Version | B::CurrentSchemas | B::CurrentDatabase
        | B::Abs | B::Log10 | B::Sinh | B::Cosh | B::Tanh | B::Mod
        | B::FormatType | B::ColDescription | B::PgIndexamHasProperty => Visibility::Public,
        _ => Visibility::Unqualified,
    }
}

/// Syntax-specific names take precedence over a catalog entry with the same final component.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if parts != 1 && parts != 2 { None }
        else if parts == 2 && spelling@ == "version"@ && (schema matches Some(s) && s@ == "xt"@) {
            Some(ScalarName::Builtin(B::XtVersion))
        } else if parts == 1 && spelling@ == "pg_sleep"@ { Some(ScalarName::PgSleep) }
        else if parts == 1 && spelling@ == "pg_sleep_for"@ { Some(ScalarName::PgSleepFor) }
        else { from_catalog(answer, quoted, parts) },
))]
pub(super) fn call_name(
    parts: usize, schema: Option<&str>, spelling: &str, quoted: bool, answer: Option<Resolved>,
) -> Option<ScalarName> {
    if parts == 0 || parts > 2 { return None; }
    if parts == 2 && spelling == "version" {
        if let Some(prefix) = schema {
            if prefix == "xt" { return Some(ScalarName::Builtin(B::XtVersion)); }
        }
    }
    if parts == 1 && spelling == "pg_sleep" { return Some(ScalarName::PgSleep); }
    if parts == 1 && spelling == "pg_sleep_for" { return Some(ScalarName::PgSleepFor); }
    match answer {
        Some(Resolved::Table(TableFnId::Range)) if !quoted => Some(ScalarName::Series(Series::Range)),
        Some(Resolved::Table(TableFnId::GenerateSeries)) if !quoted => Some(ScalarName::Series(Series::GenerateSeries)),
        Some(Resolved::Scalar(id)) => {
            if name_allowed(visibility(id), quoted, parts) { Some(ScalarName::Builtin(id)) } else { None }
        }
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is CurrentDatabase <==> (n is CurrentCatalog || n is CurrentDatabase),
    out is CurrentDate <==> n is CurrentDate,
    out is CurrentSchema <==> n is CurrentSchema,
    out is CurrentTime <==> n is CurrentTime,
    out is CurrentTimestamp <==> n is CurrentTimestamp,
    out is CurrentUser <==> (n is CurrentUser || n is SessionUser || n is User),
    out is LocalDate <==> n is LocalDate,
    out is LocalTime <==> n is LocalTime,
    out is LocalTimestamp <==> n is LocalTimestamp,
))]
pub(super) fn niladic_function(n: N) -> B {
    match n {
        N::CurrentCatalog | N::CurrentDatabase => B::CurrentDatabase,
        N::CurrentDate => B::CurrentDate,
        N::CurrentSchema => B::CurrentSchema,
        N::CurrentTime => B::CurrentTime,
        N::CurrentTimestamp => B::CurrentTimestamp,
        N::CurrentUser | N::SessionUser | N::User => B::CurrentUser,
        N::LocalDate => B::LocalDate,
        N::LocalTime => B::LocalTime,
        N::LocalTimestamp => B::LocalTimestamp,
    }
}

/// The function that decides a predicate, which XTQL calls too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is PeriodContains <==> kind is Contains,
    out is PeriodEquals <==> kind is Equals,
    out is PeriodOverlaps <==> kind is Overlaps,
    out is PeriodStrictlyContains <==> kind is StrictlyContains,
    out is PeriodStrictlyOverlaps <==> kind is StrictlyOverlaps,
    out is PeriodPrecedes <==> kind is Precedes,
    out is PeriodStrictlyPrecedes <==> kind is StrictlyPrecedes,
    out is PeriodImmediatelyPrecedes <==> kind is ImmediatelyPrecedes,
    out is PeriodSucceeds <==> kind is Succeeds,
    out is PeriodStrictlySucceeds <==> kind is StrictlySucceeds,
    out is PeriodImmediatelySucceeds <==> kind is ImmediatelySucceeds,
    out is PeriodLags <==> kind is Lags,
    out is PeriodStrictlyLags <==> kind is StrictlyLags,
    out is PeriodImmediatelyLags <==> kind is ImmediatelyLags,
    out is PeriodLeads <==> kind is Leads,
    out is PeriodStrictlyLeads <==> kind is StrictlyLeads,
    out is PeriodImmediatelyLeads <==> kind is ImmediatelyLeads,
))]
pub(super) fn period_predicate(kind: P) -> B {
    match kind {
        P::Contains => B::PeriodContains,
        P::Equals => B::PeriodEquals,
        P::Overlaps => B::PeriodOverlaps,
        P::StrictlyContains => B::PeriodStrictlyContains,
        P::StrictlyOverlaps => B::PeriodStrictlyOverlaps,
        P::Precedes => B::PeriodPrecedes,
        P::StrictlyPrecedes => B::PeriodStrictlyPrecedes,
        P::ImmediatelyPrecedes => B::PeriodImmediatelyPrecedes,
        P::Succeeds => B::PeriodSucceeds,
        P::StrictlySucceeds => B::PeriodStrictlySucceeds,
        P::ImmediatelySucceeds => B::PeriodImmediatelySucceeds,
        P::Lags => B::PeriodLags,
        P::StrictlyLags => B::PeriodStrictlyLags,
        P::ImmediatelyLags => B::PeriodImmediatelyLags,
        P::Leads => B::PeriodLeads,
        P::StrictlyLeads => B::PeriodStrictlyLeads,
        P::ImmediatelyLeads => B::PeriodImmediatelyLeads,
    }
}

/// Only these shared builtins change identity. An extension retains its exact host identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out != id) <==> (id is Sqrt || id is Exp || id is Ln || id is Log10 || id is Log || id is Power
        || id is Sin || id is Cos || id is Tan || id is Asin || id is Acos || id is Round
        || id is ArrayLength || id is ArrayLower || id is ArrayUpper || id is TrimArray
        || id is Replace || id is Format || id is Str),
    id is Sqrt ==> out is SqlSqrt,
    id is Exp ==> out is SqlExp,
    id is Ln ==> out is SqlLn,
    id is Log10 ==> out is SqlLog10,
    id is Log ==> out is SqlLog,
    id is Power ==> out is SqlPower,
    id is Sin ==> out is SqlSin,
    id is Cos ==> out is SqlCos,
    id is Tan ==> out is SqlTan,
    id is Asin ==> out is SqlAsin,
    id is Acos ==> out is SqlAcos,
    id is Round ==> out is SqlRound,
    id is ArrayLength ==> out is SqlArrayLength,
    id is ArrayLower ==> out is SqlArrayLower,
    id is ArrayUpper ==> out is SqlArrayUpper,
    id is TrimArray ==> out is SqlTrimArray,
    id is Replace ==> out is SqlReplace,
    id is Format ==> out is SqlFormat,
    id is Str ==> out is SqlStr,
))]
pub(super) fn sql_rule(id: B) -> B {
    match id {
        B::Sqrt => B::SqlSqrt,
        B::Exp => B::SqlExp,
        B::Ln => B::SqlLn,
        B::Log10 => B::SqlLog10,
        B::Log => B::SqlLog,
        B::Power => B::SqlPower,
        B::Sin => B::SqlSin,
        B::Cos => B::SqlCos,
        B::Tan => B::SqlTan,
        B::Asin => B::SqlAsin,
        B::Acos => B::SqlAcos,
        B::Round => B::SqlRound,
        B::ArrayLength => B::SqlArrayLength,
        B::ArrayLower => B::SqlArrayLower,
        B::ArrayUpper => B::SqlArrayUpper,
        B::TrimArray => B::SqlTrimArray,
        B::Replace => B::SqlReplace,
        B::Format => B::SqlFormat,
        B::Str => B::SqlStr,
        id => id,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn special_names_require_their_exact_path_and_override_the_catalog() {
        let version = Some(Resolved::Scalar(B::Version));
        assert!(matches!(call_name(2, Some("xt"), "version", false, version), Some(ScalarName::Builtin(B::XtVersion))));
        assert!(matches!(call_name(2, Some("pg_catalog"), "version", true, version), Some(ScalarName::Builtin(B::Version))));
        assert!(call_name(3, Some("xt"), "version", false, version).is_none());
        assert!(matches!(call_name(1, None, "pg_sleep_for", false, None), Some(ScalarName::PgSleepFor)));
        assert!(call_name(2, Some("xt"), "pg_sleep", false, None).is_none());
    }

    #[test]
    fn quoting_and_qualification_distinguish_series_and_scalar_visibility() {
        let series = Some(Resolved::Table(TableFnId::GenerateSeries));
        assert!(matches!(call_name(1, None, "generate_series", false, series), Some(ScalarName::Series(Series::GenerateSeries))));
        assert!(call_name(1, None, "generate_series", true, series).is_none());
        assert!(call_name(1, None, "bit_and", false, Some(Resolved::Scalar(B::BitAnd))).is_none());
        assert!(call_name(1, None, "uri_path", true, Some(Resolved::Scalar(B::UriPath))).is_none());
        assert!(call_name(2, Some("xt"), "length", false, Some(Resolved::Scalar(B::Length))).is_none());
        assert!(call_name(1, None, "sum", false, Some(Resolved::Aggregate(rtdb_lang::AggregateId::Sum))).is_none());
    }

    #[test]
    fn session_aliases_converge_and_local_timestamps_stay_local() {
        assert_eq!(niladic_function(N::SessionUser), niladic_function(N::User));
        assert_eq!(niladic_function(N::CurrentCatalog), B::CurrentDatabase);
        assert_eq!(niladic_function(N::LocalTimestamp), B::LocalTimestamp);
        assert_eq!(niladic_function(N::CurrentTimestamp), B::CurrentTimestamp);
    }

    #[test]
    fn period_direction_and_modifier_survive_binding() {
        assert_eq!(period_predicate(P::Precedes), B::PeriodPrecedes);
        assert_eq!(period_predicate(P::ImmediatelyPrecedes), B::PeriodImmediatelyPrecedes);
        assert_eq!(period_predicate(P::StrictlySucceeds), B::PeriodStrictlySucceeds);
        assert_eq!(period_predicate(P::ImmediatelyLags), B::PeriodImmediatelyLags);
    }

    #[test]
    fn sql_overrides_only_shared_names_and_keeps_extension_payloads() {
        let extension = B::Extension(rtdb_lang::ExtensionFnId(u64::MAX));
        assert_eq!(sql_rule(extension), extension);
        assert_eq!(sql_rule(B::Log10), B::SqlLog10);
        assert_eq!(sql_rule(B::Log), B::SqlLog);
        assert_eq!(sql_rule(B::ArrayLower), B::SqlArrayLower);
        assert_eq!(sql_rule(B::SqlArrayLower), B::SqlArrayLower);
    }
}
