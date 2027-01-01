//! Scalar and aggregate identities chosen by SQL syntax and catalog resolution.

use super::expression_step::{ArgumentUse, Visibility, name_allowed};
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
    out is StExtent <==> (kind is StExtent),
    out is StCollect <==> (kind is StCollect),
    out is StUnion <==> (kind is StUnion),
    out is StMakeLine <==> (kind is StMakeLine),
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
        Ordinary::StExtent => Op::StExtent,
        Ordinary::StCollect => Op::StCollect,
        Ordinary::StUnion => Op::StUnion,
        Ordinary::StMakeLine => Op::StMakeLine,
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
        ("st_extent", Op::StExtent), ("st_collect", Op::StCollect), ("st_union", Op::StUnion), ("st_makeline", Op::StMakeLine),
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

/// RANGE always excludes its upper bound. Only a two-argument series needs a default stride.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if count == 2 { Some(1i64) } else { None },
    out.1 <==> (series is GenerateSeries && !exclusive),
))]
pub(super) fn series_step(series: Series, count: usize, exclusive: bool) -> (Option<i64>, bool) {
    let stride = if count == 2 { Some(1) } else { None };
    let inclusive = match series {
        Series::Range => false,
        Series::GenerateSeries => !exclusive,
    };
    (stride, inclusive)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TemporalSyntax {
    Precision { current_timestamp: bool },
    DateTrunc,
    Ordinary,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match name {
        B::CurrentTimestamp => TemporalSyntax::Precision { current_timestamp: true },
        B::CurrentTime | B::LocalTime | B::LocalTimestamp => TemporalSyntax::Precision { current_timestamp: false },
        B::DateTrunc => TemporalSyntax::DateTrunc,
        _ => TemporalSyntax::Ordinary,
    },
))]
pub(super) fn temporal_syntax_step(name: B) -> TemporalSyntax {
    match name {
        B::CurrentTimestamp | B::CurrentTime | B::LocalTime | B::LocalTimestamp =>
            TemporalSyntax::Precision { current_timestamp: matches!(name, B::CurrentTimestamp) },
        B::DateTrunc => TemporalSyntax::DateTrunc,
        _ => TemporalSyntax::Ordinary,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn series_stride_and_endpoint_are_independent() {
    assert_eq!(series_step(Series::Range, 2, false), (Some(1), false));
    assert_eq!(series_step(Series::GenerateSeries, 2, false), (Some(1), true));
    assert_eq!(series_step(Series::GenerateSeries, 3, true), (None, false));
    assert_eq!(series_step(Series::GenerateSeries, 3, false), (None, true));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_current_timestamp_can_omit_clock_precision() {
    assert!(matches!(temporal_syntax_step(B::CurrentTimestamp), TemporalSyntax::Precision { current_timestamp: true }));
    for clock in [B::CurrentTime, B::LocalTime, B::LocalTimestamp] {
        assert!(matches!(temporal_syntax_step(clock), TemporalSyntax::Precision { current_timestamp: false }));
    }
    assert!(matches!(temporal_syntax_step(B::DateTrunc), TemporalSyntax::DateTrunc));
    assert!(matches!(temporal_syntax_step(B::Concat), TemporalSyntax::Ordinary));
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ScalarName {
    Builtin(B),
    Series(Series),
    PgSleep,
    PgSleepFor,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ScalarInputs {
    InvalidUnits,
    InvalidStride,
    Bind(ArgumentUse),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BindArgument { RegexpLiteral, TruncationField, Expression }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum BuiltinForm { Concat, Coalesce, Mod, Nullif, Overlaps, RangeBins, Setting, Function }

/// Special SQL forms take precedence even when a setting is collecting effect metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Concat <==> id is Concat,
    out is Coalesce <==> id is Coalesce,
    out is Mod <==> id is Mod,
    out is Nullif <==> id is Nullif,
    out is Overlaps <==> id is PeriodOverlaps,
    out is RangeBins <==> id is RangeBins,
    out is Setting ==> metadata,
    out is Function ==> !metadata,
))]
pub(super) fn builtin_form(id: B, metadata: bool) -> BuiltinForm {
    match id {
        B::Concat => BuiltinForm::Concat,
        B::Coalesce => BuiltinForm::Coalesce,
        B::Mod => BuiltinForm::Mod,
        B::Nullif => BuiltinForm::Nullif,
        B::PeriodOverlaps => BuiltinForm::Overlaps,
        B::RangeBins => BuiltinForm::RangeBins,
        _ if metadata => BuiltinForm::Setting,
        _ => BuiltinForm::Function,
    }
}

/// Each part already has its SQL text and null conversion.
/// Only a singleton can bypass the catalog call.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(concat, (parts,)),
    ensures
        parts@.len() == 1 ==> out == Ok::<T, E>(parts@[0]),
        parts@.len() != 1 ==> call_ensures(concat, (parts,), out),
))]
pub(super) fn concat_step<T, E, F: FnOnce(Vec<T>) -> Result<T, E>>(
    mut parts: Vec<T>, concat: F,
) -> Result<T, E> {
    if parts.len() == 1 { Ok(parts.remove(0)) } else { concat(parts) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StringMeasure<'a> {
    Length(&'a str),
    Position(Option<&'a str>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match measure {
        StringMeasure::Position(None) => Ok(B::Position),
        StringMeasure::Position(Some(unit)) =>
            if unit@ == "CHARACTERS"@ { Ok(B::Position) }
            else if unit@ == "OCTETS"@ { Ok(B::OctetPosition) }
            else { Err(unit) },
        StringMeasure::Length(unit) =>
            if unit@ == "CHARACTERS"@ { Ok(B::Length) }
            else if unit@ == "OCTETS"@ { Ok(B::OctetLength) }
            else { Err(unit) },
    },
))]
pub(super) fn string_unit_step(measure: StringMeasure<'_>) -> Result<B, &str> {
    let (unit, characters, octets) = match measure {
        StringMeasure::Position(None) => return Ok(B::Position),
        StringMeasure::Position(Some(unit)) => (unit, B::Position, B::OctetPosition),
        StringMeasure::Length(unit) => (unit, B::Length, B::OctetLength),
    };
    if unit == "CHARACTERS" { Ok(characters) }
    else if unit == "OCTETS" { Ok(octets) }
    else { Err(unit) }
}

/// Only an omitted length uses the length of the replacement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length is None ==> call_requires(default_length, (&replacement,)),
    ensures
        match out {
            Ok(args) => args@.len() == 4 && args@[0] == target && args@[1] == replacement
                && args@[2] == start && match length {
                    Some(n) => args@[3] == n,
                    None => call_ensures(default_length, (&replacement,), Ok::<T, E>(args@[3])),
                },
            Err(error) => length is None && call_ensures(default_length, (&replacement,), Err::<T, E>(error)),
        },
))]
pub(super) fn overlay_arguments_step<T, E, F: FnOnce(&T) -> Result<T, E>>(
    target: T, replacement: T, start: T, length: Option<T>, default_length: F,
) -> Result<Vec<T>, E> {
    let count = match length {
        Some(n) => n,
        None => default_length(&replacement)?,
    };
    let mut args = Vec::with_capacity(4);
    args.push(target);
    args.push(replacement);
    args.push(start);
    args.push(count);
    Ok(args)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn string_units_preserve_the_operator_and_unknown_spelling() {
    use StringMeasure::{Length, Position};
    assert_eq!(string_unit_step(Position(None)), Ok(B::Position));
    assert_eq!(string_unit_step(Position(Some("CHARACTERS"))), Ok(B::Position));
    assert_eq!(string_unit_step(Position(Some("OCTETS"))), Ok(B::OctetPosition));
    assert_eq!(string_unit_step(Length("CHARACTERS")), Ok(B::Length));
    assert_eq!(string_unit_step(Length("OCTETS")), Ok(B::OctetLength));
    assert_eq!(string_unit_step(Length("octets")), Err("octets"));
    assert_eq!(string_unit_step(Position(Some("BITS"))), Err("BITS"));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn overlay_defaults_only_the_last_operand_and_propagates_refusal() {
    assert_eq!(overlay_arguments_step::<_, u8, _>(1, 2, 3, Some(0), |_| panic!()), Ok(vec![1, 2, 3, 0]));
    assert_eq!(overlay_arguments_step::<_, u8, _>(1, 2, 3, None, |r| Ok(*r + 4)), Ok(vec![1, 2, 3, 6]));
    assert_eq!(overlay_arguments_step(1, 2, 3, None, |_| Err(9)), Err(9));
}

/// MOD coerces exactly two operands in dividend, divisor order.
/// Other arities reach the catalog unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires args@.len() == 2 ==> call_requires(coerce, (args@[0], args@[1])),
    ensures
        args@.len() != 2 ==> out == Ok::<Vec<T>, E>(args),
        args@.len() == 2 ==> match out {
            Ok(pair) => pair@.len() == 2 && call_ensures(coerce, (args@[0], args@[1]), Ok::<(T, T), E>((pair@[0], pair@[1]))),
            Err(error) => call_ensures(coerce, (args@[0], args@[1]), Err::<(T, T), E>(error)),
        },
))]
pub(super) fn mod_step<T, E, F: FnOnce(T, T) -> Result<(T, T), E>>(
    mut args: Vec<T>, coerce: F,
) -> Result<Vec<T>, E> {
    if args.len() != 2 { return Ok(args); }
    let divisor = args.remove(1);
    let dividend = args.remove(0);
    let (left, right) = coerce(dividend, divisor)?;
    args.push(left);
    args.push(right);
    Ok(args)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn concat_only_elides_the_call_for_one_converted_part() {
    assert_eq!(concat_step::<_, u8, _>(vec![7], |_| panic!()), Ok(7));
    assert_eq!(concat_step::<u8, _, _>(vec![], |_| Err(3)), Err(3));
    assert_eq!(concat_step::<_, u8, _>(vec![4, 2], |parts| Ok(parts[0] - parts[1])), Ok(2));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn mod_preserves_operand_order_coercion_errors_and_unexpected_arities() {
    assert_eq!(mod_step::<_, u8, _>(vec![7, 3], |a, b| Ok((a + 1, b + 2))), Ok(vec![8, 5]));
    assert_eq!(mod_step(vec![7, 3], |_, _| Err(9)), Err(9));
    for args in [vec![], vec![7], vec![7, 3, 5]] {
        assert_eq!(mod_step::<_, u8, _>(args.clone(), |_, _| panic!()), Ok(args));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() >= 3 && out@[0] == stride && out@[1] == lower && out@[2] == upper,
    origin is None ==> out@.len() == 3,
    origin matches Some(start) ==> out@.len() == 4 && out@[3] == start,
))]
pub(super) fn range_arguments<T>(stride: T, lower: T, upper: T, origin: Option<T>) -> Vec<T> {
    let mut args = Vec::new();
    args.push(stride);
    args.push(lower);
    args.push(upper);
    if let Some(start) = origin { args.push(start); }
    args
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn special_calls_precede_settings_and_range_origins_follow_both_bounds() {
    assert_eq!(builtin_form(B::Coalesce, true), BuiltinForm::Coalesce);
    assert_eq!(builtin_form(B::PeriodOverlaps, true), BuiltinForm::Overlaps);
    assert_eq!(builtin_form(B::Format, true), BuiltinForm::Setting);
    assert_eq!(builtin_form(B::Format, false), BuiltinForm::Function);
    assert_eq!(range_arguments(7, 4, 8, None), [7, 4, 8]);
    assert_eq!(range_arguments(7, 4, 8, Some(1)), [7, 4, 8, 1]);
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn uri_part(id: B) -> bool {
    id is UriScheme || id is UriUserInfo || id is UriHost || id is UriPort
        || id is UriPath || id is UriQuery || id is UriFragment
}

pub(super) open spec fn uses(id: Option<B>) -> ArgumentUse {
    match id {
        None => ArgumentUse::Scalar,
        Some(b) => if b is ArrayLength || b is ArrayLower || b is ArrayUpper || b is Cardinality {
            ArgumentUse::ArrayBounds
        } else if b is Mod || b is ColDescription || b is PgIndexamHasProperty || b is Abs || b is Length
            || b is CurrentSchemas || b is CurrentSetting || b is Greatest || b is Least || uri_part(b) {
            ArgumentUse::NullOnly
        } else if b is Coalesce { ArgumentUse::Coalesce }
        else if b is Nullif { ArgumentUse::Nullif }
        else if b is Format { ArgumentUse::Format }
        else { ArgumentUse::Scalar },
    }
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

/// Check syntax before binding an argument that might attach an effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InvalidUnits <==> (units && id != Some(B::Length)),
    out is InvalidStride <==> (!units && !interval && (id == Some(B::DateBin) || id == Some(B::RangeBins))),
    out matches ScalarInputs::Bind(usage) ==> usage == uses(id),
))]
pub(super) fn scalar_inputs(id: Option<B>, units: bool, interval: bool) -> ScalarInputs {
    if units && !matches!(id, Some(B::Length)) { return ScalarInputs::InvalidUnits; }
    if !interval && matches!(id, Some(B::DateBin | B::RangeBins)) { return ScalarInputs::InvalidStride; }
    let usage = match id {
        Some(B::ArrayLength | B::ArrayLower | B::ArrayUpper | B::Cardinality) => ArgumentUse::ArrayBounds,
        Some(B::Mod | B::ColDescription | B::PgIndexamHasProperty | B::Abs | B::Length
            | B::CurrentSchemas | B::CurrentSetting | B::Greatest | B::Least) => ArgumentUse::NullOnly,
        Some(B::Coalesce) => ArgumentUse::Coalesce,
        Some(B::Nullif) => ArgumentUse::Nullif,
        Some(B::Format) => ArgumentUse::Format,
        Some(b) => if uri_component(b) { ArgumentUse::NullOnly } else { ArgumentUse::Scalar },
        None => ArgumentUse::Scalar,
    };
    ScalarInputs::Bind(usage)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is RegexpLiteral <==> (id == Some(B::RegexpReplace) && index > 0),
    out is TruncationField <==> (id == Some(B::DateTrunc) && index == 0),
))]
pub(super) fn bind_argument(id: Option<B>, index: usize) -> BindArgument {
    match id {
        Some(B::RegexpReplace) if index > 0 => BindArgument::RegexpLiteral,
        Some(B::DateTrunc) if index == 0 => BindArgument::TruncationField,
        _ => BindArgument::Expression,
    }
}

/// SQL trim defaults to the space character. The shared function would strip all whitespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (arity == 1 && (id == Some(B::Trim) || id == Some(B::Ltrim) || id == Some(B::Rtrim))),
))]
pub(super) fn default_space(id: Option<B>, arity: usize) -> bool {
    arity == 1 && matches!(id, Some(B::Trim | B::Ltrim | B::Rtrim))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn scalar_inputs_distinguish_syntax_errors_effect_demand_and_literal_slots() {
    use ScalarInputs::{Bind, InvalidStride, InvalidUnits};
    assert!(matches!(scalar_inputs(Some(B::RangeBins), true, false), InvalidUnits));
    assert!(matches!(scalar_inputs(Some(B::DateBin), false, false), InvalidStride));
    assert!(matches!(scalar_inputs(Some(B::DateBin), false, true), Bind(ArgumentUse::Scalar)));
    assert!(matches!(scalar_inputs(Some(B::Length), true, false), Bind(ArgumentUse::NullOnly)));
    assert!(matches!(scalar_inputs(Some(B::UriPath), false, false), Bind(ArgumentUse::NullOnly)));
    assert!(matches!(scalar_inputs(Some(B::Cardinality), false, false), Bind(ArgumentUse::ArrayBounds)));
    assert!(matches!(scalar_inputs(None, false, false), Bind(ArgumentUse::Scalar)));
    assert!(matches!(bind_argument(Some(B::RegexpReplace), 0), BindArgument::Expression));
    assert!(matches!(bind_argument(Some(B::RegexpReplace), 1), BindArgument::RegexpLiteral));
    assert!(matches!(bind_argument(Some(B::DateTrunc), 0), BindArgument::TruncationField));
    assert!(matches!(bind_argument(Some(B::DateTrunc), 1), BindArgument::Expression));
    assert!(default_space(Some(B::Ltrim), 1));
    assert!(!default_space(Some(B::Trim), 2));
    assert!(!default_space(Some(B::Length), 1));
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

/// Only the unqualified USER token first offers its name to the column resolver.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n is User ==> call_requires(resolve, ()),
    ensures
        n is User ==> call_ensures(resolve, (), out),
        !(n is User) ==> out == Ok::<Option<T>, E>(None),
))]
pub(super) fn user_column<T, E, F: FnOnce() -> Result<Option<T>, E>>(n: N, resolve: F) -> Result<Option<T>, E> {
    if matches!(n, N::User) { resolve() } else { Ok(None) }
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
        assert_eq!(user_column(N::User, || Ok::<_, u8>(Some(4))), Ok(Some(4)));
        assert_eq!(user_column(N::User, || Err::<Option<u8>, _>(5)), Err(5));
        assert_eq!(user_column::<u8, u8, _>(N::SessionUser, || panic!()), Ok(None));
        assert_eq!(user_column::<u8, u8, _>(N::CurrentUser, || panic!()), Ok(None));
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

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TruthTest { Null, NotNull, True, False, Unknown }

/// IS NOT NULL has a direct operator. Other negative tests negate the positive predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 is Null <==> (test is Null),
    out.0 is NotNull <==> (test is NotNull),
    out.0 is True <==> (test is True || test is NotTrue),
    out.0 is False <==> (test is False || test is NotFalse),
    out.0 is Unknown <==> (test is Unknown || test is NotUnknown),
    out.1 <==> (test is NotTrue || test is NotFalse || test is NotUnknown),
))]
pub(super) fn truth_step(test: rtdb_sql_syntax::ast::IsTest) -> (TruthTest, bool) {
    use rtdb_sql_syntax::ast::IsTest;
    match test {
        IsTest::Null => (TruthTest::Null, false),
        IsTest::NotNull => (TruthTest::NotNull, false),
        IsTest::True => (TruthTest::True, false),
        IsTest::NotTrue => (TruthTest::True, true),
        IsTest::False => (TruthTest::False, false),
        IsTest::NotFalse => (TruthTest::False, true),
        IsTest::Unknown => (TruthTest::Unknown, false),
        IsTest::NotUnknown => (TruthTest::Unknown, true),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn negative_null_has_a_direct_operator_but_negative_unknown_needs_not() {
    use rtdb_sql_syntax::ast::IsTest;
    assert!(matches!(truth_step(IsTest::NotNull), (TruthTest::NotNull, false)));
    assert!(matches!(truth_step(IsTest::NotUnknown), (TruthTest::Unknown, true)));
}

/// The second component permits a catalog qualifier on a bare name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "current_catalog"@ || name@ == "current_database"@ { Some((B::CurrentDatabase, true)) }
        else if name@ == "current_user"@ { Some((B::CurrentUser, true)) }
        else if name@ == "current_schema"@ { Some((B::CurrentSchema, true)) }
        else if name@ == "current_timestamp"@ || name@ == "now"@ { Some((B::CurrentTimestamp, false)) }
        else if name@ == "current_date"@ { Some((B::CurrentDate, false)) }
        else if name@ == "current_time"@ { Some((B::CurrentTime, false)) }
        else if name@ == "current_timezone"@ { Some((B::CurrentTimezone, false)) }
        else if name@ == "localtimestamp"@ || name@ == "local_timestamp"@ { Some((B::LocalTimestamp, false)) }
        else if name@ == "localtime"@ || name@ == "local_time"@ { Some((B::LocalTime, false)) }
        else if name@ == "localdate"@ || name@ == "local_date"@ { Some((B::LocalDate, false)) }
        else if name@ == "snapshot_token"@ { Some((B::SnapshotToken, false)) }
        else { None },
))]
pub(super) fn bare_step(name: &str) -> Option<(B, bool)> {
    if name == "current_catalog" || name == "current_database" { return Some((B::CurrentDatabase, true)); }
    if name == "current_user" { return Some((B::CurrentUser, true)); }
    if name == "current_schema" { return Some((B::CurrentSchema, true)); }
    if name == "current_timestamp" || name == "now" { return Some((B::CurrentTimestamp, false)); }
    if name == "current_date" { return Some((B::CurrentDate, false)); }
    if name == "current_time" { return Some((B::CurrentTime, false)); }
    if name == "current_timezone" { return Some((B::CurrentTimezone, false)); }
    if name == "localtimestamp" || name == "local_timestamp" { return Some((B::LocalTimestamp, false)); }
    if name == "localtime" || name == "local_time" { return Some((B::LocalTime, false)); }
    if name == "localdate" || name == "local_date" { return Some((B::LocalDate, false)); }
    if name == "snapshot_token" { return Some((B::SnapshotToken, false)); }
    None
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArityCheck { Series, Sleep, RangeBins, RegexpReplace, Coalesce, Distance, Nonempty }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *name {
        ScalarName::Series(_) => Some(ArityCheck::Series),
        ScalarName::PgSleep | ScalarName::PgSleepFor => Some(ArityCheck::Sleep),
        ScalarName::Builtin(id) => match id {
            B::RangeBins => Some(ArityCheck::RangeBins),
            B::RegexpReplace => Some(ArityCheck::RegexpReplace),
            B::Coalesce => Some(ArityCheck::Coalesce),
            B::CosineDistance => Some(ArityCheck::Distance),
            B::Concat | B::Str | B::Least | B::Greatest => Some(ArityCheck::Nonempty),
            _ => None,
        },
    },
))]
pub(super) fn arity_step(name: &ScalarName) -> Option<ArityCheck> {
    match name {
        ScalarName::Series(_) => Some(ArityCheck::Series),
        ScalarName::PgSleep | ScalarName::PgSleepFor => Some(ArityCheck::Sleep),
        ScalarName::Builtin(B::RangeBins) => Some(ArityCheck::RangeBins),
        ScalarName::Builtin(B::RegexpReplace) => Some(ArityCheck::RegexpReplace),
        ScalarName::Builtin(B::Coalesce) => Some(ArityCheck::Coalesce),
        ScalarName::Builtin(B::CosineDistance) => Some(ArityCheck::Distance),
        ScalarName::Builtin(B::Concat | B::Str | B::Least | B::Greatest) => Some(ArityCheck::Nonempty),
        ScalarName::Builtin(_) => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn aliases_keep_qualification_and_arity_restrictions() {
    assert_eq!(bare_step("current_catalog"), Some((B::CurrentDatabase, true)));
    assert_eq!(bare_step("now"), Some((B::CurrentTimestamp, false)));
    assert_eq!(bare_step("no_such_function"), None);
    assert!(matches!(arity_step(&ScalarName::Builtin(B::CosineDistance)), Some(ArityCheck::Distance)));
    assert!(arity_step(&ScalarName::Builtin(B::PeriodOverlaps)).is_none());
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match test {
        TruthTest::Null => null,
        TruthTest::NotNull => not_null,
        TruthTest::True => yes,
        TruthTest::False => no,
        TruthTest::Unknown => unknown,
    },
))]
pub(super) fn truth_operator<T>(test: TruthTest, null: T, not_null: T, yes: T, no: T, unknown: T) -> T {
    match test {
        TruthTest::Null => null,
        TruthTest::NotNull => not_null,
        TruthTest::True => yes,
        TruthTest::False => no,
        TruthTest::Unknown => unknown,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ArityDiagnostic {
    Named(&'static str),
    Fixed(&'static str),
    Grammar(&'static str),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match check {
        ArityCheck::Series => ArityDiagnostic::Named("requires two or three arguments"),
        ArityCheck::Sleep => ArityDiagnostic::Named("requires one argument"),
        ArityCheck::RangeBins => ArityDiagnostic::Fixed("RANGE_BINS requires a stride, period and optional origin"),
        ArityCheck::RegexpReplace => ArityDiagnostic::Grammar("REGEXP_REPLACE argument count"),
        ArityCheck::Coalesce => ArityDiagnostic::Grammar("COALESCE with no arguments"),
        ArityCheck::Distance => ArityDiagnostic::Fixed("COSINE_DISTANCE requires two arguments"),
        ArityCheck::Nonempty => ArityDiagnostic::Named("arity mismatch: expected at least 1 argument"),
    },
))]
pub(super) fn arity_diagnostic(check: ArityCheck) -> ArityDiagnostic {
    match check {
        ArityCheck::Series => ArityDiagnostic::Named("requires two or three arguments"),
        ArityCheck::Sleep => ArityDiagnostic::Named("requires one argument"),
        ArityCheck::RangeBins => ArityDiagnostic::Fixed("RANGE_BINS requires a stride, period and optional origin"),
        ArityCheck::RegexpReplace => ArityDiagnostic::Grammar("REGEXP_REPLACE argument count"),
        ArityCheck::Coalesce => ArityDiagnostic::Grammar("COALESCE with no arguments"),
        ArityCheck::Distance => ArityDiagnostic::Fixed("COSINE_DISTANCE requires two arguments"),
        ArityCheck::Nonempty => ArityDiagnostic::Named("arity mismatch: expected at least 1 argument"),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn truth_and_arity_preserve_the_selected_operator_and_message() {
    assert_eq!(truth_operator(TruthTest::NotNull, 0, 1, 2, 3, 4), 1);
    assert_eq!(truth_operator(TruthTest::Unknown, 0, 1, 2, 3, 4), 4);
    assert_eq!(arity_diagnostic(ArityCheck::Sleep), ArityDiagnostic::Named("requires one argument"));
    assert_eq!(arity_diagnostic(ArityCheck::Coalesce), ArityDiagnostic::Grammar("COALESCE with no arguments"));
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum SpecialCall { Concat, Coalesce, Mod, Nullif }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum CallRoute { Special(SpecialCall), Overlaps, RangeBins, Setting, Function }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match form {
        BuiltinForm::Concat => CallRoute::Special(SpecialCall::Concat),
        BuiltinForm::Coalesce => CallRoute::Special(SpecialCall::Coalesce),
        BuiltinForm::Mod => CallRoute::Special(SpecialCall::Mod),
        BuiltinForm::Nullif => CallRoute::Special(SpecialCall::Nullif),
        BuiltinForm::Overlaps => CallRoute::Overlaps,
        BuiltinForm::RangeBins => CallRoute::RangeBins,
        BuiltinForm::Setting => CallRoute::Setting,
        BuiltinForm::Function => CallRoute::Function,
    },
))]
pub(super) fn call_route(form: BuiltinForm) -> CallRoute {
    use BuiltinForm as F;
    match form {
        F::Concat => CallRoute::Special(SpecialCall::Concat),
        F::Coalesce => CallRoute::Special(SpecialCall::Coalesce),
        F::Mod => CallRoute::Special(SpecialCall::Mod),
        F::Nullif => CallRoute::Special(SpecialCall::Nullif),
        F::Overlaps => CallRoute::Overlaps,
        F::RangeBins => CallRoute::RangeBins,
        F::Setting => CallRoute::Setting,
        F::Function => CallRoute::Function,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn nullif_and_coalesce_have_distinct_constructors() {
    assert_eq!(call_route(BuiltinForm::Nullif), CallRoute::Special(SpecialCall::Nullif));
    assert_eq!(call_route(BuiltinForm::Coalesce), CallRoute::Special(SpecialCall::Coalesce));
}
