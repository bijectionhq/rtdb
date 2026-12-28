//! Single aggregate definition (`AggregateDef`) (Pass I §3.2, I06-37, I06-40).
//!
//! Each aggregate has one `output_type(input, grouping, filtered)` called once at bind. `rtdb-query-operators` reduces
//! the rows. Aliases are catalog names only; incomparable `MIN`/`MAX` is rejected at bind time.

#[path = "aggregate_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aggregate_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod spatial;
pub use spatial::SpatialAggregate;

use aggregate_step::{Average, Extremum};

use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::{LogicalType, ScalarType}};

use crate::aggregate_absence::{Leaves, may_be_null};
use crate::aggregate_inputs;
use crate::catalog::{AggregateId, Nameable};
use crate::types::{is_numeric_scalar, least_upper_bound};

/// Single definition of one aggregate callable.
#[derive(Clone)]
pub struct AggregateDef {
    pub id: AggregateId,
    pub names: Nameable,
    /// The type of an answer that is not NULL.
    pub output_type: fn(&LogicalType) -> Result<LogicalType>,
    /// What it answers where no row is left for it.
    pub leaves: Leaves,
}

impl std::fmt::Debug for AggregateDef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AggregateDef")
            .field("id", &self.id)
            .field("names", &self.names)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Output type rules (called once at bind and stored on the plan)
// ---------------------------------------------------------------------------

fn count_output(_input: &LogicalType) -> Result<LogicalType> {
    Ok(LogicalType::Scalar(ScalarType::I64))
}

/// The common type of the legs of an input, without its NULLs.
fn common_leg(input: &LogicalType) -> Option<LogicalType> {
    Some(match least_upper_bound(std::slice::from_ref(input))? {
        LogicalType::Maybe(inner) => *inner,
        common => common,
    })
}

fn empty_input(input: &LogicalType) -> bool {
    aggregate_step::no_values(matches!(input, LogicalType::Nothing), matches!(input, LogicalType::Null))
}

/// Whether the legs of an input hold more than one of days, local times and instants.
fn mixes_clocks(input: &LogicalType) -> bool {
    let mut seen = (false, false, false);
    for leg in input.legs() {
        let clock = match leg {
            LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli) => aggregate_step::clock_leg(true, None),
            LogicalType::Scalar(ScalarType::Timestamp { timezone, .. }) => aggregate_step::clock_leg(false, Some(timezone.is_some())),
            _ => continue,
        };
        seen = aggregate_step::observe(seen, clock);
    }
    aggregate_inputs::mixes_clocks(seen.0, seen.1, seen.2)
}

fn sum_output(input: &LogicalType) -> Result<LogicalType> {
    if empty_input(input) {
        return Ok(LogicalType::Null);
    }
    if let Some(promoted) = common_leg(input) {
        return Ok(promoted);
    }
    Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Incomparable types in SUM aggregate: {input:?}")))
}

fn avg_output(input: &LogicalType) -> Result<LogicalType> {
    if empty_input(input) {
        return Ok(LogicalType::Scalar(ScalarType::F64));
    }
    let promoted = common_leg(input).ok_or_else(|| {
        Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Incomparable types in AVG aggregate: {input:?}"))
    })?;
    let numeric = matches!(&promoted, LogicalType::Scalar(s) if is_numeric_scalar(s));
    let duration = matches!(&promoted, LogicalType::Scalar(ScalarType::Duration(_)));
    match aggregate_step::average(empty_input(&promoted), numeric, duration) {
        Average::Duration => Ok(promoted),
        Average::Float => avg_or_stat_output(input),
        Average::Reject => Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Cannot compute AVERAGE over type {promoted:?}"))),
    }
}

fn avg_or_stat_output(_input: &LogicalType) -> Result<LogicalType> {
    Ok(LogicalType::Scalar(ScalarType::F64))
}

fn ordered_input(input: &LogicalType) -> bool {
    use ScalarType as S;
    let scalar = match input {
        LogicalType::Scalar(s) => aggregate_step::ordered_scalar(
            is_numeric_scalar(s),
            matches!(s, S::Duration(_) | S::DateDay | S::DateMilli | S::Timestamp { .. } | S::Time { .. }),
            matches!(s, S::Utf8 | S::Binary | S::Keyword | S::Uri),
        ),
        _ => false,
    };
    aggregate_step::ordered_input(empty_input(input), scalar)
}

fn incomparable(input: &LogicalType) -> Result<LogicalType> {
    let form = input.type_form()?;
    let data = rtdb_storage_encoding::compat::type_edn::vector_type_data(&form)?;
    Err(Anomaly::from_code(crate::errors::INCOMPARABLE_MIN_MAX_TYPES, format!("Incomparable types in min/max aggregate: #xt/type {form}"))
        .with_context("from-type", data))
}

fn unsupported(ty: &LogicalType) -> Result<LogicalType> {
    let code = crate::errors::UNSUPPORTED_MIN_MAX_TYPE;
    let Ok(form) = ty.type_form() else {
        return Err(Anomaly::from_code(code.clone(), format!("Unsupported type in min/max aggregate: {ty:?}")));
    };
    let data = rtdb_storage_encoding::compat::type_edn::column_type_data(&form)?;
    Err(Anomaly::from_code(code, format!("Unsupported type in min/max aggregate: {form}"))
        .with_context("unsupported-type", data))
}

/// `MIN`/`MAX` over incomparable legs, or over a type with no total order, is a bind error.
fn min_max_output(input: &LogicalType) -> Result<LogicalType> {
    let Some(ty) = common_leg(input) else { return incomparable(input) };
    match aggregate_step::extremum(mixes_clocks(input), ordered_input(&ty)) {
        Extremum::Keep => Ok(ty),
        Extremum::Incomparable => incomparable(input),
        Extremum::Unsupported => unsupported(&ty),
    }
}

fn bool_agg_output(input: &LogicalType) -> Result<LogicalType> {
    require_boolean_input(input)?;
    Ok(LogicalType::Scalar(ScalarType::Bool))
}

/// EVERY and ANY read booleans and skip NULLs: an argument whose type admits any other value is a type error when the
/// statement is bound, and the same refusal guards each executor's runtime input, so no value is ever counted as a
/// boolean it is not (`rtdb_lang::junction`).
pub fn require_boolean_input(input: &LogicalType) -> Result<()> {
    if input.all_legs_match(|leg| aggregate_step::boolean_leg(
        matches!(leg, LogicalType::Null), matches!(leg, LogicalType::Scalar(ScalarType::Bool)),
    )) {
        Ok(())
    } else {
        Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Boolean aggregate requires boolean input"))
    }
}

fn spatial_output(input: &LogicalType) -> Result<LogicalType> {
    if !input.all_legs_match(|leg| crate::catalog::TypePattern::Binary.matches(leg)) {
        return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH,
            "Spatial aggregates require binary geometry"));
    }
    Ok(LogicalType::Scalar(ScalarType::Binary))
}

fn list_output(input: &LogicalType) -> Result<LogicalType> { Ok(LogicalType::list(input.clone())) }

fn percentile_disc_output(input: &LogicalType) -> Result<LogicalType> {
    Ok(input.clone())
}

fn string_agg_output(_input: &LogicalType) -> Result<LogicalType> {
    Ok(LogicalType::Scalar(ScalarType::Utf8))
}

/// Derives the bound output type of one built-in aggregate callable from its single `AggregateDef`.
pub fn output_type_for(
    id: AggregateId,
    input: &LogicalType,
    grouped: bool,
    filtered: bool,
) -> Result<LogicalType> {
    let def = crate::FunctionCatalog::shared_builtins()
        .aggregate(id)
        .ok_or_else(|| Anomaly::from_code(crate::errors::UNKNOWN_FUNCTION, format!("Unknown aggregate {id:?}")))?;
    let answer = (def.output_type)(input)?;
    Ok(if may_be_null(def.leaves, grouped, filtered) { answer.maybe() } else { answer })
}

/// Returns all built-in aggregate definitions (aliases live in `Nameable`, never in plan variants).
pub fn builtin_aggregates() -> Vec<AggregateDef> {
    let definition = |id, names, output_type: fn(&LogicalType) -> Result<LogicalType>, leaves| {
        AggregateDef { id, names, output_type, leaves }
    };
    let spatial = |operation: SpatialAggregate| {
        // Two-argument ST_Union owns the scalar catalog spelling; one-argument ST_Union is selected by SQL arity.
        let names = match operation {
            SpatialAggregate::Union => Nameable::SyntaxOnly,
            SpatialAggregate::Extent | SpatialAggregate::Collect => Nameable::named(operation.name()),
        };
        definition(operation.id(), names, spatial_output, Leaves::Null)
    };
    vec![
        spatial(SpatialAggregate::Extent),
        spatial(SpatialAggregate::Collect),
        spatial(SpatialAggregate::Union),
        definition(AggregateId::Count, Nameable::named("count"), count_output, Leaves::Zero),
        definition(AggregateId::CountStar, Nameable::SyntaxOnly, count_output, Leaves::Zero),
        definition(AggregateId::Sum, Nameable::named("sum"), sum_output, Leaves::Null),
        definition(AggregateId::Avg, Nameable::named("avg"), avg_output, Leaves::Null),
        definition(AggregateId::Min, Nameable::named("min"), min_max_output, Leaves::Null),
        definition(AggregateId::Max, Nameable::named("max"), min_max_output, Leaves::Null),
        definition(AggregateId::BoolAnd, Nameable::with_aliases("bool_and", &["every", "all"]), bool_agg_output, Leaves::Null),
        definition(AggregateId::BoolOr, Nameable::with_aliases("bool_or", &["any"]), bool_agg_output, Leaves::Null),
        definition(AggregateId::ArrayAgg, Nameable::named("array_agg"), list_output, Leaves::NullWithoutRows),
        definition(AggregateId::VecAgg, Nameable::named("vec_agg"), list_output, Leaves::EmptyWithoutRows),
        definition(AggregateId::StringAgg, Nameable::named("string_agg"), string_agg_output, Leaves::Null),
        definition(AggregateId::VarPop, Nameable::named("var_pop"), avg_or_stat_output, Leaves::Null),
        definition(AggregateId::VarSamp, Nameable::with_aliases("var_samp", &["variance"]), avg_or_stat_output, Leaves::Null),
        definition(AggregateId::StddevPop, Nameable::named("stddev_pop"), avg_or_stat_output, Leaves::Null),
        definition(AggregateId::StddevSamp, Nameable::with_aliases("stddev_samp", &["stddev"]), avg_or_stat_output, Leaves::Null),
        definition(AggregateId::PercentileCont, Nameable::named("percentile_cont"), avg_or_stat_output, Leaves::Null),
        definition(AggregateId::PercentileDisc, Nameable::named("percentile_disc"), percentile_disc_output, Leaves::Null),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scalar(ty: ScalarType) -> LogicalType { LogicalType::Scalar(ty) }

    #[test]
    fn null_numeric_and_boolean_inputs_keep_their_aggregate_rules() {
        assert_eq!(sum_output(&LogicalType::Null).unwrap(), LogicalType::Null);
        assert_eq!(avg_output(&LogicalType::Nothing).unwrap(), scalar(ScalarType::F64));
        assert_eq!(avg_output(&scalar(ScalarType::U64)).unwrap(), scalar(ScalarType::F64));
        assert!(avg_output(&scalar(ScalarType::Bool)).is_err());
        assert!(require_boolean_input(&scalar(ScalarType::Bool).maybe()).is_ok());
        assert!(require_boolean_input(&scalar(ScalarType::U8)).is_err());
    }

    #[test]
    fn min_max_over_incomparable_legs_is_a_bind_error() {
        let mixed = LogicalType::join_all(&[scalar(ScalarType::I64), scalar(ScalarType::Utf8)]);
        let error = output_type_for(AggregateId::Min, &mixed, true, false).unwrap_err();
        assert_eq!(error.code.name, "rtdb.query-operators/incomparable-min-max-types");
        let error = output_type_for(AggregateId::Max, &scalar(ScalarType::Bool), true, false).unwrap_err();
        assert_eq!(error.code.name, "rtdb.query-operators/unsupported-min-max-type");
        assert_eq!(output_type_for(AggregateId::Max, &scalar(ScalarType::I32), true, false).unwrap(), scalar(ScalarType::I32).maybe());
    }

    #[test]
    fn spatial_catalog_names_resolve_to_their_own_reductions() {
        let catalog = crate::FunctionCatalog::shared_builtins();
        for (name, id) in [("st_extent", AggregateId::StExtent), ("st_collect", AggregateId::StCollect)] {
            assert_eq!(catalog.resolve(name), Some(crate::catalog::Resolved::Aggregate(id)));
        }
    }

    #[test]
    fn spatial_aggregates_skip_nulls_even_in_unfiltered_groups() {
        let binary = scalar(ScalarType::Binary).maybe();
        for id in [AggregateId::StExtent, AggregateId::StCollect, AggregateId::StUnion] {
            for input in [LogicalType::Nothing, LogicalType::Null, binary.clone()] {
                assert_eq!(output_type_for(id, &input, true, false).unwrap(), binary);
            }
            assert!(output_type_for(id, &scalar(ScalarType::Utf8), false, true).is_err());
        }
    }

    #[test]
    fn list_aggregates_are_nullable_when_ungrouped_or_filtered() {
        let input = scalar(ScalarType::I64);
        let list = LogicalType::list(input.clone());
        assert_eq!(output_type_for(AggregateId::ArrayAgg, &input, true, false).unwrap(), list);
        assert_eq!(output_type_for(AggregateId::ArrayAgg, &input, false, false).unwrap(), list.clone().maybe());
        assert_eq!(output_type_for(AggregateId::ArrayAgg, &input, true, true).unwrap(), list.clone().maybe());
        assert_eq!(output_type_for(AggregateId::VecAgg, &input, false, false).unwrap(), list);
        assert_eq!(output_type_for(AggregateId::VecAgg, &input, true, true).unwrap(), list.maybe());
    }
}
