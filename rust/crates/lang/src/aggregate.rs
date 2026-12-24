//! Single aggregate definition (`AggregateDef`) (Pass I §3.2, I06-37, I06-40).
//!
//! Each aggregate has one `output_type(input, grouping, filtered)` called once at bind. `rtdb-query-operators` reduces
//! the rows. Aliases are catalog names only; incomparable `MIN`/`MAX` is rejected at bind time.

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
};

use crate::catalog::{AggregateId, Nameable};
use crate::types::{is_numeric_scalar, least_upper_bound};

/// Single definition of one aggregate callable.
#[derive(Clone)]
pub struct AggregateDef {
    pub id: AggregateId,
    pub names: Nameable,
    pub output_type: fn(&LogicalType, bool, bool) -> Result<LogicalType>,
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

fn count_output(_input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    Ok(LogicalType::Scalar(ScalarType::I64))
}

/// The common type of the legs of an input, without its NULLs.
fn common_leg(input: &LogicalType) -> Option<LogicalType> {
    Some(match least_upper_bound(std::slice::from_ref(input))? {
        LogicalType::Maybe(inner) => *inner,
        common => common,
    })
}

/// Whether the legs of an input are days beside instants or local times beside zoned ones. They have a common type, but MIN
/// and MAX refuse them, because their order depends on the zone of the session.
fn mixes_clocks(input: &LogicalType) -> bool {
    let (mut day, mut local, mut zoned) = (false, false, false);
    for leg in input.legs() {
        match leg {
            LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli) => day = true,
            LogicalType::Scalar(ScalarType::Timestamp { timezone: None, .. }) => local = true,
            LogicalType::Scalar(ScalarType::Timestamp { timezone: Some(_), .. }) => zoned = true,
            _ => {}
        }
    }
    day && (local || zoned) || local && zoned
}

fn sum_output(input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    if matches!(input, LogicalType::Nothing | LogicalType::Null) {
        return Ok(LogicalType::Null);
    }
    if let Some(promoted) = common_leg(input) {
        return Ok(promoted.maybe());
    }
    Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Incomparable types in SUM aggregate: {input:?}")))
}

fn avg_output(input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    if matches!(input, LogicalType::Nothing | LogicalType::Null) {
        return Ok(LogicalType::Scalar(ScalarType::F64).maybe());
    }
    let promoted = common_leg(input).ok_or_else(|| {
        Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Incomparable types in AVG aggregate: {input:?}"))
    })?;
    match promoted {
        ty @ LogicalType::Scalar(ScalarType::Duration(_)) => Ok(ty.maybe()),
        LogicalType::Nothing | LogicalType::Null => Ok(LogicalType::Scalar(ScalarType::F64).maybe()),
        LogicalType::Scalar(s) if is_numeric_scalar(&s) => {
            Ok(LogicalType::Scalar(ScalarType::F64).maybe())
        }
        other => Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Cannot compute AVERAGE over type {other:?}"))),
    }
}

fn avg_or_stat_output(_input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    Ok(LogicalType::Scalar(ScalarType::F64).maybe())
}

/// `MIN`/`MAX` over incomparable legs, or over a type with no total order, is a bind error.
fn min_max_output(input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    use LogicalType as T;
    use ScalarType as S;
    match common_leg(input).filter(|_| !mixes_clocks(input)) {
        None => {
            let form = input.type_form()?;
            let data = rtdb_value::type_edn::vector_type_data(&form)?;
            Err(Anomaly::from_code(crate::errors::INCOMPARABLE_MIN_MAX_TYPES, format!("Incomparable types in min/max aggregate: #xt/type {form}"))
            .with_context("from-type", data))
        }
        Some(ty @ (T::Nothing | T::Null | T::Scalar(
            S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 | S::F16 | S::F32 | S::F64
            | S::Decimal { .. } | S::Duration(_) | S::DateDay | S::DateMilli | S::Timestamp { .. } | S::Time { .. }
            | S::Utf8 | S::Binary | S::Keyword | S::Uri,
        ))) => Ok(ty.maybe()),
        Some(ty) => {
            let code = crate::errors::UNSUPPORTED_MIN_MAX_TYPE;
            let Ok(form) = ty.type_form() else {
                return Err(Anomaly::from_code(code.clone(), format!("Unsupported type in min/max aggregate: {ty:?}")));
            };
            let data = rtdb_value::type_edn::column_type_data(&form)?;
            Err(Anomaly::from_code(code, format!("Unsupported type in min/max aggregate: {form}"))
                .with_context("unsupported-type", data))
        }
    }
}

fn bool_agg_output(input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    require_boolean_input(input)?;
    Ok(LogicalType::Scalar(ScalarType::Bool).maybe())
}

/// EVERY and ANY read booleans and skip NULLs: an argument whose type admits any other value is a type error when the
/// statement is bound, and the same refusal guards each executor's runtime input, so no value is ever counted as a
/// boolean it is not (`rtdb_value::junction`).
pub fn require_boolean_input(input: &LogicalType) -> Result<()> {
    if input.all_legs_match(|leg| matches!(leg, LogicalType::Null | LogicalType::Scalar(ScalarType::Bool))) {
        Ok(())
    } else {
        Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Boolean aggregate requires boolean input"))
    }
}

/// An ungrouped or filtered `ARRAY_AGG` may see no row, so its list is nullable.
fn array_agg_output(input: &LogicalType, grouped: bool, filtered: bool) -> Result<LogicalType> {
    let list = LogicalType::list(input.clone());
    Ok(if grouped && !filtered { list } else { list.maybe() })
}

/// `VEC_AGG` yields an empty list over no row, so only a filter makes it nullable.
fn vec_agg_output(input: &LogicalType, _grouped: bool, filtered: bool) -> Result<LogicalType> {
    let list = LogicalType::list(input.clone());
    Ok(if filtered { list.maybe() } else { list })
}

fn percentile_disc_output(input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    Ok(input.clone().maybe())
}

fn string_agg_output(_input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    Ok(LogicalType::Scalar(ScalarType::Utf8).maybe())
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
    (def.output_type)(input, grouped, filtered)
}

/// Returns all built-in aggregate definitions (aliases live in `Nameable`, never in plan variants).
pub fn builtin_aggregates() -> Vec<AggregateDef> {
    vec![
        AggregateDef {
            id: AggregateId::Count,
            names: Nameable::named("count"),
            output_type: count_output,
        },
        AggregateDef {
            id: AggregateId::CountStar,
            names: Nameable::SyntaxOnly,
            output_type: count_output,
        },
        AggregateDef {
            id: AggregateId::Sum,
            names: Nameable::named("sum"),
            output_type: sum_output,
        },
        AggregateDef {
            id: AggregateId::Avg,
            names: Nameable::named("avg"),
            output_type: avg_output,
        },
        AggregateDef {
            id: AggregateId::Min,
            names: Nameable::named("min"),
            output_type: min_max_output,
        },
        AggregateDef {
            id: AggregateId::Max,
            names: Nameable::named("max"),
            output_type: min_max_output,
        },
        AggregateDef {
            id: AggregateId::BoolAnd,
            names: Nameable::with_aliases("bool_and", &["every", "all"]),
            output_type: bool_agg_output,
        },
        AggregateDef {
            id: AggregateId::BoolOr,
            names: Nameable::with_aliases("bool_or", &["any"]),
            output_type: bool_agg_output,
        },
        AggregateDef {
            id: AggregateId::ArrayAgg,
            names: Nameable::named("array_agg"),
            output_type: array_agg_output,
        },
        AggregateDef {
            id: AggregateId::VecAgg,
            names: Nameable::named("vec_agg"),
            output_type: vec_agg_output,
        },
        AggregateDef {
            id: AggregateId::StringAgg,
            names: Nameable::named("string_agg"),
            output_type: string_agg_output,
        },
        AggregateDef {
            id: AggregateId::VarPop,
            names: Nameable::named("var_pop"),
            output_type: avg_or_stat_output,
        },
        AggregateDef {
            id: AggregateId::VarSamp,
            names: Nameable::with_aliases("var_samp", &["variance"]),
            output_type: avg_or_stat_output,
        },
        AggregateDef {
            id: AggregateId::StddevPop,
            names: Nameable::named("stddev_pop"),
            output_type: avg_or_stat_output,
        },
        AggregateDef {
            id: AggregateId::StddevSamp,
            names: Nameable::with_aliases("stddev_samp", &["stddev"]),
            output_type: avg_or_stat_output,
        },
        AggregateDef {
            id: AggregateId::PercentileCont,
            names: Nameable::named("percentile_cont"),
            output_type: avg_or_stat_output,
        },
        AggregateDef {
            id: AggregateId::PercentileDisc,
            names: Nameable::named("percentile_disc"),
            output_type: percentile_disc_output,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scalar(ty: ScalarType) -> LogicalType { LogicalType::Scalar(ty) }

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
