//! Single aggregate definition (`AggregateDef`) and layout-generic [`Reducer`] (Pass I §3.2, I06-37, I06-40).
//!
//! Each aggregate has one `output_type(input, grouping, filtered)` called once at bind and one
//! layout-generic reducer over [`Operand`]. Aliases are catalog names only; incomparable `MIN`/`MAX`
//! is rejected at bind time.

use std::cmp::Ordering;

use rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    logical::{LogicalType, ScalarType},
    numeric::{integer, number},
    order::{OrderKey, OwnedOrderKey},
    value::Value,
};

use crate::catalog::{AggregateId, Nameable};
use crate::context::EvalContext;
use crate::kernel::Operand;
use crate::types::is_numeric_scalar;

/// Layout-generic aggregate reducer driven by grouping state in `rtdb-query-operators::aggregate`.
pub trait Reducer: Send {
    fn accumulate_value(&mut self, value: &Value, ctx: &EvalContext<'_>) -> Result<()>;

    fn accumulate_column(
        &mut self,
        operand: Operand<'_>,
        len: usize,
        mask: Option<&[bool]>,
        ctx: &EvalContext<'_>,
    ) -> Result<()> {
        for row in 0..len {
            if mask.is_some_and(|m| !m[row]) {
                continue;
            }
            if row & 0x3ff == 0 {
                ctx.check_cancelled()?;
            }
            let val = operand.read_row(row)?;
            self.accumulate_value(&val, ctx)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Value>;
}

/// Single definition of one aggregate callable.
#[derive(Clone)]
pub struct AggregateDef {
    pub id: AggregateId,
    pub names: Nameable,
    pub output_type: fn(&LogicalType, bool, bool) -> Result<LogicalType>,
    pub new_reducer: fn(&LogicalType) -> Result<Box<dyn Reducer>>,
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

fn sum_output(input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    if matches!(input, LogicalType::Nothing | LogicalType::Null) {
        return Ok(LogicalType::Null);
    }
    if let Some(promoted) = LogicalType::least_upper_bound(std::slice::from_ref(input)) {
        return Ok(promoted.maybe());
    }
    Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Incomparable types in SUM aggregate: {input:?}")))
}

fn avg_output(input: &LogicalType, _grouped: bool, _filtered: bool) -> Result<LogicalType> {
    if matches!(input, LogicalType::Nothing | LogicalType::Null) {
        return Ok(LogicalType::Scalar(ScalarType::F64).maybe());
    }
    let promoted = LogicalType::least_upper_bound(std::slice::from_ref(input)).ok_or_else(|| {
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
    match LogicalType::least_upper_bound(std::slice::from_ref(input)) {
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

// ---------------------------------------------------------------------------
// Layout-generic reducers
// ---------------------------------------------------------------------------

struct CountReducer {
    count_nulls: bool,
    count: i64,
}

impl Reducer for CountReducer {
    fn accumulate_value(&mut self, value: &Value, _ctx: &EvalContext<'_>) -> Result<()> {
        if self.count_nulls || !matches!(value, Value::Null | Value::Undefined) {
            self.count += 1;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Value> {
        Ok(Value::I64(self.count))
    }
}

struct SumReducer {
    int_sum: i128,
    float_sum: f64,
    is_float: bool,
    seen: bool,
}

impl Reducer for SumReducer {
    fn accumulate_value(&mut self, value: &Value, _ctx: &EvalContext<'_>) -> Result<()> {
        if matches!(value, Value::Null | Value::Undefined) {
            return Ok(());
        }
        self.seen = true;
        if let Some(i) = integer(value) {
            if self.is_float {
                self.float_sum += i as f64;
            } else {
                self.int_sum += i;
            }
        } else if let Some(f) = number(value) {
            if !self.is_float {
                self.float_sum = self.int_sum as f64;
                self.is_float = true;
            }
            self.float_sum += f;
        } else {
            return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "SUM requires numeric input"));
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Value> {
        if !self.seen {
            return Ok(Value::Null);
        }
        if self.is_float {
            Ok(Value::F64(self.float_sum))
        } else {
            i64::try_from(self.int_sum)
                .map(Value::I64)
                .map_err(|_| Anomaly::from_code(OVERFLOW_ERROR, "SUM overflowed i64"))
        }
    }
}

struct StatsReducer {
    kind: StatsKind,
    count: u64,
    mean: f64,
    m2: f64,
}

#[derive(Clone, Copy)]
enum StatsKind {
    Avg,
    VarPop,
    VarSamp,
    StddevPop,
    StddevSamp,
}

impl Reducer for StatsReducer {
    fn accumulate_value(&mut self, value: &Value, _ctx: &EvalContext<'_>) -> Result<()> {
        if matches!(value, Value::Null | Value::Undefined) {
            return Ok(());
        }
        let x = number(value).ok_or_else(|| {
            Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Numeric aggregate requires numeric input")
        })?;
        self.count += 1;
        let delta = x - self.mean;
        self.mean += delta / (self.count as f64);
        let delta2 = x - self.mean;
        self.m2 += delta * delta2;
        Ok(())
    }

    fn finish(&mut self) -> Result<Value> {
        if self.count == 0 {
            return Ok(Value::Null);
        }
        match self.kind {
            StatsKind::Avg => Ok(Value::F64(self.mean)),
            StatsKind::VarPop => Ok(Value::F64(self.m2 / (self.count as f64))),
            StatsKind::StddevPop => Ok(Value::F64((self.m2 / (self.count as f64)).sqrt())),
            StatsKind::VarSamp => {
                if self.count < 2 { Ok(Value::Null) } else { Ok(Value::F64(self.m2 / ((self.count - 1) as f64))) }
            }
            StatsKind::StddevSamp => {
                if self.count < 2 { Ok(Value::Null) } else { Ok(Value::F64((self.m2 / ((self.count - 1) as f64)).sqrt())) }
            }
        }
    }
}

struct MinMaxReducer {
    is_max: bool,
    best: Option<(OwnedOrderKey, Value)>,
}

impl Reducer for MinMaxReducer {
    fn accumulate_value(&mut self, value: &Value, ctx: &EvalContext<'_>) -> Result<()> {
        if matches!(value, Value::Null | Value::Undefined) {
            return Ok(());
        }
        let key = OrderKey::from_value(value, ctx.timezone)?.into_owned();
        let replace = match &self.best {
            None => true,
            Some((current, _)) => {
                let ord = key.cmp(current);
                if self.is_max { ord == Ordering::Greater } else { ord == Ordering::Less }
            }
        };
        if replace {
            self.best = Some((key, value.clone()));
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Value> {
        Ok(self.best.take().map_or(Value::Null, |(_, v)| v))
    }
}

struct BoolReducer {
    is_and: bool,
    acc: Option<bool>,
}

impl Reducer for BoolReducer {
    fn accumulate_value(&mut self, value: &Value, _ctx: &EvalContext<'_>) -> Result<()> {
        if matches!(value, Value::Null | Value::Undefined) {
            return Ok(());
        }
        let Value::Bool(b) = value else {
            return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Boolean aggregate requires boolean input"));
        };
        self.acc = Some(rtdb_value::junction::joins(self.acc, *b, self.is_and));
        Ok(())
    }

    fn finish(&mut self) -> Result<Value> {
        Ok(self.acc.map_or(Value::Null, Value::Bool))
    }
}

struct ListReducer {
    empty_as_null: bool,
    values: Vec<Value>,
}

impl Reducer for ListReducer {
    fn accumulate_value(&mut self, value: &Value, _ctx: &EvalContext<'_>) -> Result<()> {
        self.values.push(value.clone());
        Ok(())
    }

    fn finish(&mut self) -> Result<Value> {
        if self.values.is_empty() && self.empty_as_null {
            Ok(Value::Null)
        } else {
            Ok(Value::list(std::mem::take(&mut self.values)))
        }
    }
}

struct StringAggReducer {
    parts: Vec<String>,
}

impl Reducer for StringAggReducer {
    fn accumulate_value(&mut self, value: &Value, _ctx: &EvalContext<'_>) -> Result<()> {
        if matches!(value, Value::Null | Value::Undefined) {
            return Ok(());
        }
        let Value::Utf8(s) = value else {
            return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "STRING_AGG requires text input"));
        };
        self.parts.push(s.clone());
        Ok(())
    }

    fn finish(&mut self) -> Result<Value> {
        if self.parts.is_empty() {
            Ok(Value::Null)
        } else {
            Ok(Value::Utf8(self.parts.join(",")))
        }
    }
}

/// Returns all built-in aggregate definitions (aliases live in `Nameable`, never in plan variants).
pub fn builtin_aggregates() -> Vec<AggregateDef> {
    vec![
        AggregateDef {
            id: AggregateId::Count,
            names: Nameable::named("count"),
            output_type: count_output,
            new_reducer: |_| Ok(Box::new(CountReducer { count_nulls: false, count: 0 })),
        },
        AggregateDef {
            id: AggregateId::CountStar,
            names: Nameable::SyntaxOnly,
            output_type: count_output,
            new_reducer: |_| Ok(Box::new(CountReducer { count_nulls: true, count: 0 })),
        },
        AggregateDef {
            id: AggregateId::Sum,
            names: Nameable::named("sum"),
            output_type: sum_output,
            new_reducer: |_| Ok(Box::new(SumReducer { int_sum: 0, float_sum: 0.0, is_float: false, seen: false })),
        },
        AggregateDef {
            id: AggregateId::Avg,
            names: Nameable::named("avg"),
            output_type: avg_output,
            new_reducer: |_| Ok(Box::new(StatsReducer { kind: StatsKind::Avg, count: 0, mean: 0.0, m2: 0.0 })),
        },
        AggregateDef {
            id: AggregateId::Min,
            names: Nameable::named("min"),
            output_type: min_max_output,
            new_reducer: |_| Ok(Box::new(MinMaxReducer { is_max: false, best: None })),
        },
        AggregateDef {
            id: AggregateId::Max,
            names: Nameable::named("max"),
            output_type: min_max_output,
            new_reducer: |_| Ok(Box::new(MinMaxReducer { is_max: true, best: None })),
        },
        AggregateDef {
            id: AggregateId::BoolAnd,
            names: Nameable::with_aliases("bool_and", &["every", "all"]),
            output_type: bool_agg_output,
            new_reducer: |_| Ok(Box::new(BoolReducer { is_and: true, acc: None })),
        },
        AggregateDef {
            id: AggregateId::BoolOr,
            names: Nameable::with_aliases("bool_or", &["any"]),
            output_type: bool_agg_output,
            new_reducer: |_| Ok(Box::new(BoolReducer { is_and: false, acc: None })),
        },
        AggregateDef {
            id: AggregateId::ArrayAgg,
            names: Nameable::named("array_agg"),
            output_type: array_agg_output,
            new_reducer: |_| Ok(Box::new(ListReducer { empty_as_null: true, values: Vec::new() })),
        },
        AggregateDef {
            id: AggregateId::VecAgg,
            names: Nameable::named("vec_agg"),
            output_type: vec_agg_output,
            new_reducer: |_| Ok(Box::new(ListReducer { empty_as_null: false, values: Vec::new() })),
        },
        AggregateDef {
            id: AggregateId::StringAgg,
            names: Nameable::named("string_agg"),
            output_type: string_agg_output,
            new_reducer: |_| Ok(Box::new(StringAggReducer { parts: Vec::new() })),
        },
        AggregateDef {
            id: AggregateId::VarPop,
            names: Nameable::named("var_pop"),
            output_type: avg_or_stat_output,
            new_reducer: |_| Ok(Box::new(StatsReducer { kind: StatsKind::VarPop, count: 0, mean: 0.0, m2: 0.0 })),
        },
        AggregateDef {
            id: AggregateId::VarSamp,
            names: Nameable::with_aliases("var_samp", &["variance"]),
            output_type: avg_or_stat_output,
            new_reducer: |_| Ok(Box::new(StatsReducer { kind: StatsKind::VarSamp, count: 0, mean: 0.0, m2: 0.0 })),
        },
        AggregateDef {
            id: AggregateId::StddevPop,
            names: Nameable::named("stddev_pop"),
            output_type: avg_or_stat_output,
            new_reducer: |_| Ok(Box::new(StatsReducer { kind: StatsKind::StddevPop, count: 0, mean: 0.0, m2: 0.0 })),
        },
        AggregateDef {
            id: AggregateId::StddevSamp,
            names: Nameable::with_aliases("stddev_samp", &["stddev"]),
            output_type: avg_or_stat_output,
            new_reducer: |_| Ok(Box::new(StatsReducer { kind: StatsKind::StddevSamp, count: 0, mean: 0.0, m2: 0.0 })),
        },
        AggregateDef {
            id: AggregateId::PercentileCont,
            names: Nameable::named("percentile_cont"),
            output_type: avg_or_stat_output,
            new_reducer: |_| Ok(Box::new(ListReducer { empty_as_null: true, values: Vec::new() })),
        },
        AggregateDef {
            id: AggregateId::PercentileDisc,
            names: Nameable::named("percentile_disc"),
            output_type: percentile_disc_output,
            new_reducer: |_| Ok(Box::new(ListReducer { empty_as_null: true, values: Vec::new() })),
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
