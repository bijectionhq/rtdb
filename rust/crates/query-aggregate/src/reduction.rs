use std::{cmp::Ordering, sync::Arc};

use arrow_array::{cast::AsArray, types::*};
use arrow_schema::DataType;
use rtdb_columnar::ArrowCell;
use rtdb_plan::{AggregateExpr, AggregateFunction, PercentileKind};
use rtdb_plan::{EmissionMode, OwnedRow};
use rtdb_value::{logical::{LogicalType, ScalarType, TimeUnit}, error::Result, value::Value};

/// Scalar evaluation used when a reducer cannot operate directly on an Arrow cell.
pub trait ScalarEvaluation {
    fn cast(value: &Value, output: &LogicalType, timezone: &str) -> Result<Value>;
    fn compare(left: &Value, right: &Value, timezone: &str) -> Result<Ordering>;
    fn decimal_sum(
        previous: Option<&rtdb_value::decimal_text::DecimalValue>, input: Option<&rtdb_value::decimal_text::DecimalValue>,
        precision: i32, scale: i32, bit_width: u16,
    ) -> Result<rtdb_value::decimal_text::DecimalValue>;
    fn decimal_text(value: &rtdb_value::decimal_text::DecimalValue) -> String;
    fn decimal_to_f64(value: &rtdb_value::decimal_text::DecimalValue) -> f64;
}

pub struct AggregateTypes { input: LogicalType, declared_output: LogicalType, output: LogicalType }

impl AggregateTypes {
    pub fn derive(expression: &AggregateExpr, input: LogicalType, global: bool, mode: EmissionMode) -> Result<Self> {
        use AggregateFunction as A;
        use LogicalType as T;
        use ScalarType as S;
        let declared_input = match mode {
            EmissionMode::ArrowFields => input.clone(),
            EmissionMode::Execution => expression.argument.as_ref().map_or(T::Nothing, rtdb_plan::Expr::data_type),
        };
        let promoted = || T::least_upper_bound(std::slice::from_ref(&declared_input))
            .ok_or_else(|| rtdb_value::error::Anomaly::incorrect("xtdb.group-by/incomparable-aggregate-types", format!("Cannot compute {:?} over {declared_input:?}", expression.function)));
        let output = match expression.function.canonical() {
            A::Count | A::CountStar => T::Scalar(S::I64),
            A::VariancePopulation | A::VarianceSample | A::StddevPopulation | A::StddevSample => T::Scalar(S::F64).maybe(),
            A::Every | A::Any => T::Scalar(S::Bool).maybe(),
            A::Percentile { kind: PercentileKind::Continuous, .. } => T::Scalar(S::F64).maybe(),
            A::Percentile { kind: PercentileKind::Discrete, .. } => declared_input.clone().maybe(),
            A::ArrayAgg | A::VecAgg => {
                let list = T::list(declared_input.join(&input));
                if (global && expression.function.canonical() == A::ArrayAgg) || (matches!(mode, EmissionMode::Execution) && expression.filter.is_some()) {
                    list.maybe()
                } else { list }
            }
            A::Sum => promoted()?.maybe(),
            A::Average => match promoted()? {
                ty @ T::Scalar(S::Duration(_)) => ty.maybe(),
                T::Nothing | T::Null | T::Scalar(S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 | S::F16 | S::F32 | S::F64 | S::Decimal { .. }) => T::Scalar(S::F64).maybe(),
                _ => return Err(invalid("invalid-aggregate-type", "AVG requires numeric or duration input")),
            },
            A::Alias(_) | A::Named(_) => unreachable!(),
            A::Min | A::Max => match T::least_upper_bound(std::slice::from_ref(&declared_input)) {
                None => {
                    let form = declared_input.type_form()?;
                    let data = rtdb_format::diagnostics::vector_type_data(&form)?;
                    return Err(rtdb_value::error::Anomaly::incorrect("xtdb.group-by/incomparable-min-max-types", format!("Incomparable types in min/max aggregate: #xt/type {form}"))
                        .with_context("from-type", data));
                }
                Some(ty @ (T::Nothing | T::Null | T::Scalar(S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 | S::F16 | S::F32 | S::F64 | S::Decimal { .. }
                    | S::Duration(_) | S::DateDay | S::DateMilli | S::Timestamp { .. } | S::Time { .. } | S::Utf8 | S::Binary | S::Keyword | S::Uri))) => ty.maybe(),
                Some(ty) => {
                    let code = "xtdb.group-by/unsupported-min-max-type";
                    let Ok(form) = ty.type_form() else {
                        return Err(rtdb_value::error::Anomaly::unsupported(code, format!("Unsupported type in min/max aggregate: {ty:?}")));
                    };
                    let data = rtdb_format::diagnostics::column_type_data(&form)?;
                    return Err(rtdb_value::error::Anomaly::unsupported(code, format!("Unsupported type in min/max aggregate: {form}"))
                        .with_context("unsupported-type", data));
                }
            },
        };
        Ok(Self { input, output: mode.field_type(&output), declared_output: output })
    }
    pub fn input(&self) -> &LogicalType { &self.input }
    pub fn output_type(&self) -> &LogicalType { &self.output }
}

#[derive(Clone, Copy)]
pub enum NumericCell {
    Integer(i64),
    Float32(f32),
    Float64(f64),
}

impl NumericCell {
    pub fn read_decimal_f32(cell: ArrowCell<'_>) -> Result<Self> {
        use std::io::Write;

        let (parameters, mut coefficient) = cell.decimal_coefficient()?.ok_or_else(sum_state)?;
        let start = coefficient.len() - usize::from(parameters.bit_width / 8);
        let sign = if coefficient[start] & 0x80 == 0 { 0 } else { 0xff };
        coefficient[..start].fill(sign);
        // The spelling fits 77 coefficient digits, punctuation, and a signed scale exponent.
        const TEXT_CAPACITY: usize = 96;
        let mut text = [0; TEXT_CAPACITY];
        let mut tail = text.as_mut_slice();
        write!(tail, "{}", rtdb_java_date::jvm_number::decimal_coefficient_display(coefficient, parameters.scale))
            .map_err(|_| sum_state())?;
        let len = TEXT_CAPACITY - tail.len();
        let decimal = std::str::from_utf8(&text[..len]).map_err(|_| sum_state())?;
        Ok(Self::Float32(decimal.parse().map_err(|_| sum_state())?))
    }

    pub fn read_number_arrow(cell: ArrowCell<'_>) -> Result<Self> {
        if cell.field.data_type().is_decimal() {
            return Ok(Self::Float64(rtdb_columnar::decimal_cell_as_f64(cell.field, cell.array, cell.row)?));
        }
        Self::read_arrow(cell)
    }

    pub fn read_arrow(cell: ArrowCell<'_>) -> Result<Self> {
        Ok(match cell.field.data_type() {
            DataType::Float32 => Self::Float32(cell.array.as_primitive::<Float32Type>().value(cell.row)),
            DataType::Float64 => Self::Float64(cell.array.as_primitive::<Float64Type>().value(cell.row)),
            _ => Self::Integer(cell.signed_integer().ok_or_else(sum_state)?),
        })
    }

    pub fn as_f32(self) -> f32 {
        match self {
            Self::Integer(value) => value as f32,
            Self::Float32(value) => value,
            Self::Float64(value) => value as f32,
        }
    }

    pub fn as_f64(self) -> f64 {
        match self {
            Self::Integer(value) => value as f64,
            Self::Float32(value) => f64::from(value),
            Self::Float64(value) => value,
        }
    }

    pub fn ordered_compare(self, other: Self) -> Ordering {
        match (self, other) {
            (Self::Integer(left), Self::Integer(right)) => left.cmp(&right),
            (left, right) => rtdb_value::value::float_order(left.as_f64(), right.as_f64()),
        }
    }
}

#[derive(Default)]
pub enum ScalarState {
    #[default]
    Empty,
    I8(i8),
    I16(i16),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    Duration(i64, TimeUnit),
    Decimal128([u8; 16]),
    TemporalExtremum(i64),
    Boolean(bool),
    Retained(OwnedRow),
}

impl ScalarState {
    pub fn retained(&self) -> Option<&Value> {
        match self {
            Self::Retained(row) => Some(&row.values[0]),
            _ => None,
        }
    }
}

#[derive(Default)]
pub struct ScalarAccumulator { pub count: i64, pub accumulator: ScalarState, pub squares: Option<f64> }
impl ScalarAccumulator {
    pub fn add_decimal128(&mut self, coefficient: i128) -> Result<()> {
        let sum = match self.accumulator {
            ScalarState::Empty => coefficient,
            ScalarState::Decimal128(sum) => i128::from_ne_bytes(sum).checked_add(coefficient).ok_or_else(|| {
                rtdb_value::error::Anomaly::incorrect("xtdb.expression/overflow-error", "data exception - overflow error")
            })?,
            _ => return Err(sum_state()),
        };
        self.accumulator = ScalarState::Decimal128(sum.to_ne_bytes());
        Ok(())
    }

    pub fn decimal_extremum(&mut self, coefficient: i128, minimum: bool) -> Result<()> {
        match self.accumulator {
            ScalarState::Empty => (),
            ScalarState::Decimal128(previous) => {
                if coefficient.cmp(&i128::from_ne_bytes(previous)) != if minimum { Ordering::Less } else { Ordering::Greater } {
                    return Ok(());
                }
            }
            _ => return Err(invalid("aggregate-state", "Expected a Decimal128 extremum")),
        }
        self.accumulator = ScalarState::Decimal128(coefficient.to_ne_bytes());
        Ok(())
    }

    pub fn byte_extremum(&mut self, bytes: &[u8], minimum: bool, memory: &Arc<rtdb_budget::memory::MemoryBudget>, winner: impl FnOnce() -> Value) -> Result<()> {
        if let Some(previous) = self.accumulator.retained() {
            let previous = match previous {
                Value::Utf8(text) | Value::Uri(text) => text.as_bytes(),
                Value::Binary(bytes) => bytes,
                Value::Keyword(keyword) => keyword.as_str().as_bytes(),
                _ => return Err(invalid("aggregate-state", "Expected a text, binary, keyword or URI extremum")),
            };
            if bytes.cmp(previous) != if minimum { Ordering::Less } else { Ordering::Greater } {
                return Ok(());
            }
        }
        let charge = bytes.len().checked_add(size_of::<Value>() + 256)
            .ok_or_else(|| invalid("aggregate-size", "Byte aggregate state exceeds addressable memory"))?;
        let reservation = memory.reserve(charge)?;
        self.accumulator = ScalarState::Retained(OwnedRow::with_reservation(vec![winner()], reservation)?);
        Ok(())
    }

    pub fn temporal_extremum(&mut self, value: i64, minimum: bool) -> Result<()> {
        match self.accumulator {
            ScalarState::Empty => self.accumulator = ScalarState::TemporalExtremum(value),
            ScalarState::TemporalExtremum(ref mut previous) => {
                if value.cmp(previous) == if minimum { Ordering::Less } else { Ordering::Greater } {
                    *previous = value;
                }
            }
            _ => return Err(invalid("aggregate-state", "Expected a temporal extremum")),
        }
        Ok(())
    }

    pub fn date_extremum(&mut self, ticks: i64, millis: bool, minimum: bool) {
        if self.date_wins(date_days(ticks, millis), millis, minimum) {
            self.accumulator = ScalarState::TemporalExtremum(ticks);
        }
    }

    pub fn date_wins(&self, days: i64, millis: bool, minimum: bool) -> bool {
        let previous = match &self.accumulator {
            ScalarState::TemporalExtremum(ticks) => Some(date_days(*ticks, millis)),
            state => state.retained().and_then(Value::date_days),
        };
        previous.is_none_or(|previous| days.cmp(&previous) == if minimum { Ordering::Less } else { Ordering::Greater })
    }

    pub fn add_duration(&mut self, value: i64, input: TimeUnit, output: TimeUnit) -> Result<()> {
        if input > output { return Err(sum_state()); }
        let value = value.wrapping_mul(output.units_per_second() / input.units_per_second());
        let sum = match self.accumulator {
            ScalarState::Empty => value,
            ScalarState::Duration(previous, unit) if unit == output => previous.wrapping_add(value),
            _ => return Err(sum_state()),
        };
        self.accumulator = ScalarState::Duration(sum, output);
        Ok(())
    }

    pub fn reduce_boolean(&mut self, value: Option<bool>, every: bool) -> Result<()> {
        match &mut self.accumulator {
            ScalarState::Empty => {
                let value = value.ok_or_else(|| rtdb_value::error::Anomaly::unsupported("rtdb.query/boolean-setter", "Reference boolean accumulator does not implement this value setter"))?;
                self.accumulator = ScalarState::Boolean(value);
            }
            ScalarState::Boolean(previous) => {
                let value = value.unwrap_or(true);
                *previous = if every { *previous && value } else { *previous || value };
            }
            _ => return Err(invalid("aggregate-state", "Expected a Boolean reduction")),
        }
        Ok(())
    }

    pub fn add_numeric(&mut self, value: NumericCell, output: &LogicalType) -> Result<()> {
        use ScalarState as S;
        self.accumulator = match (output, &mut self.accumulator, value) {
            (LogicalType::Scalar(ScalarType::I32), S::I32(sum), NumericCell::Integer(value)) => {
                *sum = sum.wrapping_add(value as i32);
                return Ok(());
            }
            (LogicalType::Scalar(ScalarType::I64), S::I64(sum), NumericCell::Integer(value)) => {
                *sum = sum.wrapping_add(value);
                return Ok(());
            }
            (LogicalType::Scalar(ScalarType::F32), S::F32(sum), value) => {
                *sum += value.as_f32();
                return Ok(());
            }
            (LogicalType::Scalar(ScalarType::F64), S::F64(sum), value) => {
                *sum += value.as_f64();
                return Ok(());
            }
            (LogicalType::Scalar(ScalarType::I32), S::Empty, NumericCell::Integer(value)) => S::I32(value as i32),
            (LogicalType::Scalar(ScalarType::I64), S::Empty, NumericCell::Integer(value)) => S::I64(value),
            (LogicalType::Scalar(ScalarType::F32), S::Empty, value) => S::F32(value.as_f32()),
            (LogicalType::Scalar(ScalarType::F64), S::Empty, value) => S::F64(value.as_f64()),
            _ => return Err(sum_state()),
        };
        Ok(())
    }

    pub fn numeric_extremum(&mut self, value: NumericCell, output: &LogicalType, minimum: bool) -> Result<()> {
        use ScalarState as S;
        let previous = match self.accumulator {
            S::Empty => None,
            S::I8(value) => Some(NumericCell::Integer(i64::from(value))),
            S::I16(value) => Some(NumericCell::Integer(i64::from(value))),
            S::I32(value) => Some(NumericCell::Integer(i64::from(value))),
            S::I64(value) => Some(NumericCell::Integer(value)),
            S::F32(value) => Some(NumericCell::Float32(value)),
            S::F64(value) => Some(NumericCell::Float64(value)),
            _ => return Err(invalid("aggregate-state", "Expected a numeric extremum")),
        };
        if let Some(previous) = previous {
            if value.ordered_compare(previous) != if minimum { Ordering::Less } else { Ordering::Greater } {
                return Ok(());
            }
        }
        self.accumulator = match (without_nullability(output), value) {
            (LogicalType::Scalar(ScalarType::I8), NumericCell::Integer(value)) => S::I8(value as i8),
            (LogicalType::Scalar(ScalarType::I16), NumericCell::Integer(value)) => S::I16(value as i16),
            (LogicalType::Scalar(ScalarType::I32), NumericCell::Integer(value)) => S::I32(value as i32),
            (LogicalType::Scalar(ScalarType::I64), NumericCell::Integer(value)) => S::I64(value),
            (LogicalType::Scalar(ScalarType::F32), NumericCell::Float32(value)) => S::F32(value),
            (LogicalType::Scalar(ScalarType::F64), NumericCell::Float64(value)) => S::F64(value),
            _ => return Err(invalid("aggregate-state", "Numeric extremum does not match its output vector")),
        };
        Ok(())
    }

    pub fn scalar_extremum<S: ScalarEvaluation>(&mut self, value: &Value, output: &LogicalType, minimum: bool, timezone: &str, memory: &Arc<rtdb_budget::memory::MemoryBudget>, state: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        if matches!(value, Value::Null | Value::Undefined) { return Ok(()); }
        let _value = memory.reserve(value.retained_bytes()?)?;
        let value = S::cast(value, output, timezone)?;
        let numeric = match value {
            Value::I8(value) => Some(NumericCell::Integer(i64::from(value))),
            Value::I16(value) => Some(NumericCell::Integer(i64::from(value))),
            Value::I32(value) => Some(NumericCell::Integer(i64::from(value))),
            Value::I64(value) => Some(NumericCell::Integer(value)),
            Value::F32(value) => Some(NumericCell::Float32(value)),
            Value::F64(value) => Some(NumericCell::Float64(value)),
            _ => None,
        };
        if let Some(value) = numeric {
            return self.numeric_extremum(value, output, minimum);
        }
        match &value {
            Value::DateDay(ticks) => return Ok(self.date_extremum(i64::from(*ticks), false, minimum)),
            Value::DateMilli(ticks) => return Ok(self.date_extremum(*ticks, true, minimum)),
            Value::Date(date) => {
                let millis = date.unit() == rtdb_value::calendar::DateUnit::Millisecond;
                if self.date_wins(date.date().epoch_day(), millis, minimum) {
                    self.accumulator = ScalarState::Retained(OwnedRow::new(vec![value], state)?);
                }
                return Ok(());
            }
            _ => {}
        }
        if let Value::Timestamp { value, .. } | Value::Time { value, .. } | Value::Duration { value, .. } = value {
            return self.temporal_extremum(value, minimum);
        }
        let compact;
        let _compact_charge;
        let previous = if let Value::Decimal(value) = &value
            && let Some((precision, scale, 128)) = decimal_type(output)
        {
            if !matches!(self.accumulator, ScalarState::Retained(_))
                && let Ok(bytes) = value.unscaled.as_slice().try_into()
            {
                return self.decimal_extremum(i128::from_be_bytes(bytes), minimum);
            }
            if let ScalarState::Decimal128(bytes) = self.accumulator {
                _compact_charge = memory.reserve(16)?;
                compact = Value::Decimal(decimal128_value(i128::from_ne_bytes(bytes), precision, scale)?);
                Some(&compact)
            } else {
                self.accumulator.retained()
            }
        } else {
            self.accumulator.retained()
        };
        if let Some(previous) = previous {
            let order = match (&value, previous) {
                (Value::Uri(left), Value::Uri(right)) => left.as_bytes().cmp(right.as_bytes()),
                _ => S::compare(&value, previous, timezone)?,
            };
            if order != if minimum { Ordering::Less } else { Ordering::Greater } { return Ok(()); }
        }
        self.accumulator = ScalarState::Retained(OwnedRow::new(vec![value], state)?);
        Ok(())
    }
    pub fn average_double(&self) -> Option<f64> {
        if self.count == 0 { return None; }
        match self.accumulator {
            ScalarState::F64(sum) => Some(sum / self.count as f64),
            _ => None,
        }
    }

    pub fn variance_double(&self, function: &AggregateFunction) -> Option<f64> {
        use AggregateFunction as A;
        let sample = matches!(function, A::VarianceSample | A::StddevSample);
        let ScalarState::F64(sum) = self.accumulator else { return None; };
        if self.count < if sample { 2 } else { 1 } { return None; }
        let variance = (self.squares? - sum * sum / self.count as f64) / (self.count - i64::from(sample)) as f64;
        Some(if matches!(function, A::StddevPopulation | A::StddevSample) { variance.sqrt() } else { variance })
    }

    pub fn finish(&self,aggregate: &AggregateExpr,ty: &LogicalType,output: &rtdb_budget::allocation::AllocationScope) -> Result<Value> {
        use AggregateFunction as A;
        if let Some(value) = self.accumulator.retained() { output.reserve(value.retained_bytes()?)?; }
        let value = match &aggregate.function {
            A::Average if self.count == 0 => Value::Null,
            A::Average => match self.accumulator {
                ScalarState::Duration(value, unit) => Value::Duration { value: value.wrapping_div(self.count), unit },
                _ => self.average_double().map_or(Value::Null, Value::F64),
            },
            A::VariancePopulation | A::VarianceSample | A::StddevPopulation | A::StddevSample =>
                self.variance_double(&aggregate.function).map_or(Value::Null, Value::F64),
            _ => match &self.accumulator {
                ScalarState::Empty => Value::Null,
                ScalarState::I8(value) => Value::I8(*value),
                ScalarState::I16(value) => Value::I16(*value),
                ScalarState::I32(sum) => Value::I32(*sum),
                ScalarState::I64(sum) => Value::I64(*sum),
                ScalarState::F32(sum) => Value::F32(*sum),
                ScalarState::F64(sum) => Value::F64(*sum),
                ScalarState::Duration(value, unit) => Value::Duration { value: *value, unit: *unit },
                ScalarState::TemporalExtremum(value) => match without_nullability(ty) {
                    LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) => {
                        if let Some(zone) = timezone { output.reserve(zone.len())?; }
                        Value::Timestamp { value: *value, unit: *unit, timezone: timezone.clone() }
                    }
                    LogicalType::Scalar(ScalarType::Time { unit, bit_width }) => Value::Time { value: *value, unit: *unit, bit_width: *bit_width },
                    LogicalType::Scalar(ScalarType::Duration(unit)) => Value::Duration { value: *value, unit: *unit },
                    LogicalType::Scalar(ScalarType::DateDay) => Value::DateDay(*value as i32),
                    LogicalType::Scalar(ScalarType::DateMilli) => Value::DateMilli(*value),
                    _ => return Err(invalid("aggregate-state", "Expected a temporal extremum output type")),
                },
                ScalarState::Boolean(value) => Value::Bool(*value),
                ScalarState::Decimal128(coefficient) => {
                    let Some((precision, scale, 128)) = decimal_type(ty) else { return Err(sum_state()); };
                    output.reserve(16)?;
                    Value::Decimal(decimal128_value(i128::from_ne_bytes(*coefficient), precision, scale)?)
                }
                ScalarState::Retained(row) => row.values[0].clone(),
            },
        };
        Ok(value)
    }
}

fn date_days(ticks: i64, millis: bool) -> i64 {
    if millis { ticks.div_euclid(rtdb_value::calendar::MILLIS_PER_DAY) } else { ticks }
}

pub fn percentile_ranks(kind: PercentileKind, fraction: f64, count: i32) -> Result<(i32, i32, f64)> {
    if count == 1 { return Ok((0, 0, 0.0)); }
    if kind == PercentileKind::Discrete {
        let rank = if fraction <= 0.0 { 0 } else if fraction >= 1.0 { count - 1 } else { ((fraction * f64::from(count)).ceil() as i32 - 1).max(0) };
        return Ok((rank, rank, 0.0));
    }
    let rank = fraction * f64::from(count - 1);
    let low = rank.floor();
    let high = rank.ceil();
    if low < 0.0 || high >= f64::from(count) {
        return Err(rtdb_value::error::Anomaly::fault("rtdb.query/percentile-rank", "Continuous percentile rank lies outside the sorted input"));
    }
    Ok((low as i32, high as i32, rank - low))
}

pub fn decimal_type(logical: &LogicalType) -> Option<(i32, i32, u16)> {
    match logical {
        LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) => Some((*precision, *scale, *bit_width)),
        LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } => decimal_type(inner),
        _ => None,
    }
}
fn decimal_value(value: &Value) -> Result<&rtdb_value::decimal_text::DecimalValue> {
    if let Value::Decimal(value) = value { Ok(value) } else { Err(invalid("decimal-sum", "Reference decimal SUM accepts decimal input vectors")) }
}
pub fn decimal128_value(coefficient: i128, precision: i32, scale: i32) -> Result<rtdb_value::decimal_text::DecimalValue> {
    rtdb_value::decimal_text::DecimalValue::new(coefficient.to_be_bytes().to_vec(), precision, scale, 128)
}
pub fn validate_aggregate_input(aggregate: &AggregateExpr, types: &AggregateTypes) -> Result<()> {
    if matches!(aggregate.function, AggregateFunction::Min | AggregateFunction::Max)
        && types.declared_output.legs().iter().any(|leg| matches!(leg, LogicalType::Scalar(ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64 | ScalarType::F16))) {
        return Err(rtdb_value::error::Anomaly::unsupported("rtdb.query/min-max-setter", "Reference MIN/MAX does not implement the output vector setter"));
    }
    if matches!(aggregate.function,AggregateFunction::Every | AggregateFunction::Any) { validate_boolean_factory(&types.input)?; }
    Ok(())
}

fn validate_boolean_factory(input: &LogicalType) -> Result<()> {
    use LogicalType as T;
    use ScalarType as S;
    match input {
        T::Nothing | T::Null | T::Scalar(S::Bool | S::I32 | S::I64 | S::U32 | S::U64 | S::F32 | S::F64 | S::Duration(_) | S::Timestamp { .. } | S::DateDay | S::DateMilli) => Ok(()),
        T::Maybe(inner) | T::RunEndEncoded { value: inner,.. } => validate_boolean_factory(inner),
        T::Union(legs) => { for leg in legs { validate_boolean_factory(leg)?; }Ok(()) }
        _ => Err(rtdb_value::error::Anomaly::unsupported("rtdb.query/boolean-setter","Reference reducing aggregate has no setter for this emitted type")),
    }
}

pub struct SumFactory<'a> { input: &'a LogicalType, output: &'a LogicalType }
impl<'a> SumFactory<'a> {
    pub fn input(&self) -> &LogicalType { self.input }
    pub fn output(&self) -> &LogicalType { self.output }
    pub fn new(input: &'a LogicalType,output: &'a LogicalType) -> Result<Self> {
        validate_sum_factory(input,without_nullability(output))?;
        Ok(Self { input,output: without_nullability(output) })
    }
    pub fn add<E: ScalarEvaluation>(&self, state: &mut ScalarAccumulator, value: &Value, index: usize, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        use ScalarType as S;
        let null = matches!(value,Value::Null | Value::Undefined);
        if null && matches!(without_nullability(self.input),LogicalType::Scalar(S::Duration(_))) {
            return Err(duration_null(index));
        }
        if null && !matches!((without_nullability(self.input),self.output),
            (LogicalType::Scalar(S::Decimal { .. }),LogicalType::Scalar(S::Decimal { .. }))) { return Ok(()); }
        let next = match self.output {
            LogicalType::Scalar(S::I32 | S::I64) =>
                return state.add_numeric(NumericCell::Integer(signed_integer(value)?), self.output),
            LogicalType::Scalar(S::F32) => {
                return state.add_numeric(NumericCell::Float32(vector_float::<E>(value)?), self.output);
            }
            LogicalType::Scalar(S::F64) => {
                return state.add_numeric(NumericCell::Float64(vector_double::<E>(value)?), self.output);
            }
            LogicalType::Scalar(S::Decimal { precision, scale, bit_width }) => {
                let input = if null { None } else { Some(decimal_value(value)?) };
                if *bit_width == 128 && *scale >= 0 && !matches!(state.accumulator, ScalarState::Retained(_))
                    && let Some(coefficient) = match input {
                        None => Some(0),
                        Some(value) if value.bit_width == 128 && value.scale == *scale =>
                            value.unscaled.as_slice().try_into().ok().map(i128::from_be_bytes),
                        _ => None,
                    }
                {
                    return state.add_decimal128(coefficient);
                }
                let compact;
                let previous = match state.accumulator {
                    ScalarState::Decimal128(coefficient) => {
                        compact = decimal128_value(i128::from_ne_bytes(coefficient), *precision, *scale)?;
                        Some(&compact)
                    }
                    _ => state.accumulator.retained().map(decimal_value).transpose()?,
                };
                Value::Decimal(E::decimal_sum(previous, input, *precision, *scale, *bit_width)?)
            }
            LogicalType::Scalar(S::Duration(output)) => match value {
                Value::Duration { value, unit } => return state.add_duration(*value, *unit, *output),
                _ => return Err(sum_state()),
            },
            _ => return Err(sum_state()),
        };
        match &mut state.accumulator {
            ScalarState::Retained(row) if row.values[0].retained_bytes()? == next.retained_bytes()? => row.values[0] = next,
            accumulator => *accumulator = ScalarState::Retained(OwnedRow::new(vec![next], memory)?),
        }
        Ok(())
    }
}

pub fn without_nullability(logical: &LogicalType) -> &LogicalType {
    if let LogicalType::Maybe(inner) = logical { without_nullability(inner) } else { logical }
}

fn validate_sum_factory(input: &LogicalType,output: &LogicalType) -> Result<()> {
    use LogicalType as T;
    use ScalarType as S;
    match input {
        T::Maybe(inner) => return validate_sum_factory(inner,output),
        T::Union(legs) => { for leg in legs { validate_sum_factory(leg,output)?; }return Ok(()); }
        T::Nothing | T::Null if !matches!(output,T::Union(_) | T::RunEndEncoded { .. }) => return Ok(()),
        T::Scalar(S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64) => match output {
            T::Scalar(S::I8 | S::I16) => return Err(rtdb_value::error::Anomaly::unsupported("rtdb.query/small-integer-sum","Reference SUM does not implement byte or short accumulators")),
            T::Scalar(S::I32 | S::I64 | S::F32 | S::F64) => return Ok(()),
            _ => (),
        },
        T::Scalar(S::F32 | S::F64) if matches!(output,T::Scalar(S::F32 | S::F64)) => return Ok(()),
        T::Scalar(S::Decimal { .. }) if matches!(output,T::Scalar(S::F32 | S::F64 | S::Decimal { .. })) => return Ok(()),
        T::Scalar(S::Duration(input)) if matches!(output,T::Scalar(S::Duration(output)) if input <= output) => return Ok(()),
        _ => (),
    }
    let code = if decimal_type(output).is_some() { "rtdb.query/decimal-sum-input" } else { "rtdb.query/sum-input" };
    Err(rtdb_value::error::Anomaly::unsupported(code,"Reference vector does not implement SUM into this output vector"))
}

fn signed_integer(value: &Value) -> Result<i64> {
    Ok(match value {
        Value::I8(value) => i64::from(*value),Value::I16(value) => i64::from(*value),Value::I32(value) => i64::from(*value),Value::I64(value) => *value,
        Value::U8(value) => i64::from(*value as i8),Value::U16(value) => i64::from(*value as i16),Value::U32(value) => i64::from(*value as i32),Value::U64(value) => *value as i64,
        _ => return Err(sum_state()),
    })
}
pub fn vector_float<E: ScalarEvaluation>(value: &Value) -> Result<f32> {
    match value {
        Value::F32(value) => Ok(*value),Value::F64(value) => Ok(*value as f32),
        Value::Decimal(value) => E::decimal_text(value).parse().map_err(|_|sum_state()),
        _ => Ok(signed_integer(value)? as f32),
    }
}
pub fn vector_double<E: ScalarEvaluation>(value: &Value) -> Result<f64> {
    match value {
        Value::F32(value) => Ok(f64::from(*value)),Value::F64(value) => Ok(*value),Value::Decimal(value) => Ok(E::decimal_to_f64(value)),
        _ => Ok(signed_integer(value)? as f64),
    }
}
pub fn sum_state() -> rtdb_value::error::Anomaly { invalid("aggregate-state","SUM cell does not match its admitted vector factory") }

pub fn duration_null(index: usize) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::fault("xtdb.error/unknown", format!("null at index {index}"))
}

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}
