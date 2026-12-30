use super::invalid;
use std::sync::Arc;

use num_bigint::BigInt;
use num_rational::Ratio;
use num_traits::ToPrimitive;
use rtdb_plan::{AggregateExpr, AggregateFunction, PercentileKind};
use rtdb_plan::EmissionMode;
use {
    rtdb_storage_encoding::{exact_sum::{CoefficientSum, LinearSum, Total}, percentile},
    rtdb_storage_encoding::{decimal_float::decimal_bytes_to_f64, decimal_text::decimal_text, uri::UriParts, logical::{LogicalType, ScalarType, TimeUnit}, order::compare_extremum_values, value::Value, zone::ZoneId},
    rtdb_scalar::{division, extremum::replaces, sum_total},
    rtdb_value::{error::Result, errors::OVERFLOW_ERROR, scalar_order},
    rtdb_lang::junction,
};

use super::aggregate_types::{IntegerResult, integer_result};
use super::reduction_step::{
    self, FractionChargeAction, NumericOutTag, SumFactoryVerdict, SumInputClass, SumOutputClass,
};
use super::variance_places;

pub struct AggregateTypes { input: LogicalType, declared_output: LogicalType, output: LogicalType }

/// Types one aggregate through its single `AggregateDef` (`rtdb_lang::aggregate::output_type_for`).
/// `ArrowFields` mode types the runtime input; `Execution` mode types the plan's declared argument,
/// except that list and spatial aggregates check the join of both, and only `Execution` counts a filter.
pub(crate) fn aggregate_types(expression: &AggregateExpr, input: LogicalType, global: bool, mode: EmissionMode) -> Result<AggregateTypes> {
    let declared = match mode {
        EmissionMode::ArrowFields => input.clone(),
        EmissionMode::Execution => expression.argument.as_ref().map_or(LogicalType::Nothing, rtdb_plan::Expr::data_type),
    };
    let typed = match expression.function {
        AggregateFunction::ArrayAgg | AggregateFunction::VecAgg
        | AggregateFunction::StExtent | AggregateFunction::StCollect | AggregateFunction::StUnion | AggregateFunction::StMakeLine => declared.join(&input),
        _ => declared,
    };
    let filtered = reduction_step::is_filtered_execution(
        matches!(mode, EmissionMode::Execution), expression.filter.is_some(),
    );
    let output = rtdb_lang::aggregate::output_type_for(expression.function.id(), &typed, !global, filtered)?;
    let output = if matches!(expression.function, AggregateFunction::Sum | AggregateFunction::SqlSum) { with_digits(output, &expression.field.data_type) } else { output };
    Ok(AggregateTypes { input, output: mode.field_type(&output), declared_output: output })
}

/// The type of a decimal SUM with the digits that its field in the plan declares. Scale and width follow the input.
fn with_digits(output: LogicalType, declared: &LogicalType) -> LogicalType {
    match (decimal_type(&output), decimal_type(declared)) {
        (Some((_, scale, bit_width)), Some((precision, places, width)))
            if reduction_step::with_digits_matches(scale, bit_width, places, width) =>
            LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }).maybe(),
        _ => output,
    }
}

impl AggregateTypes {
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
    /// A contributor to a DOUBLE sum or a variance: an integer stays exact until the one rounding.
    pub(crate) fn contributor(value: &Value) -> Result<Self> {
        Ok(match value {
            Value::F32(_) | Value::F64(_) | Value::Decimal(_) => Self::Float64(vector_double(value)?),
            _ => Self::Integer(signed_integer(value)?),
        })
    }

    fn decimal_f32(coefficient: [u8; 32], scale: i32) -> Result<Self> {
        use std::io::Write;

        // The spelling fits 77 coefficient digits, punctuation, and a signed scale exponent.
        const TEXT_CAPACITY: usize = 96;
        let mut text = [0; TEXT_CAPACITY];
        let mut tail = text.as_mut_slice();
        write!(tail, "{}", rtdb_storage_encoding::decimal_arrow::decimal_coefficient_display(coefficient, scale))
            .map_err(|_| sum_state())?;
        let len = TEXT_CAPACITY - tail.len();
        let decimal = text.get(..len).and_then(|text| std::str::from_utf8(text).ok()).ok_or_else(sum_state)?;
        Ok(Self::Float32(decimal.parse().map_err(|_| sum_state())?))
    }

    pub fn as_f64(self) -> f64 {
        match self {
            Self::Integer(value) => value as f64,
            Self::Float32(value) => f64::from(value),
            Self::Float64(value) => value,
        }
    }
}

#[derive(Default)]
pub enum ScalarState {
    #[default]
    Empty,
    /// The extremum of integers. A row can hold a number past its planned type, and only the finished one is judged.
    Integer(i64),
    F32(f32),
    F64(f64),
    /// The exact sum of a duration SUM or AVG in its unit. Only the finished value narrows to a duration.
    Duration(CoefficientSum, TimeUnit),
    /// The exact sum of a decimal SUM at the scale of its result. Only the finished total narrows to the result's width.
    DecimalSum(CoefficientSum),
    /// The extremum of decimals of 128 bits.
    Decimal128([u8; 16]),
    TemporalExtremum(i64),
    Boolean(bool),
    Retained(Value, Arc<rtdb_budget::memory::MemoryReservation>),
    /// The exact linear measure of a numeric SUM, AVG or variance. Its
    /// integer part fits the group's reserved state; the reservation charges
    /// the exact floating part once a floating contributor allocates it.
    Linear(LinearSum, Option<Arc<rtdb_budget::memory::MemoryReservation>>),
}

impl ScalarState {
    pub fn retain(value: Value, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<Self> {
        let charge = reduction_step::retained_charge_bytes(value.retained_bytes()?, size_of::<Value>() + 256)
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Aggregate state exceeds addressable memory"))?;
        let reservation = memory.reserve(charge)?;
        Ok(Self::Retained(value, reservation))
    }

    pub fn retained(&self) -> Option<&Value> {
        match self {
            Self::Retained(value, _) => Some(value),
            _ => None,
        }
    }

    pub fn linear(sum: LinearSum, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<Self> {
        let reservation = charge_fraction(&sum, None, memory)?;
        Ok(Self::Linear(sum, reservation))
    }
}

fn charge_fraction(
    sum: &LinearSum, reservation: Option<Arc<rtdb_budget::memory::MemoryReservation>>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Option<Arc<rtdb_budget::memory::MemoryReservation>>> {
    let bytes = sum.retained_bytes();
    match reduction_step::fraction_charge_action(bytes, reservation.is_some()) {
        FractionChargeAction::KeepExisting => Ok(reservation),
        FractionChargeAction::ReserveNew => Ok(Some(memory.reserve(bytes)?)),
    }
}

fn overflow() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

fn narrow_integer_sum(output: &ScalarType, sum: i128) -> Result<Value> {
    match integer_result(output, sum).ok_or_else(sum_state)? {
        IntegerResult::I64(sum) => Ok(Value::I64(sum)),
        IntegerResult::I32(sum) => Ok(Value::I32(sum)),
        IntegerResult::Float { wide: true } => Ok(Value::F64(sum as f64)),
        IntegerResult::Float { wide: false } => Ok(Value::F32(sum as f32)),
        IntegerResult::Overflow => Err(overflow()),
    }
}

/// The SQL narrowing of a finished linear measure: an integer result column
/// reports overflow when the exact sum is out of its range, and a floating
/// one rounds the exact sum once to binary64 (then to binary32 for REAL).
fn linear_value(sum: &LinearSum, output: &LogicalType) -> Result<Value> {
    // The verified once-narrowing (`integer_result`, Lean `Aggregates.sumNarrowed`): a value in range, else overflow.
    match (sum.total(), without_nullability(output)) {
        (Total::Empty, _) => Ok(Value::Null),
        (Total::Integer(sum), LogicalType::Scalar(output)) => narrow_integer_sum(output, sum),
        (Total::Float(sum), LogicalType::Scalar(ScalarType::F64)) => Ok(Value::F64(sum)),
        (Total::Float(sum), LogicalType::Scalar(ScalarType::F32)) => Ok(Value::F32(sum as f32)),
        _ => Err(sum_state()),
    }
}

/// [`linear_value`] under the rule of SQL: an infinity comes only from one among the inputs, and a finite sum outside
/// the range of the floating type is refused.
fn sql_linear_value(sum: &LinearSum, output: &LogicalType) -> Result<Value> {
    let value = linear_value(sum, output)?;
    let infinite = match value {
        Value::F64(value) => value.is_infinite(),
        Value::F32(value) => value.is_infinite(),
        _ => false,
    };
    if super::part_merge::refuses(true, infinite, sum.is_special()) { Err(overflow()) } else { Ok(value) }
}

fn add_square_term(sum: &mut LinearSum, value: NumericCell) -> Result<()> {
    if let NumericCell::Integer(value) = value {
        let square = u128::from(value.unsigned_abs()) * u128::from(value.unsigned_abs());
        if let Some(square) = reduction_step::integer_square_fits_i64(square) {
            sum.add_integer(square, 1);
        } else {
            // Each part is an integer of at most 52 bits times a power of two, so it is a double exactly.
            for part in <[u128; 3]>::from(variance_places::split_square(value.unsigned_abs())) {
                sum.add_float(part as f64, 1);
            }
        }
        return Ok(());
    }
    let value = value.as_f64();
    let square = value * value;
    if reduction_step::float_square_overflows(value.is_finite(), square.is_finite()) { return Err(overflow()); }
    sum.add_float(square, 1);
    if square.is_finite() { sum.add_float(value.mul_add(value, -square), 1); }
    Ok(())
}

/// One aggregate's state. `squares` is the exact sum of squares a variance reads (`ScalarState::Linear`), empty
/// otherwise.
#[derive(Default)]
pub struct ScalarAccumulator { pub count: i64, pub accumulator: ScalarState, pub squares: ScalarState }
impl ScalarAccumulator {
    /// Adds `value * value` to the exact sum of squares, so row order, batching and grouping cannot change it (spec
    /// `sql.allium`, Aggregates). An integer's square enters whole. A double's enters as the rounded product and its
    /// rounding error (`value.mul_add(value, -square)`, exact unless it underflows). The square of an infinity or a NaN
    /// enters alone, and a finite value whose square overflows is refused, as nothing can stand for it in the sum.
    pub fn add_square(&mut self, value: NumericCell, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        let (mut sum, reservation) = match std::mem::take(&mut self.squares) {
            ScalarState::Empty => (LinearSum::default(), None),
            ScalarState::Linear(sum, reservation) => (sum, reservation),
            _ => return Err(sum_state()),
        };
        add_square_term(&mut sum, value)?;
        let reservation = charge_fraction(&sum, reservation, memory)?;
        self.squares = ScalarState::Linear(sum, reservation);
        Ok(())
    }

    /// Adds one coefficient at the scale of the result. No partial sum is refused.
    pub fn add_decimal(&mut self, coefficient: [u64; 4]) -> Result<()> {
        let mut sum = match self.accumulator {
            ScalarState::Empty => CoefficientSum::zero(),
            ScalarState::DecimalSum(sum) => sum,
            _ => return Err(sum_state()),
        };
        sum.add(coefficient);
        self.accumulator = ScalarState::DecimalSum(sum);
        Ok(())
    }

    pub fn decimal_extremum(&mut self, coefficient: i128, minimum: bool) -> Result<()> {
        let order = match self.accumulator {
            ScalarState::Empty => None,
            ScalarState::Decimal128(previous) => Some(coefficient.cmp(&i128::from_ne_bytes(previous)).into()),
            _ => return Err(invalid(super::errors::AGGREGATE_STATE, "Expected a Decimal128 extremum")),
        };
        if replaces(order, minimum) {
            self.accumulator = ScalarState::Decimal128(coefficient.to_ne_bytes());
        }
        Ok(())
    }

    pub fn byte_extremum(&mut self, bytes: &[u8], minimum: bool, memory: &Arc<rtdb_budget::memory::MemoryBudget>, winner: impl FnOnce() -> Value) -> Result<()> {
        let order = match self.accumulator.retained() {
            Some(previous) => {
                let previous = match previous {
                    Value::Utf8(text) => text.as_bytes(),
                    Value::Binary(bytes) => bytes,
                    Value::Keyword(keyword) => keyword.as_str().as_bytes(),
                    _ => return Err(invalid(super::errors::AGGREGATE_STATE, "Expected a text, binary or keyword extremum")),
                };
                Some(bytes.cmp(previous).into())
            }
            None => None,
        };
        if !replaces(order, minimum) {
            return Ok(());
        }
        self.retain_bytes(bytes.len(), memory, winner)
    }

    /// Keeps a URI that comes before (or after) the kept one by [`UriParts::form`], the order of every comparison of URIs.
    /// Only a URI that is kept is copied.
    pub fn uri_extremum(&mut self, text: &str, minimum: bool, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        let parts = UriParts::parse(text)?;
        let order = match self.accumulator.retained() {
            Some(Value::Uri(previous)) => Some(parts.form().cmp(&UriParts::parse(previous)?.form()).into()),
            Some(_) => return Err(invalid(super::errors::AGGREGATE_STATE, "Expected a URI extremum")),
            None => None,
        };
        if !replaces(order, minimum) {
            return Ok(());
        }
        self.retain_bytes(text.len(), memory, || Value::Uri(text.to_owned()))
    }

    fn retain_bytes(&mut self, len: usize, memory: &Arc<rtdb_budget::memory::MemoryBudget>, winner: impl FnOnce() -> Value) -> Result<()> {
        let charge = reduction_step::retained_charge_bytes(len, size_of::<Value>() + 256)
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Byte aggregate state exceeds addressable memory"))?;
        let reservation = memory.reserve(charge)?;
        self.accumulator = ScalarState::Retained(winner(), reservation);
        Ok(())
    }

    pub fn temporal_extremum(&mut self, value: i64, minimum: bool) -> Result<()> {
        let order = match self.accumulator {
            ScalarState::Empty => None,
            ScalarState::TemporalExtremum(previous) => Some(value.cmp(&previous).into()),
            _ => return Err(invalid(super::errors::AGGREGATE_STATE, "Expected a temporal extremum")),
        };
        if replaces(order, minimum) {
            self.accumulator = ScalarState::TemporalExtremum(value);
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
        replaces(previous.map(|previous| days.cmp(&previous).into()), minimum)
    }

    /// Adds one duration to the exact sum, in the output unit. The sum never wraps: a SUM or AVG refuses overflow
    /// only when its finished value leaves the duration range (spec `sql.allium`, Aggregates).
    pub fn add_duration(&mut self, value: i64, input: TimeUnit, output: TimeUnit) -> Result<()> {
        if input > output { return Err(sum_state()); }
        // An i64 times a unit ratio of at most 10^9 fits an i128.
        let value = reduction_step::scale_duration_value(value, output.units_per_second() / input.units_per_second());
        let mut sum = match self.accumulator {
            ScalarState::Empty => CoefficientSum::zero(),
            ScalarState::Duration(previous, unit) if unit == output => previous,
            _ => return Err(sum_state()),
        };
        sum.add_integer(value);
        self.accumulator = ScalarState::Duration(sum, output);
        Ok(())
    }

    /// Folds one boolean into EVERY (`every`) or ANY through the verified step (`rtdb_lang::junction::joins`). NULLs
    /// and non-boolean inputs never reach it: the caller skips the first and refuses the second.
    pub fn reduce_boolean(&mut self, value: bool, every: bool) -> Result<()> {
        let previous = match self.accumulator {
            ScalarState::Empty => None,
            ScalarState::Boolean(previous) => Some(previous),
            _ => return Err(invalid(super::errors::AGGREGATE_STATE, "Expected a Boolean reduction")),
        };
        self.accumulator = ScalarState::Boolean(junction::joins(previous, value, every));
        Ok(())
    }

    /// Folds one numeric contributor into the exact linear measure. Integers
    /// stay exact and floats are never rounded per addition, so row order,
    /// batching and demotion cannot change the answer, and an integer result
    /// narrows once at [`Self::finish`].
    pub fn add_numeric(&mut self, value: NumericCell, output: &LogicalType, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        if !reduction_step::numeric_sum_admitted(numeric_out_tag(output), matches!(value, NumericCell::Integer(_))) {
            return Err(sum_state());
        }
        if matches!(self.accumulator, ScalarState::Empty) {
            self.accumulator = ScalarState::Linear(LinearSum::default(), None);
        }
        let ScalarState::Linear(sum, reservation) = &mut self.accumulator else { return Err(sum_state()) };
        match value {
            NumericCell::Integer(value) => sum.add_integer(value, 1),
            NumericCell::Float32(value) => sum.add_float(f64::from(value), 1),
            NumericCell::Float64(value) => sum.add_float(value, 1),
        }
        *reservation = charge_fraction(sum, reservation.take(), memory)?;
        Ok(())
    }

    fn compare_numeric_extremum(&self, value: NumericCell) -> Result<Option<rtdb_scalar::truth::Order>> {
        use ScalarState as S;
        // A column of integers and floats has one type, and each value is cast to it before: an integer 0 is 0.0 there. The
        // order of floats has -0.0 below 0.0.
        match (&self.accumulator, value) {
            (S::Empty, _) => Ok(None),
            (S::Integer(previous), NumericCell::Integer(value)) => Ok(Some(scalar_order::integers(value.into(), (*previous).into()))),
            (S::F32(previous), NumericCell::Float32(value)) =>
                Ok(Some(scalar_order::floats(f64::from(value).to_bits(), f64::from(*previous).to_bits()))),
            (S::F64(previous), NumericCell::Float64(value)) => Ok(Some(scalar_order::floats(value.to_bits(), previous.to_bits()))),
            _ => Err(invalid(super::errors::AGGREGATE_STATE, "Expected a numeric extremum of the type of its input")),
        }
    }

    pub fn numeric_extremum(&mut self, value: NumericCell, output: &LogicalType, minimum: bool) -> Result<()> {
        use ScalarState as S;
        if !replaces(self.compare_numeric_extremum(value)?, minimum) {
            return Ok(());
        }
        self.accumulator = match (without_nullability(output), value) {
            (output, NumericCell::Integer(value)) if rtdb_lang::is_signed_integer(output) => S::Integer(value),
            (LogicalType::Scalar(ScalarType::F32), NumericCell::Float32(value)) => S::F32(value),
            (LogicalType::Scalar(ScalarType::F64), NumericCell::Float64(value)) => S::F64(value),
            _ => return Err(invalid(super::errors::AGGREGATE_STATE, "Numeric extremum does not match its output vector")),
        };
        Ok(())
    }

    fn try_fast_scalar_extremum(&mut self, value: &Value, output: &LogicalType, minimum: bool) -> Result<bool> {
        if let Value::DateMilli(ticks) = value && rtdb_columnar::plain_scalar(output) == Some(&ScalarType::DateMilli) {
            self.date_extremum(*ticks, true, minimum);
            return Ok(true);
        }
        if rtdb_lang::is_signed_integer(&value.logical_type()) && rtdb_lang::is_signed_integer(without_nullability(output)) {
            self.numeric_extremum(NumericCell::Integer(signed_integer(value)?), output, minimum)?;
            return Ok(true);
        }
        Ok(false)
    }

    pub fn scalar_extremum(&mut self, value: &Value, output: &LogicalType, minimum: bool, timezone: &str, memory: &Arc<rtdb_budget::memory::MemoryBudget>, state: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        if matches!(value, Value::Null | Value::Undefined) { return Ok(()); }
        let _value = memory.reserve(value.retained_bytes()? - size_of::<Value>())?;
        if self.try_fast_scalar_extremum(value, output, minimum)? { return Ok(()); }
        let value = rtdb_lang::cast(value, output, timezone)?;
        if let Some(numeric) = value_as_numeric_cell(&value) {
            return self.numeric_extremum(numeric, output, minimum);
        }
        if self.try_date_or_temporal_extremum(&value, minimum, state)? { return Ok(()); }
        self.decimal_or_retained_extremum(value, output, minimum, timezone, memory, state)
    }

    fn try_date_or_temporal_extremum(&mut self, value: &Value, minimum: bool, state: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<bool> {
        match value {
            Value::DateDay(ticks) => { self.date_extremum(i64::from(*ticks), false, minimum); Ok(true) }
            Value::DateMilli(ticks) => { self.date_extremum(*ticks, true, minimum); Ok(true) }
            Value::Date(date) => {
                let millis = date.unit() == rtdb_storage_encoding::calendar::DateUnit::Millisecond;
                if self.date_wins(date.date().epoch_day(), millis, minimum) {
                    self.accumulator = ScalarState::retain(value.clone(), state)?;
                }
                Ok(true)
            }
            Value::Timestamp { value, .. } | Value::Time { value, .. } | Value::Duration { value, .. } => {
                self.temporal_extremum(*value, minimum)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn decimal_or_retained_extremum(
        &mut self, value: Value, output: &LogicalType, minimum: bool, timezone: &str,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>, state: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<()> {
        let compact;
        let _compact_charge;
        let previous = if let Value::Decimal(dec) = &value && let Some((precision, scale, 128)) = decimal_type(output) {
            if !matches!(self.accumulator, ScalarState::Retained(..)) && let Ok(bytes) = dec.unscaled.as_slice().try_into() {
                return self.decimal_extremum(i128::from_be_bytes(bytes), minimum);
            }
            if let ScalarState::Decimal128(bytes) = self.accumulator {
                _compact_charge = memory.reserve(16)?;
                compact = Value::Decimal(decimal128_value(i128::from_ne_bytes(bytes), precision, scale)?);
                Some(&compact)
            } else { self.accumulator.retained() }
        } else { self.accumulator.retained() };
        let order = previous.map(|prev| compare_extremum_values(&value, prev, ZoneId::parse(timezone)?).map(Into::into)).transpose()?;
        if replaces(order, minimum) { self.accumulator = ScalarState::retain(value, state)?; }
        Ok(())
    }

    pub fn average_double(&self) -> Option<f64> {
        if !reduction_step::average_has_rows(self.count) { return None; }
        match &self.accumulator {
            ScalarState::Linear(sum, _) => sum.average(),
            _ => None,
        }
    }

    /// The variance `(n * squares - sum * sum) / (n * (n - sample))` of the two exact sums, rounded once, so it depends
    /// on the bag of inputs only (Lean `Aggregates.spread_perm`) and keeps a small spread around a large mean. The
    /// exact numerator is never negative (`Aggregates.spread_nonneg`); a square that underflows can leave one below
    /// zero, and the variance is zero there. A sum or a sum of squares that is not finite is read as a double.
    pub fn variance_double(&self, function: &AggregateFunction) -> Option<f64> {
        use AggregateFunction as A;
        let sample = matches!(function, A::VarianceSample | A::StddevSample);
        let sum = linear_as_f64(&self.accumulator)?;
        let squares = linear_as_f64(&self.squares)?;
        if !super::aggregate_rules::has_variance(self.count, sample) { return None; }
        let divisor = reduction_step::variance_divisor(self.count, sample);
        let difference = match (dyadic(&self.accumulator), dyadic(&self.squares)) {
            (Some(sum), Some(squares)) => spread(self.count, sum, squares, divisor)?,
            _ => (squares - sum * sum / self.count as f64) / divisor as f64,
        };
        // `NaN < 0.0` is false, so a NaN input stays NaN.
        let variance = if difference < 0.0 { 0.0 } else { difference };
        Some(if matches!(function, A::StddevPopulation | A::StddevSample) { variance.sqrt() } else { variance })
    }

    fn finish_average(&self) -> Result<Value> {
        if !reduction_step::average_has_rows(self.count) { return Ok(Value::Null); }
        match self.accumulator {
            // The exact sum over the count, truncated toward zero (verified `division::quotient`, Lean
            // `Aggregates.averageQuotient`). A mean lies within its inputs' bounds (`averageQuotient_between`),
            // so it narrows unless an input, converted to the output unit, already leaves the duration range.
            ScalarState::Duration(sum, unit) => {
                // With fewer than 2^64 rows, the mean of a sum of more than 128 bits is no duration of 64 bits.
                let mean = division::quotient(sum.integer().ok_or_else(overflow)?, i128::from(self.count)).map_err(|_| overflow())?;
                Ok(Value::Duration { value: duration_narrowed(mean)?, unit })
            }
            _ => Ok(self.average_double().map_or(Value::Null, Value::F64)),
        }
    }

    fn finish_variance(&self, function: &AggregateFunction) -> Result<Value> {
        match self.variance_double(function) {
            // An infinite input gives NaN, so an infinite variance is one that finite inputs overflowed.
            Some(variance) if variance.is_infinite() => Err(overflow()),
            variance => Ok(variance.map_or(Value::Null, Value::F64)),
        }
    }

    fn finish_state(&self, aggregate: &AggregateExpr, ty: &LogicalType, output: &rtdb_budget::allocation::AllocationScope) -> Result<Value> {
        match &self.accumulator {
            ScalarState::Empty => Ok(Value::Null),
            ScalarState::Integer(value) => finish_integer_extremum(*value, ty),
            ScalarState::F32(sum) => Ok(Value::F32(*sum)),
            ScalarState::F64(sum) => Ok(Value::F64(*sum)),
            ScalarState::Duration(sum, unit) => Ok(Value::Duration { value: duration_narrowed(sum.integer().ok_or_else(overflow)?)?, unit: *unit }),
            ScalarState::TemporalExtremum(value) => finish_temporal_extremum(*value, ty, output),
            ScalarState::Boolean(value) => Ok(Value::Bool(*value)),
            state => finish_wide_state(state, aggregate, ty, output),
        }
    }

    pub fn finish(&self, aggregate: &AggregateExpr, ty: &LogicalType, output: &rtdb_budget::allocation::AllocationScope) -> Result<Value> {
        use AggregateFunction as A;
        if let Some(value) = self.accumulator.retained() { output.reserve(value.retained_bytes()?)?; }
        match &aggregate.function {
            A::Average => self.finish_average(),
            A::VariancePopulation | A::VarianceSample | A::StddevPopulation | A::StddevSample =>
                self.finish_variance(&aggregate.function),
            _ => self.finish_state(aggregate, ty, output),
        }
    }
}

fn numeric_out_tag(output: &LogicalType) -> NumericOutTag {
    match output {
        LogicalType::Scalar(ScalarType::I32 | ScalarType::I64) => NumericOutTag::Int32Or64,
        LogicalType::Scalar(ScalarType::F32 | ScalarType::F64) => NumericOutTag::Float32Or64,
        _ => NumericOutTag::Other,
    }
}

fn value_as_numeric_cell(value: &Value) -> Option<NumericCell> {
    match *value {
        Value::I8(v) => Some(NumericCell::Integer(i64::from(v))),
        Value::I16(v) => Some(NumericCell::Integer(i64::from(v))),
        Value::I32(v) => Some(NumericCell::Integer(i64::from(v))),
        Value::I64(v) => Some(NumericCell::Integer(v)),
        Value::F32(v) => Some(NumericCell::Float32(v)),
        Value::F64(v) => Some(NumericCell::Float64(v)),
        _ => None,
    }
}

fn linear_as_f64(state: &ScalarState) -> Option<f64> {
    let ScalarState::Linear(sum, _) = state else { return None };
    match sum.total() {
        Total::Empty => None,
        Total::Integer(sum) => Some(sum as f64),
        Total::Float(sum) => Some(sum),
    }
}

fn finish_integer_extremum(value: i64, ty: &LogicalType) -> Result<Value> {
    match without_nullability(ty) {
        LogicalType::Scalar(scalar) => rtdb_storage_encoding::numeric::integer_value(i128::from(value), scalar),
        _ => Err(invalid(super::errors::AGGREGATE_STATE, "Expected an integer extremum output type")),
    }
}

fn finish_temporal_extremum(value: i64, ty: &LogicalType, output: &rtdb_budget::allocation::AllocationScope) -> Result<Value> {
    match without_nullability(ty) {
        LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) => {
            if let Some(zone) = timezone { output.reserve(zone.len())?; }
            Value::timestamp(value, *unit, timezone.clone())
        }
        LogicalType::Scalar(ScalarType::Time { unit, bit_width }) => Ok(Value::Time { value, unit: *unit, bit_width: *bit_width }),
        LogicalType::Scalar(ScalarType::Duration(unit)) => Ok(Value::Duration { value, unit: *unit }),
        LogicalType::Scalar(ScalarType::DateDay) => Ok(Value::DateDay(value as i32)),
        LogicalType::Scalar(ScalarType::DateMilli) => Ok(Value::DateMilli(value)),
        _ => Err(invalid(super::errors::AGGREGATE_STATE, "Expected a temporal extremum output type")),
    }
}

fn finish_decimal_state(state: &ScalarState, ty: &LogicalType, output: &rtdb_budget::allocation::AllocationScope) -> Result<Value> {
    match state {
        ScalarState::DecimalSum(sum) => {
            let Some((precision, scale, bit_width)) = decimal_type(ty) else { return Err(sum_state()); };
            output.reserve(usize::from(bit_width / 8))?;
            Ok(Value::Decimal(rtdb_lang::decimal_total(sum.narrowed().ok_or_else(overflow)?, precision, scale, bit_width)?))
        }
        ScalarState::Decimal128(coefficient) => {
            let Some((precision, scale, 128)) = decimal_type(ty) else { return Err(sum_state()); };
            output.reserve(16)?;
            Ok(Value::Decimal(decimal128_value(i128::from_ne_bytes(*coefficient), precision, scale)?))
        }
        _ => Err(sum_state()),
    }
}

fn finish_wide_state(
    state: &ScalarState, aggregate: &AggregateExpr, ty: &LogicalType, output: &rtdb_budget::allocation::AllocationScope,
) -> Result<Value> {
    match state {
        ScalarState::DecimalSum(_) | ScalarState::Decimal128(_) => finish_decimal_state(state, ty, output),
        ScalarState::Retained(value, _) => Ok(value.clone()),
        ScalarState::Linear(sum, _) if aggregate.function == AggregateFunction::SqlSum => sql_linear_value(sum, ty),
        ScalarState::Linear(sum, _) => linear_value(sum, ty),
        _ => Err(sum_state()),
    }
}

/// The exact value of a finite linear measure, as an integer times a power of two.
fn dyadic(state: &ScalarState) -> Option<(BigInt, i32)> {
    let ScalarState::Linear(sum, _) = state else { return None; };
    let text = sum.exact_text()?;
    let (digits, exponent) = text.split_once('@')?;
    Some((BigInt::parse_bytes(digits.as_bytes(), 16)?, exponent.parse().ok()?))
}

/// `(count * squares - sum * sum) / (count * divisor)`, rounded once. The shifts are verified
/// (`variance_places::places`, law `one_quotient`); inputs that share a power of two leave it squared in the numerator
/// (Lean `Aggregates.spread_scaled`).
fn spread(count: i64, (sum, sum_place): (BigInt, i32), (squares, squares_place): (BigInt, i32), divisor: i64) -> Option<f64> {
    let places = variance_places::places(sum_place, squares_place);
    let numerator = ((squares * count) << places.squares) - ((&sum * &sum) << places.product);
    let denominator = BigInt::from(count) * divisor;
    Ratio::new_raw(numerator << places.numerator, denominator << places.denominator).to_f64()
}

/// A finished duration SUM or AVG: the exact value narrowed once to the duration range (verified `sum_total::narrow`,
/// Lean `Aggregates.sumNarrowed`), else overflow.
fn duration_narrowed(value: i128) -> Result<i64> {
    sum_total::narrow(value, i64::MIN.into(), i64::MAX.into()).map(|value| value as i64).ok_or_else(overflow)
}

fn date_days(ticks: i64, millis: bool) -> i64 {
    if millis { ticks.div_euclid(rtdb_storage_encoding::calendar::MILLIS_PER_DAY) } else { ticks }
}

/// The rows a percentile reads of `count` sorted rows, and the weight of the upper one: `PERCENTILE_DISC` reads one row,
/// `PERCENTILE_CONT` interpolates between `low` and `high`. The rows are decided exactly from the fraction's binary64
/// value by verified `rtdb_storage_encoding::percentile` (Lean `Aggregates.discreteRanks`, `continuousRanks`); only the weight,
/// the part of a row past `low`, is rounded once to binary64, as `rest` times the exact `2^-shift`
/// (verified `percentile::power_below_one`).
pub fn percentile_ranks(kind: PercentileKind, fraction: f64, count: usize) -> Result<(u64, u64, f64)> {
    let rank = || rtdb_value::error::Anomaly::from_code(super::errors::PERCENTILE_RANK, "A percentile reads a fraction in [0, 1] of at least one row");
    if !reduction_step::percentile_request_valid(count, (0.0..=1.0).contains(&fraction)) {
        return Err(rank());
    }
    let count = u64::try_from(count).map_err(|_| rank())?;
    let (numerator, shift) = percentile::fraction(fraction.to_bits());
    if kind == PercentileKind::Discrete {
        let row = percentile::discrete(count, numerator, shift);
        return Ok((row, row, 0.0));
    }
    let (low, high, rest) = percentile::continuous(reduction_step::continuous_index_max(count), numerator, shift);
    Ok((low, high, rest as f64 * f64::from_bits(percentile::power_below_one(shift))))
}

pub fn decimal_type(logical: &LogicalType) -> Option<(i32, i32, u16)> {
    match logical {
        LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) => Some((*precision, *scale, *bit_width)),
        LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } => decimal_type(inner),
        _ => None,
    }
}
fn decimal_value(value: &Value) -> Result<&rtdb_storage_encoding::decimal_text::DecimalValue> {
    if let Value::Decimal(value) = value { Ok(value) } else { Err(invalid(super::errors::DECIMAL_SUM, "Reference decimal SUM accepts decimal input vectors")) }
}
pub fn decimal128_value(coefficient: i128, precision: i32, scale: i32) -> Result<rtdb_storage_encoding::decimal_text::DecimalValue> {
    rtdb_storage_encoding::decimal_text::DecimalValue::new(coefficient.to_be_bytes().to_vec(), precision, scale, 128)
}
pub fn validate_aggregate_input(aggregate: &AggregateExpr, types: &AggregateTypes) -> Result<()> {
    if matches!(aggregate.function, AggregateFunction::Min | AggregateFunction::Max)
        && types.declared_output.legs().iter().any(|leg| matches!(leg, LogicalType::Scalar(ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64 | ScalarType::F16))) {
        return Err(rtdb_value::error::Anomaly::from_code(super::errors::MIN_MAX_SETTER, "Reference MIN/MAX does not implement the output vector setter"));
    }
    if matches!(aggregate.function, AggregateFunction::Every | AggregateFunction::Any) {
        rtdb_lang::aggregate::require_boolean_input(&types.input)?;
    }
    Ok(())
}

pub struct SumFactory<'a> { input: &'a LogicalType, output: &'a LogicalType }
impl<'a> SumFactory<'a> {
    pub fn input(&self) -> &LogicalType { self.input }
    pub fn output(&self) -> &LogicalType { self.output }
    pub fn new(input: &'a LogicalType,output: &'a LogicalType) -> Result<Self> {
        validate_sum_factory(input,without_nullability(output))?;
        Ok(Self { input,output: without_nullability(output) })
    }
    pub(crate) fn add_decimal_float(
        &self, state: &mut ScalarAccumulator, coefficient: [u8; 32], scale: i32, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Option<Result<()>> {
        let value = match self.output {
            LogicalType::Scalar(ScalarType::F32) => NumericCell::decimal_f32(coefficient, scale),
            LogicalType::Scalar(ScalarType::F64) => Ok(NumericCell::Float64(decimal_bytes_to_f64(&coefficient, scale))),
            _ => return None,
        };
        Some(value.and_then(|value| state.add_numeric(value, self.output, memory)))
    }
    /// Adds one input. A null is no input of a sum, for a duration as for a number.
    pub fn add(&self, state: &mut ScalarAccumulator, value: &Value, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        use ScalarType as S;
        if matches!(value, Value::Null | Value::Undefined) { return Ok(()); }
        match self.output {
            LogicalType::Scalar(S::I32 | S::I64) =>
                state.add_numeric(NumericCell::Integer(signed_integer(value)?), self.output, memory),
            LogicalType::Scalar(S::F32) => state.add_numeric(NumericCell::Float32(vector_float(value)?), self.output, memory),
            LogicalType::Scalar(S::F64) => state.add_numeric(NumericCell::contributor(value)?, self.output, memory),
            LogicalType::Scalar(S::Decimal { scale, .. }) =>
                state.add_decimal(rtdb_lang::decimal_term(decimal_value(value)?, *scale)?),
            LogicalType::Scalar(S::Duration(output)) => add_duration_value(state, value, *output),
            _ => Err(sum_state()),
        }
    }
}

fn add_duration_value(state: &mut ScalarAccumulator, value: &Value, output: TimeUnit) -> Result<()> {
    match value {
        Value::Duration { value, unit } => state.add_duration(*value, *unit, output),
        _ => Err(sum_state()),
    }
}

pub fn without_nullability(logical: &LogicalType) -> &LogicalType {
    if let LogicalType::Maybe(inner) = logical { without_nullability(inner) } else { logical }
}

fn sum_input_class(input: &LogicalType) -> SumInputClass {
    use LogicalType as T;
    use ScalarType as S;
    match input {
        T::Nothing | T::Null => SumInputClass::NullOrNothing,
        T::Scalar(S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64) => SumInputClass::Integer,
        T::Scalar(S::F32 | S::F64) => SumInputClass::Float,
        T::Scalar(S::Decimal { .. }) => SumInputClass::Decimal,
        T::Scalar(S::Duration(_)) => SumInputClass::Duration,
        _ => SumInputClass::Other,
    }
}

fn sum_output_class(output: &LogicalType) -> SumOutputClass {
    use LogicalType as T;
    use ScalarType as S;
    if decimal_type(output).is_some() { return SumOutputClass::Decimal; }
    match output {
        T::Scalar(S::I8 | S::I16) => SumOutputClass::SmallInt,
        T::Scalar(S::I32 | S::I64) => SumOutputClass::WideInt,
        T::Scalar(S::F32 | S::F64) => SumOutputClass::Float,
        T::Scalar(S::Duration(_)) => SumOutputClass::Duration,
        T::Union(_) | T::RunEndEncoded { .. } => SumOutputClass::UnionOrRee,
        _ => SumOutputClass::Other,
    }
}

fn sum_factory_verdict_result(verdict: SumFactoryVerdict) -> Result<()> {
    match verdict {
        SumFactoryVerdict::Admit => Ok(()),
        SumFactoryVerdict::SmallIntUnsupported => Err(rtdb_value::error::Anomaly::from_code(
            super::errors::SMALL_INTEGER_SUM, "Reference SUM does not implement byte or short accumulators",
        )),
        SumFactoryVerdict::UnsupportedDecimalInput => Err(rtdb_value::error::Anomaly::from_code(
            super::errors::DECIMAL_SUM_INPUT, "Reference vector does not implement SUM into this output vector",
        )),
        SumFactoryVerdict::UnsupportedInput => Err(rtdb_value::error::Anomaly::from_code(
            super::errors::SUM_INPUT, "Reference vector does not implement SUM into this output vector",
        )),
    }
}

fn validate_sum_factory(input: &LogicalType, output: &LogicalType) -> Result<()> {
    match input {
        LogicalType::Maybe(inner) => return validate_sum_factory(inner, output),
        LogicalType::Union(legs) => {
            for leg in legs { validate_sum_factory(leg, output)?; }
            return Ok(());
        }
        _ => {}
    }
    let duration_order_ok = match (input, output) {
        (LogicalType::Scalar(ScalarType::Duration(i)), LogicalType::Scalar(ScalarType::Duration(o))) => i <= o,
        _ => false,
    };
    sum_factory_verdict_result(reduction_step::judge_sum_factory(sum_input_class(input), sum_output_class(output), duration_order_ok))
}

fn signed_integer(value: &Value) -> Result<i64> {
    Ok(match value {
        Value::I8(value) => i64::from(*value),Value::I16(value) => i64::from(*value),Value::I32(value) => i64::from(*value),Value::I64(value) => *value,
        Value::U8(value) => i64::from(*value as i8),Value::U16(value) => i64::from(*value as i16),Value::U32(value) => i64::from(*value as i32),Value::U64(value) => *value as i64,
        _ => return Err(sum_state()),
    })
}
pub fn vector_float(value: &Value) -> Result<f32> {
    match value {
        Value::F32(value) => Ok(*value),Value::F64(value) => Ok(*value as f32),
        Value::Decimal(value) => decimal_text(value).parse().map_err(|_|sum_state()),
        _ => Ok(signed_integer(value)? as f32),
    }
}
pub fn vector_double(value: &Value) -> Result<f64> {
    match value {
        Value::F32(value) => Ok(f64::from(*value)),Value::F64(value) => Ok(*value),Value::Decimal(value) => Ok(decimal_bytes_to_f64(&value.unscaled, value.scale)),
        _ => Ok(signed_integer(value)? as f64),
    }
}
pub fn sum_state() -> rtdb_value::error::Anomaly { invalid(super::errors::AGGREGATE_STATE,"SUM cell does not match its admitted vector factory") }

#[cfg(test)]
mod tests {
    use super::*;

    fn variance(values: &[f64], function: &AggregateFunction) -> Option<f64> {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut state = ScalarAccumulator::default();
        for &value in values {
            state.count += 1;
            state.add_numeric(NumericCell::Float64(value), &LogicalType::Scalar(ScalarType::F64), &memory).unwrap();
            state.add_square(NumericCell::Float64(value), &memory).unwrap();
        }
        state.variance_double(function)
    }

    #[test]
    fn a_variance_of_integers_past_the_exact_doubles_is_exact() {
        use AggregateFunction as A;
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let variance = |values: [i64; 3], function: A| {
            let mut state = ScalarAccumulator::default();
            for value in values {
                state.count += 1;
                state.add_numeric(NumericCell::Integer(value), &LogicalType::Scalar(ScalarType::F64), &memory).unwrap();
                state.add_square(NumericCell::Integer(value), &memory).unwrap();
            }
            state.variance_double(&function)
        };
        assert_eq!(variance([(1 << 53) + 3; 3], A::VarianceSample), Some(0.0));
        for first in [0, 3_037_000_498, 1_700_000_000_000_000_000, -1_700_000_000_000_000_002, i64::MIN, i64::MAX - 2] {
            assert_eq!(variance([first, first + 1, first + 2], A::VarianceSample), Some(1.0), "{first}");
            assert_eq!(variance([first + 2, first, first + 1], A::VariancePopulation), Some(2.0 / 3.0), "{first}");
        }
    }

    #[test]
    fn a_variance_keeps_a_small_spread_around_a_large_mean() {
        use AggregateFunction as A;
        for mean in [0.0, 1e8, 1e9, 1e15] {
            let values = [mean, mean + 1.0, mean + 2.0];
            assert_eq!(variance(&values, &A::VarianceSample), Some(1.0), "{mean}");
            assert_eq!(variance(&values, &A::VariancePopulation), Some(2.0 / 3.0), "{mean}");
            assert_eq!(variance(&values, &A::StddevSample), Some(1.0), "{mean}");
        }
        assert_eq!(variance(&[0.1; 3], &A::VarianceSample), Some(0.0));
        assert_eq!(variance(&[1.0], &A::VarianceSample), None);
        assert!(variance(&[1.0, f64::NAN], &A::VarianceSample).unwrap().is_nan());
        assert!(variance(&[1.0, f64::INFINITY], &A::VarianceSample).unwrap().is_nan());
    }

    #[test]
    fn a_finite_double_whose_square_overflows_is_refused() {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        for (value, refused) in [(1.3e154, false), (1.4e154, true), (-1e200, true), (f64::INFINITY, false)] {
            let added = ScalarAccumulator::default().add_square(NumericCell::Float64(value), &memory);
            assert_eq!(added.is_err_and(|refusal| refusal.code == OVERFLOW_ERROR), refused, "{value}");
        }
    }
}
