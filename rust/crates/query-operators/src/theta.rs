use crate::BatchShape;
use std::{borrow::Cow, cmp::Ordering, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, Expr, Schema};
use arrow_array::{
    Array,
    cast::AsArray,
    types::{
        Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
        DurationNanosecondType, DurationSecondType, IntervalYearMonthType, Time32MillisecondType, Time32SecondType,
        Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
        TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
    },
};
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use {rtdb_columnar::{Column, ColumnBatch}, crate::ScalarKey};
use rtdb_value::{error::{Anomaly, Result}, logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit}, order::{OrderKey, TotalF64}, value::Value, zone::ZoneId};

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(code, message.to_string())
}

enum ThetaOperand {
    Build(usize),
    Probe(usize),
    Literal(Option<ThetaValue<'static>>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ThetaKind {
    Number,
    Text,
    Bool,
    DateDay,
    DateMilli,
    Timestamp(TimeUnit, bool),
    Time(TimeUnit),
    Duration(TimeUnit),
    YearMonth,
}

impl ThetaKind {
    fn scalar(ty: &ScalarType) -> Option<Self> {
        Some(match ty {
            ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 | ScalarType::F32 | ScalarType::F64 => Self::Number,
            ScalarType::Utf8 => Self::Text,
            ScalarType::Bool => Self::Bool,
            ScalarType::DateDay => Self::DateDay,
            ScalarType::DateMilli => Self::DateMilli,
            ScalarType::Timestamp { unit, timezone } => Self::Timestamp(*unit, timezone.is_some()),
            ScalarType::Time { unit, .. } => Self::Time(*unit),
            ScalarType::Duration(unit) => Self::Duration(*unit),
            ScalarType::Interval(IntervalUnit::YearMonth) => Self::YearMonth,
            _ => return None,
        })
    }

    /// Whether stored values of this kind compare as SQL compares them in the session zone.
    /// SQL places a date or a local timestamp there, and a zone whose offset changes can place two of them at one
    /// instant or in the other order.
    fn compares_as_stored(self, zone: ZoneId) -> bool {
        !matches!(self, Self::DateDay | Self::DateMilli | Self::Timestamp(_, false)) || zone.fixed_offset().is_some()
    }

    fn temporal_ticks(self, array: &dyn Array, row: usize) -> Option<i64> {
        use ArrowTimeUnit as A;
        use TimeUnit as T;
        macro_rules! ticks {
            ($ty:ty) => { array.as_primitive_opt::<$ty>()?.value(row) as i64 };
        }
        Some(match (self, array.data_type()) {
            (Self::DateDay, DataType::Date32) => ticks!(Date32Type),
            (Self::DateMilli, DataType::Date64) => ticks!(Date64Type).div_euclid(rtdb_value::calendar::MILLIS_PER_DAY),
            (Self::Timestamp(T::Second, zoned), DataType::Timestamp(A::Second, zone)) if zoned == zone.is_some() => ticks!(TimestampSecondType),
            (Self::Timestamp(T::Millisecond, zoned), DataType::Timestamp(A::Millisecond, zone)) if zoned == zone.is_some() => ticks!(TimestampMillisecondType),
            (Self::Timestamp(T::Microsecond, zoned), DataType::Timestamp(A::Microsecond, zone)) if zoned == zone.is_some() => ticks!(TimestampMicrosecondType),
            (Self::Timestamp(T::Nanosecond, zoned), DataType::Timestamp(A::Nanosecond, zone)) if zoned == zone.is_some() => ticks!(TimestampNanosecondType),
            (Self::Time(T::Second), DataType::Time32(A::Second)) => ticks!(Time32SecondType),
            (Self::Time(T::Millisecond), DataType::Time32(A::Millisecond)) => ticks!(Time32MillisecondType),
            (Self::Time(T::Microsecond), DataType::Time64(A::Microsecond)) => ticks!(Time64MicrosecondType),
            (Self::Time(T::Nanosecond), DataType::Time64(A::Nanosecond)) => ticks!(Time64NanosecondType),
            (Self::Duration(T::Second), DataType::Duration(A::Second)) => ticks!(DurationSecondType),
            (Self::Duration(T::Millisecond), DataType::Duration(A::Millisecond)) => ticks!(DurationMillisecondType),
            (Self::Duration(T::Microsecond), DataType::Duration(A::Microsecond)) => ticks!(DurationMicrosecondType),
            (Self::Duration(T::Nanosecond), DataType::Duration(A::Nanosecond)) => ticks!(DurationNanosecondType),
            (Self::YearMonth, DataType::Interval(arrow_schema::IntervalUnit::YearMonth)) => ticks!(IntervalYearMonthType),
            _ => return None,
        })
    }

    fn arrow(self, column: &Column, row: usize) -> Option<Option<ThetaValue<'_>>> {
        if matches!(self, Self::Number | Self::Text | Self::Bool) {
            return Some(match (self, column.arrow_cell(row).and_then(ScalarKey::read)?) {
                (_, ScalarKey::Null) => None,
                (Self::Number, ScalarKey::Signed(value)) => Some(ThetaValue::integer(value)),
                (Self::Number, ScalarKey::Float(value)) => Some(ThetaValue::Number(ThetaNumber::Float(value))),
                (Self::Text, ScalarKey::Text(value)) => Some(ThetaValue::Text { value: Cow::Borrowed(value), _charge: None }),
                (Self::Bool, ScalarKey::Bool(value)) => Some(ThetaValue::Bool(value)),
                _ => return None,
            });
        }
        let Some((array, field, logical, row)) = column.arrow_cell(row)? else { return Some(None); };
        if array.is_null(row) || (field.data_type() == &DataType::Null && field.is_nullable()) { return Some(None); }
        if field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY)
            || logical.is_some_and(|logical| {
                let logical = rtdb_columnar::nonnull(logical);
                !matches!(logical, LogicalType::Scalar(scalar) if Self::scalar(scalar) == Some(self))
            })
        {
            return None;
        }
        self.temporal_ticks(array, row).map(|ticks| Some(ThetaValue::integer(ticks)))
    }

    fn fixed_value(self, value: &Value) -> Option<ThetaValue<'static>> {
        Some(match (self, value) {
            (Self::Number, value) => ThetaValue::Number(ThetaNumber::from_value(value)?),
            (Self::Bool, Value::Bool(value)) => ThetaValue::Bool(*value),
            (Self::DateDay | Self::DateMilli, value) => ThetaValue::integer(value.date_days()?),
            (Self::Timestamp(expected, zoned), Value::Timestamp { value, unit, timezone })
                if expected == *unit && zoned == timezone.is_some() => ThetaValue::integer(*value),
            (Self::Time(expected), Value::Time { value, unit, .. })
            | (Self::Duration(expected), Value::Duration { value, unit })
                if expected == *unit => ThetaValue::integer(*value),
            (Self::YearMonth, Value::IntervalYearMonth(value)) => ThetaValue::integer(i64::from(*value)),
            _ => return None,
        })
    }

    fn literal(self, value: &Value, memory: &Arc<MemoryBudget>) -> Option<Option<ThetaValue<'static>>> {
        Some(match value {
            Value::Null => None,
            Value::Utf8(value) if self == Self::Text => {
                let charge = memory.reserve(value.len()).ok()?;
                Some(ThetaValue::Text { value: Cow::Owned(value.clone()), _charge: Some(charge) })
            }
            Value::Date(_) => return None,
            value => Some(self.fixed_value(value)?),
        })
    }
}

#[derive(Clone, Copy)]
enum ThetaNumber {
    Integer(i128),
    Float(f64),
}

impl ThetaNumber {
    fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::F32(value) => Some(Self::Float(f64::from(*value))),
            Value::F64(value) => Some(Self::Float(*value)),
            _ => rtdb_value::numeric::integer(value).map(Self::Integer),
        }
    }

    fn order_key(self) -> OrderKey<'static> {
        match self {
            Self::Integer(value) => OrderKey::Int(value),
            Self::Float(value) => OrderKey::Float(TotalF64::new(value)),
        }
    }

    /// The comparison SQL makes outside a join: exact between integers and floats, with one zero and NaN greatest.
    /// Equality of a NaN is `None`, which `=` refuses and `<>` accepts.
    fn compare(self, other: Self, equality: bool) -> Option<Ordering> {
        if let (Self::Integer(left), Self::Integer(right)) = (self, other) { return Some(left.cmp(&right)); }
        let (left, right) = (self.order_key(), other.order_key());
        if equality && left.sql_eq(&right) != Some(true) { return None; }
        Some(left.cmp(&right))
    }
}

enum ThetaValue<'a> {
    Number(ThetaNumber),
    Text { value: Cow<'a, str>, _charge: Option<Arc<MemoryReservation>> },
    Bool(bool),
}

impl ThetaValue<'_> {
    fn integer(value: i64) -> Self { Self::Number(ThetaNumber::Integer(i128::from(value))) }

    fn borrowed(&self) -> ThetaValue<'_> {
        match self {
            Self::Number(value) => ThetaValue::Number(*value),
            Self::Text { value, .. } => ThetaValue::Text { value: Cow::Borrowed(value), _charge: None },
            Self::Bool(value) => ThetaValue::Bool(*value),
        }
    }

    fn compare(&self, other: &Self, equality: bool) -> Result<Option<Ordering>> {
        Ok(match (self, other) {
            (Self::Number(left), Self::Number(right)) => left.compare(*right, equality),
            (Self::Text { value: left, .. }, Self::Text { value: right, .. }) => Some(left.as_bytes().cmp(right.as_bytes())),
            (Self::Bool(left), Self::Bool(right)) => Some(left.cmp(right)),
            _ => return Err(invalid(crate::errors::JOIN_KEY, "Join predicate comparison operands have different types")),
        })
    }
}

struct ThetaTest { left: ThetaOperand, right: ThetaOperand, op: BinaryOp, kind: ThetaKind }

#[derive(Default)]
pub struct ThetaTests {
    tests: Vec<ThetaTest>,
    use_residual_keys: bool,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl ThetaTests {
    pub fn is_empty(&self) -> bool { self.tests.is_empty() }
    pub fn requires_residual_keys(&self) -> bool { self.use_residual_keys }

    /// Binds comparisons this module decides as SQL does in `zone`; `None` leaves the whole residual to the evaluator.
    pub fn bind(build: &Schema, probe: &Schema, comparisons: &[Expr], zone: ZoneId, memory: &Arc<MemoryBudget>) -> Option<Self> {
        fn operand<'a>(build: &'a Schema, probe: &'a Schema, expr: &Expr, memory: &Arc<MemoryBudget>)
            -> Option<(ThetaOperand, Cow<'a, LogicalType>)> {
            let operand = match expr {
                Expr::Column { id, .. } => {
                    if let Some(position) = build.position(*id) {
                        (ThetaOperand::Build(position), &build.fields()[position].data_type)
                    } else {
                        let position = probe.position(*id)?;
                        (ThetaOperand::Probe(position), &probe.fields()[position].data_type)
                    }
                }
                Expr::Literal(value) => {
                    let ty = value.logical_type();
                    let kind = comparison(&ty, &ty)?;
                    return Some((ThetaOperand::Literal(kind.literal(value, memory)?), Cow::Owned(ty)));
                }
                _ => return None,
            };
            Some((operand.0, Cow::Borrowed(operand.1)))
        }
        fn scalar(ty: &LogicalType) -> Option<Option<&ScalarType>> {
            match ty {
                LogicalType::Scalar(ty) => Some(Some(ty)),
                LogicalType::Null => Some(None),
                LogicalType::Maybe(ty) => scalar(ty),
                _ => None,
            }
        }
        fn comparison(left: &LogicalType, right: &LogicalType) -> Option<ThetaKind> {
            match (scalar(left)?, scalar(right)?) {
                (None, None) => Some(ThetaKind::Number),
                (Some(ty), None) | (None, Some(ty)) => ThetaKind::scalar(ty),
                (Some(left), Some(right)) if left == right => ThetaKind::scalar(left),
                (Some(left), Some(right))
                    if ThetaKind::scalar(left) == Some(ThetaKind::Number)
                        && ThetaKind::scalar(right) == Some(ThetaKind::Number) => Some(ThetaKind::Number),
                _ => None,
            }
        }
        fn tests(build: &Schema, probe: &Schema, expr: &Expr, zone: ZoneId, output: &mut ThetaTests, memory: &Arc<MemoryBudget>) -> Option<()> {
            let Expr::Binary { op, left, right } = expr else { return None; };
            if *op == BinaryOp::And {
                tests(build, probe, left, zone, output, memory)?;
                return tests(build, probe, right, zone, output, memory);
            }
            if !matches!(op, BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq) {
                return None;
            }
            let (left, left_type) = operand(build, probe, left, memory)?;
            let (right, right_type) = operand(build, probe, right, memory)?;
            let kind = comparison(&left_type, &right_type).filter(|kind| kind.compares_as_stored(zone))?;
            let bytes = output.tests.len().checked_add(1)?.checked_mul(4 * size_of::<ThetaTest>())?;
            if let Some(reservation) = &mut output._reservation {
                Arc::get_mut(reservation)?.grow_to(bytes).ok()?;
            } else {
                output._reservation = Some(memory.reserve(bytes).ok()?);
            }
            output.tests.push(ThetaTest { left, right, op: *op, kind });
            output.use_residual_keys |= kind != ThetaKind::Number;
            Some(())
        }
        let mut output = ThetaTests::default();
        for expr in comparisons { tests(build, probe, expr, zone, &mut output, memory)?; }
        Some(output)
    }

    fn theta_value<'a>(operand: &'a ThetaOperand, kind: ThetaKind,
        build: (&'a ColumnBatch, usize), probe: (&'a ColumnBatch, usize),
        shape: [BatchShape; 2], memory: &Arc<MemoryBudget>) -> Result<Option<ThetaValue<'a>>> {
        let (column, row, side) = match operand {
            ThetaOperand::Literal(value) => return Ok(value.as_ref().map(ThetaValue::borrowed)),
            ThetaOperand::Build(position) => (&build.0.columns[*position], build.1, 0),
            ThetaOperand::Probe(position) => (&probe.0.columns[*position], probe.1, 1),
        };
        if let Some(value) = kind.arrow(column, row) { return Ok(value); }

        let charge = memory.reserve(column.bound(row)?)?;
        let value = column.execution_value(row, shape[side].admits_dates())?;
        match value {
            Value::Null | Value::Undefined => Ok(None),
            Value::Utf8(value) if kind == ThetaKind::Text => Ok(Some(ThetaValue::Text { value: Cow::Owned(value), _charge: Some(charge) })),
            _ => kind.fixed_value(&value).map(Some)
                .ok_or_else(|| invalid(crate::errors::JOIN_KEY, "Unexpected join predicate comparison operand")),
        }
    }

    pub fn matches(
        &self, build: (&ColumnBatch, usize), probe: (&ColumnBatch, usize),
        shape: [BatchShape; 2], memory: &Arc<MemoryBudget>,
    ) -> Result<bool> {
        let mut known = true;
        for test in &self.tests {
            let left = Self::theta_value(&test.left, test.kind, build, probe, shape, memory)?;
            if self.use_residual_keys && left.is_none() {
                known = false;
                continue;
            }
            let right = Self::theta_value(&test.right, test.kind, build, probe, shape, memory)?;
            let (Some(left), Some(right)) = (left, right) else {
                if !self.use_residual_keys { return Ok(false); }
                known = false;
                continue;
            };
            let order = left.compare(&right, matches!(test.op, BinaryOp::Eq | BinaryOp::NotEq))?;
            let accepted = match test.op {
                BinaryOp::Eq => order == Some(Ordering::Equal),
                BinaryOp::NotEq => order != Some(Ordering::Equal),
                BinaryOp::Lt => order == Some(Ordering::Less),
                BinaryOp::LtEq => matches!(order, Some(Ordering::Less | Ordering::Equal)),
                BinaryOp::Gt => order == Some(Ordering::Greater),
                BinaryOp::GtEq => matches!(order, Some(Ordering::Greater | Ordering::Equal)),
                _ => unreachable!("The comparison was checked"),
            };
            if !accepted { return Ok(false); }
        }
        Ok(known)
    }
}

pub fn zoned_microsecond_arrow(column: &Column, row: usize) -> Option<Option<i128>> {
    match ThetaKind::Timestamp(TimeUnit::Microsecond, true).arrow(column, row)? {
        None => Some(None),
        Some(ThetaValue::Number(ThetaNumber::Integer(point))) => Some(Some(point)),
        _ => None,
    }
}

#[test]
fn theta_binding_accepts_plain_comparable_types_and_declines_temporal_coercions() {
    use rtdb_plan::{ColumnId, Field, Relation, Schema};

    let input = |id, ty| {
        Relation::empty(Schema::new(vec![Field {
            id: ColumnId(id),
            name: format!("v{id}"),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ty).maybe(),
        }]).unwrap())
    };
    let timestamp = |unit, timezone: Option<&str>| ScalarType::Timestamp {
        unit, timezone: timezone.map(str::to_owned),
    };
    let micros = timestamp(TimeUnit::Microsecond, Some("UTC"));
    let seconds = timestamp(TimeUnit::Second, Some("UTC"));
    let local = timestamp(TimeUnit::Microsecond, None);
    let memory = MemoryBudget::new(1 << 20);
    for (left, right, admitted) in [
        (ScalarType::Utf8, ScalarType::Utf8, true),
        (ScalarType::Bool, ScalarType::Bool, true),
        (ScalarType::DateDay, ScalarType::DateDay, true),
        (ScalarType::DateMilli, ScalarType::DateMilli, true),
        (micros.clone(), micros.clone(), true),
        (micros.clone(), seconds, false),
        (micros, local, false),
        (ScalarType::Utf8, ScalarType::Keyword, false),
        (ScalarType::DateDay, ScalarType::DateMilli, false),
        (ScalarType::Duration(TimeUnit::Second), ScalarType::Duration(TimeUnit::Second), true),
        (ScalarType::I64, ScalarType::F32, true),
        (ScalarType::Interval(IntervalUnit::MonthDayNano), ScalarType::Interval(IntervalUnit::MonthDayNano), false),
    ] {
        let left = input(0, left);
        let right = input(1, right);
        let condition = Expr::binary(BinaryOp::Lt, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
        assert_eq!(ThetaTests::bind(left.schema(), right.schema(), std::slice::from_ref(&condition), ZoneId::utc(), &memory).is_some(), admitted, "{condition:?}");
    }
    for (ty, placed) in [
        (ScalarType::DateDay, true), (ScalarType::DateMilli, true), (timestamp(TimeUnit::Microsecond, None), true),
        (timestamp(TimeUnit::Microsecond, Some("UTC")), false), (ScalarType::I64, false),
    ] {
        let (left, right) = (input(0, ty.clone()), input(1, ty));
        let condition = Expr::binary(BinaryOp::Lt, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
        for (zone, fixed) in [("UTC", true), ("+09:00", true), ("America/New_York", false)] {
            let bound = ThetaTests::bind(left.schema(), right.schema(), std::slice::from_ref(&condition), ZoneId::parse(zone).unwrap(), &memory);
            assert_eq!(bound.is_some(), fixed || !placed, "{condition:?} in {zone}");
        }
    }
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_numeric_join_comparison_is_the_one_a_filter_makes() {
    use rtdb_value::order::compare_predicate_values;

    let exact = 1_i64 << 53;
    let values = [
        Value::F64(f64::NEG_INFINITY), Value::I64(-exact - 1), Value::F64(-(exact as f64)), Value::F64(-0.0), Value::F64(0.0),
        Value::I64(0), Value::F32(0.1), Value::F64(0.1), Value::I64(exact), Value::F64(exact as f64), Value::I64(exact + 1),
        Value::I64(i64::MAX), Value::F64(i64::MAX as f64), Value::F64(f64::INFINITY), Value::F64(f64::NAN), Value::F32(-f32::NAN),
    ];
    let scope = rtdb_budget::allocation::AllocationScope::new(&MemoryBudget::new(1 << 20)).unwrap();
    for left in &values {
        for right in &values {
            let (l, r) = (ThetaNumber::from_value(left).unwrap(), ThetaNumber::from_value(right).unwrap());
            assert_eq!(l.compare(r, false), Some(compare_predicate_values(left, right, ZoneId::utc()).unwrap()), "{left:?} against {right:?}");
            assert_eq!(l.compare(r, true) == Some(Ordering::Equal), rtdb_lang::sql_eq(left, right, &scope).unwrap() == Some(true), "{left:?} = {right:?}");
        }
    }
}
