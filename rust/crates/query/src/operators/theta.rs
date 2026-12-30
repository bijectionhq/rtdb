use super::invalid;
use super::BatchShape;
use std::{borrow::Cow, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, Expr, Schema};
use arrow_array::Array;
use arrow_schema::DataType;
use {rtdb_storage_encoding::{column_type::{self, ColumnKind}, scalar_table::column_unit}, rtdb_columnar::{Cells, Column, ColumnBatch, Raw}, super::ScalarKey};
use {
    rtdb_value::{error::Result, scalar_order},
    rtdb_scalar::truth::{self, Order, Relation},
    rtdb_storage_encoding::{flat_truth, logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit}, order::TotalF64, value::Value},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod theta_step;

use theta_step::Shared;

// `day_of` counts by this many milliseconds.
const _: () = assert!(rtdb_storage_encoding::calendar::MILLIS_PER_DAY == 86_400_000);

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
            _ => return Self::temporal(ty),
        })
    }

    fn temporal(ty: &ScalarType) -> Option<Self> {
        Some(match ty {
            ScalarType::DateDay => Self::DateDay,
            ScalarType::DateMilli => Self::DateMilli,
            ScalarType::Timestamp { unit, timezone } => Self::Timestamp(*unit, timezone.is_some()),
            ScalarType::Time { unit, .. } => Self::Time(*unit),
            ScalarType::Duration(unit) => Self::Duration(*unit),
            ScalarType::Interval(IntervalUnit::YearMonth) => Self::YearMonth,
            _ => return None,
        })
    }

    /// Whether a column of `kind` holds the values of this kind as counts.
    fn counted_by(self, kind: ColumnKind) -> bool {
        match (self, kind) {
            (Self::DateDay, ColumnKind::Date32) | (Self::DateMilli, ColumnKind::Date64)
            | (Self::YearMonth, ColumnKind::Interval(column_type::IntervalUnit::YearMonth)) => true,
            (Self::Timestamp(unit, zoned), ColumnKind::Timestamp { unit: own, zoned: placed }) => {
                theta_step::counts_alike(column_unit(unit) == own, zoned, placed)
            }
            (Self::Time(unit), ColumnKind::Time32(own) | ColumnKind::Time64(own))
            | (Self::Duration(unit), ColumnKind::Duration(own)) => column_unit(unit) == own,
            _ => false,
        }
    }

    fn temporal_ticks(self, array: &dyn Array, row: usize) -> Option<i64> {
        let cells = Cells::open(array).ok()??;
        if !self.counted_by(cells.kind()) { return None; }
        let count = match cells.get(row).ok()?? {
            Raw::Count32(count) => i64::from(count),
            Raw::Count64(count) => count,
            _ => return None,
        };
        Some(if self == Self::DateMilli { theta_step::day_of(count) } else { count })
    }

    fn arrow(self, column: &Column, row: usize) -> Option<Option<ThetaValue<'_>>> {
        if matches!(self, Self::Number | Self::Text | Self::Bool) {
            return self.plain(column.arrow_cell(row).and_then(ScalarKey::read)?);
        }
        let Some((array, field, logical, row)) = column.arrow_cell(row)? else { return Some(None); };
        if theta_step::reads_null(array.is_null(row), field.data_type() == &DataType::Null, field.is_nullable()) {
            return Some(None);
        }
        let extension = field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY);
        if !theta_step::reads_counts(extension, logical.map(|logical| self.is_declared_by(logical))) { return None; }
        self.temporal_ticks(array, row).map(|ticks| Some(ThetaValue::integer(ticks)))
    }

    /// The value of a cell of numbers, text or booleans, where it is of this kind.
    fn plain(self, cell: ScalarKey<'_>) -> Option<Option<ThetaValue<'_>>> {
        Some(match (self, cell) {
            (_, ScalarKey::Null) => None,
            (Self::Number, ScalarKey::Signed(value)) => Some(ThetaValue::integer(value)),
            (Self::Number, ScalarKey::Float(value)) => Some(ThetaValue::Number(ThetaNumber::Float(value))),
            (Self::Text, ScalarKey::Text(value)) => Some(ThetaValue::Text { value: Cow::Borrowed(value), _charge: None }),
            (Self::Bool, ScalarKey::Bool(value)) => Some(ThetaValue::Bool(value)),
            _ => return None,
        })
    }

    fn is_declared_by(self, logical: &LogicalType) -> bool {
        matches!(rtdb_columnar::nonnull(logical), LogicalType::Scalar(scalar) if Self::scalar(scalar) == Some(self))
    }

    fn fixed_value(self, value: &Value) -> Option<ThetaValue<'static>> {
        Some(match (self, value) {
            (Self::Number, value) => ThetaValue::Number(ThetaNumber::from_value(value)?),
            (Self::Bool, Value::Bool(value)) => ThetaValue::Bool(*value),
            _ => ThetaValue::integer(self.count_of(value)?),
        })
    }

    /// The count that a value of time holds, where it is of this kind.
    fn count_of(self, value: &Value) -> Option<i64> {
        Some(match (self, value) {
            (Self::DateDay | Self::DateMilli, value) => value.date_days()?,
            (Self::Timestamp(expected, zoned), Value::Timestamp { value, unit, timezone, .. })
                if theta_step::counts_alike(expected == *unit, zoned, timezone.is_some()) => *value,
            (Self::Time(expected), Value::Time { value, unit, .. })
            | (Self::Duration(expected), Value::Duration { value, unit })
                if expected == *unit => *value,
            (Self::YearMonth, Value::IntervalYearMonth(value)) => i64::from(*value),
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
            _ => rtdb_storage_encoding::numeric::integer(value).map(Self::Integer),
        }
    }

    /// The comparison SQL makes outside a join: exact between integers and floats, with one zero and one greatest NaN.
    fn compare(self, other: Self) -> Order {
        match (self, other) {
            (Self::Integer(left), Self::Integer(right)) => scalar_order::integers(left, right),
            (Self::Integer(left), Self::Float(right)) => scalar_order::int_float(left, right.to_bits()),
            (Self::Float(left), Self::Integer(right)) => scalar_order::reversed(scalar_order::int_float(right, left.to_bits())),
            (Self::Float(left), Self::Float(right)) => TotalF64::new(left).cmp(&TotalF64::new(right)).into(),
        }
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

    fn compare(&self, other: &Self) -> Result<Order> {
        Ok(match (self, other) {
            (Self::Number(left), Self::Number(right)) => left.compare(*right),
            (Self::Text { value: left, .. }, Self::Text { value: right, .. }) => flat_truth::texts(left.as_bytes(), right.as_bytes()),
            (Self::Bool(left), Self::Bool(right)) => scalar_order::bools(*left, *right),
            _ => return Err(invalid(super::errors::JOIN_KEY, "Join predicate comparison operands have different types")),
        })
    }
}

struct ThetaTest { left: ThetaOperand, right: ThetaOperand, relation: Relation, kind: ThetaKind }

#[derive(Default)]
pub struct ThetaTests {
    tests: Vec<ThetaTest>,
    use_residual_keys: bool,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl ThetaTests {
    pub fn is_empty(&self) -> bool { self.tests.is_empty() }
    pub fn requires_residual_keys(&self) -> bool { self.use_residual_keys }

    /// Binds comparisons of one kind of value, which SQL compares as stored; `None` leaves the whole residual to the evaluator.
    pub fn bind(build: &Schema, probe: &Schema, comparisons: &[Expr], memory: &Arc<MemoryBudget>) -> Option<Self> {
        fn operand<'a>(build: &'a Schema, probe: &'a Schema, expr: &Expr, memory: &Arc<MemoryBudget>)
            -> Option<(ThetaOperand, Cow<'a, LogicalType>)> {
            let operand = match expr {
                Expr::Column { id, .. } => {
                    if let Some(position) = build.position(*id) {
                        (ThetaOperand::Build(position), &build.fields().get(position)?.data_type)
                    } else {
                        let position = probe.position(*id)?;
                        (ThetaOperand::Probe(position), &probe.fields().get(position)?.data_type)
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
            let (left, right) = (scalar(left)?, scalar(right)?);
            let [left_kind, right_kind] = [left, right].map(|ty| ty.and_then(ThetaKind::scalar));
            let numbers = [left_kind, right_kind] == [Some(ThetaKind::Number); 2];
            match theta_step::shared_kind(left.is_some(), right.is_some(), left == right, numbers) {
                Shared::Number => Some(ThetaKind::Number),
                Shared::Left => left_kind,
                Shared::Right => right_kind,
                Shared::Nothing => None,
            }
        }
        fn tests(build: &Schema, probe: &Schema, expr: &Expr, output: &mut ThetaTests, memory: &Arc<MemoryBudget>) -> Option<()> {
            let Expr::Binary { op, left, right } = expr else { return None; };
            if *op == BinaryOp::And {
                tests(build, probe, left, output, memory)?;
                return tests(build, probe, right, output, memory);
            }
            let relation = op.relation()?;
            let (left, left_type) = operand(build, probe, left, memory)?;
            let (right, right_type) = operand(build, probe, right, memory)?;
            let kind = comparison(&left_type, &right_type)?;
            let bytes = theta_step::test_bytes(output.tests.len(), 4 * size_of::<ThetaTest>())?;
            if let Some(reservation) = &mut output._reservation {
                Arc::get_mut(reservation)?.cover(bytes).ok()?;
            } else {
                output._reservation = Some(memory.reserve(bytes).ok()?);
            }
            output.tests.push(ThetaTest { left, right, relation, kind });
            output.use_residual_keys = theta_step::needs_residual_keys(output.use_residual_keys, kind == ThetaKind::Number);
            Some(())
        }
        let mut output = ThetaTests::default();
        for expr in comparisons { tests(build, probe, expr, &mut output, memory)?; }
        Some(output)
    }

    fn theta_value<'a>(operand: &'a ThetaOperand, kind: ThetaKind,
        build: (&'a ColumnBatch, usize), probe: (&'a ColumnBatch, usize),
        shape: [BatchShape; 2], memory: &Arc<MemoryBudget>) -> Result<Option<ThetaValue<'a>>> {
        let (column, row, shape) = match operand {
            ThetaOperand::Literal(value) => return Ok(value.as_ref().map(ThetaValue::borrowed)),
            ThetaOperand::Build(position) => (super::column_at(build.0, *position)?, build.1, shape[0]),
            ThetaOperand::Probe(position) => (super::column_at(probe.0, *position)?, probe.1, shape[1]),
        };
        if let Some(value) = kind.arrow(column, row) { return Ok(value); }

        let charge = memory.reserve(column.bound(row)?)?;
        let value = column.execution_value(row, shape.admits_dates())?;
        match value {
            Value::Null | Value::Undefined => Ok(None),
            Value::Utf8(value) if kind == ThetaKind::Text => Ok(Some(ThetaValue::Text { value: Cow::Owned(value), _charge: Some(charge) })),
            _ => kind.fixed_value(&value).map(Some)
                .ok_or_else(|| invalid(super::errors::JOIN_KEY, "Unexpected join predicate comparison operand")),
        }
    }

    pub fn matches(
        &self, build: (&ColumnBatch, usize), probe: (&ColumnBatch, usize),
        shape: [BatchShape; 2], memory: &Arc<MemoryBudget>,
    ) -> Result<bool> {
        let mut known = true;
        for test in &self.tests {
            let left = Self::theta_value(&test.left, test.kind, build, probe, shape, memory)?;
            if theta_step::settled_by_left(self.use_residual_keys, left.is_some()) {
                known = false;
                continue;
            }
            let right = Self::theta_value(&test.right, test.kind, build, probe, shape, memory)?;
            let (Some(left), Some(right)) = (left, right) else {
                if !self.use_residual_keys { return Ok(false); }
                known = false;
                continue;
            };
            let order = left.compare(&right)?;
            if !theta_step::holds(truth::compared(test.relation, Some(order))) { return Ok(false); }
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
        (local.clone(), local.clone(), true),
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
        assert_eq!(ThetaTests::bind(left.schema(), right.schema(), std::slice::from_ref(&condition), &memory).is_some(), admitted, "{condition:?}");
    }
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_numeric_join_comparison_is_the_one_a_filter_makes() {
    use rtdb_storage_encoding::{order::compare_predicate_values, zone::ZoneId};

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
            assert_eq!(l.compare(r), compare_predicate_values(left, right, ZoneId::utc()).unwrap().into(), "{left:?} against {right:?}");
            assert_eq!(l.compare(r) == Order::Equal, rtdb_lang::sql_eq(left, right, &scope).unwrap() == Some(true), "{left:?} = {right:?}");
        }
    }
}
