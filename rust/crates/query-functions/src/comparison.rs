use std::cmp::Ordering;

use rtdb_value::zone::ZoneId;
use rtdb_value::{logical::{LogicalType, ScalarType, TimeUnit}, value::Value};

/// The comparable category of a cell, decided once from a column's or expression's schema type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CellKind {
    Int,
    Float,
    Text,
    Bool,
    Micros(Option<String>),
    Date,
    Uuid,
}

impl CellKind {
    fn of_scalar(scalar: &ScalarType, half: bool) -> Option<Self> {
        Some(match scalar {
            ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 => Self::Int,
            ScalarType::F16 if half => Self::Float,
            ScalarType::F32 | ScalarType::F64 => Self::Float,
            ScalarType::Utf8 => Self::Text,
            ScalarType::Bool => Self::Bool,
            ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone } => Self::Micros(timezone.clone()),
            ScalarType::DateDay | ScalarType::DateMilli => Self::Date,
            ScalarType::Uuid => Self::Uuid,
            _ => return None,
        })
    }
}

/// The non-null cell categories a schema type may yield, or `None` where any leg is outside these comparisons.
pub fn cell_kinds(logical: &LogicalType, half: bool) -> Option<Vec<CellKind>> {
    fn collect(logical: &LogicalType, half: bool, out: &mut Vec<CellKind>) -> Option<()> {
        match logical {
            LogicalType::Nothing => return None,
            LogicalType::Null => {}
            LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } => collect(inner, half, out)?,
            LogicalType::Union(legs) => for leg in legs { collect(leg, half, out)?; },
            LogicalType::Scalar(scalar) => {
                let kind = CellKind::of_scalar(scalar, half)?;
                if !out.contains(&kind) { out.push(kind); }
            }
            _ => return None,
        }
        Some(())
    }
    let mut kinds = Vec::new();
    collect(logical, half, &mut kinds)?;
    Some(kinds)
}

/// The cell category of a literal scalar value: `Some(None)` for null, `None` for a type outside these comparisons.
pub fn value_cell_kind(value: &Value, half: bool) -> Option<Option<CellKind>> {
    Some(match value {
        Value::Null => None,
        Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) => Some(CellKind::Int),
        Value::F16(_) if half => Some(CellKind::Float),
        Value::F32(_) | Value::F64(_) => Some(CellKind::Float),
        Value::Utf8(_) => Some(CellKind::Text),
        Value::Bool(_) => Some(CellKind::Bool),
        Value::Timestamp { unit: TimeUnit::Microsecond, timezone, .. } => Some(CellKind::Micros(timezone.clone())),
        Value::DateDay(_) | Value::DateMilli(_) | Value::Date(_) => Some(CellKind::Date),
        Value::Uuid(_) => Some(CellKind::Uuid),
        _ => return None,
    })
}

/// Whether `order_in` compares every pair of cells from `left` and `right` with the row evaluator's semantics, `None`
/// where some pair is outside these comparisons, and `Some(true)` where some pair is ordered by wall-clock ticks: a
/// date against a timestamp, or a zoned timestamp against a local one.
pub fn orderable(left: &[CellKind], right: &[CellKind]) -> Option<bool> {
    let mut wall_clock = false;
    for (l, r) in left.iter().flat_map(|l| right.iter().map(move |r| (l, r))) {
        match (l, r) {
            (CellKind::Int | CellKind::Float, CellKind::Int | CellKind::Float)
            | (CellKind::Text, CellKind::Text)
            | (CellKind::Bool, CellKind::Bool)
            | (CellKind::Date, CellKind::Date)
            | (CellKind::Uuid, CellKind::Uuid) => {}
            (CellKind::Micros(a), CellKind::Micros(b)) if a.is_some() == b.is_some() => {}
            (CellKind::Micros(_), CellKind::Micros(_)) | (CellKind::Date, CellKind::Micros(_)) | (CellKind::Micros(_), CellKind::Date) =>
                wall_clock = true,
            _ => return None,
        }
    }
    Some(wall_clock)
}

/// Whether `identical` compares every pair of cells from `left` and `right` with the row evaluator's semantics.
pub fn all_identical(left: &[CellKind], right: &[CellKind]) -> bool {
    left.iter().all(|l| right.iter().all(|r| matches!(
        (l, r),
        (CellKind::Int | CellKind::Float, CellKind::Int | CellKind::Float)
            | (CellKind::Text, CellKind::Text)
            | (CellKind::Bool, CellKind::Bool)
            | (CellKind::Uuid, CellKind::Uuid)
            | (CellKind::Date, CellKind::Date)
            | (CellKind::Micros(_), CellKind::Micros(_))
    )))
}

/// A comparable cell.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub enum Cell<'a> {
    Int(i64), Float(f64), Text(&'a str), Bool(bool), Micros(i64, Option<&'a str>),
    /// A date as its epoch day; a millisecond date reads as the day containing it, as the row evaluator orders it.
    Date(i64),
    /// A UUID as the big-endian integer of its bytes, which orders as the bytes do.
    Uuid(u128),
}

/// The cell of a scalar value, `Err` for a type no comparison here reads.
pub fn scalar(value: &Value, half: bool) -> Result<Option<Cell<'_>>, ()> {
    Ok(match value {
        Value::Null => None,
        Value::I8(value) => Some(Cell::Int(i64::from(*value))),
        Value::I16(value) => Some(Cell::Int(i64::from(*value))),
        Value::I32(value) => Some(Cell::Int(i64::from(*value))),
        Value::I64(value) => Some(Cell::Int(*value)),
        Value::F16(bits) if half => Some(Cell::Float(half::f16::from_bits(*bits).to_f64())),
        Value::F32(value) => Some(Cell::Float(f64::from(*value))),
        Value::F64(value) => Some(Cell::Float(*value)),
        Value::Utf8(value) => Some(Cell::Text(value)),
        Value::Bool(value) => Some(Cell::Bool(*value)),
        Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone } => Some(Cell::Micros(*value, timezone.as_deref())),
        Value::DateDay(_) | Value::DateMilli(_) | Value::Date(_) => Some(Cell::Date(value.date_days().ok_or(())?)),
        Value::Uuid(bytes) => Some(Cell::Uuid(u128::from_be_bytes(*bytes))),
        _ => return Err(()),
    })
}

/// Orders two cells as XTDB's expression engine does: `Ok(None)` where a numeric comparison involves NaN (unordered:
/// `=` and ordering predicates are false, `<>` is true), or `Err` where the pair is outside these comparisons.
pub fn order(left: Cell<'_>, right: Cell<'_>, equality_only: bool) -> Result<Option<Ordering>, ()> {
    // Equality is IEEE (`-0.0 = 0.0`, NaN unordered); non-NaN ordering is total (`-0.0 < 0.0`), matching the scalar
    // evaluator and XTDB's expression semantics.
    let floats = |a: f64, b: f64| -> Option<Ordering> {
        if a.is_nan() || b.is_nan() {
            None
        } else if equality_only {
            a.partial_cmp(&b)
        } else {
            Some(a.total_cmp(&b))
        }
    };
    match (left, right) {
        (Cell::Int(a), Cell::Int(b)) => Ok(Some(a.cmp(&b))),
        (Cell::Micros(a, zoned), Cell::Micros(b, other)) if zoned.is_some() == other.is_some() => Ok(Some(a.cmp(&b))),
        (Cell::Float(a), Cell::Float(b)) => Ok(floats(a, b)),
        // XTDB widens integer operands to double when comparing an integer with a float.
        (Cell::Int(a), Cell::Float(b)) => Ok(floats(a as f64, b)),
        (Cell::Float(a), Cell::Int(b)) => Ok(floats(a, b as f64)),
        // XTDB compares UTF-8 buffers as unsigned bytes (`util/compare-nio-buffers-unsigned`), for ASCII and non-ASCII alike.
        (Cell::Text(a), Cell::Text(b)) => Ok(Some(a.as_bytes().cmp(b.as_bytes()))),
        (Cell::Bool(a), Cell::Bool(b)) => Ok(Some(a.cmp(&b))),
        (Cell::Date(a), Cell::Date(b)) => Ok(Some(a.cmp(&b))),
        (Cell::Uuid(a), Cell::Uuid(b)) => Ok(Some(a.cmp(&b))),
        _ => Err(()),
    }
}

/// Orders two cells as `order` does, and a date or a timestamp against a timestamp of the other zoning as the row
/// evaluator orders them in the session `zone`: a date by its midnight, and a zoned timestamp by its wall-clock reading
/// where exactly one side is zoned, each side read with the scalar comparison's errors, the left one first.
/// `Ok(Err(()))` where such a pair needs a zone and none is known, or the pair is outside these comparisons.
pub fn order_in(left: Cell<'_>, right: Cell<'_>, equality_only: bool, zone: Option<&ZoneId>) -> rtdb_value::error::Result<Result<Option<Ordering>, ()>> {
    let zoned = |cell: Cell<'_>| matches!(cell, Cell::Micros(_, Some(_)));
    match (left, right) {
        (Cell::Date(_), Cell::Micros(..)) | (Cell::Micros(..), Cell::Date(_)) => {}
        (Cell::Micros(..), Cell::Micros(..)) if zoned(left) != zoned(right) => {}
        _ => return Ok(order(left, right, equality_only)),
    }
    let localize = zoned(left) != zoned(right);
    let wall = |cell: Cell<'_>| -> rtdb_value::error::Result<Result<i64, ()>> {
        Ok(Ok(match cell {
            Cell::Date(days) => TimeUnit::Microsecond.midnight_ticks(days)?,
            Cell::Micros(ticks, Some(_)) if localize => match zone {
                Some(zone) => TimeUnit::Microsecond.local_ticks(ticks, Some(zone))?,
                None => return Ok(Err(())),
            },
            Cell::Micros(ticks, _) => ticks,
            _ => return Ok(Err(())),
        }))
    };
    let Ok(a) = wall(left)? else { return Ok(Err(())) };
    let Ok(b) = wall(right)? else { return Ok(Err(())) };
    Ok(Ok(Some(a.cmp(&b))))
}

/// `===`: nulls are identical to each other, and two values are identical where they are of one category and equal
/// under SQL equality; `Err` where the pair is outside these comparisons.
pub fn identical(left: Option<Cell<'_>>, right: Option<Cell<'_>>) -> Result<bool, ()> {
    Ok(match (left, right) {
        (None, None) => true,
        (None, Some(_)) | (Some(_), None) => false,
        (Some(Cell::Int(a)), Some(Cell::Int(b))) => a == b,
        // Floats keep their category but compare by SQL equality, so NaN differs from itself.
        (Some(Cell::Float(a)), Some(Cell::Float(b))) => a == b,
        (Some(Cell::Int(_)), Some(Cell::Float(_))) | (Some(Cell::Float(_)), Some(Cell::Int(_))) => false,
        (Some(Cell::Text(a)), Some(Cell::Text(b))) => a == b,
        (Some(Cell::Bool(a)), Some(Cell::Bool(b))) => a == b,
        (Some(Cell::Uuid(a)), Some(Cell::Uuid(b))) => a == b,
        (Some(Cell::Date(a)), Some(Cell::Date(b))) => a == b,
        // Timestamps are equal only under the same zone label.
        (Some(Cell::Micros(a, zone)), Some(Cell::Micros(b, other))) => zone == other && a == b,
        _ => return Err(()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wall_clock_comparison_applies_the_session_offset_and_reports_overflow() {
        let zone = ZoneId::parse("+01:00").unwrap();
        let midnight = Cell::Date(0);
        let local_midnight = Cell::Micros(-3_600_000_000, Some("UTC"));
        assert_eq!(order_in(midnight, local_midnight, false, Some(&zone)).unwrap().unwrap(), Some(Ordering::Equal));
        let extreme = Cell::Micros(i64::MAX, Some("UTC"));
        assert_eq!(order_in(midnight, extreme, false, Some(&zone)).unwrap_err().code, "xtdb.expression/overflow-error");
    }
}
