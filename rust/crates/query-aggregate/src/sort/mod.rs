use std::{cmp::Ordering, sync::Arc};
use rtdb_budget::memory::MemoryReservation;
use rtdb_expr::{ordered_compare_in_timezone, validate_order_type};
use rtdb_plan::{Schema, SortExpr};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result, value::Value};

mod batches;
mod select_prefix;
mod work;

pub use batches::BatchSort;
pub use work::{RunFile, RunReader, RunWriter, SortOptions, SortWork};
use rtdb_query_columnar::BatchWork;

const BLOCK_ROWS: usize = 102_400;
const MERGE_FAN_IN: usize = 4;

struct SortPlan { schema: Schema, order: Vec<SortExpr>, limit: u64, work: Arc<dyn SortWork> }
impl SortPlan {
    fn compare_cell(&self, left: &Value, right: &Value, order: &SortExpr) -> Result<Ordering> {
        let comparison = ordered_compare_in_timezone(left, right, order.nulls_first, self.work.timezone())?;
        if order.descending && !matches!(left, Value::Null | Value::Undefined) && !matches!(right, Value::Null | Value::Undefined) {
            Ok(comparison.reverse())
        } else {
            Ok(comparison)
        }
    }
}

pub(crate) fn sort_scratch_bytes(len: usize) -> Result<usize> {
    len.checked_mul(std::mem::size_of::<usize>()).ok_or_else(sort_size_error)
}

/// Stable fallible merge sort over indices under a total order.
pub(crate) fn stable_sort(
    values: &mut [usize],
    mut compare: impl FnMut(usize, usize) -> Result<Ordering>,
) -> Result<()> {
    if values.len() < 2 {
        return Ok(());
    }
    let mut scratch = vec![0usize; values.len()];
    merge_sort(values, &mut scratch, &mut compare)
}

fn merge_sort(
    values: &mut [usize],
    scratch: &mut [usize],
    compare: &mut impl FnMut(usize, usize) -> Result<Ordering>,
) -> Result<()> {
    let len = values.len();
    if len < 2 {
        return Ok(());
    }
    let mid = len / 2;
    merge_sort(&mut values[..mid], &mut scratch[..mid], compare)?;
    merge_sort(&mut values[mid..], &mut scratch[mid..], compare)?;
    let (mut left, mut right, mut out) = (0usize, mid, 0usize);
    while left < mid && right < len {
        if compare(values[left], values[right])? != Ordering::Greater {
            scratch[out] = values[left];
            left += 1;
        } else {
            scratch[out] = values[right];
            right += 1;
        }
        out += 1;
    }
    if left < mid {
        scratch[out..out + (mid - left)].copy_from_slice(&values[left..mid]);
        out += mid - left;
    }
    if right < len {
        scratch[out..out + (len - right)].copy_from_slice(&values[right..len]);
    }
    values.copy_from_slice(&scratch[..len]);
    Ok(())
}

pub struct Indices { pub values: Vec<usize>, _reservation: Arc<MemoryReservation> }
pub fn sort_ordinals(len: usize, context: &dyn BatchWork, mut compare: impl FnMut(usize, usize) -> Result<Ordering>) -> Result<Indices> {
    let scratch = sort_scratch_bytes(len)?;
    let bytes = len.checked_mul(std::mem::size_of::<usize>()).and_then(|size|size.checked_add(scratch)).and_then(|size|size.checked_add(256)).ok_or_else(sort_size_error)?;
    let reservation = context.memory().reserve(bytes)?;
    let mut indices: Vec<_> = (0..len).collect();
    let compare = |left: usize,right: usize| {
        context.check_cancelled()?;
        compare(left,right)
    };
    stable_sort(&mut indices, compare)?;
    Ok(Indices { values: indices,_reservation: reservation })
}

enum KeyObservation {
    Utf8(usize),
    Binary(usize),
    Decoded(Value),
}

impl KeyObservation {
    fn logical_type(&self) -> LogicalType {
        match self {
            Self::Utf8(_) => LogicalType::Scalar(ScalarType::Utf8),
            Self::Binary(_) => LogicalType::Scalar(ScalarType::Binary),
            Self::Decoded(value) => value.logical_type(),
        }
    }

    fn retained_bytes(&self) -> Result<usize> {
        match self {
            Self::Utf8(len) | Self::Binary(len) => len.checked_add(std::mem::size_of::<Value>()).ok_or_else(sort_size_error),
            Self::Decoded(value) => value.retained_bytes(),
        }
    }
}

/// The declared key types joined with every key observed; `seen` holds key-type tuples already joined, which change nothing.
struct KeyTypes { values: Vec<LogicalType>, seen: Vec<Vec<LogicalType>>, _reservation: Arc<MemoryReservation> }
impl KeyTypes {
    fn declared(plan: &SortPlan) -> Result<Self> {
        let values = plan.work.declared_key_types(&plan.schema, &plan.order)?;
        Self::new(values, plan)
    }
    fn new(values: Vec<LogicalType>, plan: &SortPlan) -> Result<Self> {
        let reservation = plan.work.memory().reserve(type_bytes(&values)?.saturating_mul(17))?;
        Ok(Self { values, seen: Vec::new(), _reservation: reservation })
    }
    fn observe(&mut self, values: &[KeyObservation], plan: &SortPlan) -> Result<()> {
        if values.len() != self.values.len() { return Err(invalid("sort-state", "Sort key metadata width changed")); }
        let types: Vec<LogicalType> = values.iter().map(KeyObservation::logical_type).collect();
        if self.seen.contains(&types) { return Ok(()); }
        let bound = values.iter().try_fold(type_bytes(&self.values)?, |sum, value| sum.checked_add(value.retained_bytes()?).ok_or_else(sort_size_error))?;
        let _temporary = plan.work.memory().reserve(bound.checked_mul(16).and_then(|n| n.checked_add(4096)).ok_or_else(sort_size_error)?)?;
        let values = self.values.iter().zip(&types).map(|(ty, value)| ty.join(value)).collect();
        let mut seen = std::mem::take(&mut self.seen);
        *self = Self::new(values, plan)?;
        if seen.len() == 16 { seen.remove(0); }
        seen.push(types);
        self.seen = seen;
        Ok(())
    }
    fn validate(&self) -> Result<()> { for ty in &self.values { validate_order_type(ty)?; } Ok(()) }
}
/// Whether comparing keys of these types is a total preorder that never fails.
/// Only then does the stable sort of a block's first rows and the remaining input place first what a stable sort of everything does.
/// Interval comparisons can refuse months, and integers compare exactly among themselves but through doubles against inexact numbers.
fn orders_consistently(types: &[LogicalType]) -> bool {
    use rtdb_value::logical::ScalarType as S;
    types.iter().all(|ty| {
        let legs = ty.legs();
        let interval = legs.iter().any(|leg| matches!(leg, LogicalType::Scalar(S::Interval(_) | S::IntervalMonthDayMicro)));
        let exact = legs.iter().any(|leg| matches!(leg, LogicalType::Scalar(S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64)));
        let inexact = legs.iter().any(|leg| matches!(leg, LogicalType::Scalar(S::F16 | S::F32 | S::F64 | S::Decimal { .. })));
        !interval && !(exact && inexact)
    })
}
fn type_bytes(types: &Vec<LogicalType>) -> Result<usize> {
    let base = types.capacity().checked_mul(std::mem::size_of::<LogicalType>()).and_then(|n| n.checked_add(256)).ok_or_else(sort_size_error)?;
    types.iter().try_fold(base, |sum, ty| sum.checked_add(ty.retained_bytes()?).ok_or_else(sort_size_error))
}

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

pub fn sort_size_error() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect("rtdb.query/sort-size", "Sort state exceeds addressable memory")
        .with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded)
}
