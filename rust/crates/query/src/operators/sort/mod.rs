#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sort_step;

use super::{invalid, key_kind};
use std::{cmp::Ordering, sync::Arc};
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{Schema, SortExpr};
use {rtdb_value::error::Result, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    value::Value,
}};

mod batches;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batches_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_cutoff;
mod flat_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kind;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stable;
mod top_k;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod top_rows;
mod work;

pub use batches::BatchSort;
pub use work::{RunFile, RunReader, RunWriter, SortOptions, SortWork};
use rtdb_columnar::BatchWork;

const BLOCK_ROWS: usize = 102_400;
const MERGE_FAN_IN: usize = 4;

struct SortPlan { schema: Arc<Schema>, order: Vec<SortExpr>, limit: u64, work: Arc<dyn SortWork> }

pub(crate) fn sort_scratch_bytes(len: usize) -> Result<usize> {
    sort_step::array_bytes(len, std::mem::size_of::<usize>()).ok_or_else(sort_size_error)
}

/// Rows `0..len` in a stable order. The first refused comparison ends the sort.
pub(crate) fn stable_sort(len: usize, mut compare: impl FnMut(usize, usize) -> Result<Ordering>) -> Result<Vec<usize>> {
    stable::stable_order(len, &mut compare, |compare, left, right| {
        let after = order_step::stands_after(compare(left, right)?);
        Ok((compare, after))
    })
}

pub struct Indices { pub values: Vec<usize>, _reservation: Arc<MemoryReservation> }
pub fn sort_ordinals(len: usize, context: &dyn BatchWork, mut compare: impl FnMut(usize, usize) -> Result<Ordering>) -> Result<Indices> {
    let scratch = sort_scratch_bytes(len)?;
    let bytes = sort_step::ordinal_bytes(scratch).ok_or_else(sort_size_error)?;
    let reservation = context.memory().reserve(bytes)?;
    let compare = |left: usize,right: usize| {
        context.check_cancelled()?;
        compare(left,right)
    };
    Ok(Indices { values: stable_sort(len, compare)?, _reservation: reservation })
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
            Self::Utf8(len) | Self::Binary(len) => sort_step::retained_bytes(std::mem::size_of::<Value>(), *len).ok_or_else(sort_size_error),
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
        let reservation = plan.work.memory().reserve(sort_step::type_reservation(type_bytes(&values)?))?;
        Ok(Self { values, seen: Vec::new(), _reservation: reservation })
    }
    fn observe(&mut self, values: &[KeyObservation], plan: &SortPlan) -> Result<()> {
        if !sort_step::same_width(values.len(), self.values.len()) { return Err(invalid(super::errors::SORT_STATE, "Sort key metadata width changed")); }
        let types: Vec<LogicalType> = values.iter().map(KeyObservation::logical_type).collect();
        if !order_step::joins_types(self.seen.iter().position(|seen| *seen == types)) { return Ok(()); }
        let bound = values.iter().try_fold(type_bytes(&self.values)?, |sum, value| sort_step::retained_bytes(sum, value.retained_bytes()?).ok_or_else(sort_size_error))?;
        let _temporary = plan.work.memory().reserve(sort_step::join_bytes(bound).ok_or_else(sort_size_error)?)?;
        let values = self.values.iter().zip(&types).map(|(ty, value)| ty.join(value)).collect();
        let mut seen = std::mem::take(&mut self.seen);
        *self = Self::new(values, plan)?;
        if sort_step::evict_oldest(seen.len()) { seen.remove(0); }
        seen.push(types);
        self.seen = seen;
        Ok(())
    }
    fn validate(&self) -> Result<()> {
        for ty in &self.values { rtdb_lang::validate_sort_key_types(ty)?; }
        Ok(())
    }
}
/// Whether comparing keys of these types is a total preorder that never fails.
/// Only then does the stable sort of a block's first rows and the remaining input place first what a stable sort of everything does.
/// URI and interval comparisons can refuse, so they are left out.
/// Numbers of every type compare by their exact values, so a key that mixes integers with other numbers is a total preorder too. It is left out here, and such a sort reads all its input.
fn orders_consistently(types: &[LogicalType]) -> bool {
    types.iter().all(|ty| {
        let legs = ty.legs().iter().fold(order_step::no_legs(), |legs, leg| order_step::with_leg(legs, leg_class(leg)));
        sort_step::consistent(legs.may_refuse, legs.exact, legs.inexact)
    })
}
fn leg_class(leg: &LogicalType) -> order_step::LegClass {
    match leg {
        LogicalType::Scalar(ty) => order_step::scalar_class(ty),
        _ => order_step::LegClass::Plain,
    }
}
fn type_bytes(types: &Vec<LogicalType>) -> Result<usize> {
    let base = sort_step::type_array_bytes(types.capacity(), std::mem::size_of::<LogicalType>()).ok_or_else(sort_size_error)?;
    types.iter().try_fold(base, |sum, ty| sort_step::retained_bytes(sum, ty.retained_bytes()?).ok_or_else(sort_size_error))
}

pub fn sort_size_error() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(super::errors::SORT_SIZE, "Sort state exceeds addressable memory")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mixed_numeric_key_blocks_partial_sort_in_either_leg_order() {
        let integer = LogicalType::Scalar(ScalarType::U64);
        let float = LogicalType::Scalar(ScalarType::F32);
        assert!(!orders_consistently(&[integer.join(&float)]));
        assert!(!orders_consistently(&[float.join(&integer)]));
        assert!(orders_consistently(&[integer, float]));
        assert!(orders_consistently(&[LogicalType::Scalar(ScalarType::I16).maybe()]));
        assert!(!orders_consistently(&[LogicalType::Scalar(ScalarType::Uri).maybe()]));
        assert!(!orders_consistently(&[LogicalType::Scalar(ScalarType::IntervalMonthDayMicro)]));
    }

    #[test]
    fn ordinal_merge_compares_the_right_half_first_and_keeps_stable_ties() {
        let mut compared = Vec::new();
        let keys = [0, 1, 1];
        let ordinals = stable_sort(3, |left, right| {
            compared.push((left, right));
            Ok(keys[left].cmp(&keys[right]))
        }).unwrap();
        assert_eq!(compared, [(1, 2), (0, 1)]);
        assert_eq!(ordinals, [0, 1, 2]);
    }

    #[test]
    fn ordinal_merge_stops_at_the_first_comparison_refusal() {
        let mut compared = Vec::new();
        let refused = stable_sort(3, |left, right| {
            compared.push((left, right));
            Err(sort_size_error())
        }).unwrap_err();
        assert_eq!(refused, sort_size_error());
        assert_eq!(compared, [(1, 2)]);
    }
}
