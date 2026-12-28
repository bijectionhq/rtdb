#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod counts;
pub mod coverage;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_sum;
#[path = "maintained_w45_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod maintained_w45_step;
pub mod relational;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod shown;
pub mod text_top_k;
pub mod top_k;

pub use counts::Refusal;
pub(crate) use decimal_sum::DecimalGroup;
pub use relational::{JoinKeyMode, JoinKeyPair, JoinStepSpec};
pub use text_top_k::{TextAnalyzerKind, TextCandidate, TextCorpusMode, TextQuery, TextStatistics};
pub use top_k::RankedIndexVersion;

use maintained_w45_step::Live;
use crate::model::{F64, Value};
use crate::shown_sum::{self, Exact, Shown};

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Maintained read refused: {self:?}")
    }
}

impl std::error::Error for Refusal {}

#[derive(Clone, Debug, PartialEq)]
pub enum Cell<V> {
    Null,
    Integer(i64),
    Float(F64),
    Decimal { scale: u8, unscaled: i128 },
    Ordered(V),
}

impl DecimalGroup {
    /// The total where a decimal of 38 digits holds it. A fresh read and a live query both ask here.
    pub fn shown(&self) -> Option<(i128, Value)> {
        let unscaled = self.total().unscaled_at(self.scale())?;
        Some((unscaled, Value::decimal(unscaled, u32::from(self.scale()))?))
    }

    pub fn answer<V>(&self) -> Result<Cell<V>, Refusal> {
        let total = maintained_w45_step::needs_total(self.contributors())
            .then(|| self.shown().map(|(unscaled, _)| unscaled));
        match maintained_w45_step::live_total(total) {
            Live::Empty => Ok(Cell::Null),
            Live::Decimal(unscaled) => Ok(Cell::Decimal { scale: self.scale(), unscaled }),
            Live::Overflow => Err(Refusal::Overflow),
        }
    }

    /// Snapshot narrowing: `Value::Null` when empty or outside 38-digit decimal range.
    pub(crate) fn answer_value(&self) -> Value {
        let total = maintained_w45_step::needs_total(self.contributors())
            .then(|| self.shown().map(|(_, value)| value));
        maintained_w45_step::snapshot_total(total, Value::Null)
    }

    /// The mean of the exact sum, rounded once as `rtdb_storage_encoding::exact_sum` rounds every average.
    pub fn average<V>(&self) -> Result<Cell<V>, Refusal> {
        live_cell(exact_mean(self.total().average()))
    }
}

pub fn exact_mean(mean: Option<f64>) -> Exact { mean.map_or(Exact::Empty, |mean| Exact::Double(mean.to_bits())) }

/// A sum or a mean as a live query publishes it: what a fresh read shows, or a refusal, since a maintained answer cannot
/// present overflow as an all-null group.
pub fn live_cell<V>(sum: Exact) -> Result<Cell<V>, Refusal> {
    Ok(match shown_sum::live(sum).ok_or(Refusal::Overflow)? {
        Shown::Null => Cell::Null,
        Shown::Integer(sum) => Cell::Integer(sum),
        Shown::Double(bits) => Cell::Float(F64(f64::from_bits(bits))),
    })
}

#[test]
fn decimal_group_restores_the_finest_remaining_scale() -> Result<(), Refusal> {
    let mut group = DecimalGroup::new(0);
    group.change_widening(1, 15, 1)?;
    group.change_widening(3, 125, 1)?;
    assert_eq!(group.answer::<()>(), Ok(Cell::Decimal { scale: 3, unscaled: 1625 }));
    let before = group.clone();
    assert!(group.change_widening(2, 10, -1).is_err());
    assert_eq!(group, before);
    group.change_widening(3, 125, -1)?;
    assert_eq!(group.answer::<()>(), Ok(Cell::Decimal { scale: 1, unscaled: 15 }));
    Ok(())
}

#[test]
fn an_empty_decimal_group_and_an_overflow_differ_only_in_live_answers() -> Result<(), Refusal> {
    let mut group = DecimalGroup::new(0);
    assert_eq!(group.answer::<()>(), Ok(Cell::Null));
    assert_eq!(group.answer_value(), Value::Null);
    let largest = 10_i128.pow(38) - 1;
    group.change(0, largest, 1)?;
    group.change(0, 1, 1)?;
    assert_eq!(group.answer::<()>(), Err(Refusal::Overflow));
    assert_eq!(group.answer_value(), Value::Null);
    group.change(0, largest, -1)?;
    assert_eq!(group.answer::<()>(), Ok(Cell::Decimal { scale: 0, unscaled: 1 }));
    assert_eq!(group.answer_value(), Value::Decimal { scale: 0, unscaled: 1 });
    Ok(())
}

#[test]
fn a_contributing_zero_is_a_decimal_until_retracted() -> Result<(), Refusal> {
    let mut group = DecimalGroup::new(2);
    assert_eq!(group.answer::<()>()?, Cell::Null);
    group.change(2, 0, 1)?;
    assert_eq!(group.answer::<()>()?, Cell::Decimal { scale: 2, unscaled: 0 });
    assert_ne!(group.answer_value(), Value::Null);
    group.change(2, 0, -1)?;
    assert_eq!(group.answer_value(), Value::Null);
    Ok(())
}
