#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod counts;
pub mod coverage;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decimal_sum;
pub mod relational;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod shown;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod signed384;
pub mod text_top_k;
pub mod top_k;

use rtdb_value::exact_sum::decimal_mean;

pub use counts::Refusal;
pub(crate) use decimal_sum::DecimalAccumulator;
pub use relational::{JoinKeyMode, JoinKeyPair, JoinStepSpec};
pub use text_top_k::{TextAnalyzerKind, TextCandidate, TextCorpusMode, TextQuery, TextStatistics};
pub use top_k::RankedIndexVersion;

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

impl DecimalAccumulator {
    /// The total where a decimal of 38 digits holds it. A fresh read and a live query both ask here.
    pub fn shown(&self) -> Option<(i128, Value)> {
        let unscaled = self.total().to_i128()?;
        Some((unscaled, Value::decimal(unscaled, u32::from(self.scale()))?))
    }

    pub fn answer<V>(&self) -> Result<Cell<V>, Refusal> {
        if self.contributors() == 0 {
            return Ok(Cell::Null);
        }
        let (unscaled, _) = self.shown().ok_or(Refusal::Overflow)?;
        Ok(Cell::Decimal { scale: self.scale(), unscaled })
    }

    /// Snapshot narrowing: `Value::Null` when empty or outside 38-digit decimal range.
    pub(crate) fn answer_value(&self) -> Value {
        if self.contributors() == 0 {
            return Value::Null;
        }
        self.shown().map_or(Value::Null, |(_, value)| value)
    }

    /// The mean of the exact sum, rounded once as `rtdb_value::exact_sum` rounds every average.
    pub fn average<V>(&self) -> Result<Cell<V>, Refusal> {
        let count = u64::try_from(self.contributors()).map_err(|_| Refusal::InvalidMultiplicity)?;
        live_cell(exact_mean(decimal_mean(self.total().limbs, self.scale(), count)))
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
