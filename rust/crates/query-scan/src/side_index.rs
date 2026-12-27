//! The passive contract between scans and side-index plug-ins.

#[path = "side_index_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod side_index_step;
mod capture;

pub use capture::{HeldSections, PartitionCapture, ReadCharge, RouterRecords, SectionCapture};

use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use rtdb_budget::memory::MemoryBudget;
use rtdb_schema_vocab::index_declaration::{IndexDeclaration, IndexSpec, KindId};
use rtdb_plan::{AccessClaim, BoundParameters, ClaimProvider};
use rtdb_value::{
    error::Result,
    id::Iid,
    order::OrderBound,
    time::TemporalBounds,
};
use tokio_util::sync::CancellationToken;

use rtdb_plan::CandidateIids;

/// One candidate emitted by an ordered side-index stream with its sound upper/lower bound under the exact order key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedEntry {
    pub iid: Iid,
    pub bound: OrderBound,
}

pub type OrderedStream = BoxStream<'static, Result<OrderedEntry>>;

/// A producer can certify the next bound before doing the work to find another IID.
pub enum OrderedStep {
    Entry(OrderedEntry),
    Frontier(OrderBound),
}

pub type OrderedSteps = BoxStream<'static, Result<OrderedStep>>;

/// Exact SQL access only. A recall-only probe cannot supply either answer.
/// Visibility and residual evaluation stay with the scan.
pub enum IndexAnswer {
    /// Covers every qualifying IID, allowing false positives. Empty certifies no match.
    Candidates(CandidateIids),
    /// One nomination per IID across windows, with sound remaining bounds for the requested order.
    Ordered(OrderedStream),
    /// The order expression is NULL on a missing or NULL column, which has no posting.
    /// Resolve non-null occurrences from the stream and merge a separate primary NULL suffix.
    OrderedNonNull { stream: OrderedSteps, column: rtdb_plan::ColumnId },
}

/// Which signed nominations can witness a rank before row resolution.
#[derive(Clone, Copy)]
pub enum IndexPopulation {
    Unfiltered(Option<(Iid, Iid)>),
    /// A later filter can discard any nomination. Keep the full candidate stream.
    Residual(Option<(Iid, Iid)>),
}

impl IndexPopulation {
    pub fn may_contain(self, iid: Iid) -> bool {
        let range = match self {
            Self::Unfiltered(range) | Self::Residual(range) => range,
        };
        // The numeric order of big-endian words is the lexicographic order of IID bytes.
        side_index_step::may_contain(
            range.map(|(first, last)| (u128::from_be_bytes(first.0), u128::from_be_bytes(last.0))),
            u128::from_be_bytes(iid.0),
        )
    }
}

/// Passive read-time context handed to [`IndexReader::read`] for one captured partition.
pub struct PartitionReadContext<'a> {
    pub population: IndexPopulation,
    pub partition: &'a dyn SectionCapture,
    pub bounds: TemporalBounds,
    pub parameters: &'a BoundParameters,
    pub memory: &'a Arc<MemoryBudget>,
    pub cancellation: &'a CancellationToken,
    /// Ordered text claims use the scorer already admitted for their SQL order expression.
    pub text_scorer: Option<&'a Arc<rtdb_text::score::Scorer>>,
}

impl PartitionReadContext<'_> {
    /// The clock for index expiration within this scan's admitted bounds.
    pub fn index_clock(&self) -> i64 {
        self.partition.recorded_time().unwrap_or(self.bounds.system_time.lower()).0
    }
}

/// Passive read port implemented by each side-index plug-in.
///
/// Opens a claim for one captured partition before the first batch is emitted.
#[async_trait]
pub trait IndexReader: Send + Sync {
    fn kind(&self) -> KindId;

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<IndexAnswer>;
}

/// One signed index plug-in's passive planning and read ports.
#[derive(Clone)]
pub struct SideIndexPlugin {
    pub spec: Arc<dyn IndexSpec>,
    pub claims: Arc<dyn ClaimProvider>,
    pub reader: Arc<dyn IndexReader>,
}

#[cfg(test)]
mod tests {
    use super::{Iid, IndexPopulation};

    #[test]
    fn both_populations_use_closed_lexicographic_bounds() {
        let first = Iid(255_u128.to_be_bytes());
        let last = Iid(256_u128.to_be_bytes());
        for population in [IndexPopulation::Unfiltered, IndexPopulation::Residual] {
            assert!(population(None).may_contain(first));
            assert!(population(Some((first, last))).may_contain(first));
            assert!(population(Some((first, last))).may_contain(last));
            assert!(!population(Some((last, first))).may_contain(first));
            assert!(population(Some((last, last))).may_contain(last));
            assert!(!population(Some((last, last))).may_contain(first));
        }
    }
}
