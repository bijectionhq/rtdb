//! The passive contract between scans and side-index plug-ins.

#[path = "side_index_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod side_index_step;

use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use rtdb_budget::memory::MemoryBudget;
use rtdb_schema_vocab::index_declaration::{IndexDeclaration, IndexSpec, KindId};
use rtdb_index::{router::CommittedRouter, section::{IndexRead, SectionKey}};
use rtdb_storage_encoding::{coord::Version, id::Iid, index_key::KeyRange, order::OrderBound};
use {rtdb_value::{error::Result, timestamp::Timestamp, time::TemporalBounds}, rtdb_storage_encoding::id::TableRef};

use crate::{AccessClaim, BoundParameters, CandidateIids, ClaimProvider};

/// The signed sections of one projection, held for as long as the plug-in reads them.
pub trait HeldSections: Send + Sync {
    /// The logical places that these sections serve.
    fn places(&self) -> &[Vec<u8>];

    fn read(&self) -> IndexRead<'_>;
}

/// One captured partition as a side-index plug-in reads it: the facts of its cut, and its signed sections at that cut.
#[async_trait]
pub trait SectionCapture: Send + Sync {
    /// The version at which the partition answers.
    fn version(&self) -> Version;

    /// The time of the data at the cut, if the partition recorded one.
    fn recorded_time(&self) -> Option<Timestamp>;

    /// Whether writes that no log holds yet lie over the cut.
    fn has_overlays(&self) -> bool;

    /// Whether `table` lies in its home place alone.
    fn is_home(&self, table: &TableRef) -> bool;

    /// The key of the projection that `declaration` maintains at `ordinal`. A declaration that the cut does not hold is refused.
    fn section_key(&self, declaration: &IndexDeclaration, ordinal: usize) -> Result<SectionKey>;

    /// Opens a projection with the writes of its transaction. `home_range` bounds the read of a table in its home place.
    async fn sections(&self, declaration: &IndexDeclaration, ordinal: usize, home_range: &KeyRange) -> Result<Box<dyn HeldSections>>;

    /// Opens the cells of one committed router, in the one place that it routes.
    async fn router_sections(&self, declaration: &IndexDeclaration, router: &CommittedRouter) -> Result<Box<dyn HeldSections>>;

    /// Opens an admission against this partition's read budget.
    fn admission(&self) -> Result<Box<dyn ReadCharge>>;

    /// Reads the committed routers and transfers their admission to the nomination set.
    async fn routers(&self) -> Result<(Vec<CommittedRouter>, Box<dyn ReadCharge>)>;
}

/// A read keeps its charge until it releases the candidates or ordered stream.
pub trait ReadCharge: Send + Sync {
    fn charge(&mut self, bytes: u64) -> Result<()>;
    fn release(&mut self, bytes: u64);
    fn budget(&self) -> &Arc<MemoryBudget>;
}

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
    /// A bound operand cannot safely narrow the scan. Evaluate the original expressions on primary rows.
    Primary,
    /// Covers every qualifying IID, allowing false positives. Empty certifies no match.
    Candidates(CandidateIids),
    /// One nomination per IID across windows, with sound remaining bounds for the requested order.
    Ordered(OrderedStream),
    /// A producer may announce bounds between nominations. A sparse order
    /// needs a primary NULL suffix only when the predicates admit NULLs.
    OrderedWithFrontiers { stream: OrderedSteps, null_suffix: Option<crate::ColumnId> },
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
    pub cancelled: Arc<dyn Fn() -> bool + Send + Sync>,
    /// Ordered text claims use the scorer already admitted for their SQL order expression.
    pub text_scorer: Option<&'a Arc<rtdb_text::score::Scorer>>,
}

impl PartitionReadContext<'_> {
    /// The clock for index expiration within this scan's admitted bounds.
    pub fn index_clock(&self) -> i64 {
        side_index_step::expiration_clock(
            self.partition.recorded_time().map(|time| time.0),
            self.bounds.system_time.lower().0,
        )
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
    fn only_a_missing_recorded_time_uses_the_system_lower_bound() {
        use super::side_index_step::expiration_clock;
        assert_eq!(expiration_clock(None, -7), -7);
        assert_eq!(expiration_clock(Some(0), 9), 0);
        assert_eq!(expiration_clock(Some(9), -7), 9);
    }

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
