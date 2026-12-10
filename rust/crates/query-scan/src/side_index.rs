//! The passive contract between scans and side-index plug-ins.

use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    derived::{Damage, DamageCause, DerivedBuilder, KindDescriptor},
    read::Partition,
    snapshot::Snapshot,
};
use rtdb_format::derived::{IndexDeclaration, IndexSpec, KindId};
use rtdb_plan::{AccessClaim, BoundParameters, ClaimProvider};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{Anomaly, FaultKind, Kind, NotFoundKind, Result},
    id::Iid,
    order::OrderBound,
    time::TemporalBounds,
};
use tokio_util::sync::CancellationToken;

use crate::CandidateIids;

/// Closed host decline vocabulary: every other failure propagates as `Err` and fails the query.
/// A damaged decline names the artefact the reader could not use, so the policy can post its repair.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Decline {
    NotCovered,
    OverBudget,
    Damaged(Damage),
}

impl Decline {
    /// The decline for `artefact` when reading it failed with `error`: `Damaged` for a missing or corrupt object,
    /// `OverBudget` for exhausted read memory, and `Err` for every other fault (K-17).
    pub fn of_read_error(artefact: &ObjectKey, error: Anomaly) -> Result<Self> {
        let cause = match error.kind {
            Kind::NotFound(NotFoundKind::MissingObject) => DamageCause::Missing,
            Kind::Fault(FaultKind::CorruptObject) => DamageCause::Corrupt,
            Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted) => return Ok(Self::OverBudget),
            _ => return Err(error),
        };
        Ok(Self::Damaged(Damage { artefact: artefact.clone(), cause }))
    }

    /// The decline for a covering record whose receipt does not decode or does not match its declaration.
    pub fn corrupt(artefact: &ObjectKey) -> Self {
        Self::Damaged(Damage { artefact: artefact.clone(), cause: DamageCause::Corrupt })
    }

    pub const fn reason_label(&self) -> &'static str {
        match self {
            Self::NotCovered => "not_covered",
            Self::OverBudget => "over_budget",
            Self::Damaged(Damage { cause: DamageCause::Missing, .. }) => "damaged_missing",
            Self::Damaged(Damage { cause: DamageCause::Corrupt, .. }) => "damaged_corrupt",
        }
    }
}

/// One candidate emitted by an ordered side-index stream with its sound upper/lower bound under the exact order key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedEntry {
    pub iid: Iid,
    pub bound: OrderBound,
}

pub type OrderedStream = BoxStream<'static, Result<OrderedEntry>>;

/// What a plug-in reader returns for a partition: IIDs or bound-ordered IIDs only, never rows, values or visibility.
pub enum IndexAnswer {
    Candidates(CandidateIids),
    Ordered(OrderedStream),
}

/// Whole-partition outcome from [`IndexReader::read`].
pub enum ReadOutcome {
    Answer(IndexAnswer),
    Decline(Decline),
}

/// Passive read-time context handed to [`IndexReader::read`] for one captured partition.
pub struct PartitionReadContext<'a> {
    pub database: &'a str,
    pub partition: &'a Partition,
    pub storage: &'a Arc<BufferPool>,
    pub bounds: TemporalBounds,
    pub parameters: &'a BoundParameters,
    pub memory: &'a Arc<MemoryBudget>,
    pub cancellation: &'a CancellationToken,
}

impl PartitionReadContext<'_> {
    pub fn snapshot(&self) -> &Snapshot { self.partition.snapshot() }
}

/// Passive read port implemented by each side-index plug-in.
///
/// Serves a claim against one captured partition, answering or declining for the whole partition before the
/// first batch is emitted.
#[async_trait]
pub trait IndexReader: Send + Sync {
    fn kind(&self) -> KindId;

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome>;
}

/// One side-index plug-in's complete bundle of descriptor and passive ports.
#[derive(Clone)]
pub struct SideIndexPlugin {
    pub descriptor: KindDescriptor,
    pub spec: Arc<dyn IndexSpec>,
    pub claims: Arc<dyn ClaimProvider>,
    pub reader: Arc<dyn IndexReader>,
    pub builder: Arc<dyn DerivedBuilder>,
}
