#[path = "scan_parts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan_parts_step;
use scan_parts_step as step;

use std::{collections::VecDeque, num::NonZeroUsize, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::ColumnBatch;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::{FragmentDispatch, PartitionScan, ScanCounts, ScanEvaluator, ScanFragment, ScanFragmenter, ScanObservation, invalid};
use crate::fragment_source::{Refusal, Source, source};

/// One source of a scan's rows: a partition this node reads, or a fragment of one that another node may read for it.
pub type ScanPart<W> = step::Part<PartitionScan<W>, Fragment<W>, ColumnBatch>;

/// Only an undecided fragment owns both a remote attempt and the captured local scan.
/// A committed reply, including an empty one, can never restart the partition.
pub enum Fragment<W: ScanEvaluator> {
    Pending { request: Arc<ScanFragment>, fallback: PartitionScan<W> },
    Dispatched { dispatch: FragmentDispatch, fallback: PartitionScan<W> },
    Remote(VecDeque<ColumnBatch>),
    Local(PartitionScan<W>),
    Failed,
}

impl<W: ScanEvaluator> Fragment<W> {
    fn dispatch(&mut self, fragmenter: &Arc<dyn ScanFragmenter>, memory: &Arc<MemoryBudget>) {
        let prior = std::mem::replace(self, Self::Failed);
        let Self::Pending { request, fallback } = prior else {
            *self = prior;
            return;
        };
        let peer = Arc::clone(fragmenter);
        let memory = Arc::clone(memory);
        let work = Box::pin(async move { peer.dispatch(&request, &memory).await });
        *self = Self::Dispatched { dispatch: fragmenter.start(work), fallback };
    }

    async fn next_batch(&mut self, memory: &Arc<MemoryBudget>, observation: &dyn ScanObservation) -> Result<Option<ColumnBatch>> {
        loop {
            match self {
                Self::Remote(batches) => return Ok(batches.pop_front()),
                Self::Pending { fallback, .. } | Self::Local(fallback) => return fallback.next_batch().await,
                Self::Failed => return Err(invalid(crate::errors::FRAGMENT_STATE, "A failed fragment has no further rows")),
                Self::Dispatched { .. } => self.finish_dispatch(memory, observation).await?,
            }
        }
    }

    async fn finish_dispatch(&mut self, memory: &Arc<MemoryBudget>, observation: &dyn ScanObservation) -> Result<()> {
        // Cancellation while awaiting either future leaves no authority to restart.
        let Self::Dispatched { dispatch, fallback } = std::mem::replace(self, Self::Failed) else {
            return Err(invalid(crate::errors::FRAGMENT_STATE, "A fragment changed state before its reply was read"));
        };
        let reply = Self::answered(dispatch, memory, observation).await?;
        *self = match step::commit_reply(reply, fallback) {
            step::Reply::Remote(batches) => Self::Remote(batches),
            step::Reply::Local(scan) => Self::Local(scan),
        };
        Ok(())
    }

    async fn answered(dispatch: FragmentDispatch, memory: &Arc<MemoryBudget>, observation: &dyn ScanObservation) -> Result<Option<VecDeque<ColumnBatch>>> {
        let told = async {
            let Some(reply) = dispatch.await? else { return Ok(None); };
            reply.await.map(Some)
        }.await;
        match source(told.map_err(|error| { let says = refusal(&error); (error, says) })) {
            Source::Own => Ok(None),
            Source::Nobody(error) => Err(error),
            Source::Peer(bytes) => Self::decode_reply(bytes, memory, observation).map(Some),
        }
    }

    fn decode_reply(
        bytes: rtdb_ipc::fragment::FragmentBytes, memory: &Arc<MemoryBudget>, observation: &dyn ScanObservation,
    ) -> Result<VecDeque<ColumnBatch>> {
        let bytes = bytes.into_ipc_buffer();
        if !observation.observes_projection() {
            return rtdb_format::decode_batches(bytes, memory).map(Into::into);
        }
        let mut delta = ScanCounts::default();
        let batches = rtdb_format::decode_batches_observed(bytes, memory, |batch| delta.record_decoded(batch))?;
        observation.record_scan(delta);
        Ok(batches.into())
    }
}

/// What the error of a fragment's node says of the rows.
fn refusal(error: &Anomaly) -> Refusal {
    Refusal {
        definite: step::definite(
            error.code.name == rtdb_unit_contract::error::ERASED_UNDER_VIEW.name,
            error.code.name == rtdb_fold_persisted::errors::BASIS_RETIRED.name,
        ),
        unavailable: error.category() == AnomalyCategory::Unavailable,
        // A node of an earlier build cannot read an expression that it does not know.
        unread: error.code.name == rtdb_format::errors::FRAGMENT_DECODE.name,
    }
}

impl<W: ScanEvaluator> ScanPart<W> {
    async fn read_part(&mut self, memory: &Arc<MemoryBudget>, observation: &dyn ScanObservation) -> Result<Option<ColumnBatch>> {
        match self {
            Self::Local(partition) => partition.next_batch().await,
            Self::Fragment(fragment) => fragment.next_batch(memory, observation).await,
            Self::Resolved(batch) => Ok(step::take_once(batch)),
        }
    }

    pub fn resolved(batch: ColumnBatch) -> Self {
        step::resolved(batch)
    }

    pub fn fragment(request: Arc<ScanFragment>, fallback: PartitionScan<W>) -> Self {
        step::fragment(Fragment::Pending { request, fallback })
    }

    pub fn partition(&self) -> Option<&PartitionScan<W>> {
        match self {
            Self::Local(partition) => Some(partition),
            Self::Fragment(Fragment::Pending { fallback, .. } | Fragment::Dispatched { fallback, .. }
                | Fragment::Local(fallback)) => Some(fallback),
            Self::Fragment(Fragment::Remote(_) | Fragment::Failed) | Self::Resolved(_) => None,
        }
    }

    pub fn partition_mut(&mut self) -> Option<&mut PartitionScan<W>> {
        match self {
            Self::Local(partition) => Some(partition),
            Self::Fragment(Fragment::Pending { fallback, .. } | Fragment::Dispatched { fallback, .. }
                | Fragment::Local(fallback)) => Some(fallback),
            Self::Fragment(Fragment::Remote(_) | Fragment::Failed) | Self::Resolved(_) => None,
        }
    }
}

/// Exact-route scan parts (union across partitions; the only variant that may hold remote fragments).
pub struct UnionParts<W: ScanEvaluator> {
    parts: VecDeque<ScanPart<W>>,
    prefix: Option<NonZeroUsize>,
    fragmenter: Option<Arc<dyn ScanFragmenter>>,
    observation: Arc<dyn ScanObservation>,
    memory: Arc<MemoryBudget>,
}

impl<W: ScanEvaluator> UnionParts<W> {
    fn can_filter(&self) -> bool {
        let all_eligible = self.parts.iter().all(|part| {
            step::filter_target(part).is_some_and(PartitionScan::can_filter_before_gather)
        });
        step::filter_union(self.parts.len(), all_eligible)
    }

    fn install_filter(&mut self, filter: W::Filter) {
        let filter = Arc::new(filter);
        for part in &mut self.parts {
            if let ScanPart::Local(partition) = part { partition.set_filter(Arc::clone(&filter)); }
        }
    }

    async fn read_union(&mut self) -> Result<Option<ColumnBatch>> {
        self.dispatch_fragments();
        while let Some(part) = self.parts.front_mut() {
            if let (Some(rows), ScanPart::Local(partition)) = (self.prefix, &mut *part) {
                partition.set_prefix(rows);
            }
            let batch = part.read_part(&self.memory, self.observation.as_ref()).await?;
            match step::advance(batch) {
                step::Advance::Emit(batch) => {
                    if let Some(rows) = self.prefix {
                        self.prefix = NonZeroUsize::new(rows.get().saturating_sub(batch.len));
                        if self.prefix.is_none() { self.parts.clear(); }
                    }
                    return Ok(Some(batch));
                }
                step::Advance::Retire => { self.parts.pop_front(); }
            }
        }
        Ok(None)
    }

    // Start every fragment before awaiting the first so peers can read in parallel.
    fn dispatch_fragments(&mut self) {
        if let Some(fragmenter) = step::take_once(&mut self.fragmenter) {
            for part in &mut self.parts {
                if let ScanPart::Fragment(fragment) = part { fragment.dispatch(&fragmenter, &self.memory); }
            }
        }
    }
}

/// Sealed scan route chosen once at open from the per-partition side-index answers (Pass K §2, K-15d).
///
/// - `Union`: exact route over every partition (no ordered claim, or every partition declined);
///   `remaining()` is always `None`; the only variant that may hold remote fragments (`ScanPart::Fragment`).
/// - `Ordered`: at least one partition answered ordered; runs [`crate::BoundMerge`] over ordered heads
///   and any declined partitions' exact reads; the only variant that can report `Some(OrderBound)`.
pub type ScanParts<W> = step::Route<UnionParts<W>, crate::BoundMerge<W>>;

impl<W: ScanEvaluator> ScanParts<W> {
    pub fn new(
        parts: VecDeque<ScanPart<W>>, fragmenter: Option<Arc<dyn ScanFragmenter>>,
        observation: Arc<dyn ScanObservation>, memory: Arc<MemoryBudget>,
    ) -> Self {
        Self::Union(UnionParts { parts, prefix: None, fragmenter, observation, memory })
    }

    pub fn ordered(merge: crate::BoundMerge<W>) -> Self {
        Self::Ordered(merge)
    }

    /// Only a union drains its partitions in output order.
    pub fn request_prefix(&mut self, rows: NonZeroUsize) {
        if let Self::Union(union) = self { union.prefix = Some(rows); }
    }

    /// A global row count may consume a local partition's cardinality in one batch.
    /// Fragments keep their reply boundaries and ordered heads still need their keys.
    pub fn request_count(&mut self) {
        let Self::Union(union) = self else { return; };
        for part in &mut union.parts {
            if let ScanPart::Local(partition) = part { partition.request_count(); }
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::Union(union) => step::exhausted(union.parts.len()),
            Self::Ordered(merge) => merge.is_empty(),
        }
    }

    pub fn front(&self) -> Option<&ScanPart<W>> {
        step::union(self).and_then(|union| union.parts.front())
    }

    pub fn front_mut(&mut self) -> Option<&mut ScanPart<W>> {
        match self {
            Self::Union(union) => union.parts.front_mut(),
            Self::Ordered(_) => None,
        }
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        match self {
            Self::Union(union) => &union.memory,
            Self::Ordered(merge) => merge.memory(),
        }
    }

    /// The bound dominating every row not yet emitted by this scan (`None` for `Union`).
    pub fn remaining(&self) -> Option<rtdb_storage_encoding::order::OrderBound> {
        step::ordered(self).and_then(|merge| merge.remaining())
    }

    pub fn try_filter(&mut self, make: impl FnOnce(&Arc<MemoryBudget>) -> Result<Option<W::Filter>>) -> Result<bool> {
        let Self::Union(union) = self else { return Ok(false); };
        if !union.can_filter() { return Ok(false); }
        let Some(filter) = make(&union.memory)? else { return Ok(false); };
        union.install_filter(filter);
        Ok(true)
    }

    pub async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        match self {
            Self::Union(union) => union.read_union().await,
            Self::Ordered(merge) => Box::pin(merge.next_batch()).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::step::{Part, filter_target, filter_union};
    use crate::partition_step::filter_before_gather;

    #[test]
    fn filtering_before_gather_requires_a_nonempty_union_of_eligible_local_scans() {
        let eligible = |parts: &[Part<(bool, bool), (), ()>]| {
            filter_union(parts.len(), parts.iter().all(|part| {
                filter_target(part).is_some_and(|&(plain, positions)| filter_before_gather(plain, positions))
            }))
        };
        let local = || Part::Local((true, false));
        assert!(eligible(&[local(), local()]));
        assert!(!eligible(&[]));
        assert!(!eligible(&[local(), Part::Fragment(())]));
        assert!(!eligible(&[local(), Part::Resolved(Some(()))]));
        assert!(!eligible(&[local(), Part::Resolved(None)]));
        assert!(!eligible(&[local(), Part::Local((false, false))]));
        assert!(!eligible(&[local(), Part::Local((true, true))]));
    }
}
