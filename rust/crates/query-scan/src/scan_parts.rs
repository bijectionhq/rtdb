use std::{collections::VecDeque, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::ColumnBatch;
use rtdb_value::error::Result;

use crate::{FragmentDispatch, PartitionScan, ScanCounts, ScanEvaluator, ScanFragment, ScanFragmenter, ScanObservation, invalid};

/// One source of a scan's rows: a partition this node reads, or a fragment of one that another node may read for it.
pub enum ScanPart<W: ScanEvaluator> {
    Local(PartitionScan<W>),
    Fragment(Fragment<W>),
    Resolved(Option<ColumnBatch>),
}

/// A fragment dispatched to the node it belongs to, read here instead when that node is this one or does not answer.
pub struct Fragment<W: ScanEvaluator> { request: Arc<ScanFragment>, fallback: PartitionScan<W>, state: FragmentState }
enum FragmentState {
    Pending,
    Dispatched(FragmentDispatch),
    Remote { batches: VecDeque<ColumnBatch> },
    Local,
    Failed,
}

impl<W: ScanEvaluator> Fragment<W> {
    fn dispatch(&mut self, fragmenter: &Arc<dyn ScanFragmenter>, memory: &Arc<MemoryBudget>) {
        if !matches!(self.state, FragmentState::Pending) { return; }
        let (peer, request) = (Arc::clone(fragmenter), Arc::clone(&self.request));
        let memory = Arc::clone(memory);
        let work = Box::pin(async move { peer.dispatch_reply(&request, &memory).await });
        self.state = FragmentState::Dispatched(fragmenter.start(work));
    }
    async fn next_batch(&mut self, memory: &Arc<MemoryBudget>, observation: &dyn ScanObservation) -> Result<Option<ColumnBatch>> {
        if matches!(self.state, FragmentState::Dispatched(_)) {
            let FragmentState::Dispatched(dispatch) = std::mem::replace(&mut self.state, FragmentState::Failed) else { unreachable!() };
            self.state = Self::answered(dispatch, memory, observation).await?;
        }
        match &mut self.state {
            FragmentState::Remote { batches } => Ok(batches.pop_front()),
            FragmentState::Pending | FragmentState::Local => self.fallback.next_batch().await,
            FragmentState::Dispatched(_) => Err(invalid(crate::errors::FRAGMENT_STATE, "A dispatched fragment was not awaited")),
            FragmentState::Failed => Err(invalid(crate::errors::FRAGMENT_STATE, "A failed fragment has no further rows")),
        }
    }
    async fn answered(dispatch: FragmentDispatch, memory: &Arc<MemoryBudget>, observation: &dyn ScanObservation) -> Result<FragmentState> {
        let bytes = match dispatch.await {
            Ok(Some(reply)) => reply.await,
            Ok(None) => return Ok(FragmentState::Local),
            Err(error) => Err(error),
        };
        match bytes {
            Ok(bytes) => {
                let bytes = bytes.into_ipc_buffer();
                let batches = if observation.observes_projection() {
                    let mut delta = ScanCounts::default();
                    let batches = rtdb_format::decode_batches_observed(bytes, memory, |batch| delta.record_decoded(batch))?;
                    observation.record_scan(delta);
                    batches
                } else {
                    rtdb_format::decode_batches(bytes, memory)?
                };
                Ok(FragmentState::Remote { batches: batches.into() })
            }
            Err(error) if error.code.name == rtdb_blob::error::ERASED_UNDER_VIEW.name
                || error.code.name == rtdb_fold_persisted::errors::BASIS_RETIRED.name => Err(error),
            Err(error) if error.category() == rtdb_value::error::AnomalyCategory::Unavailable => Ok(FragmentState::Local),
            Err(error) => Err(error),
        }
    }
}

impl<W: ScanEvaluator> ScanPart<W> {
    pub fn resolved(batch: ColumnBatch) -> Self {
        Self::Resolved(Some(batch))
    }

    pub fn fragment(request: Arc<ScanFragment>, fallback: PartitionScan<W>) -> Self {
        Self::Fragment(Fragment { request, fallback, state: FragmentState::Pending })
    }

    pub fn partition(&self) -> Option<&PartitionScan<W>> {
        match self {
            Self::Local(partition) => Some(partition),
            Self::Fragment(fragment) => Some(&fragment.fallback),
            Self::Resolved(_) => None,
        }
    }

    pub fn partition_mut(&mut self) -> Option<&mut PartitionScan<W>> {
        match self {
            Self::Local(partition) => Some(partition),
            Self::Fragment(fragment) => Some(&mut fragment.fallback),
            Self::Resolved(_) => None,
        }
    }
}

/// Exact-route scan parts (union across partitions; the only variant that may hold remote fragments).
pub struct UnionParts<W: ScanEvaluator> {
    parts: VecDeque<ScanPart<W>>,
    fragmenter: Option<Arc<dyn ScanFragmenter>>,
    observation: Arc<dyn ScanObservation>,
    memory: Arc<MemoryBudget>,
}

/// Sealed scan route chosen once at open from the per-partition side-index answers (Pass K §2, K-15d).
///
/// - `Union`: exact route over every partition (no ordered claim, or every partition declined);
///   `remaining()` is always `None`; the only variant that may hold remote fragments (`ScanPart::Fragment`).
/// - `Ordered`: at least one partition answered ordered; runs [`crate::BoundMerge`] over ordered heads
///   and any declined partitions' exact reads; the only variant that can report `Some(OrderBound)`.
pub enum ScanParts<W: ScanEvaluator> {
    Union(UnionParts<W>),
    Ordered(crate::BoundMerge<W>),
}

impl<W: ScanEvaluator> ScanParts<W> {
    pub fn new(
        parts: VecDeque<ScanPart<W>>, fragmenter: Option<Arc<dyn ScanFragmenter>>,
        observation: Arc<dyn ScanObservation>, memory: Arc<MemoryBudget>,
    ) -> Self {
        Self::Union(UnionParts { parts, fragmenter, observation, memory })
    }

    pub fn ordered(merge: crate::BoundMerge<W>) -> Self {
        Self::Ordered(merge)
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::Union(union) => union.parts.is_empty(),
            Self::Ordered(merge) => merge.is_empty(),
        }
    }

    pub fn front(&self) -> Option<&ScanPart<W>> {
        match self {
            Self::Union(union) => union.parts.front(),
            Self::Ordered(_) => None,
        }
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
    pub fn remaining(&self) -> Option<rtdb_value::order::OrderBound> {
        match self {
            Self::Union(_) => None,
            Self::Ordered(merge) => merge.remaining(),
        }
    }

    pub fn try_filter(&mut self, make: impl FnOnce(&Arc<MemoryBudget>) -> Result<Option<W::Filter>>) -> Result<bool> {
        let Self::Union(union) = self else { return Ok(false); };
        if union.parts.is_empty()
            || !union.parts.iter().all(|part| matches!(part, ScanPart::Local(partition) if partition.can_filter_before_gather()))
        {
            return Ok(false);
        }
        let Some(filter) = make(&union.memory)? else { return Ok(false); };
        let filter = Arc::new(filter);
        for part in &mut union.parts {
            if let ScanPart::Local(partition) = part { partition.set_filter(Arc::clone(&filter)); }
        }
        Ok(true)
    }

    pub async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        match self {
            Self::Union(union) => {
                // Dispatch every fragment before awaiting the first so peers can read in parallel.
                if let Some(fragmenter) = union.fragmenter.take() {
                    for part in &mut union.parts {
                        if let ScanPart::Fragment(fragment) = part { fragment.dispatch(&fragmenter, &union.memory); }
                    }
                }
                while let Some(part) = union.parts.front_mut() {
                    let batch = match part {
                        ScanPart::Local(partition) => partition.next_batch().await?,
                        ScanPart::Fragment(fragment) => fragment.next_batch(&union.memory, union.observation.as_ref()).await?,
                        ScanPart::Resolved(batch) => batch.take(),
                    };
                    if let Some(batch) = batch { return Ok(Some(batch)); }
                    union.parts.pop_front();
                }
                Ok(None)
            }
            Self::Ordered(merge) => merge.next_batch().await,
        }
    }
}
