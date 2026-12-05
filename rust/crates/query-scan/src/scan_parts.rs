use std::{collections::VecDeque, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::ScanCounts;
use rtdb_query_columnar::ColumnBatch;
use rtdb_value::error::Result;

use crate::{FragmentDispatch, PartitionScan, ScanEvaluator, ProjectionEvidence, ScanFragment, ScanFragmenter, invalid};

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
    Remote { batches: VecDeque<ColumnBatch>, evidence: Option<ProjectionEvidence> },
    Local,
    Failed,
}

impl<W: ScanEvaluator> Fragment<W> {
    fn dispatch(&mut self, fragmenter: &Arc<dyn ScanFragmenter>, memory: &Arc<MemoryBudget>) {
        if !matches!(self.state, FragmentState::Pending) { return; }
        let (peer, request) = (Arc::clone(fragmenter), Arc::clone(&self.request));
        let memory = Arc::clone(memory);
        let work = rtdb_unit_store::IoRegion::inherit_reading(async move { peer.dispatch_reply(&request, &memory).await });
        let work = Box::pin(rtdb_columnar::arrow_flow::traced(work));
        self.state = FragmentState::Dispatched(fragmenter.start(work));
    }
    async fn next_batch(&mut self, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
        if matches!(self.state, FragmentState::Dispatched(_)) {
            let FragmentState::Dispatched(dispatch) = std::mem::replace(&mut self.state, FragmentState::Failed) else { unreachable!() };
            self.state = Self::answered(dispatch, memory, self.fallback.evidence.is_some()).await?;
        }
        match &mut self.state {
            FragmentState::Remote { batches, .. } => Ok(batches.pop_front()),
            FragmentState::Pending | FragmentState::Local => self.fallback.next_batch().await,
            FragmentState::Dispatched(_) => Err(invalid("fragment-state", "A dispatched fragment was not awaited")),
            FragmentState::Failed => Err(invalid("fragment-state", "A failed fragment has no further rows")),
        }
    }
    async fn answered(dispatch: FragmentDispatch, memory: &Arc<MemoryBudget>, observe: bool) -> Result<FragmentState> {
        let bytes = match dispatch.await {
            Ok(Some(reply)) => reply.await,
            Ok(None) => return Ok(FragmentState::Local),
            Err(error) => Err(error),
        };
        match bytes {
            Ok(bytes) => {
                let bytes = bytes.into_ipc_buffer();
                let mut evidence = observe.then(ProjectionEvidence::default);
                let batches = match &mut evidence {
                    Some(evidence) => rtdb_query_columnar::decode_batches_observed(bytes, memory, |batch| evidence.decoded(batch))?,
                    None => rtdb_query_columnar::decode_batches(bytes, memory)?,
                };
                Ok(FragmentState::Remote { batches: batches.into(), evidence })
            }
            Err(error) if matches!(error.code.as_str(), "rtdb/erased-under-view" | "rtdb/basis-retired") => Err(error),
            Err(error) if error.category == rtdb_value::error::AnomalyCategory::Unavailable => Ok(FragmentState::Local),
            Err(error) => Err(error),
        }
    }
}

impl<W: ScanEvaluator> ScanPart<W> {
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

    fn counts(&self) -> ScanCounts { self.partition().map_or_else(ScanCounts::default, |partition| partition.counts) }

    fn evidence(&self) -> Option<ProjectionEvidence> {
        match self {
            Self::Local(partition) => partition.evidence,
            Self::Fragment(Fragment { state: FragmentState::Remote { evidence, .. }, .. }) => *evidence,
            Self::Fragment(fragment) => fragment.fallback.evidence,
            Self::Resolved(_) => None,
        }
    }
}

pub struct ScanParts<W: ScanEvaluator> {
    parts: VecDeque<ScanPart<W>>,
    fragmenter: Option<Arc<dyn ScanFragmenter>>,
    completed: ScanCounts,
    completed_evidence: Option<ProjectionEvidence>,
    memory: Arc<MemoryBudget>,
}

impl<W: ScanEvaluator> ScanParts<W> {
    pub fn new(parts: VecDeque<ScanPart<W>>, fragmenter: Option<Arc<dyn ScanFragmenter>>, completed: ScanCounts, memory: Arc<MemoryBudget>) -> Self {
        Self { parts, fragmenter, completed, completed_evidence: None, memory }
    }

    pub fn is_empty(&self) -> bool { self.parts.is_empty() }
    pub fn front(&self) -> Option<&ScanPart<W>> { self.parts.front() }
    pub fn front_mut(&mut self) -> Option<&mut ScanPart<W>> { self.parts.front_mut() }
    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    pub fn try_filter(&mut self, make: impl FnOnce(&Arc<MemoryBudget>) -> Result<Option<W::Filter>>) -> Result<bool> {
        if self.parts.is_empty()
            || !self.parts.iter().all(|part| matches!(part, ScanPart::Local(partition) if partition.can_filter_before_gather()))
        {
            return Ok(false);
        }
        let Some(filter) = make(&self.memory)? else { return Ok(false); };
        let filter = Arc::new(filter);
        for part in &mut self.parts {
            if let ScanPart::Local(partition) = part { partition.set_filter(Arc::clone(&filter)); }
        }
        Ok(true)
    }

    pub async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        // Dispatch every fragment before awaiting the first so peers can read in parallel.
        if let Some(fragmenter) = self.fragmenter.take() {
            for part in &mut self.parts {
                if let ScanPart::Fragment(fragment) = part { fragment.dispatch(&fragmenter, &self.memory); }
            }
        }
        while let Some(part) = self.parts.front_mut() {
            let batch = match part {
                ScanPart::Local(partition) => partition.next_batch().await?,
                ScanPart::Fragment(fragment) => fragment.next_batch(&self.memory).await?,
                ScanPart::Resolved(batch) => batch.take(),
            };
            if let Some(batch) = batch { return Ok(Some(batch)); }
            self.completed.add(part.counts());
            if let Some(evidence) = part.evidence() {
                self.completed_evidence.get_or_insert_default().add(evidence);
            }
            self.parts.pop_front();
        }
        Ok(None)
    }

    pub fn counters(&self) -> (ScanCounts, Option<ProjectionEvidence>) {
        let mut counts = self.completed;
        let mut evidence = self.completed_evidence;
        for part in &self.parts {
            counts.add(part.counts());
            if let Some(part) = part.evidence() { evidence.get_or_insert_default().add(part); }
        }
        (counts, evidence)
    }
}
