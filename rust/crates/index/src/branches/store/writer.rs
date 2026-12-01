use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use crate::branches::BranchIndex;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreWriterFence {
    pub epoch: u64,
    pub writer: Option<[u8; 16]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreWriterClaim {
    pub fence: StoreWriterFence,
    pub generation: u64,
    pub claim: [u8; 16],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreWriterHandoff {
    pub operation: [u8; 16],
    pub predecessor: Option<[u8; 16]>,
    pub successor: Option<[u8; 16]>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(in crate::branches) struct StoreWriterState {
    pub epoch: u64,
    pub writer: Option<[u8; 16]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<[u8; 16]>,
    pub handoff: Option<StoreWriterHandoff>,
}

impl StoreWriterState {
    fn fence(self) -> StoreWriterFence {
        StoreWriterFence { epoch: self.epoch, writer: self.writer }
    }
}

const STALE_WRITER: &str = "rtdb.store/stale-writer";

fn stale_writer() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, STALE_WRITER, "The store writer fence has changed")
}

impl BranchIndex {
    /// The ordered position of the current byte-store writer claim or fence.
    pub fn store_writer_fence_position(&self) -> Option<u64> {
        self.store_writer_fences.keys().next_back().copied()
    }

    fn store_writer_fence(&self) -> Option<StoreWriterFence> {
        self.store_writer_fences.values().next_back().map(|state| state.fence())
    }

    /// The last admitted claim at a retained transaction cut.
    pub fn store_writer_claim_at(&self, position: u64) -> Option<StoreWriterClaim> {
        let (&generation, state) = self.store_writer_fences.range(..=position).next_back()?;
        let claim = state.claim?;
        state.writer?;
        Some(StoreWriterClaim { fence: state.fence(), generation, claim })
    }

    pub fn store_writer_closed_at(&self, position: u64, epoch: u64) -> bool {
        self.store_writer_fences.get(&position).is_some_and(|state|
            state.epoch == epoch && state.writer.is_none() && state.claim.is_none())
    }

    pub fn require_store_writer(&self, writer: Option<([u8; 16], StoreWriterFence, u64, [u8; 16])>) -> Result<()> {
        let current = self.store_writer_fences.iter().next_back().map(|(&generation, state)| {
            super::writer_fence::CurrentWriter {
                epoch: state.epoch,
                writer: state.writer,
                generation,
                claim: state.claim,
            }
        });
        let requested = writer.map(|(incarnation, fence, generation, claim)| {
            super::writer_fence::RequestedWriter {
                incarnation,
                epoch: fence.epoch,
                writer: fence.writer,
                generation,
                claim,
            }
        });
        let head_incarnation = self.head().basis.incarnation();
        if super::writer_fence::admits_store_writer(&head_incarnation, current, requested) {
            Ok(())
        } else {
            Err(stale_writer())
        }
    }

    pub fn current_store_writer_handoff(&self) -> Option<StoreWriterHandoff> {
        self.store_writer_fences.values().next_back()?.handoff
    }

    pub fn store_writer_handoff_at(&self, position: u64) -> Option<StoreWriterHandoff> {
        self.store_writer_fences.get(&position)?.handoff
    }

    pub fn prepare_store_writer_handoff(
        &self, incarnation: [u8; 16], handoff: StoreWriterHandoff,
    ) -> Result<StoreWriterFence> {
        if handoff.operation == [0; 16]
            || handoff.predecessor == Some([0; 16])
            || handoff.predecessor == Some(handoff.operation)
            || handoff.successor == Some([0; 16])
        {
            return Err(Anomaly::incorrect("rtdb.store/writer-handoff", "A writer handoff requires distinct operation and predecessor identities"));
        }
        let current = self.store_writer_fences.values().next_back();
        if incarnation != self.head().basis.incarnation()
            || current.and_then(|state| state.handoff.map(|prior| prior.operation)) != handoff.predecessor
            || current.is_some_and(|state| state.handoff.is_none() && state.writer.is_some())
        {
            return Err(stale_writer());
        }
        let epoch = current.map_or(0, |state| state.epoch).checked_add(1)
            .ok_or_else(|| Anomaly::fault("rtdb.store/writer-epoch", "The store writer epoch is exhausted"))?;
        Ok(StoreWriterFence { epoch, writer: None })
    }

    pub(in crate::branches) fn apply_store_writer_handoff(
        &mut self, incarnation: [u8; 16], handoff: StoreWriterHandoff,
    ) -> Result<()> {
        let fence = self.prepare_store_writer_handoff(incarnation, handoff)?;
        self.store_writer_fences.insert(self.head().basis.position(),
            StoreWriterState { epoch: fence.epoch, writer: None, claim: None, handoff: Some(handoff) });
        Ok(())
    }

    pub fn check_store_writer_claim(&self, incarnation: [u8; 16], fence: StoreWriterFence) -> Result<()> {
        if fence.writer.is_none_or(|assignment| assignment == [0; 16]) {
            return Err(Anomaly::incorrect("rtdb.store/writer-assignment", "A store writer claim names its placement assignment"));
        }
        if let Some(current) = self.store_writer_fences.values().next_back()
            && let Some(handoff) = current.handoff
        {
            if incarnation != self.head().basis.incarnation()
                || fence.epoch != current.epoch || fence.writer != handoff.successor
            {
                return Err(stale_writer());
            }
            return Ok(());
        }
        self.check_store_writer_fence(incarnation, fence).map(|_| ())
    }

    pub(in crate::branches) fn apply_store_writer_claim(
        &mut self, incarnation: [u8; 16], fence: StoreWriterFence, claim: [u8; 16],
    ) -> Result<()> {
        self.check_store_writer_claim(incarnation, fence)?;
        let handoff = self.store_writer_fences.values().next_back().and_then(|state| state.handoff);
        self.store_writer_fences.insert(self.head().basis.position(),
            StoreWriterState { epoch: fence.epoch, writer: fence.writer, claim: Some(claim), handoff });
        Ok(())
    }

    pub fn check_store_writer_fence(&self, incarnation: [u8; 16], requested: StoreWriterFence) -> Result<bool> {
        if requested.epoch == 0 {
            return Err(Anomaly::incorrect("rtdb.store/writer-epoch", "A store writer epoch must be positive"));
        }
        if incarnation != self.head().basis.incarnation() {
            return Err(stale_writer());
        }
        if self.store_writer_fences.values().next_back().is_some_and(|state| state.handoff.is_some()) {
            return Err(stale_writer());
        }
        let Some(current) = self.store_writer_fence() else { return Ok(true); };
        if current == requested { return Ok(false); }
        let closes_later_epoch = requested.writer.is_none() && requested.epoch > current.epoch;
        let claims_closed_epoch = current.writer.is_none() && requested.writer.is_some()
            && requested.epoch == current.epoch;
        if closes_later_epoch || claims_closed_epoch { Ok(true) } else { Err(stale_writer()) }
    }

    pub(in crate::branches) fn apply_store_writer_fence(
        &mut self, incarnation: [u8; 16], fence: StoreWriterFence,
    ) -> Result<()> {
        if !self.check_store_writer_fence(incarnation, fence)? {
            return Err(Anomaly::fault("rtdb.store/writer-fence-record", "A resolved writer transition must change the fence"));
        }
        self.store_writer_fences.insert(self.head().basis.position(),
            StoreWriterState { epoch: fence.epoch, writer: fence.writer, claim: None, handoff: None });
        Ok(())
    }
}
