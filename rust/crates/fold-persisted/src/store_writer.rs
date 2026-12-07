use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_store::writer::{StoreWriterClaim, StoreWriterFence, StoreWriterHandoff}};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use rtdb_fold_core::writer_fence;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct StoreWriterState {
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

/// The Store writer transitions folded in position order.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct WriterHistory {
    writer_fences: imbl::OrdMap<u64, StoreWriterState>,
    retired_digest: [u8; 32],
    retired_claims: bool,
}

impl WriterHistory {
    pub fn is_empty(&self) -> bool { self.writer_fences.is_empty() }

    pub fn has_writer_generations(&self) -> bool {
        self.retired_claims || self.writer_fences.values().any(|state| state.claim.is_some())
    }

    pub fn compact_before(&mut self, oldest: u64) -> Result<()> {
        // A retained cut can fall between transitions. Keep the fence in force at that cut.
        let Some((&anchor, _)) = self.writer_fences.range(..=oldest).next_back() else { return Ok(()) };
        while let Some((&position, &state)) = self.writer_fences.iter().next() {
            if position >= anchor { break; }
            let mut record = Vec::new();
            ciborium::into_writer(&(position, state), &mut record)
                .map_err(|error| Anomaly::fault("rtdb.catalog/fold-meta", error.to_string()))?;
            let mut digest = Sha256::new();
            digest.update(b"rtdb/store-writer-history/v1");
            digest.update(self.retired_digest);
            digest.update(record);
            self.retired_digest = digest.finalize().into();
            self.retired_claims |= state.claim.is_some();
            self.writer_fences.remove(&position);
        }
        Ok(())
    }

    pub fn require_store_writer(&self, head_database_id: [u8; 16], writer: Option<([u8; 16], StoreWriterFence, u64, [u8; 16])>) -> Result<()> {
        let current = self.writer_fences.iter().next_back().map(|(&generation, state)| {
            writer_fence::CurrentWriter {
                epoch: state.epoch,
                writer: state.writer,
                generation,
                claim: state.claim,
            }
        });
        let requested = writer.map(|(database_id, fence, generation, claim)| {
            writer_fence::RequestedWriter {
                database_id,
                epoch: fence.epoch,
                writer: fence.writer,
                generation,
                claim,
            }
        });
        if writer_fence::admits_store_writer(&head_database_id, current, requested) {
            Ok(())
        } else {
            Err(stale_writer())
        }
    }

    /// The ordered position of the current byte-store writer claim or fence.
    pub fn writer_fence_position(&self) -> Option<u64> {
        self.writer_fences.keys().next_back().copied()
    }

    /// The last admitted claim at a retained transaction cut.
    pub fn writer_claim_at(&self, position: u64) -> Option<StoreWriterClaim> {
        let (&generation, state) = self.writer_fences.range(..=position).next_back()?;
        let claim = state.claim?;
        state.writer?;
        Some(StoreWriterClaim { fence: state.fence(), generation, claim })
    }

    pub fn writer_closed_at(&self, position: u64, epoch: u64) -> bool {
        self.writer_fences.get(&position).is_some_and(|state|
            state.epoch == epoch && state.writer.is_none() && state.claim.is_none())
    }

    pub fn current_writer_handoff(&self) -> Option<StoreWriterHandoff> {
        self.writer_fences.values().next_back()?.handoff
    }

    pub fn writer_handoff_at(&self, position: u64) -> Option<StoreWriterHandoff> {
        self.writer_fences.get(&position)?.handoff
    }
}

/// The store-writer transitions, judged by the database id `own` of the fold's head and recorded at its position `at`.
impl WriterHistory {
    pub fn prepare_writer_handoff(
        &self, own: [u8; 16], database_id: [u8; 16], handoff: StoreWriterHandoff,
    ) -> Result<StoreWriterFence> {
        if handoff.operation == [0; 16]
            || handoff.predecessor == Some([0; 16])
            || handoff.predecessor == Some(handoff.operation)
            || handoff.successor == Some([0; 16])
        {
            return Err(Anomaly::incorrect("rtdb.store/writer-handoff", "A writer handoff requires distinct operation and predecessor identities"));
        }
        let current = self.writer_fences.values().next_back();
        if database_id != own
            || current.and_then(|state| state.handoff.map(|prior| prior.operation)) != handoff.predecessor
            || current.is_some_and(|state| state.handoff.is_none() && state.writer.is_some())
        {
            return Err(stale_writer());
        }
        let epoch = current.map_or(0, |state| state.epoch).checked_add(1)
            .ok_or_else(|| Anomaly::fault("rtdb.store/writer-epoch", "The store writer epoch is exhausted"))?;
        Ok(StoreWriterFence { epoch, writer: None })
    }

    pub fn apply_writer_handoff(
        &mut self, own: [u8; 16], at: u64, database_id: [u8; 16], handoff: StoreWriterHandoff,
    ) -> Result<()> {
        let fence = self.prepare_writer_handoff(own, database_id, handoff)?;
        self.writer_fences.insert(at,
            StoreWriterState { epoch: fence.epoch, writer: None, claim: None, handoff: Some(handoff) });
        Ok(())
    }

    pub fn check_writer_claim(&self, own: [u8; 16], database_id: [u8; 16], fence: StoreWriterFence) -> Result<()> {
        if fence.writer.is_none_or(|assignment| assignment == [0; 16]) {
            return Err(Anomaly::incorrect("rtdb.store/writer-assignment", "A store writer claim names its placement assignment"));
        }
        if let Some(current) = self.writer_fences.values().next_back()
            && let Some(handoff) = current.handoff
        {
            if database_id != own
                || fence.epoch != current.epoch || fence.writer != handoff.successor
            {
                return Err(stale_writer());
            }
            return Ok(());
        }
        self.check_writer_fence(own, database_id, fence).map(|_| ())
    }

    pub fn apply_writer_claim(
        &mut self, own: [u8; 16], at: u64, database_id: [u8; 16], fence: StoreWriterFence, claim: [u8; 16],
    ) -> Result<()> {
        self.check_writer_claim(own, database_id, fence)?;
        let handoff = self.writer_fences.values().next_back().and_then(|state| state.handoff);
        self.writer_fences.insert(at,
            StoreWriterState { epoch: fence.epoch, writer: fence.writer, claim: Some(claim), handoff });
        Ok(())
    }

    pub fn check_writer_fence(&self, own: [u8; 16], database_id: [u8; 16], requested: StoreWriterFence) -> Result<bool> {
        if requested.epoch == 0 {
            return Err(Anomaly::incorrect("rtdb.store/writer-epoch", "A store writer epoch must be positive"));
        }
        if database_id != own {
            return Err(stale_writer());
        }
        if self.writer_fences.values().next_back().is_some_and(|state| state.handoff.is_some()) {
            return Err(stale_writer());
        }
        let Some(current) = self.writer_fences.values().next_back().map(|state| state.fence()) else { return Ok(true); };
        if current == requested { return Ok(false); }
        let closes_later_epoch = requested.writer.is_none() && requested.epoch > current.epoch;
        let claims_closed_epoch = current.writer.is_none() && requested.writer.is_some()
            && requested.epoch == current.epoch;
        if closes_later_epoch || claims_closed_epoch { Ok(true) } else { Err(stale_writer()) }
    }

    pub fn apply_writer_fence(
        &mut self, own: [u8; 16], at: u64, database_id: [u8; 16], fence: StoreWriterFence,
    ) -> Result<()> {
        if !self.check_writer_fence(own, database_id, fence)? {
            return Err(Anomaly::fault("rtdb.store/writer-fence-record", "A resolved writer transition must change the fence"));
        }
        self.writer_fences.insert(at,
            StoreWriterState { epoch: fence.epoch, writer: fence.writer, claim: None, handoff: None });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_history_compaction_keeps_the_floor_fence_and_commits_the_retired_prefix() {
        let own = [1; 16];
        let mut history = WriterHistory::default();
        for epoch in 1..=1_030 {
            let at = 2 * epoch;
            history.apply_writer_fence(own, at, own, StoreWriterFence { epoch, writer: None }).unwrap();
            history.apply_writer_claim(own, at + 1, own, StoreWriterFence { epoch, writer: Some([2; 16]) }, [3; 16]).unwrap();
        }
        let oldest = 2_055;
        let floor_claim = history.writer_claim_at(oldest);
        let current = history.writer_claim_at(2_061);
        let mut staged = history.clone();
        staged.compact_before(1_000).unwrap();
        staged.compact_before(oldest).unwrap();
        history.compact_before(oldest).unwrap();

        assert_eq!(history.writer_claim_at(oldest), floor_claim);
        assert_eq!(history.writer_claim_at(2_061), current);
        assert_eq!(history.writer_fences.len(), 7);
        assert_eq!(history.retired_digest, staged.retired_digest);
        assert_ne!(history.retired_digest, [0; 32]);
        assert!(history.has_writer_generations());

        let mut encoded = Vec::new();
        ciborium::into_writer(&history, &mut encoded).unwrap();
        let decoded: WriterHistory = ciborium::from_reader(encoded.as_slice()).unwrap();
        assert_eq!(decoded.retired_digest, history.retired_digest);
        assert_eq!(decoded.writer_claim_at(oldest), floor_claim);
    }

    #[test]
    fn a_writer_history_encoded_as_a_bare_map_is_refused() {
        let mut history = WriterHistory::default();
        history.apply_writer_fence([1; 16], 1, [1; 16], StoreWriterFence { epoch: 1, writer: None }).unwrap();
        let mut old = Vec::new();
        ciborium::into_writer(&history.writer_fences, &mut old).unwrap();
        assert!(ciborium::from_reader::<WriterHistory, _>(old.as_slice()).is_err());
    }
}
