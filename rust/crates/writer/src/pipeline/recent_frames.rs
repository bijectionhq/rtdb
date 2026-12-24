//! Openings of the records this writer acknowledged last, which prove a fresh reply without a keeper read.
//!
//! A hit is exact evidence: Logkeeper signs the batch only once its commit covers it, and the batch's signed root binds
//! every opening taken here. A miss sends the caller to the keepers, so eviction costs a read and never an answer.

use std::{collections::VecDeque, sync::{Arc, Mutex}};

use logkeeper_contract::{BatchSeal, Digest32, Lsn, PlainBatch, Record, Replication, SegmentGenesis};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_history::frame_header::FrameOpening;
use rtdb_log::{sealed_frame::{FrameProof, SealedFrame}, segment_log::commitment::StoredFrame, writer_seal::WriterSeal};
use rtdb_value::error::Result;

/// The most one database holds, charged to its writer's memory budget.
const LIMIT_BYTES: usize = 512 << 10;

struct Row {
    commit: Digest32,
    opening: Box<[u8]>,
}

impl Row {
    fn charge(&self) -> usize { size_of::<Self>() + self.opening.len() }
}

/// One acknowledged group. Its end is at or past the end of every batch that starts in it.
struct Group {
    first: Lsn,
    rows: Vec<Row>,
    charge: Arc<MemoryReservation>,
}

impl Group {
    fn rows(&self, first: Lsn, last: Lsn) -> Option<&[Row]> {
        let from = usize::try_from(first.0.checked_sub(self.first.0)?).ok()?;
        let count = usize::try_from(last.0.checked_sub(first.0)?.checked_add(1)?).ok()?;
        self.rows.get(from..from.checked_add(count)?)
    }
}

#[derive(Default)]
pub(super) struct RecentFrames {
    groups: VecDeque<Group>,
    /// The batch proved last. The replies of one batch share its signature and its tree.
    proved: Mutex<Option<PlainBatch>>,
}

impl RecentFrames {
    /// Keeps the openings of an acknowledged group, and evicts the oldest groups over the limit. A group the budget
    /// cannot hold is not kept.
    pub(super) fn keep(&mut self, records: &[(Lsn, Record)], memory: &Arc<MemoryBudget>) {
        let Some((first, _)) = records.first() else { return };
        let rows = records.iter().map(|(_, record)| {
            Some(Row { commit: record.plain_commit, opening: StoredFrame::opening_bytes(&record.bytes)?.into() })
        }).collect::<Option<Vec<_>>>();
        let Some(rows) = rows else { return };
        let bytes = rows.iter().map(Row::charge).sum::<usize>();
        if bytes > LIMIT_BYTES { return; }
        let mut held = self.groups.iter().map(|group| group.charge.bytes()).sum::<usize>();
        while held + bytes > LIMIT_BYTES && let Some(oldest) = self.groups.pop_front() {
            held -= oldest.charge.bytes();
        }
        if let Some(charge) = memory.try_reserve(bytes) {
            self.groups.push_back(Group { first: *first, rows, charge });
        }
    }

    pub(super) fn holds(&self, at: Lsn) -> bool {
        self.groups.iter().any(|group| group.rows(at, at).is_some())
    }

    /// The batch proved last, if `at` is one of its positions.
    pub(super) fn proved(&self, at: Lsn) -> Option<BatchSeal> {
        let proved = self.proved.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        proved.as_ref().map(PlainBatch::seal).filter(|seal| seal.holds(at))
    }

    /// The frame at `at` under `seal`, whose root must bind every opening of the batch.
    pub(super) fn frame(
        &self, genesis: &SegmentGenesis, seal: BatchSeal, at: Lsn, replication: Replication,
    ) -> Result<Option<SealedFrame>> {
        let Some(first) = seal.previous_last.next() else { return Ok(None) };
        let Some(rows) = self.groups.iter().rev().find_map(|group| group.rows(first, seal.last)) else { return Ok(None) };
        let mut proved = self.proved.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if proved.as_ref().is_none_or(|batch| batch.seal() != seal) {
            *proved = PlainBatch::new(seal, rows.iter().map(|row| row.commit).collect());
        }
        let Some(path) = proved.as_ref().and_then(|batch| batch.path(at)) else { return Ok(None) };
        let Some(row) = rows.get((at.0 - first.0) as usize) else { return Ok(None) };
        let opening = FrameOpening::decode(&row.opening)?;
        Ok(Some(SealedFrame {
            witness: WriterSeal { genesis: genesis.clone(), seal: Some(seal) },
            frame: FrameProof::new(opening, path, replication),
            commit: Default::default(),
        }))
    }

    #[cfg(test)]
    pub(super) fn clear(&mut self) { *self = Self::default(); }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::SegmentId;
    use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader};
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    fn records(segment: SegmentId, first: u64, count: u64) -> Vec<(Lsn, Record)> {
        (first..first + count).map(|lsn| {
            let opening = FrameOpening {
                header: FrameHeader::Continuing(ContinuingHeader {
                    segment, idle_rounds: Vec::new(), time: ContinuingTime::Committed(Timestamp(lsn as i64)),
                    coordinates: FrameCoordinates::aligned(0), digest: [lsn as u8; 32], commitment: None,
                }),
                record_leaf: [lsn as u8; 32],
            };
            let commit = opening.commitment().unwrap();
            (Lsn(lsn), Record::masking(StoredFrame { opening, ciphertext: b"sealed" }.encode().unwrap(), commit))
        }).collect()
    }

    #[test]
    fn the_oldest_groups_leave_first_and_a_full_budget_keeps_nothing() {
        let id = SegmentId(7);
        let memory = MemoryBudget::new(4 * LIMIT_BYTES);
        let mut recent = RecentFrames::default();
        for group in 0..64 { recent.keep(&records(id, 1 + group * 128, 128), &memory); }
        assert!(memory.used_bytes() <= LIMIT_BYTES);
        assert!(!recent.holds(Lsn(1)) && recent.holds(Lsn(64 * 128)));
        recent.clear();
        assert_eq!(memory.used_bytes(), 0);
        recent.keep(&records(id, 1, 4), &MemoryBudget::new(1));
        assert!(!recent.holds(Lsn(1)));
    }
}
