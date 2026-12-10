//! Authenticated cell-owner evidence for the kept events an inherited mask ends (SHARD-v2 R44, R52, R53).
//!
//! An erase by unit an owner inherits (the family root issued it, no member's resolution is its record) ends counted events
//! the owner's own fold never saw as an erase of rows: each ended version a kept total counts is one
//! [`KeptEvent`](rtdb_index::kept_total::KeptEvent), and it settles into the partial of the shard that owns the row's cell at
//! the erase's cut, exactly once ([`DbHead::settle_kept_event`]). Which shard that is comes from the durable placement alone:
//! [`CellOwnerEvidence`] reads the owner of the cell at the cut, and the owner just before it, from the `Place` records the
//! map folded ([`ShardPlacement::owner_at`]), so a retained owner, a moved owner and a receiver all name the same one, and the
//! evidence survives a handoff because the map does. [`settle_inherited`] authenticates the event against it before it settles
//! anything: the event's database, its ending version and its owner must be the evidence's, and its expiry evidence must show
//! the row unexpired at the cut.

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::history::{DbHead, ShardPlacement};
use rtdb_index::kept_total::KeptEvent;
use rtdb_value::{cell::Cell, error::{Anomaly, Result}, timestamp::Timestamp};

/// Who owns a cell at an erase's cut, and who owned it just before (SHARD-v2 R57 §2, R52): the evidence an inherited mask's
/// kept events settle under. A cell is never owned by two shards at one cut, so the evidence names one owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellOwnerEvidence {
    /// The database the erase's record lives in.
    pub database: [u8; 16],
    /// The version of the erase's record: the cut.
    pub at: u64,
    /// The shard that owns the cell at `at`.
    pub owner: ShardId,
    /// The shard that owned it at `at - 1`, when it was another: the giver of a `Place` at `at`, whose retained cut the
    /// erase also masks.
    pub predecessor: Option<ShardId>,
}

impl CellOwnerEvidence {
    /// The evidence for `cell` at the cut `at` of `database`'s log, from `placement` alone: no shard is woken and no member's
    /// resolution is read. Refused `PLACEMENT_TRIMMED` where the map no
    /// longer holds the cut.
    pub fn at_cut(placement: &ShardPlacement, database: [u8; 16], cell: Cell, at: u64) -> Result<Self> {
        let owner = placement.owner_at(cell, at)?.shard;
        let predecessor = match at.checked_sub(1) {
            Some(before) => Some(placement.owner_at(cell, before)?.shard).filter(|shard| *shard != owner),
            None => None,
        };
        Ok(Self { database, at, owner, predecessor })
    }

    /// [`Self::authenticates`], and the event's expiry evidence must show the row unexpired at the cut's time `time`: a row
    /// expired there is the expiry fold's to count, never an erase's.
    pub fn authenticates_at(&self, event: &KeptEvent, time: Timestamp) -> Result<()> {
        self.authenticates(event)?;
        if !event.unexpired_at(time.0) {
            return Err(forged("A kept event's expiry evidence shows the row expired at its ending cut"));
        }
        Ok(())
    }

    /// Refuses `event` unless it is the ending this evidence names (SHARD-v2 R44): the record's database and version, and the
    /// owner of the row's cell there. Anything else is a forged identity.
    pub fn authenticates(&self, event: &KeptEvent) -> Result<()> {
        if event.database != self.database || event.ended_at != self.at {
            return Err(forged("A kept event names another ending record than the cell-owner evidence"));
        }
        if event.owner != self.owner.0 {
            return Err(forged("A kept event names another owner than the row's cell has at its cut"));
        }
        Ok(())
    }
}

/// What settling one inherited kept event at `shard` did.

pub enum InheritedSettlement {
    /// The event settled into `shard`'s partial: the head after it.
    Settled(DbHead),
    /// The partial held the event already: nothing changed.
    Held,
    /// Another shard owns the row's cell at the cut: it settles the event, never `shard`.
    Foreign { owner: ShardId },
}

/// Settles `event`, one counted event an inherited mask ended at the cut `evidence` names, into `meta`, the head of `shard`
/// (SHARD-v2 R44, R52, R53), once. The event is authenticated against the cell-owner evidence and against the cut's time
/// `time` (a row expired there is the expiry fold's to count) before anything is settled; an event another shard owns settles
/// nothing here, and one the partial's settle-once ledger holds settles nothing again.
pub fn settle_inherited(
    meta: &DbHead, shard: ShardId, evidence: &CellOwnerEvidence, event: &KeptEvent, time: Timestamp, floor: Timestamp,
) -> Result<InheritedSettlement> {
    evidence.authenticates_at(event, time)?;
    if evidence.owner != shard {
        return Ok(InheritedSettlement::Foreign { owner: evidence.owner });
    }
    if meta.kept_event_settled(event) {
        return Ok(InheritedSettlement::Held);
    }
    meta.settle_kept_event(event, floor).map(InheritedSettlement::Settled)
}

fn forged(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_tx::errors::KEPT_EVENT_FORGED, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(owner: u32) -> KeptEvent {
        KeptEvent {
            database: [1; 16], ended_at: 9, owner, table: rtdb_value::id::TableRef::new("app", "rows"), generation: 1,
            projection: [7; 32], place: b"eu".to_vec(), row: [5; 16], version: (100, 3), deadline: Some(500),
        }
    }

    /// SHARD-v2 R44, R52, R53 (unrun): the evidence authenticates exactly the ending it names, and an expired row is refused.
    #[test]
    fn cell_owner_evidence_authenticates_only_the_ending_it_names() {
        let evidence = CellOwnerEvidence { database: [1; 16], at: 9, owner: ShardId(2), predecessor: Some(ShardId(1)) };
        evidence.authenticates(&event(2)).unwrap();
        for forged in [
            KeptEvent { database: [2; 16], ..event(2) },
            KeptEvent { ended_at: 8, ..event(2) },
            event(1),
            event(3),
        ] {
            assert_eq!(evidence.authenticates(&forged).unwrap_err().code, rtdb_tx::errors::KEPT_EVENT_FORGED, "{forged:?}");
        }
        let expired = evidence.authenticates_at(&event(2), Timestamp(500));
        assert_eq!(expired.unwrap_err().code, rtdb_tx::errors::KEPT_EVENT_FORGED, "a row expired at the cut is the expiry fold's");
        evidence.authenticates_at(&event(2), Timestamp(499)).unwrap();
    }
}
