//! Cell ownership at an ending cut (SHARD-v2 R44, R52, R57 §2).

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::kept_total::KeptEvent;
use rtdb_value::{cell::Cell, coord::{Cut, TimedCut, Version}, error::{Anomaly, Result}, timestamp::Timestamp};

/// Who owns a cell at an erase's cut, and who owned it just before (SHARD-v2 R57 §2, R52): the evidence an inherited mask's
/// kept events settle under. A cell is never owned by two shards at one cut, so the evidence names one owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellOwnerEvidence {
    /// The database the erase's record lives in.
    pub database: [u8; 16],
    /// The version of the erase's record: the cut.
    pub at: Version,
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
    pub fn at_cut(placement: &ShardPlacement, database: [u8; 16], cell: Cell, at: Version) -> Result<Self> {
        let owner = placement.owner_at(cell, at.0)?.shard;
        let predecessor = match at.0.checked_sub(1) {
            Some(before) => Some(placement.owner_at(cell, before)?.shard).filter(|shard| *shard != owner),
            None => None,
        };
        Ok(Self { database, at, owner, predecessor })
    }

    /// The global coordinate the ending applies at, `time` its instant: the version and time every settlement under this
    /// evidence is admitted at (SHARD-v2 V11, R70), whatever the settling owner's own data head.
    pub fn applying(&self, time: Timestamp) -> TimedCut {
        TimedCut { basis: Cut::new(self.database, self.at.0), system_time: time }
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
        if event.database != self.database || Version(event.ended_at) != self.at {
            return Err(forged("A kept event names another ending record than the cell-owner evidence"));
        }
        if event.owner != self.owner.0 {
            return Err(forged("A kept event names another owner than the row's cell has at its cut"));
        }
        Ok(())
    }
}

fn forged(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_tx::errors::KEPT_EVENT_FORGED, message)
}
