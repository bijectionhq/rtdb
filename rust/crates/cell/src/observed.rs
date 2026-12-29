//! What one read says of a database: its standing in the cell, and then where its log is.
//!
//! The standing decides who the database belongs to, how it ended and who has the seat. The log decides who can append and
//! where it is parked. The record is always read first. So whoever acts on the pair names the record that it read, and a
//! writer that opened in between has changed that record, or is refused its seat before it acknowledges anything.
use rtdb_cell_registers::{
    pool_logs::ScopedLog,
    records::{ControlRecords, ParkedEnd, SeatedWriter, StandingRecord},
    standing::{ExpectedHead, HeadLife, Standing, TerminalDecision},
};
use rtdb_log::{Generation, State, StorageRefusal};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_store::register::{Cell, Db, Tagged};
use rtdb_value::error::{Anomaly, Result};

use crate::lifecycle::succession::Stage;

/// Where the log of a pool has a database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogPlace {
    Writing(Generation),
    Parked { through: Lsn, digest: [u8; 32] },
    /// The log takes no record any more. The standing says why, or is about to.
    Over { through: Lsn },
    /// This pool has the database, and a destination whose move had ended took the log over late. The next writer of this pool
    /// takes it back.
    Returning,
    /// Another pool owns the log, or its disposal removed it. A log that this pool has to give back is another pool's too.
    Absent,
}

impl LogPlace {
    /// `home` says whether this pool or another one has the database since its last move ended.
    fn of(state: Option<State>, home: Option<bool>) -> Self {
        match (home, &state) {
            (Some(true), None) => return Self::Returning,
            (Some(false), _) => return Self::Absent,
            (Some(true), Some(_)) | (None, _) => {}
        }
        match state {
            Some(State::Writing(generation)) => Self::Writing(generation),
            Some(State::Parked { through, digest }) => Self::Parked { through, digest },
            Some(State::Closed { through } | State::Lost { through }) => Self::Over { through },
            None => Self::Absent,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Observed {
    pub db: Db,
    pub record: Tagged<StandingRecord>,
    pub standing: Standing,
    pub log: LogPlace,
}

impl Observed {
    /// `None` where the cell never recorded `db`.
    pub async fn read(records: &ControlRecords, cell: &Cell, log: &ScopedLog, db: Db) -> Result<Option<Self>> {
        let Some(record) = records.read_standing(cell, db).await? else { return Ok(None) };
        let standing = record.value.standing()?;
        let state = log.log.state(DatabaseId::from(db.0)).await.map_err(StorageRefusal::anomaly)?;
        let home = record.value.home().map(|pool| *pool == log.scope.pool);
        let observed = Self { db, record, standing, log: LogPlace::of(state, home) };
        observed.standing.require_at(db.0, observed.reached())?;
        Ok(Some(observed))
    }

    /// The place that a standing over the log has to cover. An open log has grown past every cut that it was parked at.
    fn reached(&self) -> ExpectedHead {
        let position = match &self.log {
            LogPlace::Parked { through, .. } | LogPlace::Over { through } => through.0,
            LogPlace::Writing(_) | LogPlace::Returning | LogPlace::Absent => u64::MAX,
        };
        ExpectedHead { version: self.version(), position }
    }

    /// The revision of the standing. Every change of it takes a new one, and an order names the one that it was judged over.
    pub fn version(&self) -> u64 { self.record.value.revision() }

    pub fn life(&self) -> HeadLife { if self.standing.is_ended() { HeadLife::Ended } else { HeadLife::Live } }

    /// The epoch at which the last writer that had the seat opened. One that opened since and has no seat acknowledged nothing.
    pub fn writer_epoch(&self) -> u64 { self.record.value.last_epoch() }

    /// The writer that has the seat, while a writer has the log. It may have lost the log to one that takes the seat next, and
    /// finds that out when it asks the log.
    pub fn writer(&self) -> Option<&SeatedWriter> {
        match &self.log {
            LogPlace::Writing(_) => self.record.value.seat(),
            LogPlace::Parked { .. } | LogPlace::Over { .. } | LogPlace::Returning | LogPlace::Absent => None,
        }
    }

    /// What the writer that parked the log said of its end. `None` where the log is not parked, or that writer did not live to
    /// say it.
    pub fn parked_end(&self) -> Option<&ParkedEnd> {
        match &self.log {
            LogPlace::Parked { through, .. } => self.record.value.parked_at(*through),
            LogPlace::Writing(_) | LogPlace::Over { .. } | LogPlace::Returning | LogPlace::Absent => None,
        }
    }

    /// Whether the log holds a restore above the cut of the suspension that stands. It ends that suspension, also where the writer
    /// that committed it did not live to say so.
    pub fn is_restored_over_suspension(&self) -> bool {
        use rtdb_cell_registers::standing::Service;
        let Standing::Live { service: Service::Suspended { cut, .. }, .. } = &self.standing else { return false };
        self.record.value.last_restore().committed.is_some_and(|restore| restore.frame > cut.head_position)
    }

    pub fn is_parked(&self) -> bool { matches!(self.log, LogPlace::Parked { .. }) }

    /// Whether the log of the pool that was asked does not have the live database.
    pub fn left(&self) -> bool { !self.standing.is_ended() && self.log == LogPlace::Absent }

    pub fn stage(&self) -> Stage {
        match (&self.standing, &self.log) {
            (Standing::Ended(_), _) => Stage::End,
            (Standing::Live { .. }, LogPlace::Parked { .. }) => Stage::Cold,
            (Standing::Live { .. }, LogPlace::Writing(_) | LogPlace::Over { .. } | LogPlace::Returning | LogPlace::Absent) => Stage::Hot,
        }
    }

    /// The last position of the database. It asks the keepers only while a writer has the log.
    pub async fn position(&self, log: &ScopedLog) -> Result<Lsn> {
        match (&self.standing, &self.log) {
            (Standing::Ended(decision), _) => Ok(Lsn(end_position(decision))),
            (_, LogPlace::Parked { through, .. } | LogPlace::Over { through }) => Ok(*through),
            (_, LogPlace::Writing(_)) => log.log.tip(DatabaseId::from(self.db.0)).await.map_err(StorageRefusal::anomaly),
            (_, LogPlace::Returning | LogPlace::Absent) => Err(StorageRefusal::NotFound.anomaly()),
        }
    }
}

/// The refusal of a reader while the log is with the destination of a move that had ended. The next writer of the pool takes it back.
pub fn coming_back(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::MOVING, format!("{db} is coming back from a pool that it did not move to; retry"))
}

/// The last position of the log that `decision` ended. An id that was retired unborn has none.
pub const fn end_position(decision: &TerminalDecision) -> u64 {
    match decision {
        TerminalDecision::Dropped { end_position }
        | TerminalDecision::Sealed { end_position, .. }
        | TerminalDecision::Lost { end_position, .. } => *end_position,
        TerminalDecision::Unborn => 0,
    }
}
