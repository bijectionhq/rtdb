//! The durable timer requests a database can hand to its pool.

use std::{future::Future, pin::Pin};

use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A time by which the database's pool must act for it, and why.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Obligation {
    pub at: Timestamp,
    pub reason: ObligationReason,
}

/// What a database owes, folded at the head whose log position is `through`.
///
/// Positions grow across epochs, so a successor writer's folds order after its predecessor's, and the newest fold is
/// the one with the highest `through`, so a conditional put that admits `through` at or above the stored one is correct.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObligationSet {
    pub through: u64,
    pub obligations: Vec<Obligation>,
}

/// What a database owes while no writer may be running, as its writer read it from its folded head: the control plane
/// arms its timers from it when the writer parks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Owing {
    /// The writer's clock when it read them, which orders the timers due at once.
    pub now: Timestamp,
    pub obligations: ObligationSet,
    /// Whether this writer cut a root past the one it opened from, so that files may have retired since.
    pub root_moved: bool,
    /// When each live history pin expires, and stops holding collection back.
    pub pin_expiries: Vec<Timestamp>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObligationReason {
    /// An erase is open: its erase job, run by the database's pool nodes without waking it or any descendant, replaces
    /// what the erase reached in it and in every descendant, and punctures by `erase_by - L_KEY`.
    Erase,
    /// A root the database cut retired files, which a collection pass of the database deletes (IDEAL §5). Armed on its
    /// own by the writer that cut the root, never folded: the pending retirement records are what the pass reads.
    Collect,
    /// The fold has revoked a custody group this database created whose key is not yet destroyed. The due item reaches
    /// the database's writer, whose start destroys it.
    Revoke,
    /// The fold owes a Store closure scan step that can progress without another write. The due item wakes the
    /// database, whose writer tick scans it.
    Closure,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowDeadlineTimer {
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub role: String,
    pub at_micros: i64,
    pub event_id: Uuid,
}

/// Arms the control plane's due items for a database. A writer calls it after each durable commit that changes what
/// the database owes (an erase, or the `EraseRecorded` that arms it) and before that commit is acknowledged to its caller.
pub trait ObligationSink: Send + Sync {
    /// Carries the database's full set from the folded head so replacement keeps the earliest deadline for each reason.
    /// A root cut or revocation can arm collection separately because collection is driven by retirement records.
    /// A writer can arm revocation separately after a failed key destroy or when it records a revocation for its descendants.
    /// A descendant whose new root blocked an ancestor's erase can arm that ancestor's erase at `through` zero.
    fn arm(&self, database: Uuid, set: &ObligationSet) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;

    fn arm_row_deadline<'a>(&'a self, _database: Uuid, _row: &'a RowDeadlineTimer)
        -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>
    {
        Box::pin(async { Err(Anomaly::unsupported("rtdb.cell/row-deadline-timer", "The pool has no row-deadline timer sink")) })
    }

    fn reconcile_row_deadlines<'a>(&'a self, _database: Uuid, _armed: &'a [RowDeadlineTimer])
        -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>
    {
        Box::pin(async { Ok(()) })
    }
}
