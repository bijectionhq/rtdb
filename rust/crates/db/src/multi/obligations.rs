//! The timed work a database owes while it may be parked, which RTDB cannot schedule for itself: the control plane arms
//! a durable due item for each obligation before it ends the writer epoch, and each due item runs the work on the
//! database's pool nodes without waking it.

use rtdb_types::{Result, Timestamp};

use super::erasure::ErasureView;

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
/// arms its timers from it (`rtdb_cell::due`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Owing {
    /// The writer's clock when it read them, which orders the timers due at once.
    pub now: Timestamp,
    pub obligations: ObligationSet,
    /// Whether this writer cut a root past the one it opened from, so that files may have retired since.
    pub root_moved: bool,
    /// Whether the database runs an external source, which a parked database polls upstream for.
    pub runs_source: bool,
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

impl ErasureView<'_> {
    /// What the database owes from its folded head: its open erases' job, the destroy of a revoked custody group's
    /// key ([`ErasureView::revocation_owed`]), and a Store closure scan that can progress. A closure scan the head
    /// cannot be read for is owed. Writes nothing.
    pub async fn obligations(&self) -> Result<ObligationSet> {
        let revoke = self.revocation_owed_checked().await;
        let closure = self.database.write_view().store_closure_owed().await.unwrap_or(true);
        let state = self.database.state();
        let through = state.coordinates.position(state.head)?;
        let meta = &state.transactions.head().meta;
        let now = meta.head().system_time;
        let obligations = meta.erasure().earliest_erase_by(u64::MAX).is_some()
            .then_some(Obligation { at: now, reason: ObligationReason::Erase })
            .into_iter()
            .chain(revoke.then_some(Obligation { at: now, reason: ObligationReason::Revoke }))
            .chain(closure.then_some(Obligation { at: now, reason: ObligationReason::Closure }))
            .collect();
        Ok(ObligationSet { through, obligations })
    }

    /// What the database owes while no writer may be running. `root_moved` says whether this writer cut a root past the
    /// one it opened from.
    pub async fn owing(&self, root_moved: bool) -> Result<Owing> {
        let now = (self.database.clock)();
        let obligations = self.obligations().await?;
        let meta = &self.database.state().transactions.head().meta;
        Ok(Owing {
            now, obligations, root_moved, runs_source: meta.running_source().is_some(),
            pin_expiries: meta.live_pins(None).map(|(_, pin)| pin.expires).collect(),
        })
    }
}
