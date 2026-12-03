//! The timed work a database owes while it may be parked, which RTDB cannot schedule for itself: the control plane arms
//! a durable due item for each obligation before it releases the tenure, and each due item runs the work on the
//! database's pool nodes without waking it.

use rtdb_types::{Result, Timestamp};

use super::MultiDatabase;

/// A time by which the database's pool must act for it, and why.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Obligation {
    pub at: Timestamp,
    pub reason: ObligationReason,
}

/// What a database owes, folded at the head whose journal position is `through`.
///
/// Positions grow across epochs, so a successor holder's folds order after its predecessor's, and the newest fold is
/// the one with the highest `through`, so a conditional put that admits `through` at or above the stored one is correct.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObligationSet {
    pub through: u64,
    pub obligations: Vec<Obligation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObligationReason {
    /// An erase is open: its erase job, run by the database's pool nodes without waking it or any descendant, replaces
    /// what the erase reached in it and in every descendant, and punctures by `erase_by - L_KEY`.
    Erase,
    /// A root the database cut retired files, which a collection pass of the database deletes (IDEAL §5). Armed on its
    /// own by the holder that cut the root, never folded: the pending retirement records are what the pass reads.
    Collect,
    /// A revoked custody group's key was not destroyed when its revocation committed. Armed on its own by the holder
    /// whose destroy failed, never folded: the due item reaches the database's writer, whose start destroys it.
    Revoke,
}

impl MultiDatabase {
    /// What the database owes from its folded head: its open erases' job. Writes nothing.
    pub async fn obligations(&self) -> Result<ObligationSet> {
        let state = self.state();
        let through = state.coordinates.position(state.head)?;
        let meta = &state.transactions.head().meta;
        let obligations = meta.earliest_erase_by(u64::MAX).is_some()
            .then(|| Obligation { at: meta.head().system_time, reason: ObligationReason::Erase })
            .into_iter().collect();
        Ok(ObligationSet { through, obligations })
    }
}
