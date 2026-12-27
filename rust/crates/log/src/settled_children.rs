//! The proof that no successor of an ended log still needs its segments.
//!
//! Logkeeper asks for no successor when it lets the keys of an ended log go. The end of a split or of a declared loss names the
//! databases that continue the history, and each of them reads the ended log until it stands on a root of its own.

use logkeeper_contract::{Head, Lsn, ReadResult, Refusal, Versioned};
use uuid::Uuid;

use crate::ended::{HeadEnd, head_end};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settled_children_step;
use settled_children_step::{Verdict, is_exact, verdict};

/// What the own head of a successor shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildStanding {
    /// It stands on a root of its own at `through`.
    OwnRoot { through: Lsn },
    Disposed,
    /// It may still read the ended log, or its head could not be read.
    Unsettled,
}

/// Every successor that one ended head names is settled. An ended head takes no other write, so this stays true.
///
/// ```compile_fail,E0451
/// fn forge(parent: uuid::Uuid, head: logkeeper_contract::Versioned<logkeeper_contract::Head>) -> rtdb_log::settled_children::SettledChildren {
///     rtdb_log::settled_children::SettledChildren { parent, head }
/// }
/// ```
#[derive(Clone, Debug)]
pub struct SettledChildren {
    parent: Uuid,
    head: Versioned<Head>,
}

impl SettledChildren {
    /// `edges` are exactly the successors that the end of `parent` names, in any order, each with what its own head shows. A
    /// fork is no successor, and an end that names none takes an empty slice.
    ///
    /// Refuses [`Refusal::InvalidBasis`] for a head that has not ended, a successor left out and a database that the end does
    /// not name, and [`Refusal::Busy`] while one is [`ChildStanding::Unsettled`].
    pub fn of(parent: Uuid, head: &Versioned<Head>, edges: &[(Uuid, ChildStanding)]) -> ReadResult<Self> {
        let named: Vec<u128> = match head_end(head)?.ok_or(Refusal::InvalidBasis)? {
            HeadEnd::Dropped | HeadEnd::Decided(_) => Vec::new(),
            HeadEnd::Lost { successor } => successor.iter().map(|successor| successor.db.as_u128()).collect(),
        };
        let shown: Vec<u128> = edges.iter().map(|(db, _)| db.as_u128()).collect();
        let unsettled = edges.iter().any(|(_, standing)| *standing == ChildStanding::Unsettled);
        match verdict(is_exact(&shown, &named), unsettled) {
            Verdict::Settled => Ok(Self { parent, head: head.clone() }),
            Verdict::Misnamed => Err(Refusal::InvalidBasis),
            Verdict::Awaited => Err(Refusal::Busy),
        }
    }

    /// Whether this was judged on `head` of `db`.
    pub(crate) fn settles(&self, db: Uuid, head: &Versioned<Head>) -> bool { self.parent == db && self.head == *head }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{DurablePoint, SealedCut};

    use super::*;
    use crate::ended::fixtures::{closed, lost, open, sealed, split};

    const PARENT: Uuid = Uuid::from_u128(1);

    fn own_root(db: u128) -> (Uuid, ChildStanding) { (Uuid::from_u128(db), ChildStanding::OwnRoot { through: Lsn(0) }) }

    #[test]
    fn an_end_without_a_successor_waits_for_nobody() {
        for head in [closed(b""), lost(None)] { assert!(SettledChildren::of(PARENT, &head, &[]).is_ok()); }
        assert!(SettledChildren::of(PARENT, &lost(Some(2)), &[own_root(2)]).is_ok());
    }

    #[test]
    fn a_log_that_has_not_ended_has_no_settled_children() {
        for head in [open(), sealed(SealedCut::empty([1; 32]), DurablePoint::Empty)] {
            assert_eq!(SettledChildren::of(PARENT, &head, &[]).unwrap_err(), Refusal::InvalidBasis);
        }
    }

}
