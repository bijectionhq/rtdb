#![allow(unexpected_cfgs)]

//! Whether the writer on a seat serves, and the one place that says so to a receipt.
//!
//! [`Serving`] stays true after its writer stopped, so holding one never says that a writer serves now. The seat's mode
//! does. It lends [`ServesNow`], which borrows the mode, so no mode changes while someone holds that word. Verus area
//! `receipt_evidence` proves the contracts here.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::coord::DatabaseId;

use super::Serving;

/// Why a failed write entered recovery: segment expiry keeps its definite refusal until rolled by
/// the caller or cell, whereas any other failure rolls an unfenced forced-reseal capability in place. A deadline reservation
/// that no sent group backs, or may come to land, always rolls: the roll's head write settles it and refuses a late one.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum RecoveryCause {
    Expired,
    Reservation,
    Other,
}

/// Whether a writer's decisions are admitted from the speculative head it holds.
pub(crate) enum WriterMode {
    /// The writer decides and appends, under the token its last open or recovery formed. A local reset and a refused park
    /// leave the mode, and with it the token, as it was.
    Serving(Serving),
    /// A failed write left the writer's speculative head behind its log: it decides nothing until
    /// `Writes::recover_writer` rebuilds it from the fenced durable prefix.
    Recovering(RecoveryCause),
}

/// The writer on this seat serves now. Only [`WriterMode::serves_now`] forms it. It is perishable
/// (`dev/architecture/evidence.md`): it ends when the writer recovers or leaves the seat, and it borrows the mode, so
/// neither can happen while it is held. It says nothing about a successor on another node: whoever acts on it also asks who
/// owns the head.
pub(crate) struct ServesNow<'a> {
    token: &'a Serving,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl WriterMode {
        /// The database a serving writer writes, and none while it recovers.
        pub(crate) open spec fn served(self) -> Option<DatabaseId> {
            match self {
                WriterMode::Serving(token) => Some(token.won().answer().owner()),
                WriterMode::Recovering(_) => None,
            }
        }
    }

    impl ServesNow<'_> {
        pub(crate) closed spec fn owner(self) -> DatabaseId { self.token.won().answer().owner() }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WriterMode {
    /// The word that the writer serves, for as long as the mode is borrowed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == self.served().is_some(),
            out matches Some(now) ==> self.served() == Some(now.owner()),
    ))]
    pub(crate) fn serves_now(&self) -> Option<ServesNow<'_>> {
        match self {
            WriterMode::Serving(token) => Some(ServesNow { token }),
            WriterMode::Recovering(_) => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServesNow<'_> {
    /// Whether the serving writer writes `database`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.owner() == database)))]
    pub(crate) fn is_of(&self, database: DatabaseId) -> bool { self.token.database().same(database) }
}
