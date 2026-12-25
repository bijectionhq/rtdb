//! What a fence rebuild does with each head that its census names, and which rebuild waits for a damaged one.
//! Verus area `set_aside`.
//!
//! A head that contradicts itself opens for no new writer and never ends. A writer that is already running goes on until it reads
//! the head, and it can become no ledger of the lineage, because that step reads the head first. A rebuild that waited
//! for the head would wait for good.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the read of one head gave.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Seen {
    Head,
    /// The head was read, and its parts contradict each other.
    Damaged,
    /// The register was read, and it holds no born database.
    Empty,
    /// No answer, or one that says nothing of the head.
    Unread,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Place {
    /// A home of the cell, which the rebuild drains, reads and lists.
    Home,
    /// Named to the operator, and used for nothing.
    SetAside,
    Nothing,
    /// The rebuild stays open.
    Open,
}

/// Only a head that was read and is damaged is set aside. One that nobody could read may be a home.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Home <==> seen is Head,
        out is SetAside <==> seen is Damaged,
        out is Nothing <==> seen is Empty,
))]
pub fn place(seen: Seen) -> Place {
    match seen {
        Seen::Head => Place::Home,
        Seen::Damaged => Place::SetAside,
        Seen::Empty => Place::Nothing,
        Seen::Unread => Place::Open,
    }
}

/// Whether the disposal of a member may begin. A member that was set aside is never dropped: its holds are in the damaged head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(place is SetAside || place is Open)))]
pub fn disposable(place: Place) -> bool {
    match place {
        Place::Home | Place::Nothing => true,
        Place::SetAside | Place::Open => false,
    }
}

/// What the annex of a damaged head says of one lineage. A home marks the lineage there before its first append as a ledger.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LedgerMark { Unmarked, Marked, Unreadable }

/// Whether the rebuild of a lineage waits for a database that was set aside: it is a ledger of that lineage, or nobody can say
/// that it is none. The published lineage could otherwise be behind the one that this ledger recorded. `named` says that an
/// enrollment names it as a ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(mark is Unmarked) || named))]
pub fn waits(mark: LedgerMark, named: bool) -> bool {
    match mark {
        LedgerMark::Unmarked => named,
        LedgerMark::Marked | LedgerMark::Unreadable => true,
    }
}
