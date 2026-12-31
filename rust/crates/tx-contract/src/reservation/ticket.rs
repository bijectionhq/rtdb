//! A reservation and the evidence an ordering owner can authenticate.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::hash::Digest;
use rtdb_value::timestamp::Timestamp;
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

use super::Footprint;

/// An authenticated retry identity at the predecessor where it was refused.
/// Different seals of the same refused attempt name the same redemption.
#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize))]
pub struct ConflictId {
    pub predecessor: u64,
    pub attempt: Digest,
}

/// Evidence that this principal's prior attempt ended with a caller guard conflict.
#[cfg_attr(not(typed_area), derive(Clone, Debug))]
pub struct AfterConflict {
    pub database: [u8; 16],
    pub principal: Digest,
    pub incarnation: u64,
    pub footprint: Result<Vec<Footprint>, Refusal>,
    deciding: Option<ConflictId>,
}

#[cfg_attr(not(typed_area), derive(Clone, Debug, Eq, PartialEq))]
pub struct Ticket {
    database: [u8; 16],
    sequence: u64,
    lapse: Timestamp,
}

#[cfg_attr(not(typed_area), derive(Debug))]
pub struct Grant {
    pub ticket: Ticket,
    pub lapse: Timestamp,
    pub count: u32,
    pub lease_micros: u64,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refusal {
    Disabled,
    EmptyFootprint,
    InvalidFootprint,
    SequenceExhausted,
    InvalidTicket,
    Expired,
    /// A ticket, turn or deciding conflict of `database` from an incarnation the in-place restore `fence` names ended (SHARD-v2
    /// R60 §3, "Reservation book"): refused naming the restore's marker, never admitted and never replayed.
    Restored { database: [u8; 16], fence: RestoreFence },
    /// A ticket or deciding conflict of a database a new database succeeded (SHARD-v2 R60 §3): refused naming the successor and
    /// the cut it was born at.
    Succeeded(Succession),
}

/// The in-place restore that fenced an ordering owner's book (SHARD-v2 R60 §3, "Reservation book"): every turn whose sequence is
/// at or below `through` was issued in an incarnation the restore whose marker is `marker` ended, and its ticket is refused
/// [`Refusal::Restored`]. The book issues no sequence at or below `through` again, so sequences resume above the highest ever
/// issued. `cap` is the restore's cut position and `cap_time` its time, which the refusal names with the marker.
#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct RestoreFence {
    pub through: u64,
    pub marker: u64,
    pub cap: u64,
    pub cap_time: Option<i64>,
}

/// A new database, a fork child or a home-loss successor `successor`, born from `predecessor`'s state at the cut `cut` (time
/// `cut_time`) (SHARD-v2 R60 §3): a ticket or deciding conflict of `predecessor` presented to `successor`'s book is refused
/// [`Refusal::Succeeded`]. The writer reads it from the lineage of its head (the ordering book).
#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Succession {
    pub predecessor: [u8; 16],
    pub successor: [u8; 16],
    pub cut: u64,
    pub cut_time: Option<i64>,
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
impl Ticket {
    pub closed spec fn of(self) -> [u8; 16] { self.database }
    pub closed spec fn at(self) -> u64 { self.sequence }
    pub closed spec fn until(self) -> Timestamp { self.lapse }
}

impl AfterConflict {
    pub closed spec fn of(self) -> [u8; 16] { self.database }
    pub closed spec fn by(self) -> Digest { self.principal }
    pub closed spec fn under(self) -> u64 { self.incarnation }
    pub closed spec fn over(self) -> Result<Vec<Footprint>, Refusal> { self.footprint }
    pub closed spec fn redeems(self) -> Option<ConflictId> { self.deciding }
}
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl AfterConflict {
    /// The evidence of `principal`'s conflicting attempt on `database` at `incarnation`, with the guard footprint of the attempt
    /// (or why it has none). The decider that answered the conflict builds it; the ordering owner reserves the next attempt from it.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out.of() == database, out.by() == principal, out.under() == incarnation, out.over() == footprint, out.redeems() is None,
    ))]
    pub fn new(database: [u8; 16], principal: Digest, incarnation: u64, footprint: Result<Vec<Footprint>, Refusal>) -> Self {
        Self { database, principal, incarnation, footprint, deciding: None }
    }

    /// The deciding conflict that this evidence redeems, if it is hosted.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.redeems()))]
    pub fn deciding(&self) -> Option<ConflictId> { self.deciding }

    /// This evidence as the redemption of the deciding conflict `id` (SHARD-v2 R40): what a hosted attempt's retry identity
    /// authenticates, carried from the writer that unsealed it to the Home that consumes it, local or remote. A redemption is
    /// single use at Home, which refuses a conflict it already consumed.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out.redeems() == Some(id), out.of() == self.of(), out.by() == self.by(), out.under() == self.under(), out.over() == self.over(),
    ))]
    pub fn redeeming(mut self, id: ConflictId) -> Self {
        self.deciding = Some(id);
        self
    }

    /// The database the conflicting attempt ran on.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.of()))]
    pub fn database(&self) -> [u8; 16] { self.database }

    /// The principal whose attempt conflicted.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.by()))]
    pub fn principal(&self) -> Digest { self.principal }

    /// The incarnation of the database the attempt ran under.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.under()))]
    pub fn incarnation(&self) -> u64 { self.incarnation }

    /// The guard footprint of the conflicting attempt, or the refusal explaining why it has none.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.over()))]
    pub fn into_footprint(self) -> Result<Vec<Footprint>, Refusal> { self.footprint }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl Ticket {
    /// The ticket for `sequence` of `database`'s ordering owner, lapsing at `lapse`: what a caller presents back, rebuilt from the
    /// parts the owner answered. It names a turn only the owner's book holds, for the principal it belongs to, so holding one
    /// proves nothing.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out.of() == database, out.at() == sequence, out.until() == lapse))]
    pub fn new(database: [u8; 16], sequence: u64, lapse: Timestamp) -> Self { Self { database, sequence, lapse } }

    /// The database whose ordering owner issued it.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.of()))]
    pub fn database(&self) -> [u8; 16] { self.database }

    /// Its place in the owner's one sequence: a lower sequence is an earlier turn.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.at()))]
    pub fn sequence(&self) -> u64 { self.sequence }

    /// When the turn lapses.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.until()))]
    pub fn lapse(&self) -> Timestamp { self.lapse }
}
