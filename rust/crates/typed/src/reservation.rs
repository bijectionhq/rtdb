//! Passive ordering of one-attempt reservations over typed guard footprints.
//!
//! The ordering owner holds the [`Book`]: the embedded database holds its own, and a database of shards holds one at home,
//! whose sequence is home's authority across every owner (SHARD-v2 R40). A submission names its attempt and the class tokens it
//! yields to in an owned [`Turn`], which travels with the request to the owner that decides it.

use std::{collections::{BTreeMap, BTreeSet}, num::{NonZeroU32, NonZeroU64}};

use rtdb_index::{footprint::{Effect, Use}, section::IndexDelta, witness::DerivedFootprint};
use rtdb_value::{hash::Digest, timestamp::Timestamp};

use crate::{filter::Predicate, model::TableName, submit::TableChanges, summary_witness::SummaryWitness};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ClassToken(pub [u8; 32]);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    pub outstanding: NonZeroU32,
    pub attempt_lease_micros: NonZeroU64,
}

/// Evidence that this principal's prior attempt ended with a caller guard conflict.
#[derive(Debug)]
pub struct AfterConflict {
    pub(crate) database: [u8; 16],
    pub(crate) principal: Digest,
    pub(crate) incarnation: u64,
    pub(crate) footprint: Result<Vec<Footprint>, Refusal>,
}

impl AfterConflict {
    /// The evidence of `principal`'s conflicting attempt on `database` at `incarnation`, with the guard footprint of the attempt
    /// (or why it has none). The decider that answered the conflict builds it; the ordering owner reserves the next attempt from it.
    pub fn new(database: [u8; 16], principal: Digest, incarnation: u64, footprint: Result<Vec<Footprint>, Refusal>) -> Self {
        Self { database, principal, incarnation, footprint }
    }

    /// The footprint the reservation will hold, or why the attempt has none.
    pub fn footprint(&self) -> Result<&[Footprint], Refusal> { self.footprint.as_deref().map_err(|refusal| *refusal) }
}

/// One guard of a conflicting attempt, as a reservation holds it: the rows a predicate selects, or a signed dependency.
#[derive(Debug)]
pub enum Footprint {
    Predicate(Predicate),
    Signed { predicate: Predicate, dependency: DerivedFootprint<SummaryWitness> },
}

impl Footprint {
    pub fn predicate(&self) -> &Predicate {
        match self {
            Self::Predicate(predicate) | Self::Signed { predicate, .. } => predicate,
        }
    }

    fn changed(&self, changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta) -> bool {
        let predicate = self.predicate();
        let change = changes.get(&predicate.table);
        if change.is_some_and(|change| change.wholesale.is_some()) { return true; }
        let Self::Signed { dependency, .. } = self else {
            return change.is_some_and(|change| change.images.iter().any(|(_, row)| predicate.matches(row)));
        };
        let membership = dependency.membership();
        let invalidated = if let Some(membership) = membership {
            TableName::new(&membership.section.table.schema, &membership.section.table.table)
                .and_then(|table| changes.get(&table)).is_some_and(|change| change.wholesale.is_some())
        } else {
            change.is_some_and(|change| change.images.iter().any(|(_, row)| predicate.matches(row)
                && (dependency.is_place_selection() || !predicate.families.is_empty() && !dependency.covers_place(&row.place))))
        };
        dependency.matcher(Use::Unchanged).commit(delta, invalidated, |_, _| true, |_| true) == Effect::Recheck
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ticket {
    database: [u8; 16],
    sequence: u64,
    lapse: Timestamp,
}

impl Ticket {
    /// The database whose ordering owner issued it.
    pub fn database(&self) -> [u8; 16] { self.database }

    /// Its place in the owner's one sequence: a lower sequence is an earlier turn.
    pub fn sequence(&self) -> u64 { self.sequence }

    /// When the turn lapses.
    pub fn lapse(&self) -> Timestamp { self.lapse }
}

#[derive(Debug)]
pub struct Grant {
    pub ticket: Ticket,
    pub lapse: Timestamp,
    pub count: u32,
    pub lease_micros: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    Disabled,
    EmptyFootprint,
    InvalidFootprint,
    CapacityExceeded,
    InvalidTicket,
    Expired,
}

#[derive(Default)]
pub struct Order<'a> {
    pub attempt: Option<&'a Ticket>,
    pub yields_to: BTreeSet<ClassToken>,
}

/// An owned [`Order`]: the attempt a submission holds and the class tokens it yields to, carried with the request from the
/// caller to the owner that decides it. The default holds no turn and yields to nothing, which orders as no reservation does.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Turn {
    pub attempt: Option<Ticket>,
    pub yields_to: BTreeSet<ClassToken>,
}

impl Turn {
    /// The order this turn submits under.
    pub fn order(&self) -> Order<'_> { Order { attempt: self.attempt.as_ref(), yields_to: self.yields_to.clone() } }

    /// Whether the turn neither holds an attempt nor yields to any class: the book is not asked.
    pub fn is_inert(&self) -> bool { self.attempt.is_none() && self.yields_to.is_empty() }
}

struct Reservation {
    principal: Digest,
    class: ClassToken,
    footprint: Vec<Footprint>,
    lapse: Timestamp,
}

/// The ordering owner holds the queue and calls this value at admission and decision.
/// The same sequence orders every pair of intersecting turns.
#[derive(Default)]
pub struct Book {
    sequence: u64,
    entries: BTreeMap<u64, Reservation>,
}

impl Book {
    pub fn reserve(
        &mut self, database: [u8; 16], incarnation: u64, conflict: AfterConflict, class: ClassToken,
        now: Timestamp, deadline: Timestamp, limits: Limits,
    ) -> Result<Grant, Refusal> {
        if conflict.database != database || conflict.incarnation != incarnation { return Err(Refusal::InvalidTicket); }
        let footprint = conflict.footprint?;
        if footprint.is_empty() { return Err(Refusal::EmptyFootprint); }
        let lease = i64::try_from(limits.attempt_lease_micros.get()).unwrap_or(i64::MAX);
        let lapse = deadline.min(Timestamp(now.0.saturating_add(lease)));
        if lapse <= now { return Err(Refusal::Expired); }
        self.expire(now);
        if self.entries.len() >= limits.outstanding.get() as usize { return Err(Refusal::CapacityExceeded); }
        let sequence = self.sequence.checked_add(1).ok_or(Refusal::CapacityExceeded)?;
        self.sequence = sequence;
        self.entries.insert(sequence, Reservation { principal: conflict.principal, class, footprint, lapse });
        Ok(Grant { ticket: Ticket { database, sequence, lapse }, lapse, count: 1, lease_micros: lapse.0.abs_diff(now.0) })
    }

    fn expire(&mut self, now: Timestamp) {
        self.entries.retain(|_, reservation| now < reservation.lapse);
    }

    pub fn admit(
        &mut self, database: [u8; 16], principal: Digest, attempt: Option<&Ticket>, now: Timestamp,
    ) -> Result<Option<u64>, Refusal> {
        self.expire(now);
        let Some(ticket) = attempt else { return Ok(None); };
        if ticket.database != database { return Err(Refusal::InvalidTicket); }
        if ticket.lapse <= now { return Err(Refusal::Expired); }
        match self.entries.get(&ticket.sequence) {
            Some(turn) if turn.principal == principal => Ok(Some(ticket.sequence)),
            _ => Err(Refusal::InvalidTicket),
        }
    }

    pub fn next_turn(
        &self, own_turn: Option<u64>, yields_to: &BTreeSet<ClassToken>,
        changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta,
    ) -> Option<Timestamp> {
        let own_lapse = own_turn.and_then(|own| self.entries.get(&own)).map(|turn| turn.lapse);
        self.entries.iter().find_map(|(&sequence, other)| {
            (own_turn.is_none_or(|own| sequence < own) && yields_to.contains(&other.class)
                && other.footprint.iter().any(|footprint| footprint.changed(changes, delta)))
                .then(|| own_lapse.map_or(other.lapse, |lapse| lapse.min(other.lapse)))
        })
    }

    pub fn finish(&mut self, turn: Option<u64>) {
        if let Some(turn) = turn { self.entries.remove(&turn); }
    }

    pub fn clear(&mut self) { self.entries.clear(); }

    /// The newest sequence issued: no ticket names a later one.
    pub fn sequence(&self) -> u64 { self.sequence }

    /// Issues no sequence at or below `sequence` from now on: an owner resumed over a durable bound of the sequence its
    /// predecessor could issue continues above it, so no ticket ever names two reservations.
    pub fn resume_above(&mut self, sequence: u64) { self.sequence = self.sequence.max(sequence); }

    /// Ends every turn that lapsed by `now`, answering whether one did: its waiters may go on.
    pub fn lapse(&mut self, now: Timestamp) -> bool {
        let before = self.entries.len();
        self.expire(now);
        self.entries.len() != before
    }

    /// How many turns are live.
    pub fn len(&self) -> usize { self.entries.len() }

    /// Whether no turn is live.
    pub fn is_empty(&self) -> bool { self.entries.is_empty() }
}
