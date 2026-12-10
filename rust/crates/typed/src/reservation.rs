//! Passive ordering of one-attempt reservations over typed guard footprints.

use std::{collections::{BTreeMap, BTreeSet}, num::{NonZeroU32, NonZeroU64}};

use rtdb_value::{hash::Digest, timestamp::Timestamp};

use crate::{filter::Predicate, submit::TableChanges};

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
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ticket {
    database: [u8; 16],
    sequence: u64,
    lapse: Timestamp,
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

struct Reservation {
    principal: Digest,
    class: ClassToken,
    footprint: Vec<Predicate>,
    lapse: Timestamp,
}

/// The ordering owner holds the queue and calls this value at admission and decision.
/// The same sequence orders every pair of intersecting turns.
#[derive(Default)]
pub(crate) struct Book {
    sequence: u64,
    entries: BTreeMap<u64, Reservation>,
}

impl Book {
    pub(crate) fn reserve(
        &mut self, database: [u8; 16], incarnation: u64, conflict: AfterConflict, footprint: Vec<Predicate>, class: ClassToken,
        now: Timestamp, deadline: Timestamp, limits: Limits,
    ) -> Result<Grant, Refusal> {
        if conflict.database != database || conflict.incarnation != incarnation { return Err(Refusal::InvalidTicket); }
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

    pub(crate) fn admit(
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

    pub(crate) fn next_turn(
        &self, own_turn: Option<u64>, yields_to: &BTreeSet<ClassToken>,
        changes: &BTreeMap<crate::model::TableName, TableChanges>,
    ) -> Option<Timestamp> {
        let own_lapse = own_turn.and_then(|own| self.entries.get(&own)).map(|turn| turn.lapse);
        self.entries.iter().find_map(|(&sequence, other)| {
            (own_turn.is_none_or(|own| sequence < own) && yields_to.contains(&other.class)
                && other.footprint.iter().any(|predicate| changes.get(&predicate.table).is_some_and(|change| {
                    change.wholesale.is_some() || change.images.iter().any(|(_, row)| predicate.matches(row))
                }))).then(|| own_lapse.map_or(other.lapse, |lapse| lapse.min(other.lapse)))
        })
    }

    pub(crate) fn finish(&mut self, turn: Option<u64>) {
        if let Some(turn) = turn { self.entries.remove(&turn); }
    }

    pub(crate) fn clear(&mut self) { self.entries.clear(); }
}
