//! Passive ordering of one-attempt reservations over typed guard footprints.
//!
//! The ordering owner holds the [`Book`]: the embedded database holds its own, and a database of shards holds one at home,
//! whose sequence is home's authority across every owner (SHARD-v2 R40). A submission names its attempt and the class tokens it
//! yields to in an owned [`Turn`], which travels with the request to the owner that decides it.

use std::{collections::{BTreeMap, BTreeSet}, num::{NonZeroU32, NonZeroU64}};

use bincode::Options;
use rtdb_index::{footprint::{Effect, Use}, section::IndexDelta, witness::DerivedFootprint};
use serde::{Deserialize, Serialize};
use rtdb_value::{error::{ReservationLimit, ReservationStock, ReservationStockExhaustion}, hash::Digest, timestamp::Timestamp};

use crate::{filter::Predicate, model::TableName, submit::TableChanges, summary_witness::SummaryWitness};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ClassToken(pub [u8; 32]);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    pub outstanding: NonZeroU32,
    pub attempt_lease_micros: NonZeroU64,
}

/// Absolute stock limits for live attempts and the sum of their admitted lease durations.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StockLimit {
    pub count: NonZeroU32,
    pub lease_micros: NonZeroU64,
}

/// Policy supplied by the deployment for one ordering authority.
/// Holder stock is keyed by the authenticated principal and its opaque class.
/// Tier stock is shared by every live turn of this authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChargingLimits {
    pub attempt_lease_micros: NonZeroU64,
    pub holder: StockLimit,
    pub tier: StockLimit,
}

/// One live turn's stock charge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LiveCharge {
    pub principal: Digest,
    pub class: ClassToken,
    pub lease_micros: u64,
}

impl ChargingLimits {
    pub fn turn_limits(self) -> Limits {
        Limits { outstanding: self.tier.count, attempt_lease_micros: self.attempt_lease_micros }
    }

    /// Admits the new charge against both stocks at the same ordered cut.
    pub fn require_stock(self, proposed: LiveCharge, live: impl IntoIterator<Item = LiveCharge>) -> Result<(), Refusal> {
        let mut holder = StockLeft::from(self.holder);
        let mut tier = StockLeft::from(self.tier);
        holder.take(proposed.lease_micros, ReservationLimit::HolderLabel)?;
        tier.take(proposed.lease_micros, ReservationLimit::Tier)?;
        for held in live {
            tier.take(held.lease_micros, ReservationLimit::Tier)?;
            if held.principal == proposed.principal && held.class == proposed.class {
                holder.take(held.lease_micros, ReservationLimit::HolderLabel)?;
            }
        }
        Ok(())
    }
}

struct StockLeft {
    count: u32,
    lease_micros: u64,
}

impl From<StockLimit> for StockLeft {
    fn from(limit: StockLimit) -> Self {
        Self { count: limit.count.get(), lease_micros: limit.lease_micros.get() }
    }
}

impl StockLeft {
    fn take(&mut self, lease_micros: u64, limit: ReservationLimit) -> Result<(), Refusal> {
        self.count = self.count.checked_sub(1).ok_or(Refusal::StockExhausted(
            ReservationStockExhaustion { stock: ReservationStock::Count, limit },
        ))?;
        self.lease_micros = self.lease_micros.checked_sub(lease_micros).ok_or(Refusal::StockExhausted(
            ReservationStockExhaustion { stock: ReservationStock::LeaseTime, limit },
        ))?;
        Ok(())
    }
}

/// Evidence that this principal's prior attempt ended with a caller guard conflict.
#[derive(Clone, Debug)]
pub struct AfterConflict {
    pub(crate) database: [u8; 16],
    pub(crate) principal: Digest,
    pub(crate) incarnation: u64,
    pub(crate) footprint: Result<Vec<Footprint>, Refusal>,
    deciding: Option<ConflictId>,
}

/// An authenticated retry identity at the predecessor where it was refused.
/// Different seals of the same refused attempt name the same redemption.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ConflictId {
    pub predecessor: u64,
    pub attempt: Digest,
}

/// A hosted decision's authenticated input for the next attempt's reservation.
/// The adapter seals these bytes under a database-bound purpose before returning them to the caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecidingConflict {
    pub database: [u8; 16],
    pub principal: Digest,
    pub scope: Digest,
    pub incarnation: u64,
    pub position: u64,
    pub attempt: Digest,
    pub guard: usize,
}

impl DecidingConflict {
    pub const HEADER_BYTES: usize = 16 + 32 + 32 + 8 + 8 + 32 + 4;

    /// Bounds encoding work and keeps the raw footprint out of the public reply.
    pub fn encode(&self, footprint: &[u8]) -> Result<Vec<u8>, Refusal> {
        if footprint.is_empty() || footprint.len() as u64 > MAX_FOOTPRINT_BYTES {
            return Err(Refusal::InvalidFootprint);
        }
        let guard = u32::try_from(self.guard).map_err(|_| Refusal::InvalidFootprint)?;
        let mut bytes = Vec::with_capacity(Self::HEADER_BYTES + footprint.len());
        bytes.extend(self.database);
        bytes.extend(self.principal);
        bytes.extend(self.scope);
        bytes.extend(self.incarnation.to_be_bytes());
        bytes.extend(self.position.to_be_bytes());
        bytes.extend(self.attempt);
        bytes.extend(guard.to_be_bytes());
        bytes.extend_from_slice(footprint);
        Ok(bytes)
    }

    /// Decodes a conflict payload after the caller has authenticated its seal and purpose.
    pub fn decode(mut bytes: &[u8]) -> Result<(Self, &[u8]), Refusal> {
        fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], Refusal> {
            let (field, remaining) = bytes.split_first_chunk().ok_or(Refusal::InvalidFootprint)?;
            *bytes = remaining;
            Ok(*field)
        }

        let evidence = Self {
            database: take(&mut bytes)?,
            principal: take(&mut bytes)?,
            scope: take(&mut bytes)?,
            incarnation: u64::from_be_bytes(take(&mut bytes)?),
            position: u64::from_be_bytes(take(&mut bytes)?),
            attempt: take(&mut bytes)?,
            guard: u32::from_be_bytes(take(&mut bytes)?) as usize,
        };
        if bytes.is_empty() || bytes.len() as u64 > MAX_FOOTPRINT_BYTES {
            return Err(Refusal::InvalidFootprint);
        }
        Ok((evidence, bytes))
    }
}

impl AfterConflict {
    /// The evidence of `principal`'s conflicting attempt on `database` at `incarnation`, with the guard footprint of the attempt
    /// (or why it has none). The decider that answered the conflict builds it; the ordering owner reserves the next attempt from it.
    pub fn new(database: [u8; 16], principal: Digest, incarnation: u64, footprint: Result<Vec<Footprint>, Refusal>) -> Self {
        Self { database, principal, incarnation, footprint, deciding: None }
    }

    /// Constructs the hosted reservation input from the authenticated deciding attempt.
    pub fn admitted(evidence: DecidingConflict, footprint: Vec<Footprint>) -> Self {
        Self {
            database: evidence.database, principal: evidence.principal, incarnation: evidence.incarnation,
            footprint: Ok(footprint), deciding: Some(ConflictId { predecessor: evidence.position, attempt: evidence.attempt }),
        }
    }

    pub fn deciding(&self) -> Option<ConflictId> { self.deciding }

    /// This evidence as the redemption of the deciding conflict `id` (SHARD-v2 R40): what a hosted attempt's retry identity
    /// authenticates, carried from the writer that unsealed it to the Home that consumes it, local or remote. A redemption is
    /// single use at Home, which refuses a conflict it already consumed.
    pub fn redeeming(mut self, id: ConflictId) -> Self {
        self.deciding = Some(id);
        self
    }

    /// The footprint the reservation will hold, or why the attempt has none.
    pub fn footprint(&self) -> Result<&[Footprint], Refusal> { self.footprint.as_deref().map_err(|refusal| *refusal) }

    /// The database the conflicting attempt ran on.
    pub fn database(&self) -> [u8; 16] { self.database }

    /// The principal whose attempt conflicted.
    pub fn principal(&self) -> Digest { self.principal }

    /// The incarnation of the database the attempt ran under.
    pub fn incarnation(&self) -> u64 { self.incarnation }
}

/// The most bytes of one reservation's encoded footprint a durable record carries or a decode reads.
pub const MAX_FOOTPRINT_BYTES: u64 = 1 << 20;

/// One guard of a conflicting attempt, as a reservation holds it: the rows a predicate selects, or a signed dependency.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Footprint {
    Predicate(Predicate),
    Signed { predicate: Predicate, dependency: DerivedFootprint<SummaryWitness> },
}

impl Footprint {
    fn codec() -> impl bincode::Options { bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes().with_limit(MAX_FOOTPRINT_BYTES) }

    /// The canonical bytes of a reservation's footprint, which home's durable book carries as a record (SHARD-v2 R40): a
    /// footprint that does not fit [`MAX_FOOTPRINT_BYTES`] has none, and is refused [`Refusal::InvalidFootprint`].
    pub fn encode_all(footprint: &[Footprint]) -> Result<Vec<u8>, Refusal> {
        Self::codec().serialize(footprint).map_err(|_| Refusal::InvalidFootprint)
    }

    /// The footprint [`Footprint::encode_all`] encoded; bytes that are not exactly one are refused [`Refusal::InvalidFootprint`].
    pub fn decode_all(bytes: &[u8]) -> Result<Vec<Footprint>, Refusal> {
        Self::codec().deserialize(bytes).map_err(|_| Refusal::InvalidFootprint)
    }

    pub fn predicate(&self) -> &Predicate {
        match self {
            Self::Predicate(predicate) | Self::Signed { predicate, .. } => predicate,
        }
    }

    /// Whether a decision that changes `changes` and writes `delta` changes what this guard reads.
    pub fn changed(&self, changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta) -> bool {
        let predicate = self.predicate();
        let change = changes.get(&predicate.table);
        if change.is_some_and(|change| change.wholesale.is_some()) { return true; }
        let Self::Signed { dependency, .. } = self else {
            return change.is_some_and(|change| change.images.iter().any(|(_, row)| predicate.matches(row)));
        };
        let mut memberships = dependency.memberships().peekable();
        let invalidated = if memberships.peek().is_some() {
            memberships.any(|membership| TableName::new(&membership.section.table.schema, &membership.section.table.table)
                .and_then(|table| changes.get(&table)).is_some_and(|change| change.wholesale.is_some())
            )
        } else {
            change.is_some_and(|change| change.images.iter().any(|(_, row)| predicate.matches(row)
                && (dependency.is_place_selection() || !predicate.families.is_empty() && !dependency.covers_place(&row.place))))
        };
        let row_changed = dependency.row_scope().is_some_and(|(places, _)| change.is_some_and(|change| {
            change.images.iter().any(|(_, row)| places.contains(&row.place) && predicate.valid.admits(&row.valid))
        }));
        dependency.matcher(Use::Unchanged).commit(delta, invalidated || row_changed, |_, _| true, |_| true) == Effect::Recheck
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ticket {
    database: [u8; 16],
    sequence: u64,
    lapse: Timestamp,
}

impl Ticket {
    /// The ticket for `sequence` of `database`'s ordering owner, lapsing at `lapse`: what a caller presents back, rebuilt from the
    /// parts the owner answered. It names a turn only the owner's book holds, for the principal it belongs to, so holding one
    /// proves nothing.
    pub fn new(database: [u8; 16], sequence: u64, lapse: Timestamp) -> Self { Self { database, sequence, lapse } }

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
    StockExhausted(ReservationStockExhaustion),
    SequenceExhausted,
    InvalidTicket,
    Expired,
}

/// An earlier live turn a submission yields to, as the book holds it: where it stands in the sequence, when it lapses and what it
/// guards. The durable record of a turn is exactly this and its principal, so a remote owner judges a decision against the
/// rivals home answers without the decision's rows crossing the network.
#[derive(Clone, Debug)]
pub struct Rival {
    pub sequence: u64,
    pub lapse: Timestamp,
    pub footprint: Vec<Footprint>,
}

/// What the ordering owner's book answers one decision that carries a turn (SHARD-v2 R40): the attempt's own turn once admitted,
/// when that turn lapses, and the earlier live turns the submission yields to, in sequence order. It judges a decision's
/// candidate without the book ([`Check::defer`]).
#[derive(Clone, Debug, Default)]
pub struct Check {
    /// The sequence of the attempt's own turn; `None` for a submission that holds no attempt.
    pub turn: Option<u64>,
    /// When the attempt's own turn lapses.
    pub lapse: Option<Timestamp>,
    pub rivals: Vec<Rival>,
}

impl Check {
    /// Where the decision, whose candidate changes are `changes` and `delta`, yields: the instant of the first rival whose footprint
    /// it would change (or the attempt's own lapse, if earlier). `None` where nothing an earlier turn holds changes.
    pub fn defer(&self, changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta) -> Option<Timestamp> {
        self.rivals.iter().find(|rival| rival.footprint.iter().any(|footprint| footprint.changed(changes, delta)))
            .map(|rival| self.lapse.map_or(rival.lapse, |lapse| lapse.min(rival.lapse)))
    }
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

/// One live turn of a [`Book`]: whose it is, the class it holds, the footprint it holds and the instant it lapses.
#[derive(Clone, Debug)]
pub struct Reservation {
    pub principal: Digest,
    pub class: ClassToken,
    pub footprint: Vec<Footprint>,
    pub lapse: Timestamp,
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
        if self.entries.len() >= limits.outstanding.get() as usize {
            return Err(Refusal::StockExhausted(ReservationStockExhaustion {
                stock: ReservationStock::Count, limit: ReservationLimit::Tier,
            }));
        }
        let sequence = self.sequence.checked_add(1).ok_or(Refusal::SequenceExhausted)?;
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
            Some(turn) if turn.principal == principal && turn.lapse == ticket.lapse => Ok(Some(ticket.sequence)),
            _ => Err(Refusal::InvalidTicket),
        }
    }

    /// What the book answers a decision whose attempt holds `own_turn` and which yields to the classes `yields_to`: the earlier live
    /// turns of those classes, in sequence order.
    pub fn check(&self, own_turn: Option<u64>, yields_to: &BTreeSet<ClassToken>) -> Check {
        Check {
            turn: own_turn,
            lapse: own_turn.and_then(|own| self.entries.get(&own)).map(|turn| turn.lapse),
            rivals: self.entries.iter()
                .filter_map(|(&sequence, other)| (own_turn.is_none_or(|own| sequence < own) && yields_to.contains(&other.class))
                    .then(|| Rival { sequence, lapse: other.lapse, footprint: other.footprint.clone() }))
                .collect(),
        }
    }

    pub fn next_turn(
        &self, own_turn: Option<u64>, yields_to: &BTreeSet<ClassToken>,
        changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta,
    ) -> Option<Timestamp> {
        self.check(own_turn, yields_to).defer(changes, delta)
    }

    pub fn finish(&mut self, turn: Option<u64>) {
        if let Some(turn) = turn { self.entries.remove(&turn); }
    }

    pub fn clear(&mut self) { self.entries.clear(); }

    /// The live turn with `sequence`, if the book holds it.
    pub fn get(&self, sequence: u64) -> Option<&Reservation> { self.entries.get(&sequence) }

    /// Every live turn, in sequence order: the book home's durable records rebuild.
    pub fn live(&self) -> impl Iterator<Item = (u64, &Reservation)> { self.entries.iter().map(|(&sequence, turn)| (sequence, turn)) }

    /// Holds `reservation` as the turn with `sequence`, which a durable record of the book names (SHARD-v2 R40): a book rebuilt by
    /// replay holds the turns the book it replaces held, in their order, and issues no sequence at or below one it restored.
    pub fn restore(&mut self, sequence: u64, reservation: Reservation) {
        self.sequence = self.sequence.max(sequence);
        self.entries.insert(sequence, reservation);
    }

    /// The newest sequence issued: no ticket names a later one.
    pub fn sequence(&self) -> u64 { self.sequence }

    /// Issues no sequence at or below `sequence` from now on: an owner resumed over a durable bound of the sequence its
    /// predecessor could issue continues above it, so no ticket ever names two reservations.
    pub fn resume_above(&mut self, sequence: u64) { self.sequence = self.sequence.max(sequence); }

    /// Ends every turn that lapsed by `now`, answering their sequences in order: their waiters may go on. A turn lapses at its
    /// own instant, judged on the time the caller witnessed; the book reads no clock.
    pub fn lapse(&mut self, now: Timestamp) -> Vec<u64> {
        let lapsed: Vec<u64> = self.entries.iter().filter(|(_, turn)| turn.lapse <= now).map(|(&sequence, _)| sequence).collect();
        self.expire(now);
        lapsed
    }

    /// How many turns are live.
    pub fn len(&self) -> usize { self.entries.len() }

    /// Whether no turn is live.
    pub fn is_empty(&self) -> bool { self.entries.is_empty() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::ValidSelect, model::TableName};

    fn footprint(place: &[u8]) -> Footprint {
        Footprint::Predicate(Predicate {
            table: TableName::new("app", "items").unwrap(), places: [place.to_vec()].into(), families: Default::default(),
            valid: ValidSelect::All, filter: None,
        })
    }

    #[test]
    fn reservation_stock_checks_both_dimensions_at_the_holder_label_and_tier() {
        let stock = |count, lease| StockLimit {
            count: NonZeroU32::new(count).unwrap(), lease_micros: NonZeroU64::new(lease).unwrap(),
        };
        let policy = ChargingLimits {
            attempt_lease_micros: NonZeroU64::new(100).unwrap(), holder: stock(2, 60), tier: stock(4, 150),
        };
        let charge = |principal, class, lease_micros| LiveCharge { principal: [principal; 32], class: ClassToken([class; 32]), lease_micros };
        let proposed = charge(1, 2, 30);
        assert_eq!(policy.require_stock(proposed, [charge(1, 2, 30)]), Ok(()));
        assert_eq!(policy.require_stock(proposed, [charge(1, 2, 1); 2]), Err(Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::Count, limit: ReservationLimit::HolderLabel })));
        assert_eq!(policy.require_stock(proposed, [charge(1, 2, 31)]), Err(Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::LeaseTime, limit: ReservationLimit::HolderLabel })));
        assert_eq!(policy.require_stock(proposed, [charge(1, 3, 60), charge(7, 2, 60)]), Ok(()));
        assert_eq!(policy.require_stock(proposed, [charge(1, 3, 61), charge(7, 2, 60)]), Err(Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::LeaseTime, limit: ReservationLimit::Tier })));
        assert_eq!(policy.require_stock(proposed, [charge(1, 3, 1); 3]), Ok(()));
        assert_eq!(policy.require_stock(proposed, [charge(1, 3, 1); 4]), Err(Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::Count, limit: ReservationLimit::Tier })));
    }

    /// SHARD-v2 R40: a footprint a durable record carries decodes to the footprint it encoded, and bytes that are not exactly one
    /// are refused. (Unrun.)
    #[test]
    fn a_footprint_round_trips_its_canonical_bytes_and_a_truncation_is_refused() {
        let held = vec![footprint(b"a"), footprint(b"b")];
        let bytes = Footprint::encode_all(&held).unwrap();
        let decoded = Footprint::decode_all(&bytes).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].predicate(), held[0].predicate());
        assert_eq!(decoded[1].predicate(), held[1].predicate());
        assert_eq!(Footprint::decode_all(&bytes[..bytes.len() - 1]).unwrap_err(), Refusal::InvalidFootprint);
        let mut trailing = bytes;
        trailing.push(0);
        assert_eq!(Footprint::decode_all(&trailing).unwrap_err(), Refusal::InvalidFootprint);
    }

    /// SHARD-v2 R40: a book restored from its records keeps its turns in sequence order, issues above the highest, and a lapse
    /// names the sequences it ended. (Unrun.)
    #[test]
    fn a_restored_book_keeps_its_turns_in_order_and_names_the_sequences_a_lapse_ends() {
        let turn = |lapse| Reservation { principal: [1; 32], class: ClassToken([2; 32]), footprint: vec![footprint(b"a")], lapse: Timestamp(lapse) };
        let mut book = Book::default();
        book.restore(5, turn(100));
        book.restore(3, turn(50));
        assert_eq!(book.live().map(|(sequence, _)| sequence).collect::<Vec<_>>(), [3, 5]);
        assert_eq!(book.sequence(), 5, "no sequence at or below a restored one is issued");
        assert_eq!(book.lapse(Timestamp(49)), Vec::<u64>::new());
        assert_eq!(book.lapse(Timestamp(50)), [3]);
        assert!(book.get(3).is_none() && book.get(5).is_some());
        assert_eq!(book.lapse(Timestamp(100)), [5]);
        assert!(book.is_empty());
    }
}
