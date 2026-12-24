//! Passive ordering of one-attempt reservations over typed guard footprints.
//!
//! The ordering owner holds the [`Book`]: the embedded database holds its own, and a database of shards holds one at home,
//! whose sequence is home's authority across every owner (SHARD-v2 R40). The optional ticket travels to that authority.

use std::{collections::{BTreeMap, BTreeSet}, num::{NonZeroU32, NonZeroU64}};

use bincode::Options;
use rtdb_index::section::{IndexDelta, SectionKey, Sign, SignedEntry};
use rtdb_index_witness::{footprint::{Effect, Use}, touch::{Asked, touches}, witness::{DerivedFootprint, PlaceCensusRangePremise}};
use serde::{Deserialize, Serialize};
use rtdb_value::{codec::{CanonicalCodec, image}, error::{ReservationStock, ReservationStockExhaustion}, hash::Digest, id::TableRef, index_key::{KeyRange, KeySpan, prefix_range}, timestamp::Timestamp};

use crate::{filter::Predicate, model::TableName, submit::TableChanges, summary_witness::SummaryWitness};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod named;
mod stored;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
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

/// Absolute issuance limits fixed at birth for one dedicated database.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChargingLimits {
    pub attempt_lease_micros: NonZeroU64,
    pub stock: StockLimit,
}

/// The authenticated ordering contract fixed at database birth.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseOrdering {
    #[default]
    Shared,
    DedicatedFifo(ChargingLimits),
}

impl DatabaseOrdering {
    pub fn dedicated(self) -> Option<ChargingLimits> {
        match self {
            Self::Shared => None,
            Self::DedicatedFifo(limits) => Some(limits),
        }
    }
}

/// One live turn's stock charge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LiveCharge {
    pub lease_micros: u64,
}

impl ChargingLimits {
    pub fn turn_limits(self) -> Limits {
        Limits { outstanding: self.stock.count, attempt_lease_micros: self.attempt_lease_micros }
    }

    /// Admits the new charge against the database limits at the same ordered cut.
    pub fn require_stock(self, proposed: LiveCharge, live: impl IntoIterator<Item = LiveCharge>) -> Result<(), Refusal> {
        let mut stock = StockLeft::from(self.stock);
        stock.take(proposed.lease_micros)?;
        for held in live {
            stock.take(held.lease_micros)?;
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
    fn take(&mut self, lease_micros: u64) -> Result<(), Refusal> {
        self.count = self.count.checked_sub(1).ok_or(Refusal::StockExhausted(
            ReservationStockExhaustion { stock: ReservationStock::Count },
        ))?;
        self.lease_micros = self.lease_micros.checked_sub(lease_micros).ok_or(Refusal::StockExhausted(
            ReservationStockExhaustion { stock: ReservationStock::LeaseTime },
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
        let mut bytes = image(&stored::ConflictHeader {
            database: self.database,
            principal: self.principal,
            scope: self.scope,
            incarnation: self.incarnation,
            position: self.position,
            attempt: self.attempt,
            guard,
        });
        bytes.extend_from_slice(footprint);
        Ok(bytes)
    }

    /// Decodes a conflict payload after the caller has authenticated its seal and purpose.
    pub fn decode(bytes: &[u8]) -> Result<(Self, &[u8]), Refusal> {
        let (header, footprint) = stored::ConflictHeader::restore(bytes).map_err(|_| Refusal::InvalidFootprint)?;
        if footprint.is_empty() || footprint.len() as u64 > MAX_FOOTPRINT_BYTES {
            return Err(Refusal::InvalidFootprint);
        }
        let evidence = Self {
            database: header.database,
            principal: header.principal,
            scope: header.scope,
            incarnation: header.incarnation,
            position: header.position,
            attempt: header.attempt,
            guard: header.guard as usize,
        };
        Ok((evidence, footprint))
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

    /// This conflict over every row and index entry its footprint could depend on ([`Footprint::widened`]).
    pub fn widened(mut self) -> Self {
        self.footprint = self.footprint.map(|footprint| Footprint::widened(&footprint));
        self
    }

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

/// A candidate place whose occupancy must be read at the ordered predecessor.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct OccupancyProbe<'a> {
    pub table: &'a TableRef,
    pub generation: u64,
    pub key: &'a [u8],
}

impl OccupancyProbe<'_> {
    pub fn range(&self) -> KeyRange { prefix_range(self.key.to_vec()) }
}

fn census_probes<'a>(page: &'a PlaceCensusRangePremise, delta: &'a IndexDelta) -> impl Iterator<Item = OccupancyProbe<'a>> {
    let range = KeySpan::of(&page.range);
    delta.get(&page.census.section).into_iter().flatten().filter_map(move |entry| {
        (entry.sign == Sign::Plus && entry.at >= page.census.generation && range.holds(&entry.key))
            .then_some(OccupancyProbe { table: &page.census.section.table, generation: page.census.generation, key: &entry.key })
    })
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

    /// A footprint that every change of `footprint` changes too (`RTDB.Writer.WidenedTurn`), and that names tables and index
    /// sections only: no place, key, filter or value. A turn over it yields nothing `footprint` would hold, so its holder loses nothing; other writers of
    /// those tables wait for it until it ends or lapses.
    pub fn widened(footprint: &[Footprint]) -> Vec<Footprint> {
        let every = |table: TableName| Predicate {
            table, places: Default::default(), families: Default::default(), valid: crate::filter::ValidSelect::All, filter: None,
        };
        let held: Vec<_> = footprint.iter().map(|one| named::Held {
            table: &one.predicate().table,
            sections: match one {
                Self::Signed { dependency, .. } => dependency.sections()
                    .map(|section| (section, TableName::new(&section.table.schema, &section.table.table))).collect(),
                Self::Predicate(_) => Vec::new(),
            },
        }).collect();
        let (tables, sections) = named::named(&held);
        let (tables, sections) = (BTreeSet::from_iter(tables), BTreeSet::from_iter(sections));
        let rows = tables.into_iter().map(|table| Self::Predicate(every(table.clone())));
        let entries = sections.into_iter().map(|(section, table)| Self::Signed {
            predicate: every(table.clone()), dependency: DerivedFootprint::ranges(section.clone(), vec![crate::seek::whole_range()]),
        });
        rows.chain(entries).collect()
    }

    pub fn predicate(&self) -> &Predicate {
        match self {
            Self::Predicate(predicate) | Self::Signed { predicate, .. } => predicate,
        }
    }

    /// Whether the candidate changes what this guard reads, given positive occupancy evidence from its predecessor.
    fn changed(&self, changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta, occupied: &BTreeSet<OccupancyProbe<'_>>) -> bool {
        if let Self::Signed { dependency, .. } = self && let Some(page) = dependency.place_census_range_premise() {
            let table = &page.census.section.table;
            let wholesale = TableName::new(&table.schema, &table.table).and_then(|table| changes.get(&table))
                .is_some_and(|change| change.wholesale.is_some());
            return wholesale || census_probes(page, delta).any(|probe| !occupied.contains(&probe));
        }
        let predicate = self.predicate();
        let change = changes.get(&predicate.table);
        if change.is_some_and(|change| change.wholesale.is_some()) { return true; }
        let Self::Signed { dependency, .. } = self else {
            return change.is_some_and(|change| change.images.iter().any(|(_, row)| predicate.matches(row)));
        };
        let registry_replaced = dependency.memberships()
            .any(|membership| TableName::new(&membership.section.table.schema, &membership.section.table.table)
                .and_then(|table| changes.get(&table)).is_some_and(|change| change.wholesale.is_some()));
        let row_changed = change.is_some_and(|change| change.images.iter().any(|(_, row)| {
            touches(&dependency.parts_at(&row.place), Asked {
                selected: predicate.matches(row), timed: predicate.valid.admits(&row.valid), grows: predicate.grows(),
            })
        }));
        // A posting that expired before the instant the guard read at was never in its answer.
        let read = |section: &SectionKey, entry: &SignedEntry| dependency.live_at(section).is_none_or(|instant| {
            entry.temporal_bounds().is_none_or(|(_, expires)| instant.0 < expires)
        });
        registry_replaced || row_changed || dependency.matcher(Use::Unchanged).commit(delta, read, |_| true) == Effect::Recheck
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
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RestoreFence {
    pub through: u64,
    pub marker: u64,
    pub cap: u64,
    pub cap_time: Option<i64>,
}

/// A new database, a fork child or a home-loss successor `successor`, born from `predecessor`'s state at the cut `cut` (time
/// `cut_time`) (SHARD-v2 R60 §3): a ticket or deciding conflict of `predecessor` presented to `successor`'s book is refused
/// [`Refusal::Succeeded`]. The writer reads it from the lineage of its head ([`Book::succeed`]).
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Succession {
    pub predecessor: [u8; 16],
    pub successor: [u8; 16],
    pub cut: u64,
    pub cut_time: Option<i64>,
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
    /// Only candidate puts in an earlier turn's authenticated census interval need occupancy evidence.
    pub fn occupancy_probes<'a>(&'a self, delta: &'a IndexDelta) -> BTreeSet<OccupancyProbe<'a>> {
        self.rivals.iter().flat_map(|rival| &rival.footprint).filter_map(|footprint| match footprint {
            Footprint::Signed { dependency, .. } => dependency.place_census_range_premise(),
            Footprint::Predicate(_) => None,
        }).flat_map(|page| census_probes(page, delta)).collect()
    }

    /// Orders a candidate without predecessor occupancy evidence. An overlapping put without that evidence is held.
    pub fn defer(&self, changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta) -> Option<Timestamp> {
        self.defer_with_occupancy(changes, delta, &BTreeSet::new())
    }

    /// Where the decision, whose candidate changes are `changes` and `delta`, yields: the instant of the first rival whose footprint
    /// it would change (or the attempt's own lapse, if earlier). `None` where nothing an earlier turn holds changes.
    pub fn defer_with_occupancy(
        &self, changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta, occupied: &BTreeSet<OccupancyProbe<'_>>,
    ) -> Option<Timestamp> {
        self.rivals.iter().find(|rival| rival.footprint.iter().any(|footprint| footprint.changed(changes, delta, occupied)))
            .map(|rival| self.lapse.map_or(rival.lapse, |lapse| lapse.min(rival.lapse)))
    }
}

#[derive(Default)]
pub struct Order<'a> {
    pub attempt: Option<&'a Ticket>,
}

/// An owned [`Order`] carrying the submission’s optional ticket.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Turn {
    pub attempt: Option<Ticket>,
}

impl Turn {
    /// The order this turn submits under.
    pub fn order(&self) -> Order<'_> { Order { attempt: self.attempt.as_ref() } }

}

/// One live turn of a [`Book`]: whose it is, the footprint it holds and the instant it lapses.
#[derive(Clone, Debug)]
pub struct Reservation {
    pub principal: Digest,
    pub footprint: Vec<Footprint>,
    pub lapse: Timestamp,
}

/// The ordering owner holds the queue and calls this value at admission and decision.
/// The same sequence orders every pair of intersecting turns.
#[derive(Clone, Default)]
pub struct Book {
    sequence: u64,
    entries: BTreeMap<u64, Reservation>,
    /// The newest in-place restore that fenced this book (SHARD-v2 R60): its tickets at or below `through` are refused.
    fence: Option<RestoreFence>,
    /// The database this book's database succeeded, if it is a fork child or a home-loss successor (SHARD-v2 R60).
    succession: Option<Succession>,
}

impl Book {
    pub fn reserve(
        &mut self, database: [u8; 16], incarnation: u64, conflict: AfterConflict,
        now: Timestamp, deadline: Timestamp, limits: Limits,
    ) -> Result<Grant, Refusal> {
        if conflict.database != database { return Err(self.foreign(database, conflict.database)); }
        if conflict.incarnation != incarnation {
            // A conflict of an earlier incarnation was ended by a restore (SHARD-v2 R60 §3): refused naming its marker.
            return Err(match self.fence {
                Some(fence) if conflict.incarnation < incarnation => Refusal::Restored { database, fence },
                _ => Refusal::InvalidTicket,
            });
        }
        let footprint = conflict.footprint?;
        if footprint.is_empty() { return Err(Refusal::EmptyFootprint); }
        let lease = i64::try_from(limits.attempt_lease_micros.get()).unwrap_or(i64::MAX);
        let lapse = deadline.min(Timestamp(now.0.saturating_add(lease)));
        if lapse <= now { return Err(Refusal::Expired); }
        self.expire(now);
        if self.entries.len() >= limits.outstanding.get() as usize {
            return Err(Refusal::StockExhausted(ReservationStockExhaustion {
                stock: ReservationStock::Count,
            }));
        }
        let sequence = self.sequence.checked_add(1).ok_or(Refusal::SequenceExhausted)?;
        self.sequence = sequence;
        self.entries.insert(sequence, Reservation { principal: conflict.principal, footprint, lapse });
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
        self.require_current(database, ticket)?;
        if ticket.lapse <= now { return Err(Refusal::Expired); }
        match self.entries.get(&ticket.sequence) {
            Some(turn) if turn.principal == principal && turn.lapse == ticket.lapse => Ok(Some(ticket.sequence)),
            _ => Err(Refusal::InvalidTicket),
        }
    }

    /// Refuses `ticket` where this book, the ordering owner's of `database`, holds no turn of its incarnation (SHARD-v2 R60 §3):
    /// a ticket of the database this one succeeded is refused [`Refusal::Succeeded`], one of any other database
    /// [`Refusal::InvalidTicket`], and one issued at or below the restore fence [`Refusal::Restored`], whether its turn was live,
    /// settled or lapsed. Judged before the ticket's lapse and before any receipt is replayed, so no pre-restore ticket is ever
    /// answered.
    pub fn require_current(&self, database: [u8; 16], ticket: &Ticket) -> Result<(), Refusal> {
        if ticket.database != database {
            return Err(self.foreign(database, ticket.database));
        }
        match self.fence {
            Some(fence) if ticket.sequence <= fence.through => Err(Refusal::Restored { database, fence }),
            _ => Ok(()),
        }
    }

    /// The refusal of a ticket or conflict of `other` at the book of `database`: the succession, if `database` succeeded `other`.
    fn foreign(&self, database: [u8; 16], other: [u8; 16]) -> Refusal {
        match self.succession {
            Some(succession) if succession.successor == database && succession.predecessor == other => Refusal::Succeeded(succession),
            _ => Refusal::InvalidTicket,
        }
    }

    /// Fences the book by the in-place restore `fence` (SHARD-v2 R60 §3): every live turn at or below `fence.through` lapses,
    /// answered in sequence order (their waiters may go on), and no sequence at or below it is issued again. A fence of an older
    /// restore than the one held changes nothing.
    pub fn fence(&mut self, fence: RestoreFence) -> Vec<u64> {
        if self.fence.is_some_and(|held| held.marker > fence.marker) {
            return Vec::new();
        }
        let through = self.fence.map_or(fence.through, |held| held.through.max(fence.through));
        let fence = RestoreFence { through, ..fence };
        self.fence = Some(fence);
        self.sequence = self.sequence.max(through);
        let kept = self.entries.split_off(&through.saturating_add(1));
        std::mem::replace(&mut self.entries, kept).into_keys().collect()
    }

    /// The newest restore that fenced this book, if any.
    pub fn restore_fence(&self) -> Option<RestoreFence> { self.fence }

    /// Marks this book as the successor's of `succession` (SHARD-v2 R60 §3): a ticket or conflict of its predecessor is refused
    /// [`Refusal::Succeeded`] from now on.
    pub fn succeed(&mut self, succession: Succession) { self.succession = Some(succession); }

    /// The succession this book's database holds, if any.
    pub fn succession(&self) -> Option<Succession> { self.succession }

    /// Earlier live turns in sequence order. The decision tests their guard footprints for overlap.
    pub fn check(&self, own_turn: Option<u64>) -> Check {
        Check {
            turn: own_turn,
            lapse: own_turn.and_then(|own| self.entries.get(&own)).map(|turn| turn.lapse),
            rivals: self.entries.iter()
                .take_while(|&(&sequence, _)| own_turn.is_none_or(|own| sequence < own))
                .map(|(&sequence, other)| Rival { sequence, lapse: other.lapse, footprint: other.footprint.clone() })
                .collect(),
        }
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
    fn a_sealed_conflict_has_one_form_and_every_other_is_refused() {
        let conflict = DecidingConflict {
            database: [1; 16], principal: [2; 32], scope: [3; 32], incarnation: 4, position: 5, attempt: [6; 32], guard: 7,
        };
        let bytes = conflict.encode(b"held").unwrap();
        assert_eq!(bytes, [
            &[1; 16][..], &[2; 32], &[3; 32], &4_u64.to_be_bytes(), &5_u64.to_be_bytes(), &[6; 32], &7_u32.to_be_bytes(), b"held",
        ].concat());
        assert_eq!(DecidingConflict::decode(&bytes), Ok((conflict.clone(), &b"held"[..])));
        for end in 0..=DecidingConflict::HEADER_BYTES {
            assert_eq!(DecidingConflict::decode(&bytes[..end]), Err(Refusal::InvalidFootprint), "{end}");
        }
        let wide = vec![0; MAX_FOOTPRINT_BYTES as usize + 1];
        assert_eq!(conflict.encode(&wide), Err(Refusal::InvalidFootprint));
        let wide = [&bytes[..DecidingConflict::HEADER_BYTES], &wide].concat();
        assert_eq!(DecidingConflict::decode(&wide), Err(Refusal::InvalidFootprint));
    }

    #[test]
    fn census_reservation_uses_the_authenticated_table_and_half_open_key_interval() {
        use rtdb_index::{occupancy, projection::VersionId};
        use rtdb_index_witness::witness::PlaceCensusHold;
        use rtdb_value::{coord::Version, index_key::ordered_place};

        let held = TableRef::new("app", "census");
        let predicate = footprint(b"outside").predicate().clone();
        let other = predicate.table.table_ref();
        let dependency = DerivedFootprint::place_census_range(held.clone(), 2, [0; 32],
            (ordered_place(b"b"), ordered_place(b"d")),
            PlaceCensusHold { name: "held".into(), opened: Version(2), from: Version(1) });
        let check = Check { rivals: vec![Rival {
            sequence: 1, lapse: Timestamp(10), footprint: vec![Footprint::Signed { predicate, dependency }],
        }], ..Check::default() };
        let posting = |place: &[u8], at| occupancy::posting(place,
            VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 }, at, i64::MIN, []);
        let section = occupancy::key(held.clone());
        let mut delta = IndexDelta::from([
            (section.clone(), vec![posting(b"a", 3), posting(b"c", 1), posting(b"d", 3)]),
            (occupancy::key(other), vec![posting(b"b", 3)]),
        ]);
        let changes = BTreeMap::new();
        assert!(check.occupancy_probes(&delta).is_empty());
        assert_eq!(check.defer(&changes, &delta), None);

        delta.get_mut(&section).unwrap().push(posting(b"b", 3));
        let occupied = check.occupancy_probes(&delta);
        let key = ordered_place(b"b");
        assert_eq!(occupied, BTreeSet::from([OccupancyProbe { table: &held, generation: 2, key: &key }]));
        assert_eq!(check.defer(&changes, &delta), Some(Timestamp(10)));
        assert_eq!(check.defer_with_occupancy(&changes, &delta, &occupied), None);
    }

    /// A text guard read at 15 holds no posting that expired by then, so a sweep of one does not wait for its turn.
    #[test]
    fn a_reservation_ignores_the_withdrawal_of_a_posting_expired_when_its_guard_read() {
        use rtdb_index::projection::VersionId;
        use rtdb_value::index_key::ordered_place;

        let predicate = footprint(b"a").predicate().clone();
        let section = SectionKey { table: predicate.table.table_ref(), identity: [3; 32], generation: 1 };
        let ranges = || DerivedFootprint::ranges(section.clone(), vec![prefix_range(ordered_place(b"a"))]);
        let check = |dependency| Check { rivals: vec![Rival {
            sequence: 1, lapse: Timestamp(10), footprint: vec![Footprint::Signed { predicate: predicate.clone(), dependency }],
        }], ..Check::default() };
        let sweep = |expires: i64| {
            let version = VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 };
            let mut key = ordered_place(b"a");
            version.encode(&mut key);
            key.extend(i64::MIN.to_be_bytes());
            key.extend(i64::MAX.to_be_bytes());
            IndexDelta::from([(section.clone(), vec![SignedEntry {
                key, version, at: 2, time: 16, sign: Sign::Minus, payload: expires.to_be_bytes().to_vec(), summary: Default::default(),
            }])])
        };
        let changes = BTreeMap::new();
        assert_eq!(check(ranges()).defer(&changes, &sweep(15)), Some(Timestamp(10)));
        let later = check(ranges().with_live_at(Timestamp(15)));
        assert_eq!(later.defer(&changes, &sweep(15)), None);
        assert_eq!(later.defer(&changes, &sweep(16)), Some(Timestamp(10)));
    }

    #[test]
    fn dedicated_reservation_stock_checks_count_and_full_admitted_lease() {
        let policy = ChargingLimits {
            attempt_lease_micros: NonZeroU64::new(100).unwrap(),
            stock: StockLimit { count: NonZeroU32::new(2).unwrap(), lease_micros: NonZeroU64::new(60).unwrap() },
        };
        let charge = |lease_micros| LiveCharge { lease_micros };
        let proposed = charge(30);
        assert_eq!(policy.require_stock(proposed, [charge(30)]), Ok(()));
        assert_eq!(policy.require_stock(proposed, [charge(1); 2]),
            Err(Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::Count })));
        assert_eq!(policy.require_stock(proposed, [charge(31)]),
            Err(Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::LeaseTime })));
    }

    /// The widened footprint of a predicate and of a signed range over another table: any row of either table and any entry of
    /// the section changes it, and its bytes hold none of the names the original held.
    #[test]
    fn a_widened_footprint_covers_the_original_and_names_no_key() {
        let away = TableRef::new("app", "away");
        let section = rtdb_index::occupancy::key(away.clone());
        let held = vec![footprint(b"erased-place"), Footprint::Signed {
            predicate: footprint(b"erased-other").predicate().clone(),
            dependency: DerivedFootprint::ranges(section.clone(), vec![prefix_range(b"erased-key".to_vec())]),
        }];
        let wide = Footprint::widened(&held);
        let bytes = Footprint::encode_all(&wide).unwrap();
        assert!(Footprint::encode_all(&held).unwrap().windows(6).any(|window| window == b"erased"));
        assert!(!bytes.windows(6).any(|window| window == b"erased"));
        assert_eq!(wide.iter().filter(|footprint| footprint.predicate().every_place() && footprint.predicate().filter.is_none()).count(), wide.len());
        let tables: BTreeSet<_> = wide.iter().filter(|footprint| matches!(footprint, Footprint::Predicate(_)))
            .map(|footprint| footprint.predicate().table.table_ref()).collect();
        assert_eq!(tables, BTreeSet::from([TableRef::new("app", "items"), away]));

        let version = rtdb_index::projection::VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 };
        let delta = IndexDelta::from([(section, vec![rtdb_index::occupancy::posting(b"another-key", version, 1, i64::MIN, [])])]);
        let changed = |footprint: &[Footprint]| footprint.iter().any(|one| one.changed(&BTreeMap::new(), &delta, &BTreeSet::new()));
        assert!(changed(&wide) && !changed(&held));
        assert_eq!(Footprint::encode_all(&Footprint::widened(&wide)).unwrap(), bytes, "widening twice changes nothing");
    }

    /// Each shape a guard can have, with one commit that changes it. The commit changes the widened footprint too, and a
    /// commit to another table does not.
    #[test]
    fn a_commit_that_changes_a_footprint_of_any_shape_changes_it_widened() {
        use rtdb_index::projection::VersionId;
        use rtdb_index_witness::witness::{MembershipRange, PlaceCensusHold};
        use rtdb_value::{coord::Version, index_key::{FieldValue, ordered_field, ordered_place}};

        let items = footprint(b"a").predicate().clone();
        let registry = TableRef::new("app", "registry");
        let own = SectionKey { table: items.table.table_ref(), identity: [3; 32], generation: 1 };
        let members = SectionKey { table: registry.clone(), identity: [4; 32], generation: 1 };
        let entry = |key: Vec<u8>| SignedEntry {
            key, version: VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 }, at: 3, time: 7, sign: Sign::Plus,
            payload: Vec::new(), summary: rtdb_index::section::Summary { rows: 1, ..Default::default() },
        };
        let member = || {
            let mut key = ordered_place(b"registry");
            assert!(ordered_field(&FieldValue::Binary(b"team\0ada"), &mut key));
            key
        };
        let range = || vec![prefix_range(ordered_place(b"a"))];
        let membership = || MembershipRange {
            section: members.clone(), range: prefix_range(ordered_place(b"registry")), place: b"registry".to_vec(),
            family: b"team".to_vec(), arity: 1, member_column: 0, valid: None,
        };
        let changed_whole = |table: &TableRef| BTreeMap::from([(TableName::new(&table.schema, &table.table).unwrap(),
            TableChanges { wholesale: Some(Version(9)), ..Default::default() })]);
        let posted = |section: &SectionKey, key| (BTreeMap::new(), IndexDelta::from([(section.clone(), vec![entry(key)])]));
        let census = || DerivedFootprint::place_census_range(registry.clone(), 2, [0; 32],
            (ordered_place(b"a"), ordered_place(b"b")), PlaceCensusHold { name: "held".into(), opened: Version(2), from: Version(1) });
        let registered = || DerivedFootprint::rows(BTreeSet::new(), None).with_membership(membership());
        type Commit = (BTreeMap<TableName, TableChanges>, IndexDelta);
        let shapes: Vec<(&str, DerivedFootprint<SummaryWitness>, Commit)> = vec![
            ("ranges", DerivedFootprint::ranges(own.clone(), range()), posted(&own, ordered_place(b"a"))),
            ("exact vector", DerivedFootprint::exact_vector_ranges(own.clone(), range()), posted(&own, ordered_place(b"a"))),
            ("summary", DerivedFootprint::summary(own.clone(), range(), SummaryWitness::EmptyRange { after: Version(1) }),
                posted(&own, ordered_place(b"a"))),
            ("places", DerivedFootprint::new([(own.clone(), [b"a".to_vec()].into())].into(),
                rtdb_index_witness::footprint::Footprint::keys(range())), posted(&own, ordered_place(b"a"))),
            ("registry entry", registered(), posted(&members, member())),
            ("registry table", registered(), (changed_whole(&registry), IndexDelta::new())),
            ("census", census(), posted(&rtdb_index::occupancy::key(registry.clone()), ordered_place(b"a"))),
            ("census table", census(), (changed_whole(&registry), IndexDelta::new())),
            ("rows", DerivedFootprint::rows([b"a".to_vec()].into(), None), (changed_whole(&own.table), IndexDelta::new())),
        ];
        let away = SectionKey { table: TableRef::new("app", "away"), ..own.clone() };
        let changed = |footprint: &[Footprint], (changes, delta): &Commit| {
            footprint.iter().any(|one| one.changed(changes, delta, &BTreeSet::new()))
        };
        for (shape, dependency, commit) in shapes {
            let held = [Footprint::Signed { predicate: items.clone(), dependency }];
            let wide = Footprint::widened(&held);
            assert!(changed(&held, &commit), "{shape}: the commit changes the original");
            assert!(changed(&wide, &commit), "{shape}: the commit changes the widened one");
            assert!(!changed(&wide, &posted(&away, ordered_place(b"a"))), "{shape}: another table is free");
        }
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
        let turn = |lapse| Reservation { principal: [1; 32], footprint: vec![footprint(b"a")], lapse: Timestamp(lapse) };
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

    fn limits() -> Limits { Limits { outstanding: NonZeroU32::new(8).unwrap(), attempt_lease_micros: NonZeroU64::new(1_000).unwrap() } }

    fn conflict(principal: u8, incarnation: u64) -> AfterConflict {
        AfterConflict::new([1; 16], [principal; 32], incarnation, Ok(vec![footprint(b"a")]))
    }

    /// SHARD-v2 R60 §3: a restore fence lapses every live turn in one step, a ticket issued at or below it is refused `Restored`
    /// naming the marker (live, settled or lapsed, before its own lapse is judged), a conflict of the earlier incarnation is refused
    /// the same, a new conflict of the restored incarnation is reserved fresh and sequences resume above the highest ever issued.
    /// (Unrun.)
    #[test]
    fn a_restore_fence_lapses_every_live_turn_and_refuses_each_earlier_ticket_naming_its_marker() {
        let mut book = Book::default();
        let first = book.reserve([1; 16], 0, conflict(1, 0), Timestamp(10), Timestamp(500), limits()).unwrap();
        let second = book.reserve([1; 16], 0, conflict(2, 0), Timestamp(10), Timestamp(500), limits()).unwrap();
        book.finish(Some(first.ticket.sequence()));
        let fence = RestoreFence { through: 7, marker: 40, cap: 30, cap_time: Some(300) };
        assert_eq!(book.fence(fence), [second.ticket.sequence()], "the restore lapses every live turn in the same step");
        assert!(book.is_empty());
        for ticket in [&first.ticket, &second.ticket] {
            assert_eq!(book.admit([1; 16], [1; 32], Some(ticket), Timestamp(20)), Err(Refusal::Restored { database: [1; 16], fence }));
            assert_eq!(book.admit([1; 16], [1; 32], Some(ticket), Timestamp(900)), Err(Refusal::Restored { database: [1; 16], fence }),
                "the restore is named before the ticket's own lapse");
        }
        assert_eq!(book.reserve([1; 16], 40, conflict(3, 0), Timestamp(20), Timestamp(500), limits()).unwrap_err(),
            Refusal::Restored { database: [1; 16], fence }, "a conflict of the ended incarnation is refused naming the marker");
        assert_eq!(book.reserve([1; 16], 40, conflict(3, 41), Timestamp(20), Timestamp(500), limits()).unwrap_err(),
            Refusal::InvalidTicket, "a conflict of no incarnation the book knows is not a restore's");
        let fresh = book.reserve([1; 16], 40, conflict(3, 40), Timestamp(20), Timestamp(500), limits()).unwrap();
        assert_eq!(fresh.ticket.sequence(), 8, "sequences resume above the highest ever issued");
        assert_eq!(book.admit([1; 16], [3; 32], Some(&fresh.ticket), Timestamp(30)), Ok(Some(8)));
        assert!(book.fence(RestoreFence { through: 3, marker: 20, cap: 10, cap_time: None }).is_empty(), "an older fence changes nothing");
        assert_eq!(book.restore_fence(), Some(fence));
    }

    /// SHARD-v2 R60 §3: the book of a successor refuses its predecessor's ticket and conflict `Succeeded`, naming the successor and
    /// the cut, and any other database's `InvalidTicket` as before. (Unrun.)
    #[test]
    fn a_successor_refuses_its_predecessors_ticket_naming_itself_and_the_cut() {
        let succession = Succession { predecessor: [1; 16], successor: [9; 16], cut: 70, cut_time: Some(700) };
        let mut book = Book::default();
        let ticket = Ticket::new([1; 16], 3, Timestamp(900));
        assert_eq!(book.admit([9; 16], [1; 32], Some(&ticket), Timestamp(10)), Err(Refusal::InvalidTicket), "no succession set: today's refusal");
        book.succeed(succession);
        assert_eq!(book.admit([9; 16], [1; 32], Some(&ticket), Timestamp(10)), Err(Refusal::Succeeded(succession)));
        assert_eq!(book.reserve([9; 16], 0, conflict(1, 0), Timestamp(10), Timestamp(500), limits()).unwrap_err(),
            Refusal::Succeeded(succession));
        let stranger = Ticket::new([4; 16], 3, Timestamp(900));
        assert_eq!(book.admit([9; 16], [1; 32], Some(&stranger), Timestamp(10)), Err(Refusal::InvalidTicket));
    }
}
