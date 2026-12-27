//! The base fold of the durable reservation journal.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use prost::Message;
use rtdb_format::log_record::reservation::{ReservationEvent, ReservationRecord};
use rtdb_history::{Entry, Section};
use rtdb_value::{error::{Anomaly, Result}, schema::{Framed, Schema, SchemaId}, timestamp::Timestamp};

use crate::proto;
use grants::{Book, Edit};
use listed::Refused;
use standing::Redeemed;

#[path = "reservation/grants.rs"]
pub(crate) mod grants_core;
pub(crate) mod grants {
    use super::grants_core::{self, BookOps};
    pub(crate) use grants_core::Edit;
    pub use grants_core::{LiveReservation, ReservationRedemption};

    pub(crate) trait Book<K, P, F>: Sized {
        fn turn(&self, sequence: u64) -> Option<&LiveReservation<P, F>>;
        fn receipt(&self, conflict: &K) -> Option<&ReservationRedemption<P>>;
        fn redeemed(&self, sequence: u64) -> bool;
        fn hold(&mut self, sequence: u64, turn: LiveReservation<P, F>);
        fn end(&mut self, sequence: u64);
        fn record(&mut self, conflict: K, receipt: ReservationRedemption<P>);
        fn charge(&mut self, sequence: u64, lease_micros: u64);
        fn forget(&mut self, closed: u64);
    }

    fn book_ops<K, P: Copy, F, B: Book<K, P, F>>() -> BookOps<
        impl Fn(&B, u64) -> Option<(P, i64)>,
        impl Fn(&B, &K) -> Option<ReservationRedemption<P>>,
        impl Fn(&B, u64) -> bool,
        impl Fn(B, u64, LiveReservation<P, F>) -> B,
        impl Fn(B, u64) -> B,
        impl Fn(B, K, ReservationRedemption<P>) -> B,
        impl Fn(B, u64, u64) -> B,
        impl Fn(B, u64) -> B,
    > {
        BookOps {
            turn: |b: &B, s: u64| b.turn(s).map(|t| (t.principal, t.lapse)),
            receipt: |b: &B, k: &K| b.receipt(k).copied(),
            redeemed: |b: &B, s: u64| b.redeemed(s),
            hold: |mut b: B, s: u64, t: LiveReservation<P, F>| { b.hold(s, t); b },
            end: |mut b: B, s: u64| { b.end(s); b },
            record: |mut b: B, k: K, r: ReservationRedemption<P>| { b.record(k, r); b },
            charge: |mut b: B, s: u64, l: u64| { b.charge(s, l); b },
            forget: |mut b: B, c: u64| { b.forget(c); b },
        }
    }

    pub(crate) fn fold<K, P: Copy, F, B: Book<K, P, F> + Default, Same: Fn(&P, &P) -> bool>(
        book: &mut B, through: &mut u64, fence: Option<u64>, closed: u64, sequence: u64, edit: Edit<K, P, F>, same: Same,
    ) -> bool {
        let taken = std::mem::take(book);
        let (next, accepted) = grants_core::fold(taken, through, fence, closed, sequence, edit, same, book_ops());
        *book = next;
        accepted
    }

    pub(crate) fn reopened<K: Copy, P: Copy, F, B: Book<K, P, F>, Same: Fn(&P, &P) -> bool>(
        book: B, through: u64, fence: Option<u64>, turns: Vec<(u64, LiveReservation<P, F>)>,
        receipts: Vec<(K, ReservationRedemption<P>)>, same: Same,
    ) -> Option<B> {
        grants_core::reopened(book, through, fence, turns, receipts, same, book_ops())
    }
}
#[allow(clippy::indexing_slicing, clippy::arithmetic_side_effects, reason = "Verus proves every index in bounds and every sum in range.")]
mod listed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reservation_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standing;

pub use grants::{LiveReservation, ReservationRedemption};

/// The most bytes of the book's snapshot: [`ReservationSnapshot`] reads no longer one, so [`ReservationRegister::folded`]
/// takes no grant that would make one.
const MAX_SNAPSHOT_BYTES: u64 = 16 << 20;

/// The reservation journal carried by the head, independently of placement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReservationRegister {
    /// The live turns of home's reservation book (`Reservation`, SHARD-v2 R40), by sequence: a `Reserved` adds one, an `Ended` or
    /// a `Lapsed` removes it. Every replay of home's log and every root checkpoint carries them, so a new home rebuilds the book
    /// and honours the tickets the old one issued.
    reservations: Arc<BTreeMap<u64, LiveReservation>>,
    through_sequence: u64,
    /// Granted redemptions survive the end of their turn, so reopening a checkpoint cannot revive a consumed conflict. One
    /// goes with a later grant once its conflict can no longer be redeemed ([`Self::folded`]).
    reservation_redemptions: Arc<BTreeMap<rtdb_typed_model::reservation::ConflictId, ReservationRedemption>>,
    /// The turns of `reservation_redemptions`.
    redeemed_turns: Arc<BTreeSet<u64>>,
    /// The newest in-place restore that fenced home's book (SHARD-v2 R60 §3, "Reservation book"): the restore's own fold lapses
    /// every live turn and every turn at or below its `through`, live, settled or lapsed, belongs to an incarnation it ended.
    /// Folded at the `Restored` itself on every replay of a placed database, so a home that takes over refuses every pre-restore
    /// ticket as the home that restored did. A database never placed folds none, and encodes no byte of it.
    reservation_fence: Option<rtdb_typed_model::reservation::RestoreFence>,
}

impl LiveReservation {
    /// The lease this turn was charged at its grant (SHARD-v2 R40), which it holds of both stocks while it lives; `None` for a
    /// turn recorded `Reserved`, which holds what remains of its lease.
    pub fn lease_micros(&self) -> Option<u64> { self.lease_micros }
}

impl ReservationRedemption {
    /// The original grant this receipt records, as the redeemer's reply: the ticket, never a fresh turn. A turn that has since
    /// settled or lapsed is not reopened, because the ticket is judged on its own (a settled attempt replays its receipt, a
    /// lapsed one ends `Expired`).
    pub fn grant(&self, database: [u8; 16]) -> rtdb_typed_model::reservation::Grant {
        let lapse = Timestamp(self.lapse);
        rtdb_typed_model::reservation::Grant {
            ticket: rtdb_typed_model::reservation::Ticket::new(database, self.sequence, lapse), lapse, count: 1, lease_micros: self.lease_micros,
        }
    }
}

/// What the durable book says of a redeeming conflict identity (SHARD-v2 R40).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedemptionState {
    /// The identity was never redeemed: a first grant may be recorded.
    Fresh,
    /// The same attempt of the same principal redeems again, its reply having been lost: the original grant, whether its turn is
    /// live, settled or lapsed.
    Replay(ReservationRedemption),
    /// The identity was redeemed for another principal (or by a receipt that cannot say): refused `reservation-redeemed`.
    Refused,
}

/// The edit that `event` makes of the book. A footprint that the book does not hold is refused.
fn recorded(event: &ReservationEvent) -> Result<Edit<rtdb_typed_model::reservation::ConflictId, [u8; 32], Vec<u8>>> {
    use rtdb_typed_model::reservation::{ConflictId, MAX_FOOTPRINT_BYTES};

    Ok(match event {
        ReservationEvent::Reserved { principal, lapse, footprint } => {
            if !reservation_step::within_budget(footprint.len() as u64, MAX_FOOTPRINT_BYTES) {
                return Err(invalid("A reservation has a footprint within its byte budget"));
            }
            Edit::Reserved { principal: *principal, lapse: *lapse, footprint: footprint.clone() }
        }
        ReservationEvent::Redeemed { principal, lapse, footprint, predecessor, attempt, lease_micros } => {
            if !guards(footprint) {
                return Err(invalid("A redemption requires an encoded footprint within its byte budget"));
            }
            Edit::Redeemed {
                conflict: ConflictId { predecessor: *predecessor, attempt: *attempt }, principal: *principal,
                lapse: *lapse, footprint: footprint.clone(), lease_micros: *lease_micros,
            }
        }
        ReservationEvent::Ended | ReservationEvent::Lapsed => Edit::Ended,
    })
}

impl ReservationRegister {
    /// This book after the `Reservation` event `record` (SHARD-v2 R40), as [`grants::fold`] says. A turn has a sequence above
    /// 0, a footprint within [`rtdb_typed_model::reservation::MAX_FOOTPRINT_BYTES`] and a lapse that is a time. A conflict decided
    /// below `closed` can no longer be redeemed. The writer asks this before it appends a grant, so no replay refuses one.
    pub(super) fn folded(&self, record: &ReservationRecord, closed: u64) -> Result<Self> {
        let edit = recorded(&record.event)?;
        let mut next = self.clone();
        let mut through = next.through_sequence;
        if !grants::fold(&mut next, &mut through, self.fenced_through(), closed, record.sequence, edit, |a, b| a == b) {
            return Err(invalid("A turn has a sequence above 0, and a conflict redeems one fresh turn once under a positive lease"));
        }
        next.through_sequence = through;
        if next.snapshot_bytes() > MAX_SNAPSHOT_BYTES {
            return Err(next.stock_exhausted(closed));
        }
        Ok(next)
    }

    /// The refusal of a grant that would make this book longer than a root can carry.
    fn stock_exhausted(&self, closed: u64) -> Anomaly {
        use rtdb_value::error::{ConflictKind, Kind, ReservationStock, ReservationStockExhaustion};

        Anomaly::from_code(
            Kind::Conflict(ConflictKind::ReservationStockExhausted(ReservationStockExhaustion { stock: ReservationStock::Count })).code(),
            format!("The reservation book is as large as a root can carry: {} receipts and {} live turns. This is not the policy's limit on turns. A receipt stays while its conflict can be redeemed, at or above position {closed}, so the book shrinks when the history floor rises",
                self.reservation_redemptions.len(), self.reservations.len()),
        )
    }

    /// No less than the encoded length of [`Self::snapshot`].
    fn snapshot_bytes(&self) -> u64 {
        let turns = self.reservations.values().fold(0, |turns, turn| reservation_step::with_turn(turns, turn.footprint.len() as u64));
        reservation_step::book_size(turns, self.reservation_redemptions.len() as u64)
    }

    /// The highest turn that a restore ended.
    fn fenced_through(&self) -> Option<u64> { self.reservation_fence.map(|fence| fence.through) }

    /// Lapses live turns and fences all sequences the placed runtime could have issued (SHARD-v2 R60 §3).
    pub(super) fn fence(&mut self, marker: u64, cap: u64, cap_time: Option<i64>, issued_floor: u64) {
        let issued = issued_floor.max(self.through_sequence);
        self.through_sequence = issued;
        Arc::make_mut(&mut self.reservations).clear();
        self.reservation_fence = Some(rtdb_typed_model::reservation::RestoreFence { through: issued, marker, cap, cap_time });
    }

    /// The newest in-place restore that fenced home's book, if any (SHARD-v2 R60 §3): what a ticket or turn at or below its
    /// `through` is refused `rtdb/reservation-restored` by, at every owner that judges a ticket before its receipt.
    pub fn reservation_fence(&self) -> Option<rtdb_typed_model::reservation::RestoreFence> { self.reservation_fence }

    /// The live turns of home's reservation book, in sequence order: what a home that takes over rebuilds it from.
    pub fn reservations(&self) -> impl Iterator<Item = (u64, &LiveReservation)> { self.reservations.iter().map(|(&sequence, turn)| (sequence, turn)) }

    /// Judges a redemption of `conflict` by `principal` against the durable book. The one rule of the single-log writer and of
    /// home: the same attempt of the same caller replays its original grant; a different caller of the identity is refused, and
    /// so is the same caller with a different attempt at the same predecessor (one grant per caller and conflict).
    pub fn redemption_state(&self, conflict: rtdb_typed_model::reservation::ConflictId, principal: [u8; 32]) -> RedemptionState {
        let receipt = self.reservation_redemptions.get(&conflict);
        let another = receipt.is_none() && self.redeemed_by_another_attempt(conflict, principal);
        match (standing::redeemed(receipt.map(|receipt| receipt.principal), principal, another), receipt) {
            (Redeemed::Fresh, _) => RedemptionState::Fresh,
            (Redeemed::Replay, Some(receipt)) => RedemptionState::Replay(*receipt),
            (Redeemed::Replay | Redeemed::Refused, _) => RedemptionState::Refused,
        }
    }

    /// Whether `principal` was granted a turn at `conflict`'s predecessor by a different attempt.
    fn redeemed_by_another_attempt(&self, conflict: rtdb_typed_model::reservation::ConflictId, principal: [u8; 32]) -> bool {
        use rtdb_typed_model::reservation::ConflictId;

        let at = |attempt| ConflictId { predecessor: conflict.predecessor, attempt };
        self.reservation_redemptions.range(at([0; 32])..=at([u8::MAX; 32])).any(|(_, receipt)| receipt.principal == Some(principal))
    }

    /// The original grant of a conflict, even if its turn has finished or lapsed.
    #[cfg(test)]
    pub fn reservation_redemption(&self, conflict: rtdb_typed_model::reservation::ConflictId) -> Option<ReservationRedemption> {
        self.reservation_redemptions.get(&conflict).copied()
    }

    /// Charges every turn without a recorded end for its original lease, whatever a clock says. An older Reserved record has
    /// only its remaining lease, read at `now`.
    pub fn reservation_charges(&self, now: Timestamp) -> impl Iterator<Item = rtdb_typed_model::reservation::LiveCharge> + '_ {
        use rtdb_typed_model::reservation::LiveCharge;

        self.reservations().map(move |(_, turn)| LiveCharge {
            lease_micros: standing::charge(turn.lease_micros, turn.lapse, now),
        })
    }

    /// The stored turns that ended at `now` or in an earlier incarnation, by sequence. Nothing reads one: its ticket is refused
    /// with or without it, and its receipt answers a repeated redemption. Its footprint still names keys, so a writer records
    /// each `Lapsed` before it publishes a root.
    pub fn lapsed_turns(&self, now: Timestamp, incarnation: u64) -> impl Iterator<Item = u64> + '_ {
        self.reservations().filter(move |(sequence, turn)| !standing::stands(*sequence, turn.lapse, now, incarnation)).map(|(sequence, _)| sequence)
    }

    /// Whether a stored turn was issued at or before the position `through`. A turn's sequence is above the head it was issued
    /// at and at or below its own record's position, so one issued after `through` lies above it.
    pub fn holds_turn_from(&self, through: u64) -> bool { self.reservations.range(..=through).next().is_some() }

    /// Starts a book above the runtime's issued floor and installs any durable restore fence.
    pub fn reservation_book(&self, issued_floor: u64) -> rtdb_typed_model::reservation::Book {
        let mut book = rtdb_typed_model::reservation::Book::default();
        book.resume_above(issued_floor.max(self.through_sequence));
        if let Some(fence) = self.reservation_fence {
            book.fence(fence);
        }
        book
    }

    /// Reopens the single-log book at the current incarnation and witnessed time.
    pub fn reopen_local_book(&self, now: Timestamp, incarnation: u64) -> Result<rtdb_typed_model::reservation::Book> {
        use rtdb_typed_model::reservation::{Footprint, Reservation};

        let mut book = self.reservation_book(0);
        for (sequence, live) in self.reservations() {
            if standing::stands(sequence, live.lapse, now, incarnation) {
                let footprint = Footprint::decode_all(&live.footprint).map_err(|_| {
                    Anomaly::from_code(crate::errors::RESERVATION_INVALID, "A live reservation has an invalid footprint")
                })?;
                let turn = Reservation { principal: live.principal, footprint, lapse: Timestamp(live.lapse) };
                if !book.restore(sequence, turn) {
                    return Err(Anomaly::from_code(crate::errors::RESERVATION_INVALID, "A live reservation was ended by a restore"));
                }
            }
        }
        Ok(book)
    }

    fn is_empty(&self) -> bool {
        self.through_sequence == 0 && self.reservation_fence.is_none()
    }

    pub(super) fn snapshot(&self) -> Result<Option<Section>> {
        if self.is_empty() {
            return Ok(None);
        }
        let snapshot = ReservationSnapshot(proto::DedicatedTurnSnapshot {
            through_sequence: Some(self.through_sequence),
            turns: self.reservations.iter().map(|(&sequence, turn)| proto::ReservationEntry {
                sequence: Some(sequence), principal: Some(turn.principal.to_vec()),
                lapse: Some(turn.lapse), footprint: Some(turn.footprint.clone()),
            }).collect(),
            redemptions: self.reservation_redemptions.iter().map(|(conflict, receipt)| proto::DedicatedTurnRedemption {
                predecessor: Some(conflict.predecessor), attempt: Some(conflict.attempt.to_vec()), sequence: Some(receipt.sequence),
                lapse: Some(receipt.lapse), lease_micros: Some(receipt.lease_micros), principal: receipt.principal.map(|principal| principal.to_vec()),
            }).collect(),
            fence: self.reservation_fence.map(|fence| proto::DedicatedTurnFence {
                through: Some(fence.through), marker: Some(fence.marker), cap: Some(fence.cap), cap_time: fence.cap_time,
            }),
        });
        Ok(Some(Framed::encode(&snapshot)?))
    }

    pub(super) fn refuse_retired_snapshot(snapshots: &Entry) -> Result<()> {
        if let Some(retired) = snapshots.section("rtdb.fold.ShardPlacementSnapshot") {
            return Err(rtdb_value::schema::behind_schema(retired.family(), retired.schema()));
        }
        Ok(())
    }

    pub(super) fn restore(snapshots: &Entry) -> Result<Self> {
        let Some(ReservationSnapshot(snapshot)) = snapshots.decode_section()? else {
            return Ok(Self::default());
        };
        let register = Self::from_snapshot(snapshot)?;
        if register.is_empty() {
            return Err(Anomaly::from_code(rtdb_history::errors::ABSENT_SNAPSHOT,
                format!("The register snapshot {} records the absent state", ReservationSnapshot::NAME)));
        }
        Ok(register)
    }

    /// The book that `snapshot` lists. A root is refused here, where it is decoded, under the rules by which
    /// [`Self::folded`] takes a record, so no opened book holds a turn that the log would refuse.
    fn from_snapshot(snapshot: proto::DedicatedTurnSnapshot) -> Result<Self> {
        use rtdb_typed_model::reservation::{ConflictId, MAX_FOOTPRINT_BYTES, RestoreFence};

        let field = |name: &str| invalid(format!("The reservation snapshot requires {name}"));
        let through_sequence = snapshot.through_sequence.ok_or_else(|| field("the recorded sequence floor"))?;
        let turns = listed::every(snapshot.turns, |entry: proto::ReservationEntry| {
            listed::turn(entry.sequence, entry.principal, entry.lapse, entry.footprint, MAX_FOOTPRINT_BYTES)
        }).map_err(field)?;
        let receipts = listed::every(snapshot.redemptions, |entry: proto::DedicatedTurnRedemption| {
            let ((predecessor, attempt), receipt) = listed::receipt(
                entry.predecessor, entry.attempt, entry.sequence, entry.lapse, entry.lease_micros, entry.principal,
            )?;
            Ok((ConflictId { predecessor, attempt }, receipt))
        }).map_err(field)?;
        let reservation_fence = snapshot.fence.map(|fence| {
            let (through, marker, cap) = listed::fence(through_sequence, fence.through, fence.marker, fence.cap).map_err(field)?;
            Ok::<_, Anomaly>(RestoreFence { through, marker, cap, cap_time: fence.cap_time })
        }).transpose()?;
        let book = Self { through_sequence, reservation_fence, ..Self::default() };
        let fence = book.fenced_through();
        grants::reopened(book, through_sequence, fence, turns, receipts, |a, b| a == b).ok_or_else(|| invalid(
            "A turn is held once, above the restore fence and at or below the sequence floor, and a conflict redeems one turn once, under a positive lease, with the turn's holder and lapse",
        ))?.guarded()
    }

    /// This book, unless it holds a redeemed turn that guards nothing.
    fn guarded(self) -> Result<Self> {
        let bare = self.reservations().find(|(_, turn)| turn.lease_micros.is_some() && !guards(&turn.footprint)).map(|(sequence, _)| sequence);
        match bare {
            Some(sequence) => Err(invalid(format!(
                "The redeemed turn {sequence} requires an encoded footprint within its byte budget that is not empty"
            ))),
            None => Ok(self),
        }
    }
}

impl Book<rtdb_typed_model::reservation::ConflictId, [u8; 32], Vec<u8>> for ReservationRegister {
    fn turn(&self, sequence: u64) -> Option<&LiveReservation> { self.reservations.get(&sequence) }

    fn receipt(&self, conflict: &rtdb_typed_model::reservation::ConflictId) -> Option<&ReservationRedemption> {
        self.reservation_redemptions.get(conflict)
    }

    fn redeemed(&self, sequence: u64) -> bool { self.redeemed_turns.contains(&sequence) }

    fn hold(&mut self, sequence: u64, turn: LiveReservation) { Arc::make_mut(&mut self.reservations).insert(sequence, turn); }

    fn end(&mut self, sequence: u64) { Arc::make_mut(&mut self.reservations).remove(&sequence); }

    fn record(&mut self, conflict: rtdb_typed_model::reservation::ConflictId, receipt: ReservationRedemption) {
        Arc::make_mut(&mut self.redeemed_turns).insert(receipt.sequence);
        let replaced = Arc::make_mut(&mut self.reservation_redemptions).insert(conflict, receipt);
        if let Some(ended) = reservation_step::superseded(replaced.map(|replaced| replaced.sequence), receipt.sequence) {
            Arc::make_mut(&mut self.redeemed_turns).remove(&ended);
        }
    }

    fn charge(&mut self, sequence: u64, lease_micros: u64) {
        if let Some(turn) = Arc::make_mut(&mut self.reservations).get_mut(&sequence) {
            turn.lease_micros = Some(lease_micros);
        }
    }

    fn forget(&mut self, closed: u64) {
        let turns = &self.reservations;
        let redeemed = Arc::make_mut(&mut self.redeemed_turns);
        Arc::make_mut(&mut self.reservation_redemptions).retain(|conflict, receipt| {
            let kept = conflict.predecessor >= closed || turns.contains_key(&receipt.sequence);
            if !kept { redeemed.remove(&receipt.sequence); }
            kept
        });
    }
}

/// The base checkpoint of the dedicated turn journal.
pub struct ReservationSnapshot(proto::DedicatedTurnSnapshot);

impl Schema for ReservationSnapshot {
    const NAME: &'static str = crate::schemas::DEDICATED_TURN_SNAPSHOT_NAME;
    const ID: SchemaId = crate::schemas::DEDICATED_TURN_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.0.encode_to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let read = |bytes: &[u8]| proto::DedicatedTurnSnapshot::decode(bytes);
        let written = |snapshot: &proto::DedicatedTurnSnapshot| snapshot.encode_to_vec();
        match listed::canonical(bytes, MAX_SNAPSHOT_BYTES, read, written) {
            Ok(snapshot) => Ok(Self(snapshot)),
            Err(Refused::TooLong) => Err(invalid("The reservation snapshot is over its byte budget")),
            Err(Refused::Unreadable(error)) => Err(invalid(error.to_string())),
            Err(Refused::OtherForm) => Err(invalid("The reservation snapshot must carry only canonical dedicated turn fields")),
        }
    }
}

/// Whether `footprint` is one that a redeemed turn can hold: it is within its byte budget, decodes and names something.
fn guards(footprint: &[u8]) -> bool {
    use rtdb_typed_model::reservation::{Footprint, MAX_FOOTPRINT_BYTES};

    footprint.len() as u64 <= MAX_FOOTPRINT_BYTES && Footprint::decode_all(footprint).is_ok_and(|footprint| !footprint.is_empty())
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::RESERVATION_INVALID, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folded(register: &ReservationRegister, record: &ReservationRecord) -> Result<ReservationRegister> {
        register.folded(record, 0)
    }

    fn reopen(register: &ReservationRegister) -> ReservationRegister {
        let entry = Entry::new(register.snapshot().unwrap().into_iter().collect()).unwrap();
        ReservationRegister::restore(&entry).unwrap()
    }

    #[test]
    fn a_restore_fences_the_book_at_its_own_record() {
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, model::TableName,
            reservation::{ConflictId, Footprint, Refusal, RestoreFence, Ticket},
        };

        let footprint = || Footprint::Predicate(Predicate {
            table: TableName::new("app", "events").unwrap(), places: [b"one".to_vec()].into(),
            families: Default::default(), valid: ValidSelect::All, filter: None,
        });
        let mut restored = folded(&ReservationRegister::default(), &reserved(3, 900)).unwrap();
        restored = restored.folded(&reserved(4, 950), 0).unwrap();
        restored.fence(40, 30, Some(300), 9);
        let fence = RestoreFence { through: 9, marker: 40, cap: 30, cap_time: Some(300) };
        assert_eq!(restored.reservation_fence(), Some(fence), "the fence covers the lease bound, above every issued sequence");
        assert_eq!(restored.reservations().count(), 0, "every live turn lapses at the restore itself");

        let late = folded(&restored, &reserved(5, 990)).unwrap();
        assert_eq!(late.reservations().count(), 0, "a pre-restore turn whose record lands after the restore is never live");
        let conflict = ConflictId { predecessor: 8, attempt: [3; 32] };
        let redeemed = folded(&restored, &ReservationRecord { sequence: 6, event: ReservationEvent::Redeemed {
            principal: [1; 32], lapse: 990,
            footprint: Footprint::encode_all(&[footprint()]).unwrap(),
            predecessor: conflict.predecessor, attempt: conflict.attempt, lease_micros: 50,
        } }).unwrap();
        assert!(redeemed.reservation_redemption(conflict).is_some() && redeemed.reservations().count() == 0,
            "the conflict is consumed but its pre-restore turn is never live");

        let mut book = restored.reopen_local_book(Timestamp(20), 0).unwrap();
        assert_eq!(book.sequence(), 9, "the book resumes above the fence");
        assert_eq!(book.admit([1; 16], [1; 32], Some(&Ticket::new([1; 16], 3, Timestamp(900))), Timestamp(20)),
            Err(Refusal::Restored { database: [1; 16], fence }));
        let decoded = reopen(&restored);
        assert_eq!(decoded, restored, "the fence survives a restart from a root");
        restored.fence(50, 45, None, 0);
        assert_eq!(restored.reservation_fence().map(|fence| (fence.through, fence.marker)), Some((9, 50)), "a later restore keeps the highest fence");
    }

    fn reserved(sequence: u64, lapse: i64) -> ReservationRecord {
        ReservationRecord { sequence, event: ReservationEvent::Reserved { principal: [1; 32], lapse, footprint: vec![9, 9] } }
    }

    fn redeemed(sequence: u64, predecessor: u64, footprint: &[u8]) -> ReservationRecord {
        ReservationRecord { sequence, event: ReservationEvent::Redeemed {
            principal: [1; 32], lapse: 900, footprint: footprint.to_vec(), predecessor, attempt: [4; 32], lease_micros: 300,
        } }
    }

    fn guarded(name: &str) -> Vec<u8> {
        use rtdb_typed_model::{filter::{Predicate, ValidSelect}, model::TableName, reservation::Footprint};

        Footprint::encode_all(&[Footprint::Predicate(Predicate {
            table: TableName::new("app", name).unwrap(), places: [b"one".to_vec()].into(),
            families: Default::default(), valid: ValidSelect::All, filter: None,
        })]).unwrap()
    }

    /// A root that names a full book must open, so the book refuses the grant that a root could not carry.
    #[test]
    fn a_book_takes_no_more_than_a_root_carries() {
        let mut book = ReservationRegister::default();
        let refused = loop {
            let sequence = book.through_sequence + 1;
            let event = ReservationEvent::Reserved { principal: [1; 32], lapse: 900, footprint: vec![7; 1 << 20] };
            match book.folded(&ReservationRecord { sequence, event }, 0) {
                Ok(next) => book = next,
                Err(refused) => break refused,
            }
        };
        assert!(refused.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReservationStockExhausted(
            rtdb_value::error::ReservationStockExhaustion { stock: rtdb_value::error::ReservationStock::Count },
        ))));
        assert_eq!(book.reservations().count(), 15);
        assert!(book.snapshot().unwrap().unwrap().bytes().len() as u64 <= book.snapshot_bytes());
        assert_eq!(reopen(&book), book);
    }

    /// The writer refuses a conflict below `closed` before it asks the book, so its receipt goes. One whose turn is live
    /// stays, because an image has the turn's charge from it alone.
    #[test]
    fn a_grant_drops_the_receipts_that_no_redemption_can_ask_for() {
        use rtdb_typed_model::reservation::ConflictId;

        let footprint = guarded("events");
        let conflict = |predecessor| ConflictId { predecessor, attempt: [4; 32] };
        let mut book = ReservationRegister::default();
        for sequence in [3, 5, 7] {
            book = book.folded(&redeemed(sequence, sequence - 1, &footprint), 0).unwrap();
        }
        for sequence in [3, 7] {
            book = book.folded(&ReservationRecord { sequence, event: ReservationEvent::Ended }, 0).unwrap();
        }
        let book = book.folded(&redeemed(9, 8, &footprint), 6).unwrap();
        assert!(book.reservation_redemption(conflict(2)).is_none());
        assert!(book.reservation_redemption(conflict(4)).is_some(), "its turn is live");
        assert!(book.reservation_redemption(conflict(6)).is_some() && book.reservation_redemption(conflict(8)).is_some());
        assert_eq!(reopen(&book), book);
        assert!(book.folded(&redeemed(7, 9, &footprint), 6).is_err(), "a turn is redeemed once, also after it ended");
        assert_eq!(book.folded(&reserved(3, 900), 6).unwrap(), book, "a turn that ended does not come back");
    }

    #[test]
    fn the_reservation_book_folds_once_ends_with_its_turn_and_round_trips_a_snapshot() {
        let empty = ReservationRegister::default();
        assert!(empty.snapshot().unwrap().is_none());
        let mut held = folded(&empty, &reserved(3, 900)).unwrap();
        held = held.folded(&reserved(4, 950), 0).unwrap();
        assert_eq!(held.reservations().map(|(sequence, turn)| (sequence, turn.lapse)).collect::<Vec<_>>(), [(3, 900), (4, 950)]);
        let again = folded(&held, &reserved(3, 1)).unwrap();
        assert_eq!(again, held, "a repeated record keeps the first");
        let decoded = reopen(&held);
        assert_eq!(decoded, held, "the live turns survive a restart from a root");
        let mut ended = held;
        ended = ended.folded(&ReservationRecord { sequence: 3, event: ReservationEvent::Ended }, 0).unwrap();
        ended = ended.folded(&ReservationRecord { sequence: 4, event: ReservationEvent::Lapsed }, 0).unwrap();
        assert_eq!(ended.reservations().count(), 0, "an end and a lapse remove their turns");
        assert_eq!(folded(&ended, &ReservationRecord { sequence: 3, event: ReservationEvent::Ended }).unwrap(), ended);
        assert_eq!(folded(&empty, &reserved(0, 900)).unwrap_err().code, crate::errors::RESERVATION_INVALID);
        let forged = proto::DedicatedTurnSnapshot {
            through_sequence: Some(1), turns: vec![proto::ReservationEntry {
                sequence: Some(1), principal: Some(vec![0; 31]), lapse: Some(1), footprint: Some(Vec::new()),
            }], ..Default::default()
        };
        assert_eq!(ReservationRegister::from_snapshot(forged).unwrap_err().code, crate::errors::RESERVATION_INVALID);
    }

    #[test]
    fn a_redeemed_conflict_cannot_issue_again_after_its_turn_ends_and_home_reopens() {
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, model::TableName, reservation::{ConflictId, Footprint},
        };

        let conflict = ConflictId { predecessor: 8, attempt: [4; 32] };
        let footprint = Footprint::encode_all(&[Footprint::Predicate(Predicate {
            table: TableName::new("app", "events").unwrap(), places: [b"one".to_vec()].into(),
            families: Default::default(), valid: ValidSelect::All, filter: None,
        })]).unwrap();
        let reserve = |sequence| ReservationRecord { sequence, event: ReservationEvent::Redeemed {
            principal: [1; 32], lapse: 900, footprint: footprint.clone(),
            predecessor: conflict.predecessor, attempt: conflict.attempt, lease_micros: 300,
        } };
        let held = folded(&ReservationRegister::default(), &reserve(3)).unwrap();
        let reopened = reopen(&held);
        assert_eq!(held.reservations().count(), 1);
        assert!(folded(&held, &reserve(4)).is_err());
        assert_eq!(held.reservation_charges(Timestamp(850)).collect::<Vec<_>>(), reopened.reservation_charges(Timestamp(850)).collect::<Vec<_>>());
        for now in [899, 900, 10_000] {
            let charge = reopened.reservation_charges(Timestamp(now)).next().expect("only a recorded end frees the stock");
            assert_eq!(charge.lease_micros, 300);
        }

        for event in [ReservationEvent::Ended, ReservationEvent::Lapsed] {
            let ended = folded(&held, &ReservationRecord { sequence: 3, event }).unwrap();
            let reopened = reopen(&ended);
            assert_eq!(reopened.reservation_redemption(conflict), Some(ReservationRedemption { sequence: 3, lapse: 900, lease_micros: 300, principal: Some([1; 32]) }));
            assert!(reopened.reservation_charges(Timestamp(899)).next().is_none());
            let receipt = ReservationRedemption { sequence: 3, lapse: 900, lease_micros: 300, principal: Some([1; 32]) };
            assert_eq!(reopened.redemption_state(conflict, [1; 32]), RedemptionState::Replay(receipt), "the same caller replays, ended or lapsed");
            assert_eq!(reopened.redemption_state(conflict, [2; 32]), RedemptionState::Refused, "another caller is refused");
            assert_eq!(reopened.redemption_state(ConflictId { predecessor: 8, attempt: [5; 32] }, [1; 32]), RedemptionState::Refused,
                "the same caller with a new attempt at the same predecessor is refused");
            assert_eq!(reopened.redemption_state(ConflictId { predecessor: 8, attempt: [5; 32] }, [2; 32]), RedemptionState::Fresh);
            assert_eq!(reopened.redemption_state(ConflictId { predecessor: 9, attempt: [5; 32] }, [1; 32]), RedemptionState::Fresh);
            assert_eq!(folded(&reopened, &reserve(3)).unwrap().reservations().count(), 0);
            assert!(folded(&reopened, &reserve(4)).is_err());
        }
    }

    /// The log refuses such a redemption. A root that opened with one would hold a turn that no rival yields to.
    #[test]
    fn a_root_with_a_redeemed_turn_that_guards_nothing_does_not_open() {
        use rtdb_typed_model::reservation::Footprint;

        let book = folded(&ReservationRegister::default(), &reserved(2, 900)).unwrap();
        let book = folded(&book, &redeemed(3, 2, &guarded("events"))).unwrap();
        assert_eq!(reopen(&book), book, "a turn recorded without a redemption keeps its bytes as they are");
        for footprint in [Vec::new(), vec![9, 9], Footprint::encode_all(&[]).unwrap()] {
            assert!(folded(&ReservationRegister::default(), &redeemed(3, 2, &footprint)).is_err());
            let mut damaged = book.clone();
            Arc::make_mut(&mut damaged.reservations).get_mut(&3).unwrap().footprint = footprint;
            let root = Entry::new(damaged.snapshot().unwrap().into_iter().collect()).unwrap();
            let refused = ReservationRegister::restore(&root).unwrap_err();
            assert_eq!(refused.code, crate::errors::RESERVATION_INVALID);
            assert!(refused.message.as_deref().unwrap().contains("turn 3"), "{refused}");
        }
    }

    #[test]
    fn a_reopened_book_uses_the_supplied_issued_floor() {
        let register = ReservationRegister::default();
        assert_eq!(register.reservation_book(0).sequence(), 0);
        assert_eq!(register.reservation_book(9).sequence(), 9);
    }

    #[test]
    fn the_dedicated_snapshot_refuses_a_retired_requirement() {
        let mut turn = proto::ReservationEntry {
            sequence: Some(1), principal: Some(vec![1; 32]), lapse: Some(900), footprint: Some(vec![]),
        }.encode_to_vec();
        prost::encoding::bytes::encode(6, &vec![0], &mut turn);
        let mut bytes = Vec::new();
        prost::encoding::bytes::encode(1, &turn, &mut bytes);
        prost::encoding::uint64::encode(4, &1, &mut bytes);
        assert_eq!(ReservationSnapshot::try_decode(&bytes).err().unwrap().code, crate::errors::RESERVATION_INVALID);
    }

    #[test]
    fn a_checkpoint_after_the_lapses_names_no_footprint_and_still_refuses_the_turn() {
        use rtdb_typed_model::reservation::{Refusal, Ticket};

        let mut register = folded(&ReservationRegister::default(), &reserved(3, 900)).unwrap();
        register = register.folded(&reserved(5, 950), 0).unwrap();
        // Its footprint is read, because its lapse lies ahead of both clocks.
        let live = ReservationEvent::Reserved { principal: [1; 32], lapse: 990, footprint: guarded("events") };
        register = register.folded(&ReservationRecord { sequence: 8, event: live }, 0).unwrap();
        assert!(register.lapsed_turns(Timestamp(899), 0).next().is_none(), "a live turn keeps its place in the order");
        assert_eq!(register.lapsed_turns(Timestamp(950), 0).collect::<Vec<_>>(), [3, 5], "a turn ends at its lapse");
        assert_eq!(register.lapsed_turns(Timestamp(899), 5).collect::<Vec<_>>(), [3, 5], "a restore ended every earlier turn");
        assert!(register.holds_turn_from(3) && !register.holds_turn_from(2));

        let lapsed: Vec<_> = register.lapsed_turns(Timestamp(950), 0).collect();
        for sequence in lapsed {
            register = register.folded(&ReservationRecord { sequence, event: ReservationEvent::Lapsed }, 0).unwrap();
        }
        let reopened = reopen(&register);
        assert!(!reopened.holds_turn_from(7) && reopened.holds_turn_from(8));
        let refused = |lapse, now| reopened.reopen_local_book(Timestamp(now), 0).unwrap()
            .admit([1; 16], [1; 32], Some(&Ticket::new([1; 16], 3, Timestamp(lapse))), Timestamp(now));
        assert_eq!(refused(900, 950), Err(Refusal::Expired));
        assert_eq!(refused(900, 899), Err(Refusal::InvalidTicket), "a writer whose clock is behind the lapse refuses it too");
    }

    #[test]
    fn a_finished_turn_keeps_its_sequence_floor_across_reopen() {
        let mut register = folded(&ReservationRegister::default(), &reserved(3, 900)).unwrap();
        register = register.folded(&ReservationRecord { sequence: 3, event: ReservationEvent::Ended }, 0).unwrap();
        let book = reopen(&register).reservation_book(0);
        assert!(book.is_empty());
        assert_eq!(book.sequence(), 3);
    }
}
