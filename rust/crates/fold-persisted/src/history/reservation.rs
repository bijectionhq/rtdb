//! The base fold of the durable reservation journal.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use prost::Message;
use rtdb_format::log_record::reservation::{ReservationEvent, ReservationRecord};
use rtdb_history::{Entry, Section};
use rtdb_value::{error::{Anomaly, Result}, schema::{Framed, Schema, SchemaId}, timestamp::Timestamp};

use crate::proto;

/// The reservation journal carried by the head, independently of placement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReservationRegister {
    /// The live turns of home's reservation book (`Reservation`, SHARD-v2 R40), by sequence: a `Reserved` adds one, an `Ended` or
    /// a `Lapsed` removes it. Every replay of home's log and every root checkpoint carries them, so a new home rebuilds the book
    /// and honours the tickets the old one issued.
    reservations: Arc<BTreeMap<u64, LiveReservation>>,
    through_sequence: u64,
    /// Granted redemptions survive the end of their turn, so reopening a checkpoint cannot revive a consumed conflict.
    reservation_redemptions: Arc<BTreeMap<rtdb_typed::reservation::ConflictId, ReservationRedemption>>,
    /// The newest in-place restore that fenced home's book (SHARD-v2 R60 §3, "Reservation book"): the restore's own fold lapses
    /// every live turn and every turn at or below its `through`, live, settled or lapsed, belongs to an incarnation it ended.
    /// Folded at the `Restored` itself on every replay of a placed database, so a home that takes over refuses every pre-restore
    /// ticket as the home that restored did. A database never placed folds none, and encodes no byte of it.
    reservation_fence: Option<rtdb_typed::reservation::RestoreFence>,
}

/// A live turn's holder, lapse and canonical guard footprint.
/// `Ended` and `Lapsed` events remove the turn from the live register.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveReservation {
    pub principal: [u8; 32],
    pub lapse: i64,
    pub footprint: Vec<u8>,
    lease_micros: Option<u64>,
}

impl LiveReservation {
    /// The lease this turn was charged at its grant (SHARD-v2 R40), which it holds of both stocks while it lives; `None` for a
    /// turn recorded `Reserved`, which holds what remains of its lease.
    pub fn lease_micros(&self) -> Option<u64> { self.lease_micros }
}

/// A durable grant receipt, with its original charge of one reservation and `lease_micros` of lease time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReservationRedemption {
    pub sequence: u64,
    pub lapse: i64,
    pub lease_micros: u64,
    /// The principal the grant was issued to; `None` for a receipt that predates the field, which is never replayed.
    pub principal: Option<[u8; 32]>,
}

impl ReservationRedemption {
    /// The original grant this receipt records, as the redeemer's reply: the ticket, never a fresh turn. A turn that has since
    /// settled or lapsed is not reopened, because the ticket is judged on its own (a settled attempt replays its receipt, a
    /// lapsed one ends `Expired`).
    pub fn grant(&self, database: [u8; 16]) -> rtdb_typed::reservation::Grant {
        let lapse = Timestamp(self.lapse);
        rtdb_typed::reservation::Grant {
            ticket: rtdb_typed::reservation::Ticket::new(database, self.sequence, lapse), lapse, count: 1, lease_micros: self.lease_micros,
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

impl ReservationRegister {
    /// Folds the `Reservation` event for the turn `sequence` (SHARD-v2 R40). A `Reserved` holds the turn; one the register holds
    /// already keeps its first record, so a repeated record changes nothing. An `Ended` or a `Lapsed` of a turn the register does not
    /// hold changes nothing either: the turn was ended already, or its `Reserved` is below a root the register restored from. A turn
    /// has a sequence above 0, a footprint within [`rtdb_typed::reservation::MAX_FOOTPRINT_BYTES`] and a lapse that is a time.
    pub(super) fn fold(&mut self, record: &ReservationRecord) -> Result<()> {
        let sequence = record.sequence;
        if sequence == 0 {
            return Err(invalid("A dedicated turn requires a sequence above zero"));
        }
        match &record.event {
            ReservationEvent::Reserved { principal, lapse, footprint } => {
                if footprint.len() as u64 > rtdb_typed::reservation::MAX_FOOTPRINT_BYTES {
                    return Err(Anomaly::from_code(crate::errors::RESERVATION_INVALID,
                        "A reservation has a sequence above 0 and a footprint within its byte budget"));
                }
                // A turn issued before a restore whose record lands after it is never live (SHARD-v2 R60 §3).
                if !self.fenced(sequence) {
                    Arc::make_mut(&mut self.reservations).entry(sequence).or_insert_with(|| LiveReservation {
                        principal: *principal, lapse: *lapse, footprint: footprint.clone(), lease_micros: None,
                    });
                }
            }
            ReservationEvent::Redeemed { principal, lapse, footprint, predecessor, attempt, lease_micros } => {
                use rtdb_typed::reservation::{ConflictId, Footprint, MAX_FOOTPRINT_BYTES};

                let conflict = ConflictId { predecessor: *predecessor, attempt: *attempt };
                let receipt = ReservationRedemption { sequence, lapse: *lapse, lease_micros: *lease_micros, principal: Some(*principal) };
                if let Some(granted) = self.reservation_redemptions.get(&conflict) {
                    return if *granted == receipt { Ok(()) } else {
                        Err(Anomaly::from_code(crate::errors::RESERVATION_INVALID, "A conflict can fund only its first reservation"))
                    };
                }
                if *lease_micros == 0 || self.reservations.contains_key(&sequence)
                    || footprint.len() as u64 > MAX_FOOTPRINT_BYTES
                    || !Footprint::decode_all(footprint).is_ok_and(|footprint| !footprint.is_empty())
                {
                    return Err(Anomaly::from_code(crate::errors::RESERVATION_INVALID, "A redemption requires a fresh turn, a positive lease and an encoded footprint"));
                }
                Arc::make_mut(&mut self.reservation_redemptions).insert(conflict, receipt);
                // The conflict is consumed either way; a turn issued before a restore is never live (SHARD-v2 R60 §3).
                if !self.fenced(sequence) {
                    Arc::make_mut(&mut self.reservations).insert(sequence, LiveReservation {
                        principal: *principal, lapse: *lapse, footprint: footprint.clone(), lease_micros: Some(*lease_micros),
                    });
                }
            }
            ReservationEvent::Ended | ReservationEvent::Lapsed => {
                Arc::make_mut(&mut self.reservations).remove(&sequence);
            }
        }
        self.through_sequence = self.through_sequence.max(sequence);
        Ok(())
    }

    /// Whether the turn `sequence` was issued in an incarnation a restore ended (SHARD-v2 R60 §3).
    fn fenced(&self, sequence: u64) -> bool { self.reservation_fence.is_some_and(|fence| sequence <= fence.through) }

    /// Lapses live turns and fences all sequences the placed runtime could have issued (SHARD-v2 R60 §3).
    pub(super) fn fence(&mut self, marker: u64, cap: u64, cap_time: Option<i64>, issued_floor: u64) {
        let issued = issued_floor.max(self.through_sequence);
        self.through_sequence = issued;
        Arc::make_mut(&mut self.reservations).clear();
        self.reservation_fence = Some(rtdb_typed::reservation::RestoreFence { through: issued, marker, cap, cap_time });
    }

    /// The newest in-place restore that fenced home's book, if any (SHARD-v2 R60 §3): what a ticket or turn at or below its
    /// `through` is refused `rtdb/reservation-restored` by, at every owner that judges a ticket before its receipt.
    pub fn reservation_fence(&self) -> Option<rtdb_typed::reservation::RestoreFence> { self.reservation_fence }

    /// The live turns of home's reservation book, in sequence order: what a home that takes over rebuilds it from.
    pub fn reservations(&self) -> impl Iterator<Item = (u64, &LiveReservation)> { self.reservations.iter().map(|(&sequence, turn)| (sequence, turn)) }

    /// Judges a redemption of `conflict` by `principal` against the durable book. The one rule of the single-log writer and of
    /// home: the same attempt of the same caller replays its original grant; a different caller of the identity is refused, and
    /// so is the same caller with a different attempt at the same predecessor (one grant per caller and conflict).
    pub fn redemption_state(&self, conflict: rtdb_typed::reservation::ConflictId, principal: [u8; 32]) -> RedemptionState {
        match self.reservation_redemptions.get(&conflict) {
            None if self.redeemed_by_another_attempt(conflict, principal) => RedemptionState::Refused,
            None => RedemptionState::Fresh,
            Some(receipt) if receipt.principal == Some(principal) => RedemptionState::Replay(*receipt),
            Some(_) => RedemptionState::Refused,
        }
    }

    /// Whether `principal` was granted a turn at `conflict`'s predecessor by a different attempt.
    fn redeemed_by_another_attempt(&self, conflict: rtdb_typed::reservation::ConflictId, principal: [u8; 32]) -> bool {
        use rtdb_typed::reservation::ConflictId;

        let at = |attempt| ConflictId { predecessor: conflict.predecessor, attempt };
        self.reservation_redemptions.range(at([0; 32])..=at([u8::MAX; 32])).any(|(_, receipt)| receipt.principal == Some(principal))
    }

    /// The original grant of a conflict, even if its turn has finished or lapsed.
    pub fn reservation_redemption(&self, conflict: rtdb_typed::reservation::ConflictId) -> Option<ReservationRedemption> {
        self.reservation_redemptions.get(&conflict).copied()
    }

    /// Charges live redemptions for their original lease. An older Reserved record has only its remaining lease.
    pub fn reservation_charges(&self, now: Timestamp, incarnation: u64) -> impl Iterator<Item = rtdb_typed::reservation::LiveCharge> + '_ {
        use rtdb_typed::reservation::LiveCharge;

        self.reservations().filter(move |(sequence, turn)| *sequence > incarnation && turn.lapse > now.0).map(move |(_, turn)| LiveCharge {
            lease_micros: turn.lease_micros.unwrap_or(turn.lapse.abs_diff(now.0)),
        })
    }

    /// The stored turns that ended at `now` or in an earlier incarnation, by sequence. Nothing reads one: its ticket is refused
    /// with or without it, and its receipt answers a repeated redemption. Its footprint still names keys, so a writer records
    /// each `Lapsed` before it publishes a root.
    pub fn lapsed_turns(&self, now: Timestamp, incarnation: u64) -> impl Iterator<Item = u64> + '_ {
        self.reservations().filter(move |(sequence, turn)| *sequence <= incarnation || turn.lapse <= now.0).map(|(sequence, _)| sequence)
    }

    /// Whether a stored turn was issued at or before the position `through`. A turn's sequence is above the head it was issued
    /// at and at or below its own record's position, so one issued after `through` lies above it.
    pub fn holds_turn_from(&self, through: u64) -> bool { self.reservations.range(..=through).next().is_some() }

    /// Starts a book above the runtime's issued floor and installs any durable restore fence.
    pub fn reservation_book(&self, issued_floor: u64) -> rtdb_typed::reservation::Book {
        let mut book = rtdb_typed::reservation::Book::default();
        book.resume_above(issued_floor.max(self.through_sequence));
        if let Some(fence) = self.reservation_fence {
            book.fence(fence);
        }
        book
    }

    /// Reopens the single-log book at the current incarnation and witnessed time.
    pub fn reopen_local_book(&self, now: Timestamp, incarnation: u64) -> Result<rtdb_typed::reservation::Book> {
        use rtdb_typed::reservation::{Footprint, Reservation};

        let mut book = self.reservation_book(0);
        for (sequence, live) in self.reservations() {
            if sequence > incarnation && live.lapse > now.0 {
                let footprint = Footprint::decode_all(&live.footprint).map_err(|_| {
                    Anomaly::from_code(crate::errors::RESERVATION_INVALID, "A live reservation has an invalid footprint")
                })?;
                book.restore(sequence, Reservation {
                    principal: live.principal, footprint, lapse: Timestamp(live.lapse),
                });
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

    fn from_snapshot(snapshot: proto::DedicatedTurnSnapshot) -> Result<Self> {
        let field = |name| invalid(format!("The reservation snapshot requires {name}"));
        let through_sequence = snapshot.through_sequence.ok_or_else(|| field("the recorded sequence floor"))?;
        let mut reservations = BTreeMap::<u64, LiveReservation>::new();
        for entry in snapshot.turns {
            let sequence = entry.sequence.filter(|sequence| (1..=through_sequence).contains(sequence)).ok_or_else(|| field("a reservation's sequence above 0"))?;
            let turn = LiveReservation {
                principal: entry.principal.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 32-byte reservation principal"))?,
                lapse: entry.lapse.ok_or_else(|| field("a reservation's lapse"))?,
                footprint: entry.footprint.ok_or_else(|| field("a reservation's footprint"))?,
                lease_micros: None,
            };
            if turn.footprint.len() as u64 > rtdb_typed::reservation::MAX_FOOTPRINT_BYTES || reservations.insert(sequence, turn).is_some() {
                return Err(invalid("A reservation is held once, within its footprint's byte budget"));
            }
        }
        let mut reservation_redemptions = BTreeMap::new();
        let mut redeemed_turns = BTreeSet::new();
        for entry in snapshot.redemptions {
            let conflict = rtdb_typed::reservation::ConflictId {
                predecessor: entry.predecessor.ok_or_else(|| field("a redemption's predecessor"))?,
                attempt: entry.attempt.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 32-byte redemption attempt"))?,
            };
            let receipt = ReservationRedemption {
                sequence: entry.sequence.filter(|sequence| (1..=through_sequence).contains(sequence)).ok_or_else(|| field("a redemption's sequence above 0"))?,
                lapse: entry.lapse.ok_or_else(|| field("a redemption's lapse"))?,
                lease_micros: entry.lease_micros.filter(|lease| *lease > 0).ok_or_else(|| field("a redemption's positive lease"))?,
                principal: entry.principal.map(|bytes| bytes.try_into().map_err(|_| field("a 32-byte redemption principal"))).transpose()?,
            };
            if !redeemed_turns.insert(receipt.sequence) || reservation_redemptions.insert(conflict, receipt).is_some() {
                return Err(invalid("A conflict and its turn can be redeemed only once"));
            }
            if let Some(turn) = reservations.get_mut(&receipt.sequence) {
                if turn.lapse != receipt.lapse || Some(turn.principal) != receipt.principal {
                    return Err(invalid("A redeemed turn keeps its original holder and lapse"));
                }
                turn.lease_micros = Some(receipt.lease_micros);
            }
        }
        let reservation_fence = snapshot.fence.map(|fence| Ok::<_, Anomaly>(rtdb_typed::reservation::RestoreFence {
            through: fence.through.filter(|through| *through <= through_sequence).ok_or_else(|| field("a reservation fence's sequence"))?,
            marker: fence.marker.ok_or_else(|| field("a reservation fence's restore marker"))?,
            cap: fence.cap.ok_or_else(|| field("a reservation fence's cut"))?,
            cap_time: fence.cap_time,
        })).transpose()?;
        if reservation_fence.is_some_and(|fence| reservations.keys().next().is_some_and(|&first| first <= fence.through)) {
            return Err(invalid("No live reservation lies at or below the restore fence"));
        }
        Ok(Self {
            reservations: Arc::new(reservations),
            through_sequence,
            reservation_redemptions: Arc::new(reservation_redemptions),
            reservation_fence,
        })
    }
}

/// The base checkpoint of the dedicated turn journal.
pub struct ReservationSnapshot(proto::DedicatedTurnSnapshot);

impl Schema for ReservationSnapshot {
    const NAME: &'static str = crate::schemas::DEDICATED_TURN_SNAPSHOT_NAME;
    const ID: SchemaId = crate::schemas::DEDICATED_TURN_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.0.encode_to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > 16 << 20 {
            return Err(invalid("The reservation snapshot is over its byte budget"));
        }
        let snapshot = proto::DedicatedTurnSnapshot::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        if snapshot.encode_to_vec() != bytes {
            return Err(invalid("The reservation snapshot must carry only canonical dedicated turn fields"));
        }
        Ok(Self(snapshot))
    }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::RESERVATION_INVALID, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folded(register: &ReservationRegister, record: &ReservationRecord) -> Result<ReservationRegister> {
        let mut next = register.clone();
        next.fold(record)?;
        Ok(next)
    }

    fn reopen(register: &ReservationRegister) -> ReservationRegister {
        let entry = Entry::new(register.snapshot().unwrap().into_iter().collect()).unwrap();
        ReservationRegister::restore(&entry).unwrap()
    }

    #[test]
    fn a_restore_fences_the_book_at_its_own_record() {
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName, reservation::{ConflictId, Footprint, Refusal, RestoreFence, Ticket}};

        let footprint = || Footprint::Predicate(Predicate {
            table: TableName::new("app", "events").unwrap(), places: [b"one".to_vec()].into(),
            families: Default::default(), valid: ValidSelect::All, filter: None,
        });
        let mut restored = folded(&ReservationRegister::default(), &reserved(3, 900)).unwrap();
        restored.fold(&reserved(4, 950)).unwrap();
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

    #[test]
    fn the_reservation_book_folds_once_ends_with_its_turn_and_round_trips_a_snapshot() {
        let empty = ReservationRegister::default();
        assert!(empty.snapshot().unwrap().is_none());
        let mut held = folded(&empty, &reserved(3, 900)).unwrap();
        held.fold(&reserved(4, 950)).unwrap();
        assert_eq!(held.reservations().map(|(sequence, turn)| (sequence, turn.lapse)).collect::<Vec<_>>(), [(3, 900), (4, 950)]);
        let again = folded(&held, &reserved(3, 1)).unwrap();
        assert_eq!(again, held, "a repeated record keeps the first");
        let decoded = reopen(&held);
        assert_eq!(decoded, held, "the live turns survive a restart from a root");
        let mut ended = held;
        ended.fold(&ReservationRecord { sequence: 3, event: ReservationEvent::Ended }).unwrap();
        ended.fold(&ReservationRecord { sequence: 4, event: ReservationEvent::Lapsed }).unwrap();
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
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName, reservation::{ConflictId, Footprint}};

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
        assert_eq!(held.reservation_charges(Timestamp(850), 0).collect::<Vec<_>>(), reopened.reservation_charges(Timestamp(850), 0).collect::<Vec<_>>());
        let charge = reopened.reservation_charges(Timestamp(899), 0).next().unwrap();
        assert_eq!(charge.lease_micros, 300);
        assert!(reopened.reservation_charges(Timestamp(900), 0).next().is_none());

        for event in [ReservationEvent::Ended, ReservationEvent::Lapsed] {
            let ended = folded(&held, &ReservationRecord { sequence: 3, event }).unwrap();
            let reopened = reopen(&ended);
            assert_eq!(reopened.reservation_redemption(conflict), Some(ReservationRedemption { sequence: 3, lapse: 900, lease_micros: 300, principal: Some([1; 32]) }));
            assert!(reopened.reservation_charges(Timestamp(899), 0).next().is_none());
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
        use rtdb_typed::reservation::{Refusal, Ticket};

        let mut register = folded(&ReservationRegister::default(), &reserved(3, 900)).unwrap();
        register.fold(&reserved(5, 950)).unwrap();
        register.fold(&reserved(8, 990)).unwrap();
        assert!(register.lapsed_turns(Timestamp(899), 0).next().is_none(), "a live turn keeps its place in the order");
        assert_eq!(register.lapsed_turns(Timestamp(950), 0).collect::<Vec<_>>(), [3, 5], "a turn ends at its lapse");
        assert_eq!(register.lapsed_turns(Timestamp(899), 5).collect::<Vec<_>>(), [3, 5], "a restore ended every earlier turn");
        assert!(register.holds_turn_from(3) && !register.holds_turn_from(2));

        let lapsed: Vec<_> = register.lapsed_turns(Timestamp(950), 0).collect();
        for sequence in lapsed {
            register.fold(&ReservationRecord { sequence, event: ReservationEvent::Lapsed }).unwrap();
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
        register.fold(&ReservationRecord { sequence: 3, event: ReservationEvent::Ended }).unwrap();
        let book = reopen(&register).reservation_book(0);
        assert!(book.is_empty());
        assert_eq!(book.sequence(), 3);
    }
}
