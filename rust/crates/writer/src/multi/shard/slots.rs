//! Home's ledger of the cross-shard transactions in flight (SHARD-v1 §6, stage 1), a passive object home's Monitor
//! holds under its lock.
//!
//! In stage 1 every Slot, Settle, Apply and Void is a record of home's one log (§6.8), so home appends each
//! participant's Slot and its ending on the participant's behalf, in that participant's stream order:
//!
//! - **Slot.** Home grants the coordinator `(v, v + 1)` and owes each participant a `Slot` at `v`, appended once the
//!   participant has no lower version outstanding, so its stream stays version-monotone (V1).
//! - **Settle.** The coordinator appends `Settle{v + 1}` itself. A committed one is admitted only once every
//!   participant's Slot is in the log (§6.3 step 5), from the coordinator under the epoch its Slots name (§6.6).
//! - **Ending.** From the settle, or from the installed end (O-M2), home owes each participant an `Apply` of its share
//!   or a `Void`, at a fresh version of its stream, in slot order.
//! - **Installed end (O-M2).** A participant never decides from a fence certificate. In stage 1 the coordinator's
//!   installed end is home's `Place` that bumped its epoch: a `Settle` the log holds before it commits, and every other
//!   slot of the fenced epoch is voided. A reseated home is its own installed end: every grant of the old home is
//!   refused (V9), so a slot whose `Settle` its log does not hold is voided.
//!
//! The bystander rule follows the fold: an `Apply` folds its share at the slot's version, which today's fold admits
//! only above every transaction the participant's state holds. So a participant takes no version above an open slot
//! until its ending lands ([`SlotLedger::holds`]): its later work waits for the slot instead of resolving past it.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::{Record, shard::{Hold, Share, ShardId, ShardOutcome, ShardRecord}};
use rtdb_value::{error::{Anomaly, Result}, position::Version};

use super::port::stale;

/// How many ended slots the ledger remembers the end of, for a coordinator that asks after its participants ended.
const REMEMBERED: usize = 4096;

/// How many times in a row an ending home's own check refused is retried at once, before it waits for the next landing,
/// release or grant: a refusal that keeps recurring must not spin the leader.
const IMMEDIATE_RETRIES: u32 = 4;

/// The definite end of a cross-shard transaction (SHARD-v1 §6.6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotEnd {
    /// Its coordinator's committed `Settle` is in the log: every participant applies its share.
    Committed,
    /// Its `Settle` refused it, or the installed end holds no `Settle`: every participant voids its slot.
    Voided,
}

/// A frame home owes a participant's stream on its behalf (§6.8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Behalf {
    Slot { shard: ShardId, slot: Version },
    End { shard: ShardId, slot: Version },
}

impl Behalf {
    pub(super) fn shard(self) -> ShardId {
        match self {
            Self::Slot { shard, .. } | Self::End { shard, .. } => shard,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OpenSlot {
    transaction: [u8; 32],
    coordinator: ShardId,
    coordinator_epoch: u64,
    /// Each participant's footprint `Ĥ_p`; the coordinator is one.
    holds: BTreeMap<ShardId, Hold>,
    /// The participants whose `Slot` is in the log.
    slotted: BTreeSet<ShardId>,
    /// Whether a participant's `Slot` will never land: its batch was refused, or its append's outcome was lost.
    failed: bool,
    end: Option<SlotEnd>,
    shares: BTreeMap<ShardId, Vec<u8>>,
    /// The participants whose `Apply` or `Void` is in the log.
    ended: BTreeSet<ShardId>,
}

/// The slots open on home's log, and the frames home owes their participants.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct SlotLedger {
    open: BTreeMap<Version, OpenSlot>,
    waiting: Vec<Behalf>,
    /// The ends of slots every participant ended, newest last.
    finished: BTreeMap<Version, SlotEnd>,
    /// The endings whose append's outcome home lost, each with its participant's stream head before that append: home
    /// reads the stream back once a later append of its own made the log's end final ([`SlotLedger::lost`]).
    lost: BTreeMap<(ShardId, Version), Version>,
    /// How many times in a row home's check refused each owed ending.
    refusals: BTreeMap<(ShardId, Version), u32>,
}

impl SlotLedger {
    /// Opens the slot at `slot` for `transaction`, coordinated by `coordinator` under `coordinator_epoch`, and owes
    /// each participant of `holds` its `Slot`.
    pub(super) fn open(
        &mut self, slot: Version, transaction: [u8; 32], coordinator: ShardId, coordinator_epoch: u64, holds: BTreeMap<ShardId, Hold>,
    ) -> Result<()> {
        if !holds.contains_key(&coordinator) || holds.len() < 2 {
            return Err(Anomaly::incorrect(super::TOPOLOGY_INVALID, "A cross-shard transaction names its coordinator and another participant"));
        }
        if self.open.contains_key(&slot) {
            return Err(Anomaly::fault("rtdb/transaction-order", "A slot opens once"));
        }
        self.waiting.extend(holds.keys().map(|&shard| Behalf::Slot { shard, slot }));
        self.open.insert(slot, OpenSlot {
            transaction, coordinator, coordinator_epoch, holds, slotted: BTreeSet::new(), failed: false, end: None,
            shares: BTreeMap::new(), ended: BTreeSet::new(),
        });
        Ok(())
    }

    /// Whether `shard` takes no version now: it is a participant of an open slot it has not ended. Its later work
    /// waits for the ending, which folds below it.
    pub(super) fn holds(&self, shard: ShardId) -> bool {
        self.open.values().any(|open| open.holds.contains_key(&shard) && !open.ended.contains(&shard))
    }

    /// Whether `shard` is a participant of a slot at or below `through` it has not ended: it is not complete through
    /// `through` (SHARD-v1 §6.3 step 6, V5).
    pub(super) fn open_through(&self, shard: ShardId, through: Version) -> bool {
        self.open.range(..=through).any(|(_, open)| open.holds.contains_key(&shard) && !open.ended.contains(&shard))
    }

    /// The frames owed, taken out of the ledger: home appends those that are due and hands the rest back
    /// ([`SlotLedger::owe`]).
    pub(super) fn take_waiting(&mut self) -> Vec<Behalf> { std::mem::take(&mut self.waiting) }

    /// Owes `behalf` again.
    pub(super) fn owe(&mut self, behalf: Behalf) {
        if !self.waiting.contains(&behalf) {
            self.waiting.push(behalf);
        }
    }

    /// Whether `shard`'s ending of `slot` may land now: every lower slot it participates in has ended on it, so its
    /// shares fold in slot order.
    pub(super) fn may_end(&self, shard: ShardId, slot: Version) -> bool {
        self.open.get(&slot).is_some_and(|open| open.end.is_some())
            && !self.open.range(..slot).any(|(_, open)| open.holds.contains_key(&shard) && !open.ended.contains(&shard))
    }

    /// The record `behalf` appends: a participant's `Slot` with its footprint, or its ending, an `Apply` of its share
    /// or, for a voided slot or a participant the committed transaction writes nothing on, a `Void`.
    pub(super) fn record(&self, behalf: Behalf) -> Result<Record> {
        let (shard, slot) = match behalf {
            Behalf::Slot { shard, slot } | Behalf::End { shard, slot } => (shard, slot),
        };
        let open = self.open.get(&slot).ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A frame owed for a slot that is not open"))?;
        Ok(Record::Shard(match behalf {
            Behalf::Slot { .. } => ShardRecord::Slot {
                slot: slot.0, transaction: open.transaction, coordinator: open.coordinator, coordinator_epoch: open.coordinator_epoch,
                hold: open.holds.get(&shard).cloned().unwrap_or_default(),
            },
            Behalf::End { .. } => match (open.end, open.shares.get(&shard)) {
                (Some(SlotEnd::Committed), Some(share)) => ShardRecord::Apply { slot: slot.0, share: share.clone() },
                _ => ShardRecord::Void { slot: slot.0 },
            },
        }))
    }

    /// Checks one frame a shard writer submits: no writer appends a `Slot`, an `Apply` or a `Void`, which home appends
    /// on its behalf; a coordinator's `Settle` names its open slot at the version after it, from the coordinator under
    /// the epoch its Slots name (§6.6 "Foreign epochs"), and a committed one only once every participant's `Slot` is in
    /// the log and carries shares for participants only (§6.3 step 5).
    pub(super) fn admit(&self, shard: ShardId, epoch: u64, version: Version, record: &Record) -> Result<()> {
        let Record::Shard(record) = record else { return Ok(()) };
        match record {
            ShardRecord::Slot { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. } => {
                Err(stale("Home appends a participant's Slot and its ending on its behalf"))
            }
            ShardRecord::Settle { slot, transaction, outcome, shares } => {
                let open = self.open.get(&Version(*slot)).filter(|open| open.end.is_none())
                    .ok_or_else(|| stale("The Settle names no open slot"))?;
                if (open.coordinator, open.coordinator_epoch, &open.transaction) != (shard, epoch, transaction)
                    || slot.checked_add(1) != Some(version.0)
                {
                    return Err(stale("The Settle is not its slot's coordinator's, under its epoch, at the version after it"));
                }
                if *outcome == ShardOutcome::Committed {
                    let mut named = BTreeSet::new();
                    let shares_known = shares.iter().all(|share| open.holds.contains_key(&share.shard) && named.insert(share.shard));
                    if open.failed || open.slotted.len() != open.holds.len() || !shares_known {
                        return Err(stale("A committed Settle needs every participant's Slot in the log, and shares for participants only"));
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Records that `record` landed on `shard`'s stream: a `Slot` is durable; a `Settle` decides its slot and owes every
    /// participant its ending; an `Apply` or a `Void` ends the slot on `shard`, and the slot closes once every
    /// participant ended it. Returns whether a participant's ending landed, which may let its next ending go.
    pub(super) fn landed(&mut self, shard: ShardId, record: &Record) -> bool {
        let Record::Shard(record) = record else { return false };
        match record {
            ShardRecord::Slot { slot, .. } => {
                if let Some(open) = self.open.get_mut(&Version(*slot)) {
                    open.slotted.insert(shard);
                }
                false
            }
            ShardRecord::Settle { slot, outcome, shares, .. } => {
                let end = match outcome {
                    ShardOutcome::Committed => SlotEnd::Committed,
                    ShardOutcome::Refused => SlotEnd::Voided,
                };
                self.decide(Version(*slot), end, shares);
                false
            }
            ShardRecord::Apply { slot, .. } | ShardRecord::Void { slot } => {
                let slot = Version(*slot);
                self.lost.remove(&(shard, slot));
                self.refusals.remove(&(shard, slot));
                if let Some(open) = self.open.get_mut(&slot) {
                    open.ended.insert(shard);
                    if open.ended.len() == open.holds.len() {
                        let end = open.end.unwrap_or(SlotEnd::Voided);
                        self.open.remove(&slot);
                        self.finished.insert(slot, end);
                        while self.finished.len() > REMEMBERED {
                            self.finished.pop_first();
                        }
                    }
                }
                true
            }
            _ => false,
        }
    }

    /// Decides the slot at `slot`, once: its shares, and every participant's ending owed.
    fn decide(&mut self, slot: Version, end: SlotEnd, shares: &[Share]) {
        let Some(open) = self.open.get_mut(&slot).filter(|open| open.end.is_none()) else { return };
        open.end = Some(end);
        if end == SlotEnd::Committed {
            open.shares = shares.iter().map(|share| (share.shard, share.payload.clone())).collect();
        }
        let owed: Vec<Behalf> = open.holds.keys().filter(|shard| !open.ended.contains(shard))
            .map(|&shard| Behalf::End { shard, slot }).collect();
        for behalf in owed {
            self.owe(behalf);
        }
    }

    /// Records that home refused `record`, which it appended on `shard`'s behalf, or lost its append's outcome (`lost`,
    /// with `after` the participant's stream head before that append): a `Slot` will then never land, so its slot can
    /// only be voided; a refused ending is owed again, under the participant's epoch then. A lost ending is not owed
    /// again, as it may have landed: it waits for home to read the participant's stream back ([`SlotLedger::lost`]).
    /// Returns whether a refused ending is retried at once, in home's next group, rather than at the next landing,
    /// release or grant.
    pub(super) fn refused(&mut self, shard: ShardId, record: &Record, lost: Option<Version>) -> bool {
        match (record, lost) {
            (Record::Shard(ShardRecord::Slot { slot, .. }), _) => {
                if let Some(open) = self.open.get_mut(&Version(*slot)) {
                    open.failed = true;
                }
                false
            }
            (Record::Shard(ShardRecord::Apply { slot, .. } | ShardRecord::Void { slot }), None) => {
                let slot = Version(*slot);
                self.owe(Behalf::End { shard, slot });
                let refusals = self.refusals.entry((shard, slot)).or_default();
                *refusals = refusals.saturating_add(1);
                *refusals <= IMMEDIATE_RETRIES
            }
            (Record::Shard(ShardRecord::Apply { slot, .. } | ShardRecord::Void { slot }), Some(after)) => {
                self.lost.insert((shard, Version(*slot)), after);
                false
            }
            _ => false,
        }
    }

    /// The endings whose append's outcome home lost, as `(participant, slot, stream head before the append)`: once a
    /// later append of home's commits, the log's end is final for them, and home reads each participant's stream back
    /// above that head.
    pub(super) fn lost(&self) -> Vec<(ShardId, Version, Version)> {
        self.lost.iter().map(|(&(shard, slot), &after)| (shard, slot, after)).collect()
    }

    /// Records that `shard`'s stream, read back once its end was final, holds no ending of `slot`: the lost append did
    /// not land, and never will, so the ending is owed again. An ending that did land is recorded by
    /// [`SlotLedger::landed`] instead.
    pub(super) fn not_landed(&mut self, shard: ShardId, slot: Version) {
        if self.lost.remove(&(shard, slot)).is_some() && self.open.get(&slot).is_some_and(|open| !open.ended.contains(&shard)) {
            self.owe(Behalf::End { shard, slot });
        }
    }

    /// The installed end of `coordinator`'s epochs below `epoch` (O-M2, stage 1): home's `Place` that bumped them is in
    /// the log, so no later `Settle` of theirs lands, and each of their slots the log holds no `Settle` for is voided.
    pub(super) fn installed(&mut self, coordinator: ShardId, epoch: u64) {
        let voided: Vec<Version> = self.open.iter()
            .filter(|(_, open)| open.coordinator == coordinator && open.coordinator_epoch < epoch && open.end.is_none())
            .map(|(slot, _)| *slot).collect();
        for slot in voided {
            self.decide(slot, SlotEnd::Voided, &[]);
        }
    }

    /// The slots `coordinator` coordinates that the ledger has not decided: a fence reads their `Settle`s back first.
    pub(super) fn undecided_of(&self, coordinator: ShardId) -> Option<Version> {
        self.open.iter().find(|(_, open)| open.coordinator == coordinator && open.end.is_none()).map(|(slot, _)| *slot)
    }

    /// Whether every participant's `Slot` of `slot` is in the log (`Some(Ok)`), or one never will be, or the slot is
    /// decided void already (`Some(Err)`); `None` while a `Slot` is owed.
    pub(super) fn durable(&self, slot: Version) -> Option<Result<()>> {
        let Some(open) = self.open.get(&slot) else {
            return Some(Err(stale("The slot is not open")));
        };
        if open.failed || open.end == Some(SlotEnd::Voided) {
            return Some(Err(stale("A participant's Slot will never land")));
        }
        (open.slotted.len() == open.holds.len()).then_some(Ok(()))
    }

    /// The definite end of `slot` once it is decided; `None` while it is not.
    pub(super) fn end(&self, slot: Version) -> Option<SlotEnd> {
        self.open.get(&slot).and_then(|open| open.end).or_else(|| self.finished.get(&slot).copied())
    }

    /// The ledger a home resuming over a log rebuilds from `frames`, every `(version, stream, record)` of the
    /// cross-shard protocol the log holds, in version order: a slot whose `Settle` the log holds is decided by it, and,
    /// the reseat being its own installed end, every other open slot is voided. Every participant that has not ended
    /// its slot is owed its ending.
    pub(super) fn resumed(frames: &[(Version, ShardId, Record)]) -> Self {
        let mut ledger = Self::default();
        for (_, shard, record) in frames {
            match record {
                Record::Shard(ShardRecord::Slot { slot, transaction, coordinator, coordinator_epoch, hold }) => {
                    let open = ledger.open.entry(Version(*slot)).or_insert_with(|| OpenSlot {
                        transaction: *transaction, coordinator: *coordinator, coordinator_epoch: *coordinator_epoch,
                        holds: BTreeMap::new(), slotted: BTreeSet::new(), failed: false, end: None, shares: BTreeMap::new(),
                        ended: BTreeSet::new(),
                    });
                    open.holds.insert(*shard, hold.clone());
                    open.slotted.insert(*shard);
                }
                record => {
                    ledger.landed(*shard, record);
                }
            }
        }
        ledger.waiting.clear();
        let undecided: Vec<Version> = ledger.open.iter().filter(|(_, open)| open.end.is_none()).map(|(slot, _)| *slot).collect();
        for slot in undecided {
            ledger.decide(slot, SlotEnd::Voided, &[]);
        }
        let owed: Vec<Behalf> = ledger.open.iter()
            .flat_map(|(slot, open)| open.holds.keys().filter(|shard| !open.ended.contains(shard)).map(|&shard| Behalf::End { shard, slot: *slot }))
            .collect();
        for behalf in owed {
            ledger.owe(behalf);
        }
        ledger
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn holds(shards: &[u32]) -> BTreeMap<ShardId, Hold> {
        shards.iter().map(|&shard| (ShardId(shard), Hold::default())).collect()
    }

    fn settle(slot: u64, outcome: ShardOutcome, shares: Vec<Share>) -> Record {
        Record::Shard(ShardRecord::Settle { slot, transaction: [4; 32], outcome, shares })
    }

    fn slot_of(ledger: &SlotLedger, shard: u32, slot: u64) -> Record {
        ledger.record(Behalf::Slot { shard: ShardId(shard), slot: Version(slot) }).unwrap()
    }

    #[test]
    fn a_slot_owes_each_participant_its_slot_and_holds_them_until_their_endings_land() {
        let mut ledger = SlotLedger::default();
        assert!(ledger.open(Version(10), [4; 32], ShardId(1), 3, holds(&[1])).is_err(), "a lone coordinator is no cross-shard transaction");
        ledger.open(Version(10), [4; 32], ShardId(1), 3, holds(&[0, 1])).unwrap();
        assert_eq!(ledger.take_waiting(), vec![
            Behalf::Slot { shard: ShardId(0), slot: Version(10) }, Behalf::Slot { shard: ShardId(1), slot: Version(10) },
        ]);
        assert!(ledger.holds(ShardId(0)) && ledger.holds(ShardId(1)) && !ledger.holds(ShardId(2)));
        assert!(ledger.open_through(ShardId(0), Version(10)) && !ledger.open_through(ShardId(0), Version(9)));
        assert_eq!(ledger.durable(Version(10)), None);

        let committed = settle(10, ShardOutcome::Committed, vec![Share { shard: ShardId(0), payload: vec![9] }]);
        assert_eq!(ledger.admit(ShardId(1), 3, Version(11), &committed).unwrap_err().code, super::super::SHARD_STALE,
            "a committed Settle waits for every Slot");
        for shard in [0, 1] {
            let record = slot_of(&ledger, shard, 10);
            ledger.landed(ShardId(shard), &record);
        }
        assert_eq!(ledger.durable(Version(10)), Some(Ok(())));
        assert!(ledger.admit(ShardId(2), 3, Version(11), &committed).is_err(), "only the coordinator settles");
        assert!(ledger.admit(ShardId(1), 2, Version(11), &committed).is_err(), "under the epoch its Slots name");
        assert!(ledger.admit(ShardId(1), 3, Version(12), &committed).is_err(), "at the version after the slot");
        let foreign = settle(10, ShardOutcome::Committed, vec![Share { shard: ShardId(5), payload: vec![9] }]);
        assert!(ledger.admit(ShardId(1), 3, Version(11), &foreign).is_err(), "shares for participants only");
        ledger.admit(ShardId(1), 3, Version(11), &committed).unwrap();
        assert!(ledger.admit(ShardId(1), 3, Version(5), &Record::Shard(ShardRecord::Void { slot: 10 })).is_err(), "no writer voids");

        ledger.landed(ShardId(1), &committed);
        assert_eq!(ledger.end(Version(10)), Some(SlotEnd::Committed));
        assert!(ledger.admit(ShardId(1), 3, Version(11), &committed).is_err(), "a slot settles once");
        let owed = ledger.take_waiting();
        assert_eq!(owed.len(), 2);
        let apply = ledger.record(Behalf::End { shard: ShardId(0), slot: Version(10) }).unwrap();
        assert_eq!(apply, Record::Shard(ShardRecord::Apply { slot: 10, share: vec![9] }));
        let void = ledger.record(Behalf::End { shard: ShardId(1), slot: Version(10) }).unwrap();
        assert_eq!(void, Record::Shard(ShardRecord::Void { slot: 10 }), "a participant with no share voids its slot");
        assert!(ledger.landed(ShardId(0), &apply));
        assert!(!ledger.holds(ShardId(0)) && ledger.holds(ShardId(1)));
        ledger.landed(ShardId(1), &void);
        assert!(!ledger.holds(ShardId(1)) && !ledger.open_through(ShardId(1), Version(10)));
        assert_eq!(ledger.end(Version(10)), Some(SlotEnd::Committed), "the end outlives the slot");
    }

    #[test]
    fn endings_land_in_slot_order_on_each_participant() {
        let mut ledger = SlotLedger::default();
        ledger.open(Version(10), [4; 32], ShardId(1), 1, holds(&[0, 1])).unwrap();
        ledger.open(Version(20), [5; 32], ShardId(2), 1, holds(&[0, 2])).unwrap();
        ledger.landed(ShardId(2), &Record::Shard(ShardRecord::Settle { slot: 20, transaction: [5; 32], outcome: ShardOutcome::Refused, shares: Vec::new() }));
        assert!(!ledger.may_end(ShardId(0), Version(20)), "slot 10 has not ended on shard 0");
        assert!(ledger.may_end(ShardId(2), Version(20)));
        assert!(!ledger.may_end(ShardId(0), Version(10)), "slot 10 is undecided");
        ledger.landed(ShardId(1), &settle(10, ShardOutcome::Refused, Vec::new()));
        ledger.landed(ShardId(0), &Record::Shard(ShardRecord::Void { slot: 10 }));
        assert!(ledger.may_end(ShardId(0), Version(20)));
    }

    /// O-M2: the installed end decides. A fence voids the fenced epoch's undecided slots and leaves a settled one
    /// settled; a reseat voids every slot whose `Settle` its log does not hold.
    #[test]
    fn the_installed_end_decides_a_slot_its_settle_did_not() {
        let mut ledger = SlotLedger::default();
        ledger.open(Version(10), [4; 32], ShardId(1), 3, holds(&[0, 1])).unwrap();
        ledger.open(Version(20), [5; 32], ShardId(1), 3, holds(&[1, 2])).unwrap();
        ledger.open(Version(30), [6; 32], ShardId(2), 1, holds(&[1, 2])).unwrap();
        ledger.landed(ShardId(1), &settle(20, ShardOutcome::Committed, Vec::new()));
        assert_eq!(ledger.undecided_of(ShardId(1)), Some(Version(10)));
        ledger.installed(ShardId(1), 4);
        assert_eq!(ledger.end(Version(10)), Some(SlotEnd::Voided));
        assert_eq!(ledger.end(Version(20)), Some(SlotEnd::Committed), "a Settle before the fence commits");
        assert_eq!(ledger.end(Version(30)), None, "another coordinator's slot is not its fence's");
        assert!(ledger.durable(Version(10)).unwrap().is_err());

        let slot = |shard: u32, slot: u64, coordinator: u32| (Version(slot), ShardId(shard), Record::Shard(ShardRecord::Slot {
            slot, transaction: [slot as u8; 32], coordinator: ShardId(coordinator), coordinator_epoch: 1, hold: Hold::default(),
        }));
        let frames = vec![
            slot(0, 10, 1), slot(1, 10, 1),
            slot(1, 20, 2), slot(2, 20, 2),
            (Version(21), ShardId(2), Record::Shard(ShardRecord::Settle {
                slot: 20, transaction: [20; 32], outcome: ShardOutcome::Committed, shares: vec![Share { shard: ShardId(1), payload: vec![7] }],
            })),
            (Version(25), ShardId(2), Record::Shard(ShardRecord::Void { slot: 20 })),
        ];
        let mut resumed = SlotLedger::resumed(&frames);
        assert_eq!(resumed.end(Version(10)), Some(SlotEnd::Voided), "no Settle in the log: the reseat voids it");
        assert_eq!(resumed.end(Version(20)), Some(SlotEnd::Committed));
        let mut owed = resumed.take_waiting();
        owed.sort_by_key(|behalf| match behalf { Behalf::End { shard, slot } | Behalf::Slot { shard, slot } => (*slot, *shard) });
        assert_eq!(owed, vec![
            Behalf::End { shard: ShardId(0), slot: Version(10) }, Behalf::End { shard: ShardId(1), slot: Version(10) },
            Behalf::End { shard: ShardId(1), slot: Version(20) },
        ], "shard 2 ended slot 20 already");
        assert_eq!(resumed.record(Behalf::End { shard: ShardId(1), slot: Version(20) }).unwrap(),
            Record::Shard(ShardRecord::Apply { slot: 20, share: vec![7] }));
    }

    #[test]
    fn a_refused_slot_fails_its_transaction_and_a_refused_ending_is_owed_again() {
        let mut ledger = SlotLedger::default();
        ledger.open(Version(10), [4; 32], ShardId(1), 1, holds(&[0, 1])).unwrap();
        ledger.take_waiting();
        let slot = slot_of(&ledger, 0, 10);
        assert!(!ledger.refused(ShardId(0), &slot, None));
        assert!(ledger.durable(Version(10)).unwrap().is_err());
        ledger.landed(ShardId(1), &settle(10, ShardOutcome::Refused, Vec::new()));
        ledger.take_waiting();
        let void = Record::Shard(ShardRecord::Void { slot: 10 });
        assert!(!ledger.refused(ShardId(0), &void, Some(Version(12))));
        assert!(ledger.take_waiting().is_empty(), "a lost ending may have landed");
        assert_eq!(ledger.lost(), vec![(ShardId(0), Version(10), Version(12))]);
        for _ in 0..IMMEDIATE_RETRIES {
            assert!(ledger.refused(ShardId(0), &void, None), "a refused ending is retried at once");
            assert_eq!(ledger.take_waiting(), vec![Behalf::End { shard: ShardId(0), slot: Version(10) }]);
        }
        assert!(!ledger.refused(ShardId(0), &void, None), "a refusal that keeps recurring waits for the next landing");
        assert_eq!(ledger.take_waiting(), vec![Behalf::End { shard: ShardId(0), slot: Version(10) }], "it stays owed");
    }

    /// A lost ending is decided by reading its participant's stream back once the log's end is final: one that landed
    /// ends the slot there, one that did not is owed again, and neither is appended twice.
    #[test]
    fn a_lost_ending_is_owed_again_only_once_the_stream_shows_it_did_not_land() {
        let mut ledger = SlotLedger::default();
        ledger.open(Version(10), [4; 32], ShardId(1), 1, holds(&[0, 1])).unwrap();
        ledger.landed(ShardId(1), &settle(10, ShardOutcome::Refused, Vec::new()));
        ledger.take_waiting();
        let void = Record::Shard(ShardRecord::Void { slot: 10 });
        ledger.refused(ShardId(0), &void, Some(Version(10)));
        ledger.refused(ShardId(1), &void, Some(Version(11)));
        assert!(ledger.holds(ShardId(0)) && ledger.holds(ShardId(1)), "a lost ending holds its participant");

        ledger.landed(ShardId(0), &void);
        ledger.not_landed(ShardId(0), Version(10));
        assert!(ledger.take_waiting().is_empty(), "the stream held it: it is not appended again");
        ledger.not_landed(ShardId(1), Version(10));
        assert_eq!(ledger.take_waiting(), vec![Behalf::End { shard: ShardId(1), slot: Version(10) }]);
        assert!(ledger.lost().is_empty());
    }
}
