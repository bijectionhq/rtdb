//! Home's ledger of the cross-shard transactions in flight (SHARD-v2 §4, X1 to X10), a passive object home's Monitor
//! holds under its lock. It replaces SHARD-v1's Slot / Settle / Apply / Void ledger.
//!
//! Notation: coordinator C, participant p, and `v`, the transaction's version, granted to C as `(v, v + 1)`.
//!
//! - **Hold (X1).** Opening the transaction sends each predicted participant a hold, which the participant
//!   acknowledges before the sequencer grants it anything above `v`. Only the coordinator holds from the opening; every
//!   other participant is a holder with reserved slots, home's own and one whose stream lies in home's log included, and
//!   acknowledges by its durable `Held` alone (R87 X.19, X.37.3). C appends its `Xact` only once every participant has
//!   acknowledged, and so answered its `v - 1` read on a durable prefix (X2).
//! - **`Xact` (X3).** C appends `Xact{v, T, outcome, writes}` at `v + 1`, covering both versions of its grant. The
//!   record becoming durable is the commit point, and the one record of the decision: a refusal is a `Refuse`
//!   [`XactOutcome`], not an absence. Committed or refused, it is also C's own copy.
//! - **Copy (X4).** From the decision, or from the installed end (X7), home owes each other participant its copy: its
//!   share of a `Commit`, a `Refuse` copy, or a `Void` copy when `v` is voided, at its reserved terminal slot (X4″). Only a
//!   holder whose `Held` a fence since released takes the successor epoch's first granted version (X.4); a holder with no
//!   slots under its live epoch is corrupt (X.37.3). A participant takes no version above an open transaction until its
//!   copy lands ([`XactLedger::holds`]): the conservative form of X4 and X5.
//! - **Installed end (X7).** The outcome is decided only by durability or by the coordinator's installed end, never by
//!   a timeout: an `Xact` at or below the installed end commits; every other open transaction of the fenced epoch is
//!   voided. A reseated home is its own installed end: every grant of the old home is refused (V9), so a transaction
//!   whose `Xact` its log does not hold is voided.
//!
//! The Mark (SHARD-v2 §3) lists each predicted participant at `v`: [`XactLedger::owed_entries`] is the one function it
//! asks, and [`XactLedger::resumed`] takes the participants the Marks of a reseated home's log name for a transaction no
//! record of that log names. Such a transaction is left undecided: its coordinator's own stream may hold its `Xact`, which
//! the reseated home reads through the coordinator's installed end ([`XactLedger::installed`], X6, X7).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::{Record, shard::{CopyKind, MarkGrant, ScopedErase, Share, ShareKind, ShardId, ShardRecord, XactOutcome}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version};

use crate::stale;

// X.19: the take reserves every holder's slots; Held writes, terminals and trim protection are live with it.
pub(super) mod take;

// X.19 connects recovered holds to seat registration, the read gate and retention.
#[allow(dead_code)]
pub(super) mod held;

// X.19 supplies the authenticated read from the placement lineage selected for the decision slot.
#[allow(dead_code)]
pub(super) mod evidence;

// X.19 selects the physical evidence source before opening the decision slot.
#[allow(dead_code)]
pub(super) mod lineage;

// X.19 uses the fenced recovery plan once the complete V9′ round supplies reports.
#[allow(dead_code)]
pub(super) mod resume_void;

// X.16 activates this first-open check in the same commit as the strict kind reader and writer.
#[allow(dead_code)]
pub(super) mod cutover;

// R90 connects the provisional retention pin to owner-side Held admission and recovery.
#[allow(dead_code)]
pub(super) mod history_hold;

/// How many ended transactions the ledger remembers the end of, for a coordinator that asks after its participants ended.
const REMEMBERED: usize = 4096;

/// How many times in a row an ending home's own check refused is retried at once, before it waits for the next landing,
/// release or grant: a refusal that keeps recurring must not spin the leader.
const IMMEDIATE_RETRIES: u32 = 4;

/// The definite end of a cross-shard transaction (SHARD-v2 §4 X7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum XactEnd {
    /// Its coordinator's committed `Xact` is durable: every participant copies its share.
    Commit,
    /// Its coordinator's `Xact` is a `Refuse`: every participant writes a `Refuse` copy.
    Refuse,
    /// The coordinator failed before its `Xact` was durable: every participant writes a `Void` copy.
    Void,
}

/// A copy home owes a participant's stream (X4): the participant's writer appends it, from home's mail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Owed {
    pub(crate) shard: ShardId,
    pub(crate) v: Version,
}

/// Home still lacks terminal evidence for this holder.
/// The entry can come from the live ledger or from an owed Mark on resume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HolderDebt {
    pub(crate) coordinator: ShardId,
    pub(crate) holder: ShardId,
    pub(crate) v: Version,
}

/// The participants the Marks of a log (SHARD-v2 §3) name for a transaction whose coordinator's `Xact` the log does not
/// hold: each entry of a Mark with `owed` set names a participant at `v`, and its coordinator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Predicted {
    pub(crate) coordinator: ShardId,
    pub(crate) participants: BTreeSet<ShardId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OpenXact {
    transaction: [u8; 32],
    coordinator: ShardId,
    coordinator_epoch: u64,
    /// The predicted participants, the coordinator one.
    participants: BTreeSet<ShardId>,
    /// The participants that acknowledged the hold (X1).
    acked: BTreeSet<ShardId>,
    /// Unacknowledged holders barred by a durable FenceIntent (R87 Z5).
    dead: BTreeSet<ShardId>,
    end: Option<XactEnd>,
    /// Each participant's share of a committed transaction, empty where it writes nothing.
    writes: BTreeMap<ShardId, Share>,
    /// The participants whose copy is durable; the coordinator's is its `Xact`.
    copied: BTreeSet<ShardId>,
    /// Original slots learned from the take, the decision or a holder's registration.
    holder_slots: BTreeMap<ShardId, take::HolderSlots>,
    /// R87 X.19: each holder's reserved, timed slots as the take granted them, under the holder's seat epoch then.
    timed: BTreeMap<ShardId, take::TimedHolderSlots>,
    /// R87 X.19, X1-D: the holders whose `Held` is durable on their own stream. A reserved holder acknowledges only by it.
    held: BTreeSet<ShardId>,
    /// R87 X.37.2: the holders a resumed home's V9′ round released: their coordinator listed them, and their own answer listed
    /// no durable `Held`. Their slots are holes, the coordinator is answered hold-dead, and they owe nothing for the decision.
    released: BTreeSet<ShardId>,
    /// The erase by unit a scoped grant opened it for (SHARD-v2 §5.1 K5): its `Xact` carries exactly this scope.
    scope: Option<ScopedErase>,
    global: bool,
}

/// A scoped erase's `Xact` as it landed (SHARD-v2 §5.1 K7): its end and, committed, every participant's share and its scope,
/// from which home writes the erase's one ledger entry. Kept until the masking mark passes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScopedLanded {
    pub(crate) end: XactEnd,
    pub(crate) writes: Vec<Share>,
    pub(crate) scope: Option<ScopedErase>,
}

/// The cross-shard transactions open on home, and the copies home owes their participants.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct XactLedger {
    open: BTreeMap<Version, OpenXact>,
    waiting: Vec<Owed>,
    /// R87 X.19: the `Held` frames home owes reserved holders at their hold slots, in the order of the take.
    held_due: Vec<Owed>,
    /// The ends of transactions every participant copied, newest last.
    finished: BTreeMap<Version, XactEnd>,
    /// The copies whose append's outcome home lost, each with its participant's stream head before that append: home
    /// reads the stream back once a later append of its own made the log's end final ([`XactLedger::lost`]).
    lost: BTreeMap<(ShardId, Version), Version>,
    /// How many times in a row home's check refused each owed copy.
    refusals: BTreeMap<(ShardId, Version), u32>,
    /// The scoped erases' `Xact`s that landed or were voided and whose ledger entries the masking mark has not passed (SHARD-v2
    /// §5.1 K7, K8), by version.
    scoped: BTreeMap<Version, ScopedLanded>,
}

impl XactLedger {
    /// Opens the transaction at `v`, coordinated by `coordinator` under `coordinator_epoch`, holding each participant
    /// until it acknowledges. Only the coordinator holds from the opening (R87 X.37.3): every other participant, an owner
    /// whose stream lies in home's log included, is a holder that acknowledges by its durable `Held` alone.
    pub(crate) fn open(
        &mut self, v: Version, transaction: [u8; 32], coordinator: ShardId, coordinator_epoch: u64,
        participants: BTreeSet<ShardId>,
    ) -> Result<()> {
        if !participants.contains(&coordinator) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A framed transaction names its coordinator"));
        }
        self.open_predicted(v, transaction, coordinator, coordinator_epoch, participants)
    }

    fn open_predicted(
        &mut self, v: Version, transaction: [u8; 32], coordinator: ShardId, coordinator_epoch: u64,
        participants: BTreeSet<ShardId>,
    ) -> Result<()> {
        if self.open.contains_key(&v) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A cross-shard transaction opens once"));
        }
        let acked = BTreeSet::from([coordinator]);
        self.open.insert(v, OpenXact {
            transaction, coordinator, coordinator_epoch, participants, acked, end: None, writes: BTreeMap::new(), copied: BTreeSet::new(),
            scope: None, global: false, dead: BTreeSet::new(), holder_slots: BTreeMap::new(), timed: BTreeMap::new(), held: BTreeSet::new(), released: BTreeSet::new(),
        });
        Ok(())
    }

    /// R87 X.19, X1-S: records the slots the take reserved for each holder of the transaction at `v`, and owes each its
    /// `Held` at its hold slot. Every holder named is a participant other than the coordinator, and the slots bracket the
    /// decision `(v, v + 1)`.
    pub(crate) fn reserve(&mut self, v: Version, holders: &BTreeMap<ShardId, take::TimedHolderSlots>) -> Result<()> {
        let open = self.open.get_mut(&v).ok_or_else(|| Anomaly::from_code(
            rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Holder slots are reserved for an open transaction"))?;
        for (&holder, slots) in holders {
            let versions = slots.versions;
            if holder == open.coordinator || !open.participants.contains(&holder) || versions.held_at >= v
                || v.0.checked_add(1).is_none_or(|decision| versions.terminal_at.0 <= decision)
                || slots.held_time > slots.terminal_time
            {
                return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                    "A reserved holder is a participant other than the coordinator, with timed slots around the decision"));
            }
            open.timed.insert(holder, *slots);
            open.holder_slots.insert(holder, versions);
            open.acked.remove(&holder);
        }
        for &holder in holders.keys() {
            self.held_due.push(Owed { shard: holder, v });
        }
        Ok(())
    }

    /// The reserved slots of `holder` in the transaction at `v`, as the take granted them.
    pub(crate) fn reserved(&self, v: Version, holder: ShardId) -> Option<take::TimedHolderSlots> {
        self.open.get(&v).and_then(|open| open.timed.get(&holder)).copied()
    }

    /// Whether `holder`'s `Held` of the transaction at `v` is durable.
    pub(crate) fn is_held(&self, v: Version, holder: ShardId) -> bool {
        self.open.get(&v).is_some_and(|open| open.held.contains(&holder))
    }

    /// The `Held` frames owed, taken out of the ledger: home mails those that are due and hands the rest back
    /// ([`Self::owe_held`]).
    pub(crate) fn take_held_due(&mut self) -> Vec<Owed> { std::mem::take(&mut self.held_due) }

    /// Owes `owed`'s `Held` again, unless it is durable or the transaction closed.
    pub(crate) fn owe_held(&mut self, owed: Owed) {
        if self.open.get(&owed.v).is_some_and(|open| open.timed.contains_key(&owed.shard) && !open.held.contains(&owed.shard))
            && !self.held_due.contains(&owed)
        {
            self.held_due.push(owed);
        }
    }

    /// R87 X.19, X1-D: the `Held` `owed.shard` appends at its hold slot, sealed at the slot's granted time, while its seat is
    /// the one the take reserved under. `None` once the `Held` is durable, or once a fence released the slot: a successor
    /// epoch never writes an old epoch's `Held`.
    pub(crate) fn held_frame(&self, owed: Owed, holder_epoch: u64) -> Option<(Version, rtdb_value::timestamp::Timestamp, Record)> {
        let open = self.open.get(&owed.v)?;
        let slots = open.timed.get(&owed.shard).filter(|slots| slots.seat_epoch == holder_epoch)?;
        if open.held.contains(&owed.shard) {
            return None;
        }
        Some((slots.versions.held_at, slots.held_time, Record::Shard(ShardRecord::Held {
            v: owed.v.0, coordinator: open.coordinator, coordinator_epoch: open.coordinator_epoch, transaction: open.transaction,
            terminal_at: slots.versions.terminal_at.0, terminal_time: slots.terminal_time, hold: None,
        })))
    }

    /// R87 X.19, X4″, XT-TIME: where `owed.shard`'s terminal of `v` lands. `Some` with its reserved slot and that slot's time
    /// while the holder's seat keeps the epoch the take reserved under (X.25.2); `None` where the holder holds no reserved
    /// slot, or a fence released it, so its terminal takes the seat's first granted version (X.4).
    pub(crate) fn terminal_slot(&self, owed: Owed, holder_epoch: u64) -> Option<(Version, rtdb_value::timestamp::Timestamp)> {
        let slots = self.open.get(&owed.v)?.timed.get(&owed.shard)?;
        (slots.seat_epoch == holder_epoch).then_some((slots.versions.terminal_at, slots.terminal_time))
    }

    /// R87 X.19, SL′, X.25.2: `record`, owed to `holder` at its reserved slot `at` under the seat epoch `epoch`, which is still
    /// the holder's current one, was refused or read back as not landed. The slot stays the holder's: the `Held` or terminal
    /// is owed again at the same address and time, never at a fresh version, and the caller keeps `at` outstanding until it is
    /// durable. Returns `None` where `at` is no such slot (its version is released), and otherwise whether to retry at once:
    /// a refused `Held` counts toward [`IMMEDIATE_RETRIES`] as a refused copy does ([`Self::refused`]), which owes and counts
    /// a terminal itself.
    pub(crate) fn reslot(&mut self, holder: ShardId, epoch: u64, at: Version, record: &Record) -> Option<bool> {
        let Record::Shard(record) = record else { return None };
        let (v, held) = match record {
            ShardRecord::Held { v, .. } => (Version(*v), true),
            ShardRecord::Copy { v, .. } => (Version(*v), false),
            _ => return None,
        };
        let slots = self.open.get(&v).and_then(|open| open.timed.get(&holder)).copied()
            .filter(|slots| slots.seat_epoch == epoch)?;
        if !held {
            return (slots.versions.terminal_at == at).then_some(false);
        }
        if slots.versions.held_at != at || self.is_held(v, holder) {
            return None;
        }
        self.owe_held(Owed { shard: holder, v });
        Some(self.retry_at_once(holder, v))
    }

    /// R87 X.19, X1-S: a reserved holder whose `Held` never became durable owes no terminal once the transaction is decided
    /// `Refuse` or `Void` and its slots were released (a fence, or home's own release): it is settled with nothing written.
    /// A committed transaction never reaches here, since its every holder acknowledged by a durable `Held`.
    pub(crate) fn discharge_unheld(&mut self, owed: Owed) -> bool {
        let Some(open) = self.open.get_mut(&owed.v) else { return false };
        if !matches!(open.end, Some(XactEnd::Refuse | XactEnd::Void)) || !open.timed.contains_key(&owed.shard)
            || open.held.contains(&owed.shard)
        {
            return false;
        }
        open.copied.insert(owed.shard);
        self.waiting.retain(|waiting| *waiting != owed);
        self.close(owed.v);
        true
    }

    /// R87 X.37.2, X.37.5: folds `holder`'s V9′ answer into a resumed ledger: `hold`, its one unresolved durable `Held`, listed
    /// after its in-flight settlement, written under the seat epoch `held_epoch` and sealed at `held_time` (the frame header's
    /// committed time). The transaction re-enters held and acknowledged at the `Held`'s own slots (M4b). While the holder's
    /// seat `seat_epoch` is still the one the `Held` was written under, its slots stay outstanding (T1): answers the terminal
    /// slot, which the caller keeps outstanding so the terminal lands there (X4″). A fence since released them: `None`, and the
    /// terminal takes the successor's first granted version (X.4).
    ///
    /// A `Held` that disagrees with what the ledger already knows of the transaction is refused: another coordinator or other
    /// slots are `LOG_CORRUPTED`, another transaction digest is `xact-digest-mismatch`.
    pub(crate) fn relearn_held(
        &mut self, holder: ShardId, hold: &held::UnsettledHold, held_epoch: u64, held_time: rtdb_value::timestamp::Timestamp,
        seat_epoch: Option<u64>,
    ) -> Result<Option<Version>> {
        let corrupted = |message: &str| Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, message.to_owned())
            .with_context("shard", holder.0.into()).with_context("version", hold.v.0.into());
        if holder == hold.coordinator || held_time > hold.terminal_time {
            return Err(corrupted("A relearned Held names another coordinator and is timed no later than its terminal"));
        }
        let open = self.open.entry(hold.v).or_insert_with(|| OpenXact {
            transaction: hold.transaction, coordinator: hold.coordinator, coordinator_epoch: hold.coordinator_epoch,
            participants: BTreeSet::from([hold.coordinator]), acked: BTreeSet::from([hold.coordinator]), end: None,
            writes: BTreeMap::new(), copied: BTreeSet::new(), scope: None, global: false, dead: BTreeSet::new(),
            holder_slots: BTreeMap::new(), timed: BTreeMap::new(), held: BTreeSet::new(), released: BTreeSet::new(),
        });
        if open.coordinator != hold.coordinator {
            return Err(corrupted("A relearned Held names another coordinator than the transaction's"));
        }
        if open.transaction != [0; 32] && open.transaction != hold.transaction {
            return Err(Anomaly::from_code(crate::errors::XACT_DIGEST_MISMATCH,
                "A relearned Held names another transaction digest than the ledger's")
                .with_context("shard", holder.0.into()).with_context("version", hold.v.0.into()));
        }
        if open.holder_slots.get(&holder).is_some_and(|slots| *slots != hold.slots) {
            return Err(corrupted("A relearned Held disagrees with the slots the ledger holds for it"));
        }
        open.transaction = hold.transaction;
        open.coordinator_epoch = hold.coordinator_epoch;
        open.participants.insert(holder);
        open.holder_slots.insert(holder, hold.slots);
        open.held.insert(holder);
        if !open.dead.contains(&holder) {
            open.acked.insert(holder);
        }
        let relearned = if seat_epoch == Some(held_epoch) {
            open.timed.insert(holder, take::TimedHolderSlots {
                seat_epoch: held_epoch, versions: hold.slots, held_time, terminal_time: hold.terminal_time,
            });
            Some(hold.slots.terminal_at)
        } else {
            open.timed.remove(&holder);
            None
        };
        self.held_due.retain(|owed| *owed != Owed { shard: holder, v: hold.v });
        Ok(relearned)
    }

    /// R87 X.37.2, X.37.5: folds the coordinators' V9′ answers once every holder answered, before home grants anything. `listed`
    /// maps each coordinator that answered to its undecided grants, `(v, each holder's reserved slots)`.
    /// - A listed holder whose own answer listed `Held(v)` must agree on its slots, or the round is `LOG_CORRUPTED`.
    /// - A listed holder that listed no `Held(v)` has its slots released by its own answer (T1, M4c): they are holes, it owes
    ///   nothing, and the coordinator is answered hold-dead ([`Self::ready`]), so it refuses.
    /// - A transaction whose coordinator answered without listing it, and that no holder reported a `Held` of, is discharged
    ///   never-held (XD, X.21.2): it ends `Void`, and nothing is owed for it.
    ///
    /// Answers the discharged versions.
    pub(crate) fn fold_round(&mut self, listed: &BTreeMap<ShardId, Vec<crate::UndecidedGrant>>) -> Result<Vec<Version>> {
        let corrupted = |shard: ShardId, v: Version, message: &str| Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, message.to_owned())
            .with_context("shard", shard.0.into()).with_context("version", v.0.into());
        let mut named = BTreeSet::new();
        for (&coordinator, grants) in listed {
            for grant in grants {
                named.insert(grant.v);
                let open = self.open.entry(grant.v).or_insert_with(|| OpenXact {
                    transaction: [0; 32], coordinator, coordinator_epoch: 0, participants: BTreeSet::from([coordinator]),
                    acked: BTreeSet::from([coordinator]), end: None, writes: BTreeMap::new(), copied: BTreeSet::new(), scope: None,
                    global: false, dead: BTreeSet::new(), holder_slots: BTreeMap::new(), timed: BTreeMap::new(), held: BTreeSet::new(),
                    released: BTreeSet::new(),
                });
                if open.coordinator != coordinator {
                    return Err(corrupted(coordinator, grant.v, "A coordinator lists an undecided grant another coordinator holds"));
                }
                if open.end.is_some() {
                    continue;
                }
                for (&holder, slots) in &grant.holders {
                    if holder == coordinator {
                        return Err(corrupted(coordinator, grant.v, "A coordinator lists itself as a holder of its own grant"));
                    }
                    open.participants.insert(holder);
                    if open.held.contains(&holder) {
                        if open.holder_slots.get(&holder) != Some(slots) {
                            return Err(corrupted(holder, grant.v, "A holder's Held and its coordinator disagree on its slots"));
                        }
                        continue;
                    }
                    open.timed.remove(&holder);
                    open.holder_slots.remove(&holder);
                    open.acked.remove(&holder);
                    open.dead.insert(holder);
                    open.released.insert(holder);
                }
            }
        }
        let never_held: Vec<Version> = self.open.iter().filter(|(v, open)| {
            open.end.is_none() && open.scope.is_none() && open.held.is_empty() && listed.contains_key(&open.coordinator)
                && !named.contains(*v)
        }).map(|(v, _)| *v).collect();
        for v in &never_held {
            self.open.remove(v);
            self.held_due.retain(|owed| owed.v != *v);
            self.waiting.retain(|owed| owed.v != *v);
            self.finished.insert(*v, XactEnd::Void);
        }
        // R87 X.37.3, T1: every owner answered, so a holder of an open transaction that listed no `Held` of it and holds no
        // slots never held it, or its terminal already landed: it is released and owes nothing, and an undecided
        // transaction's coordinator is answered hold-dead. After the round no holder is slotless under a live epoch.
        let mut settled = Vec::new();
        for (&v, open) in &mut self.open {
            let coordinator = open.coordinator;
            let unheld: Vec<ShardId> = open.participants.iter().copied().filter(|shard| *shard != coordinator
                && !open.held.contains(shard) && !open.timed.contains_key(shard) && !open.released.contains(shard)
                && !open.copied.contains(shard)).collect();
            for holder in unheld {
                open.holder_slots.remove(&holder);
                open.released.insert(holder);
                if open.end.is_none() {
                    open.acked.remove(&holder);
                    open.dead.insert(holder);
                } else {
                    open.copied.insert(holder);
                    settled.push(Owed { shard: holder, v });
                }
            }
        }
        for owed in &settled {
            self.waiting.retain(|waiting| waiting != owed);
            self.close(owed.v);
        }
        while self.finished.len() > REMEMBERED {
            self.finished.pop_first();
        }
        Ok(never_held)
    }

    pub(crate) fn mark_global(&mut self, v: Version) {
        self.open.get_mut(&v).expect("a global plan opened its Xact").global = true;
    }

    pub(crate) fn global_participants(&self, v: Version) -> Option<&BTreeSet<ShardId>> {
        self.open.get(&v).filter(|open| open.global).map(|open| &open.participants)
    }

    /// The first global version whose copy still belongs to this owner.
    pub(crate) fn awaiting_global(&self, shard: ShardId) -> Option<Version> {
        self.open.iter().find_map(|(&v, open)| {
            (open.global && open.participants.contains(&shard) && !open.copied.contains(&shard)).then_some(v)
        })
    }

    pub(crate) fn undecided_through(&self, bound: Version) -> bool {
        self.open.range(..=bound).any(|(_, open)| open.end.is_none())
    }

    /// The participants predicted for the transaction at `v`, the coordinator one (SHARD-v2 §3). `None` once every
    /// participant copied it.
    pub(crate) fn predicted_participants(&self, v: Version) -> Option<BTreeSet<ShardId>> {
        self.open.get(&v).map(|open| open.participants.clone())
    }

    /// What a Mark (SHARD-v2 §3) lists of the open transactions: each predicted participant other than the coordinator
    /// whose copy has not landed, at the transaction's version `v` and naming the coordinator, so a participant that is
    /// idle otherwise cannot look complete before its copy lands, and a reseated home learns the transaction from the
    /// Mark. A full Mark (`all`) lists every open transaction; a delta lists those not in `listed` yet.
    pub(crate) fn owed_entries(&self, listed: &BTreeSet<Version>, all: bool) -> Vec<(Version, MarkGrant)> {
        self.unsettled_holders().filter(|debt| all || !listed.contains(&debt.v))
            .map(|debt| (debt.v, MarkGrant { shard: debt.holder, version: debt.v.0, owed: Some(debt.coordinator) }))
            .collect()
    }

    /// R87 X.36: the highest cut a Mark may certify, `None` where no holder's terminal is outstanding. Every holder of an open
    /// transaction whose terminal has not landed caps it one below its reserved terminal slot, a live holder as much as a fenced
    /// one. Two holders cap it below the transaction's own `v` instead, below any slot they could hold:
    /// - home (CR6′, rebound by X.36): its copy may carry the tenancy leaf home folds at `v`, so no certified cut reaches `v`
    ///   before the leaf is in home's trail;
    /// - a holder whose slots home has not learned (a resumed home before its V9′ round).
    ///
    /// An undone or condemned transaction leaves the open set once its cut is fixed ([`Self::undo_by_cut`]), and its released
    /// slots stop capping.
    pub(crate) fn certifiable_through(&self) -> Option<Version> {
        self.unsettled_holders().map(|debt| {
            let slots = self.open.get(&debt.v).and_then(|open| open.holder_slots.get(&debt.holder))
                .filter(|_| debt.holder != ShardId::HOME);
            match slots {
                Some(slots) => Version(slots.terminal_at.0.saturating_sub(1)),
                None => Version(debt.v.0.saturating_sub(1)),
            }
        }).min()
    }

    pub(crate) fn unsettled_holders(&self) -> impl Iterator<Item = HolderDebt> + '_ {
        self.open.iter().flat_map(|(&v, open)| {
            open.participants.iter()
                .filter(move |participant| **participant != open.coordinator && !open.copied.contains(participant))
                .map(move |&holder| HolderDebt { coordinator: open.coordinator, holder, v })
        })
    }

    /// A fork needs every non-undone Held strictly before the chosen root frontier settled.
    pub(crate) fn fork_blocker(
        &self, cut: Version, undone: &[rtdb_history::mark_fold::UndoneLeaf],
    ) -> Option<ShardId> {
        self.open.iter().filter(|(v, _)| !undone.iter().any(|interval| interval.holds(v.0)))
            .find_map(|(_, open)| open.holder_slots.iter().find_map(|(&holder, slots)| {
                (slots.held_at < cut && !open.copied.contains(&holder)).then_some(holder)
            }))
    }

    /// Whether a Mark lists `shard` as a predicted participant of an open transaction: it is no coordinator of it and
    /// its copy has not landed ([`Self::owed_entries`]).
    pub(crate) fn lists_owed(&self, shard: ShardId) -> bool {
        self.open.values().any(|open| open.coordinator != shard && open.participants.contains(&shard) && !open.copied.contains(&shard))
    }

    /// The version of the oldest transaction `coordinator` coordinates whose copies are not all durable (SHARD-v2 §4 X9):
    /// its `Xact` is at `v + 1` of the coordinator's own stream, and the coordinator's trim keeps it. A transaction closes
    /// once every participant copied it, so a participant whose copy is durable, or whose root covers `v`, no longer holds
    /// it. `None` where nothing it coordinates is open.
    ///
    /// Liveness: the floor advances within one failover time, a detection interval ([`Home::await_stalled`]) plus the
    /// successor's start, once a silent shard's seat is reassigned. The decision is home's (X7: the installed end of a dead
    /// coordinator, read at its fence, [`XactLedger::installed`]); the copy is owed to the successor, which home grants
    /// nothing until it landed ([`XactLedger::holds`], X6 before it serves); and the landing closes the transaction.
    #[cfg(test)]
    pub(crate) fn open_floor(&self, coordinator: ShardId) -> Option<Version> {
        self.open.iter().find(|(_, open)| open.coordinator == coordinator).map(|(v, _)| *v)
    }

    /// Who an open transaction waits on, as `(shard, v)` (SHARD-v2 §4 X9 liveness): for a decided one, each participant
    /// whose copy is not durable; for an undecided one, each participant that has not acknowledged its hold, or, once all
    /// did, its coordinator, whose `Xact` is not durable. A shard that stays in this set across a detection interval is
    /// silent, and its seat is failed over ([`Home::await_stalled`](crate::Home::await_stalled)): the successor applies X6
    /// and the copy lands.
    pub(crate) fn waiting_on(&self) -> BTreeSet<(ShardId, Version)> {
        let mut waiting = BTreeSet::new();
        for (v, open) in &self.open {
            if open.end.is_some() {
                waiting.extend(open.participants.iter().filter(|shard| !open.copied.contains(shard)).map(|&shard| (shard, *v)));
            } else if !open.dead.is_empty() {
                waiting.insert((open.coordinator, *v));
            } else if open.participants.iter().any(|shard| !open.acked.contains(shard)) {
                waiting.extend(open.participants.iter().filter(|shard| !open.acked.contains(shard)).map(|&shard| (shard, *v)));
            } else {
                waiting.insert((open.coordinator, *v));
            }
        }
        waiting
    }

    /// The oldest local fold still owed by a coordinator or holder (X.33).
    pub(super) fn first_open_fold(&self, owner: ShardId, undone: &[rtdb_history::mark_fold::UndoneLeaf]) -> Option<Version> {
        self.open.iter().filter(|(v, _)| !undone.iter().any(|interval| interval.holds(v.0)))
            .find_map(|(&v, open)| (open.participants.contains(&owner) && !open.copied.contains(&owner)).then_some(v))
    }

    /// The coordinators of the transactions the ledger has not decided.
    pub(crate) fn undecided_coordinators(&self) -> BTreeSet<ShardId> {
        self.open.values().filter(|open| open.end.is_none()).map(|open| open.coordinator).collect()
    }

    /// Whether `shard` takes no version now: it is a participant of an open transaction whose copy it has not written.
    /// Its later work waits for the copy, which folds below it (X4, X5).
    pub(crate) fn holds(&self, shard: ShardId) -> bool {
        self.held_behind(shard).is_some()
    }

    pub(crate) fn held_behind(&self, shard: ShardId) -> Option<Version> {
        self.open.iter().find_map(|(&v, open)| {
            (open.participants.contains(&shard) && !open.copied.contains(&shard)).then_some(v)
        })
    }

    /// A20-P waits for intersecting decisions and for every frame Home owes under X4.
    pub(crate) fn holds_drain(&self, parties: &BTreeSet<ShardId>) -> bool {
        self.holds(ShardId::HOME) || self.open.values().any(|open| {
            open.end.is_none() && !open.participants.is_disjoint(parties)
        })
    }

    /// The party whose next action would unblock a placement drain.
    pub(super) fn placement_blocker(&self, parties: &BTreeSet<ShardId>) -> Option<ShardId> {
        self.open.values().find_map(|open| {
            let home_owed = open.participants.contains(&ShardId::HOME) && !open.copied.contains(&ShardId::HOME);
            if open.end.is_some() {
                return home_owed.then_some(ShardId::HOME);
            }
            if !home_owed && open.participants.is_disjoint(parties) {
                return None;
            }
            Some(open.participants.difference(&open.acked).next().copied().unwrap_or(open.coordinator))
        })
    }

    /// R60 M2: identify a silent owner whose transaction is holding a placement drain.
    pub(crate) fn unreachable_for_drain(&self, parties: &BTreeSet<ShardId>, unreachable: &BTreeSet<ShardId>) -> Option<ShardId> {
        self.open.values().filter(|open| {
            open.end.is_none() && !open.participants.is_disjoint(parties)
        }).find_map(|open| {
            std::iter::once(&open.coordinator).chain(&open.participants).find(|shard| unreachable.contains(shard)).copied()
        })
    }

    /// Whether `shard` is a participant of a transaction at or below `through` whose copy it has not written: it is not
    /// complete through `through` (V5).
    pub(crate) fn open_through(&self, shard: ShardId, through: Version) -> bool {
        self.open.range(..=through).any(|(_, open)| open.participants.contains(&shard) && !open.copied.contains(&shard))
    }

    /// The versions of the transactions that hold `shard` and wait on its acknowledgement (X1).
    pub(crate) fn unacked(&self, shard: ShardId) -> Vec<Version> {
        self.open.iter().filter(|(_, open)| open.participants.contains(&shard) && !open.acked.contains(&shard)
            && !open.timed.contains_key(&shard))
            .map(|(v, _)| *v).collect()
    }

    pub(crate) fn holder_barred(&mut self, shard: ShardId) {
        for open in self.open.values_mut() {
            if open.end.is_none() && open.participants.contains(&shard) && !open.acked.contains(&shard) {
                open.dead.insert(shard);
            }
        }
    }

    fn hold_dead(shard: ShardId, v: Version) -> Anomaly {
        Anomaly::from_code(crate::errors::HOLD_DEAD, "Home barred the holder epoch before its acknowledgement")
            .with_context("shard", shard.0.into()).with_context("version", v.0.into())
    }

    /// Records that `shard` acknowledged the hold at `v`. Returns whether it was new.
    pub(crate) fn ack(&mut self, shard: ShardId, v: Version) -> Result<bool> {
        let Some(open) = self.open.get_mut(&v) else { return Ok(false) };
        if open.dead.contains(&shard) {
            return Err(Self::hold_dead(shard, v));
        }
        // R87 X.19: a reserved holder acknowledges only by its durable `Held` ([`Self::landed`]).
        if open.timed.contains_key(&shard) {
            return Ok(false);
        }
        Ok(open.participants.contains(&shard) && open.acked.insert(shard))
    }

    /// The copies owed, taken out of the ledger: home appends those that are due and hands the rest back
    /// ([`XactLedger::owe`]).
    pub(crate) fn take_waiting(&mut self) -> Vec<Owed> { std::mem::take(&mut self.waiting) }

    /// Owes `owed` again.
    pub(crate) fn owe(&mut self, owed: Owed) {
        // A copy settled meanwhile (a durable terminal, or a holder discharged unheld) is owed nothing.
        if self.open.get(&owed.v).is_some_and(|open| !open.copied.contains(&owed.shard)) && !self.waiting.contains(&owed) {
            self.waiting.push(owed);
        }
    }

    /// Whether `shard`'s copy of `v` may land now: the transaction is decided, and every lower open transaction it
    /// participates in has been copied on it, so its shares fold in version order.
    pub(crate) fn may_end(&self, shard: ShardId, v: Version) -> bool {
        self.open.get(&v).is_some_and(|open| open.end.is_some()
            && (!open.timed.contains_key(&shard) || open.held.contains(&shard)))
            && !self.open.range(..v).any(|(_, open)| open.participants.contains(&shard) && !open.copied.contains(&shard))
    }

    /// The copy `owed` appends: the participant's share of a commit (never empty: a participant that writes nothing owes
    /// no copy, [`Self::decide`]), a `Refuse` copy of a refusal, or a `Void` copy of a voided transaction.
    pub(crate) fn record(&self, owed: Owed) -> Result<Record> {
        let open = self.open.get(&owed.v).ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A copy owed for a transaction that is not open"))?;
        let kind = match open.end {
            Some(XactEnd::Commit) => {
                let share = open.writes.get(&owed.shard).ok_or_else(|| Anomaly::from_code(
                    rtdb_fold_persisted::errors::TRANSACTION_ORDER, "An owed committed copy has a participant share"))?;
                CopyKind::Xact { share: share.payload.clone(), sections: share.sections.clone() }
            }
            Some(XactEnd::Refuse | XactEnd::Void) | None if open.timed.contains_key(&owed.shard) && !open.held.contains(&owed.shard) => {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                    "A reserved holder's terminal follows its durable Held"));
            }
            Some(XactEnd::Refuse) => CopyKind::Refuse,
            Some(XactEnd::Void) | None => CopyKind::Void,
        };
        Ok(Record::Shard(ShardRecord::Copy { v: owed.v.0, kind }))
    }

    /// Checks one frame a shard writer submits: no writer submits a copy, which home owes and the participant's port
    /// appends; a coordinator's `Xact` names its open transaction at the version after it, from the coordinator under
    /// the epoch the transaction opened under, names every participant exactly once, and a committed one is admitted
    /// only once every participant acknowledged its hold (X1, X2). A refused one carries no payload.
    pub(crate) fn admit(&self, shard: ShardId, epoch: u64, version: Version, record: &Record) -> Result<()> {
        let Record::Shard(record) = record else { return Ok(()) };
        match record {
            ShardRecord::Copy { .. } => Err(stale("Home owes a participant's copy; no writer submits one")),
            ShardRecord::Xact { v, transaction, coordinator, outcome, writes, scoped } => {
                let open = self.open.get(&Version(*v)).filter(|open| open.end.is_none())
                    .ok_or_else(|| stale("The Xact names no open transaction"))?;
                if (open.coordinator, open.coordinator_epoch, &open.transaction) != (shard, epoch, transaction)
                    || *coordinator != shard || v.checked_add(1) != Some(version.0)
                {
                    return Err(stale("The Xact is not its transaction's coordinator's, under its epoch, at the version after it"));
                }
                // A scoped erase's committed `Xact` carries exactly the scope its write-ahead grant recorded, a `Refuse` none,
                // and no other carries one (SHARD-v2 §5.1 K5).
                let carried = match outcome {
                    XactOutcome::Commit => scoped == &open.scope,
                    XactOutcome::Refuse | XactOutcome::Void => scoped.is_none(),
                };
                if !carried {
                    return Err(stale("A committed Xact carries the scope its grant recorded, and only a scoped grant's carries one"));
                }
                let mut named = BTreeSet::new();
                if !writes.iter().all(|write| named.insert(write.shard)) || named != open.participants {
                    return Err(stale("An Xact names every participant of its transaction exactly once"));
                }
                // R87 X.37.1, ADM m2: each share carries its role in the take: the coordinator's is its Coordinator share, and a
                // holder's is a Holder share at exactly the slots the take reserved for it. A Guard names no reserved holder.
                for write in writes {
                    let known = open.holder_slots.get(&write.shard);
                    let agrees = match write.kind {
                        ShareKind::Coordinator => write.shard == open.coordinator,
                        ShareKind::Holder(slots) => write.shard != open.coordinator && known.is_none_or(|known| *known == slots),
                        ShareKind::Guard => write.shard != open.coordinator && known.is_none(),
                    };
                    if !agrees {
                        return Err(stale("An Xact share carries its participant's role and the slots the take reserved for it")
                            .with_context("shard", write.shard.0.into()));
                    }
                }
                match outcome {
                    XactOutcome::Commit => {
                        if let Some(&dead) = open.dead.first() {
                            return Err(Self::hold_dead(dead, Version(*v)));
                        }
                        if open.global {
                            if self.undecided_below(Version(*v)) {
                                return Err(stale("A mixed global waits for every lower Xact decision"));
                            }
                            if super::home::global::global_share(record)?.is_some()
                                && writes.iter().any(|write| write.payload.is_empty())
                            {
                                return Err(stale("A mixed global includes a folding share for every held owner"));
                            }
                        }
                        if open.acked != open.participants {
                            return Err(stale("A committed Xact needs every participant's acknowledged hold"));
                        }
                    }
                    XactOutcome::Refuse => {
                        if writes.iter().any(|write| !write.payload.is_empty()) {
                            return Err(stale("A refused Xact carries no writes"));
                        }
                    }
                    XactOutcome::Void => return Err(stale("Only successor recovery can write an Xact Void")),
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Records that `record` landed on `shard`'s stream: an `Xact` decides its transaction, is the coordinator's own
    /// copy, and owes every other participant its copy; a copy ends the transaction on `shard`, and the transaction
    /// closes once every participant copied it. Returns whether a copy landed, which may let `shard`'s next copy go.
    pub(crate) fn landed(&mut self, shard: ShardId, record: &Record) -> bool {
        let Record::Shard(record) = record else { return false };
        match record {
            ShardRecord::Xact { v, outcome, writes, .. } => {
                let v = Version(*v);
                let end = match outcome {
                    XactOutcome::Commit => XactEnd::Commit,
                    XactOutcome::Refuse => XactEnd::Refuse,
                    XactOutcome::Void => XactEnd::Void,
                };
                if let Some(open) = self.open.get_mut(&v) {
                    open.global |= shard == ShardId::HOME
                        && super::home::global::global_share(record).is_ok_and(|at| at.is_some());
                    open.copied.insert(shard);
                }
                self.decide(v, end, writes);
                self.close(v);
                true
            }
            ShardRecord::Held { v, .. } => {
                // R87 X.19, X1-D: a durable `Held` is the holder's acknowledgement.
                let v = Version(*v);
                self.held_due.retain(|owed| *owed != Owed { shard, v });
                self.refusals.remove(&(shard, v));
                let Some(open) = self.open.get_mut(&v) else { return false };
                if open.participants.contains(&shard) && open.held.insert(shard) {
                    if !open.dead.contains(&shard) {
                        open.acked.insert(shard);
                    }
                    return true;
                }
                false
            }
            ShardRecord::Copy { v, .. } => {
                let v = Version(*v);
                self.lost.remove(&(shard, v));
                self.refusals.remove(&(shard, v));
                if let Some(open) = self.open.get_mut(&v) {
                    open.copied.insert(shard);
                }
                self.close(v);
                true
            }
            _ => false,
        }
    }

    /// Closes the transaction at `v` once every participant copied it.
    fn close(&mut self, v: Version) {
        let Some(open) = self.open.get(&v) else { return };
        if open.end.is_some() && open.copied.len() == open.participants.len() {
            let end = open.end.unwrap_or(XactEnd::Void);
            self.open.remove(&v);
            self.finished.insert(v, end);
            while self.finished.len() > REMEMBERED {
                self.finished.pop_first();
            }
        }
    }

    /// Decides the transaction at `v`, once: its writes, and every participant's copy owed.
    ///
    /// **Read-only participants (SHARD-v2 §4, R56).** A participant of a committed transaction whose share is empty
    /// only read: it writes nothing at `v`, so it owes no copy, its hold lifts with the decision, and a Mark no longer
    /// lists it as owing `v` (V5′). It is marked copied here, once, and every later question ([`Self::holds`],
    /// [`Self::open_through`], [`Self::owed_entries`], [`Self::may_end`], the close, X9's trim) reads that.
    ///
    /// This is sound because of X2 and the version order. The participant answered the coordinator's read at `v − 1` only
    /// from its durable stream, and only once every grant to it below `v` was framed and durable or voided, so the
    /// coordinator's decision saw its whole prefix; the validation needs nothing from it at `v`. Its later writes take
    /// versions above `v` (home grants it nothing above `v` until it acknowledged the hold, X1), so they are ordered after
    /// the decision, and the decision changed none of its rows: nothing of `Xact(v)` is folded into its state, and a
    /// reader merging by version (X10) takes an empty share from the `Xact` in the coordinator's stream. A `Refuse` and a
    /// `Void` are not read-only: every participant still copies them, because completeness never stalls on an idle
    /// coordinator (X3) and the hole at `v` is closed by the copy (X7).
    fn decide(&mut self, v: Version, end: XactEnd, writes: &[Share]) {
        let Some(open) = self.open.get_mut(&v).filter(|open| open.end.is_none()) else { return };
        open.end = Some(end);
        // SHARD-v2 §5.1 K7: a scoped erase's outcome is home's to record, from the coordinator's stream or its installed end, for
        // its entry; a committed one's scope is its grant's (its `Xact` was admitted carrying exactly it).
        if let Some(scope) = open.scope.clone() {
            let shares = if end == XactEnd::Commit { writes.to_vec() } else { Vec::new() };
            self.scoped.entry(v).or_insert(ScopedLanded { end, writes: shares, scope: Some(scope) });
        }
        let Some(open) = self.open.get_mut(&v) else { return };
        // R87 X.37.2: a holder the V9′ round released never held, so it owes nothing for a refusal or a void. A commit never
        // names one: its coordinator was answered hold-dead, and `admit` takes no `Xact` before every holder acknowledged.
        if end != XactEnd::Commit {
            let released: Vec<ShardId> = open.released.iter().copied().collect();
            open.copied.extend(released);
        }
        if end == XactEnd::Commit {
            open.writes = writes.iter().map(|share| (share.shard, share.clone())).collect();
            let coordinator = open.coordinator;
            // R87 X.19: a reserved holder writes its terminal even for an empty share, at its reserved slot.
            let readers: Vec<ShardId> = open.participants.iter().copied()
                .filter(|shard| *shard != coordinator && !open.timed.contains_key(shard)
                    && open.writes.get(shard).is_none_or(|share| share.payload.is_empty())).collect();
            open.copied.extend(readers);
        }
        let owed: Vec<Owed> = open.participants.iter().filter(|shard| !open.copied.contains(shard))
            .map(|&shard| Owed { shard, v }).collect();
        for owed in owed {
            self.owe(owed);
        }
    }

    /// Records that home refused `record`, which it appended on `shard`'s behalf, or lost its append's outcome (`lost`,
    /// with `after` the participant's stream head before that append): a refused copy is owed again, under the
    /// participant's epoch then. A lost copy is not owed again, as it may have landed: it waits for home to read the
    /// participant's stream back ([`XactLedger::lost`]). Returns whether a refused copy is retried at once, in home's
    /// next group, rather than at the next landing, release or grant.
    pub(crate) fn refused(&mut self, shard: ShardId, record: &Record, lost: Option<Version>) -> bool {
        match (record, lost) {
            (Record::Shard(ShardRecord::Copy { v, .. }), None) => {
                let v = Version(*v);
                self.owe(Owed { shard, v });
                self.retry_at_once(shard, v)
            }
            (Record::Shard(ShardRecord::Copy { v, .. }), Some(after)) => {
                self.lost.insert((shard, Version(*v)), after);
                false
            }
            _ => false,
        }
    }

    /// Counts one more refusal in a row of the frame home owes `shard` for the transaction at `v`, and answers whether it is
    /// retried at once, in home's next group: at most [`IMMEDIATE_RETRIES`] times, then at the next landing, release or grant.
    fn retry_at_once(&mut self, shard: ShardId, v: Version) -> bool {
        let refusals = self.refusals.entry((shard, v)).or_default();
        *refusals = refusals.saturating_add(1);
        *refusals <= IMMEDIATE_RETRIES
    }

    /// The copies whose append's outcome home lost, as `(participant, v, stream head before the append)`: once a later
    /// append of home's commits, the log's end is final for them, and home reads each participant's stream back above
    /// that head.
    pub(crate) fn lost(&self) -> Vec<(ShardId, Version, Version)> {
        self.lost.iter().map(|(&(shard, v), &after)| (shard, v, after)).collect()
    }

    /// Records that `shard`'s stream, read back once its end was final, holds no copy of `v`: the lost append did not
    /// land, and never will, so the copy is owed again. A copy that did land is recorded by [`XactLedger::landed`]
    /// instead.
    pub(crate) fn not_landed(&mut self, shard: ShardId, v: Version) {
        if self.lost.remove(&(shard, v)).is_some() && self.open.get(&v).is_some_and(|open| !open.copied.contains(&shard)) {
            self.owe(Owed { shard, v });
        }
    }

    /// Opens the scoped erase at `v` (SHARD-v2 §5.1 K5) as [`Self::open`] opens a transaction, carrying `scope`: unlike any other
    /// transaction it may hold its coordinator alone, where its family, its anchors and its writes all lie there; it is still
    /// an `Xact` whose `ScopedGrant` home writes ahead, so its entry is owed in version order.
    pub(crate) fn open_scoped(
        &mut self, v: Version, transaction: [u8; 32], coordinator: ShardId, coordinator_epoch: u64,
        participants: BTreeSet<ShardId>, scope: ScopedErase,
    ) -> Result<()> {
        if !participants.contains(&coordinator) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A scoped erase names its coordinator among its participants"));
        }
        if self.open.contains_key(&v) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A cross-shard transaction opens once"));
        }
        // R87 X.37.3: only the coordinator holds from the opening; every other participant acknowledges by its `Held`.
        self.open.insert(v, OpenXact {
            transaction, coordinator, coordinator_epoch, participants, acked: BTreeSet::from([coordinator]), end: None, writes: BTreeMap::new(), copied: BTreeSet::new(),
            scope: Some(scope), global: false, dead: BTreeSet::new(), holder_slots: BTreeMap::new(), timed: BTreeMap::new(), held: BTreeSet::new(), released: BTreeSet::new(),
        });
        Ok(())
    }

    pub(crate) fn is_scoped(&self, v: Version) -> bool {
        self.open.get(&v).is_some_and(|open| open.scope.is_some())
    }

    pub(crate) fn owns_scoped_grant(&self, v: Version, coordinator: ShardId, participants: &[ShardId], scope: &ScopedErase) -> bool {
        self.open.get(&v).is_some_and(|open| {
            open.end.is_none() && open.coordinator == coordinator && open.scope.as_ref() == Some(scope)
                && open.participants.iter().copied().eq(participants.iter().copied())
        })
    }

    /// Restores a durable write-ahead grant, even when no Mark had listed it before Home failed.
    pub(crate) fn restore_scoped(&mut self, v: Version, grant: &rtdb_fold_persisted::history::ScopedGrantEntry) {
        let scope = grant.scope();
        if !self.scoped.contains_key(&v) && self.end(v).is_none() {
            let coordinator = ShardId(grant.coordinator);
            let participants = grant.participants();
            let open = self.open.entry(v).or_insert_with(|| OpenXact {
                transaction: [0; 32], coordinator, coordinator_epoch: 0, participants: participants.clone(),
                acked: BTreeSet::from([coordinator]), end: None, writes: BTreeMap::new(), copied: BTreeSet::new(),
                scope: None, global: false, dead: BTreeSet::new(), holder_slots: BTreeMap::new(), timed: BTreeMap::new(), held: BTreeSet::new(), released: BTreeSet::new(),
            });
            open.participants = participants;
            open.scope = Some(scope);
        }
    }

    /// The owner's registration authorizes release only above its last received terminal.
    pub(crate) fn unreceived_scoped(&self, coordinator: ShardId, received: Version) -> Vec<Version> {
        self.open.iter().filter_map(|(&v, open)| {
            (open.coordinator == coordinator && open.scope.is_some() && open.end.is_none()
                && v.0.saturating_add(1) > received.0).then_some(v)
        }).collect()
    }

    /// Voids the transaction at `v`, opened and never granted: home could not make its write-ahead `ScopedGrant` durable
    /// (SHARD-v2 §5.1 K5), so no participant may take it. Every participant is owed its `Void` copy.
    pub(crate) fn void(&mut self, v: Version) { self.decide(v, XactEnd::Void, &[]); }

    /// The scoped erase's `Xact` at `v` as it landed or was voided (SHARD-v2 §5.1 K7); `None` while it is undecided.
    pub(crate) fn scoped_landed(&self, v: Version) -> Option<&ScopedLanded> { self.scoped.get(&v) }

    /// Forgets the scoped erases at or below `through`, whose entries the masking mark passed (SHARD-v2 §5.1 K8).
    pub(crate) fn forget_scoped(&mut self, through: Version) { self.scoped.retain(|v, _| *v > through); }

    /// The installed end of `coordinator`'s epochs below `epoch` (X7): its fence is in the log, so no later `Xact` of
    /// theirs lands, and each of their transactions the log holds no `Xact` for is voided.
    pub(crate) fn installed(&mut self, coordinator: ShardId, epoch: u64) -> Vec<Version> {
        let voided: Vec<Version> = self.open.iter()
            .filter(|(_, open)| open.coordinator == coordinator && open.coordinator_epoch < epoch && open.end.is_none())
            .map(|(v, _)| *v).collect();
        for &v in &voided {
            self.decide(v, XactEnd::Void, &[]);
        }
        voided
    }

    /// Decides **undone by cut** every undecided transaction above `cut` that names `shard` (SHARD-v2 R60 L2, L3): its version is
    /// undone by the `Restored` that follows, so no copy is owed for it and no participant writes a `Void` over a `Commit`. It leaves
    /// the open set, which releases its holds, its X9 floor and A20's wait, and its end reads `Void` to a coordinator that asks.
    pub(crate) fn undo_by_cut(&mut self, shard: ShardId, cut: Version) -> Vec<Version> {
        let undone: Vec<Version> = self.open.range(Version(cut.0.saturating_add(1))..)
            .filter(|(_, open)| open.end.is_none() && (open.coordinator == shard || open.participants.contains(&shard)))
            .map(|(v, _)| *v).collect();
        for &v in &undone {
            self.open.remove(&v);
            self.waiting.retain(|owed| owed.v != v);
            self.finished.insert(v, XactEnd::Void);
        }
        while self.finished.len() > REMEMBERED {
            self.finished.pop_first();
        }
        undone
    }

    /// The first transaction `coordinator` coordinates that the ledger has not decided: a fence reads its `Xact`s back
    /// first.
    pub(crate) fn undecided_of(&self, coordinator: ShardId) -> Option<Version> {
        self.open.iter().find(|(_, open)| open.coordinator == coordinator && open.end.is_none()).map(|(v, _)| *v)
    }

    /// Whether some transaction below `version` is undecided: a global record gating at `version` waits until every
    /// `Xact` below it is decided (SHARD-v2 §1, A20).
    pub(crate) fn undecided_below(&self, version: Version) -> bool {
        self.open.range(..version).any(|(_, open)| open.end.is_none())
    }

    /// The first owner of `unreachable` that an undecided transaction below `version` names, as coordinator or participant
    /// (SHARD-v2 R60 M2): a gating global at `version` would wait on it until the owner's declaration.
    pub(crate) fn undecided_naming(&self, version: Version, unreachable: &BTreeSet<ShardId>) -> Option<ShardId> {
        self.open.range(..version).filter(|(_, open)| open.end.is_none()).find_map(|(_, open)| {
            std::iter::once(&open.coordinator).chain(open.participants.iter()).find(|shard| unreachable.contains(shard)).copied()
        })
    }

    /// `Some(Ok)` once every participant acknowledged its hold of `v` (X1, X2); `Some(Err)` once the transaction is
    /// voided or not open; `None` while a participant has not answered.
    pub(crate) fn ready(&self, v: Version) -> Option<Result<()>> {
        let Some(open) = self.open.get(&v) else {
            return Some(Err(stale("The cross-shard transaction is not open")));
        };
        if open.end == Some(XactEnd::Void) {
            return Some(Err(stale("The cross-shard transaction was voided")));
        }
        if let Some(&dead) = open.dead.first() {
            return Some(Err(Self::hold_dead(dead, v)));
        }
        (open.acked == open.participants).then_some(Ok(()))
    }

    /// The definite end of the transaction at `v` once it is decided; `None` while it is not.
    pub(crate) fn end(&self, v: Version) -> Option<XactEnd> {
        self.open.get(&v).and_then(|open| open.end).or_else(|| self.finished.get(&v).copied())
    }

    /// The ledger a home resuming over a log rebuilds from `frames`, every `(version, stream, record)` of the
    /// cross-shard protocol the log holds, in version order: a transaction whose `Xact` the log holds is decided by it.
    /// `predicted` is what the Marks of the log name for transactions no record of it names. Such a transaction stays
    /// undecided: its coordinator's own stream may hold its `Xact` (X7: it commits iff its `Xact` is durable), so the
    /// reseated home reads that stream through the coordinator's installed end and decides it then
    /// ([`XactLedger::installed`]). Every participant that has not copied a decided transaction is owed its copy.
    pub(crate) fn resumed<'a>(
        frames: &[(Version, ShardId, Record)], predicted: &BTreeMap<Version, Predicted>,
        scoped: impl IntoIterator<Item = (Version, &'a rtdb_fold_persisted::history::ScopedGrantEntry)>,
    ) -> Self {
        let mut ledger = Self::default();
        // R87 X.37.2: a transaction no record of the log decides is acknowledged by its coordinator alone. A holder acknowledges
        // again only by the durable `Held` the V9′ round relearns ([`Self::relearn_held`]), never by the Mark naming it.
        let fresh = |coordinator: ShardId, participants: BTreeSet<ShardId>| OpenXact {
            transaction: [0; 32], coordinator, coordinator_epoch: 0, acked: BTreeSet::from([coordinator]), participants, end: None,
            writes: BTreeMap::new(), copied: BTreeSet::new(), scope: None, global: false,
            dead: BTreeSet::new(), holder_slots: BTreeMap::new(), timed: BTreeMap::new(), held: BTreeSet::new(), released: BTreeSet::new(),
        };
        for (v, prediction) in predicted {
            let mut participants = prediction.participants.clone();
            participants.insert(prediction.coordinator);
            ledger.open.insert(*v, fresh(prediction.coordinator, participants));
        }
        for (v, grant) in scoped {
            ledger.restore_scoped(v, grant);
        }
        for (version, shard, record) in frames {
            match record {
                // R87 X.37.2: home's own durable `Held`, read from its data stream, is its V9′ answer: the transaction re-enters at
                // the `Held`'s slots, held and acknowledged once it lands below. Whether its slots are still outstanding, and at
                // which times, is the V9′ round's to relearn from the frame's epoch and header ([`Home::relearn_home_log_helds`]).
                //
                // [`Home::relearn_home_log_helds`]: super::home::Home::relearn_home_log_helds
                Record::Shard(ShardRecord::Held { v, coordinator, coordinator_epoch, transaction, terminal_at, .. }) => {
                    let open = ledger.open.entry(Version(*v)).or_insert_with(|| fresh(*coordinator, BTreeSet::from([*coordinator])));
                    open.transaction = *transaction;
                    open.coordinator_epoch = *coordinator_epoch;
                    open.participants.insert(*shard);
                    open.holder_slots.insert(*shard, take::HolderSlots { held_at: *version, terminal_at: Version(*terminal_at) });
                }
                Record::Shard(ShardRecord::Xact { v, transaction, coordinator, writes, .. }) => {
                    let open = ledger.open.entry(Version(*v)).or_insert_with(|| fresh(*coordinator, BTreeSet::new()));
                    open.transaction = *transaction;
                    open.coordinator = *coordinator;
                    open.participants.extend(writes.iter().map(|share| share.shard));
                    open.participants.insert(*coordinator);
                    open.acked = open.participants.clone();
                }
                Record::Shard(ShardRecord::Copy { v, .. }) => {
                    let open = ledger.open.entry(Version(*v)).or_insert_with(|| fresh(*shard, BTreeSet::new()));
                    open.participants.insert(*shard);
                    open.acked = open.participants.clone();
                }
                _ => {}
            }
        }
        for (_, shard, record) in frames {
            ledger.landed(*shard, record);
        }
        ledger.waiting.clear();
        let owed: Vec<Owed> = ledger.open.iter().filter(|(_, open)| open.end.is_some())
            .flat_map(|(v, open)| open.participants.iter().filter(|shard| !open.copied.contains(shard)).map(|&shard| Owed { shard, v: *v }))
            .collect();
        for owed in owed {
            ledger.owe(owed);
        }
        ledger
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn participants(shards: &[u32]) -> BTreeSet<ShardId> { shards.iter().map(|&shard| ShardId(shard)).collect() }

    fn xact(v: u64, outcome: XactOutcome, writes: &[(u32, &[u8])]) -> Record {
        Record::Shard(ShardRecord::Xact {
            v, transaction: [4; 32], coordinator: ShardId(1), outcome,
            writes: writes.iter().map(|(shard, payload)| share(v, ShardId(1), ShardId(*shard), payload)).collect(),
            scoped: None,
        })
    }

    /// One share of an `Xact` at `v` coordinated by `coordinator` (R87 X.37.1): the coordinator's is its Coordinator share,
    /// every other a Holder at slots around `v`.
    fn share(v: u64, coordinator: ShardId, shard: ShardId, payload: &[u8]) -> Share {
        let kind = if shard == coordinator {
            ShareKind::Coordinator
        } else {
            ShareKind::Holder(take::HolderSlots { held_at: Version(v - 1), terminal_at: Version(v + 2) })
        };
        Share { kind, hold: None, shard, payload: payload.to_vec(), sections: Vec::new() }
    }

    fn open(ledger: &mut XactLedger, v: u64, coordinator: u32, shards: &[u32]) {
        ledger.open(Version(v), [4; 32], ShardId(coordinator), 3, participants(shards)).unwrap();
    }

    fn scope() -> ScopedErase { ScopedErase { units: vec![rtdb_value::unit_digest::UnitAnchorKey::of(b"test-unit").unwrap()], plan: [8; 32], resolves: None } }

    #[test]
    fn a_fork_waits_for_the_original_held_slot_strictly_before_its_cut() {
        let holder = ShardId(2);
        let mut ledger = XactLedger::default();
        open(&mut ledger, 12, 1, &[1, 2]);
        let xact = ledger.open.get_mut(&Version(12)).unwrap();
        xact.holder_slots.insert(holder, take::HolderSlots { held_at: Version(9), terminal_at: Version(14) });

        assert_eq!(ledger.fork_blocker(Version(9), &[]), None);
        assert_eq!(ledger.fork_blocker(Version(10), &[]), Some(holder));
        let undone = rtdb_history::mark_fold::UndoneLeaf { cap_version: 11, marker_version: 18 };
        assert_eq!(ledger.fork_blocker(Version(10), &[undone]), None);

        ledger.open.get_mut(&Version(12)).unwrap().copied.insert(holder);
        assert_eq!(ledger.fork_blocker(Version(12), &[]), None);
    }

    fn reserved_slots(seat_epoch: u64, held_at: u64, terminal_at: u64) -> take::TimedHolderSlots {
        take::TimedHolderSlots {
            seat_epoch, versions: take::HolderSlots { held_at: Version(held_at), terminal_at: Version(terminal_at) },
            held_time: rtdb_value::timestamp::Timestamp(held_at as i64), terminal_time: rtdb_value::timestamp::Timestamp(terminal_at as i64),
        }
    }

    /// R87 X.19, X1-D, X4″: a reserved holder acknowledges only by its durable `Held`, its terminal goes at its reserved slot
    /// even for an empty share, and the transaction closes on that terminal.
    #[test]
    fn x19_a_reserved_holder_acks_by_its_held_and_ends_at_its_terminal_slot() {
        let holder = ShardId(2);
        let mut ledger = XactLedger::default();
        open(&mut ledger, 12, 1, &[1, 2]);
        ledger.reserve(Version(12), &BTreeMap::from([(holder, reserved_slots(5, 10, 15))])).unwrap();
        assert!(ledger.unacked(holder).is_empty(), "no blind acknowledgement delivers a reserved hold");
        assert!(!ledger.ack(holder, Version(12)).unwrap());
        assert!(ledger.ready(Version(12)).is_none());
        let owed = Owed { shard: holder, v: Version(12) };
        assert_eq!(ledger.take_held_due(), vec![owed]);
        assert_eq!(ledger.held_frame(owed, 6), None, "a successor epoch never writes the old epoch's Held");
        let (at, time, held) = ledger.held_frame(owed, 5).unwrap();
        assert_eq!((at, time), (Version(10), rtdb_value::timestamp::Timestamp(10)));
        assert!(matches!(held, Record::Shard(ShardRecord::Held { v: 12, terminal_at: 15, .. })));
        assert!(ledger.landed(holder, &held));
        assert!(matches!(ledger.ready(Version(12)), Some(Ok(()))));
        assert_eq!(ledger.held_frame(owed, 5), None);

        ledger.landed(ShardId(1), &xact(12, XactOutcome::Commit, &[(1, b"c"), (2, b"")]));
        assert!(ledger.holds(holder), "an empty share of a reserved holder still owes its terminal");
        assert!(ledger.may_end(holder, Version(12)));
        assert_eq!(ledger.terminal_slot(owed, 5), Some((Version(15), rtdb_value::timestamp::Timestamp(15))));
        assert_eq!(ledger.terminal_slot(owed, 6), None, "a bumped epoch takes its first granted version");
        let terminal = ledger.record(owed).unwrap();
        assert_eq!(terminal, Record::Shard(ShardRecord::Copy { v: 12, kind: CopyKind::Xact { share: vec![], sections: vec![] } }));
        assert!(ledger.landed(holder, &terminal));
        assert!(!ledger.holds(holder));
        assert_eq!(ledger.end(Version(12)), Some(XactEnd::Commit));
    }

    /// R87 X.19, X1-S: a refused transaction whose reserved holder never made its `Held` durable, and whose slots a fence
    /// released, is settled with nothing written; a holder whose `Held` landed still writes its terminal.
    #[test]
    fn x19_an_unheld_reserved_holder_of_a_refused_xact_is_discharged() {
        let holder = ShardId(2);
        let mut ledger = XactLedger::default();
        open(&mut ledger, 12, 1, &[1, 2]);
        ledger.reserve(Version(12), &BTreeMap::from([(holder, reserved_slots(5, 10, 15))])).unwrap();
        let owed = Owed { shard: holder, v: Version(12) };
        assert!(!ledger.discharge_unheld(owed), "an undecided transaction discharges nothing");
        ledger.landed(ShardId(1), &xact(12, XactOutcome::Refuse, &[(1, b""), (2, b"")]));
        assert!(!ledger.may_end(holder, Version(12)), "a terminal waits for its Held");
        assert!(ledger.record(owed).is_err());
        assert!(ledger.discharge_unheld(owed));
        assert!(!ledger.holds(holder));
        assert_eq!(ledger.end(Version(12)), Some(XactEnd::Refuse));

        let mut held = XactLedger::default();
        open(&mut held, 12, 1, &[1, 2]);
        held.reserve(Version(12), &BTreeMap::from([(holder, reserved_slots(5, 10, 15))])).unwrap();
        let (_, _, record) = held.held_frame(owed, 5).unwrap();
        held.landed(holder, &record);
        held.landed(ShardId(1), &xact(12, XactOutcome::Refuse, &[(1, b""), (2, b"")]));
        assert!(!held.discharge_unheld(owed), "a durable Held owes its terminal");
        assert_eq!(held.record(owed).unwrap(), Record::Shard(ShardRecord::Copy { v: 12, kind: CopyKind::Refuse }));
    }

    /// R87 X.19, SL′: a refused reserved `Held` under its holder's current epoch keeps its slot and is owed again at the same
    /// slot and time, retried at once a bounded number of times; a refusal off the slot, under another epoch or after the
    /// `Held` landed releases the version instead.
    #[test]
    fn x19_a_refused_reserved_held_is_owed_again_at_its_slot() {
        let holder = ShardId(2);
        let mut ledger = XactLedger::default();
        open(&mut ledger, 12, 1, &[1, 2]);
        ledger.reserve(Version(12), &BTreeMap::from([(holder, reserved_slots(5, 10, 15))])).unwrap();
        let owed = Owed { shard: holder, v: Version(12) };
        assert_eq!(ledger.take_held_due(), vec![owed]);
        let (at, time, held) = ledger.held_frame(owed, 5).unwrap();
        assert_eq!(ledger.reslot(holder, 6, at, &held), None, "another epoch's slot is released");
        assert_eq!(ledger.reslot(holder, 5, Version(11), &held), None, "a version off the slot is released");
        assert!(ledger.take_held_due().is_empty());
        for _ in 0..IMMEDIATE_RETRIES {
            assert_eq!(ledger.reslot(holder, 5, at, &held), Some(true));
        }
        assert_eq!(ledger.reslot(holder, 5, at, &held), Some(false), "a recurring refusal waits for the next landing");
        assert_eq!(ledger.take_held_due(), vec![owed], "the Held is owed once, again");
        assert_eq!(ledger.held_frame(owed, 5), Some((at, time, held.clone())), "at the same slot and time");
        assert!(ledger.landed(holder, &held));
        assert_eq!(ledger.reslot(holder, 5, at, &held), None, "a durable Held is owed nothing");
        ledger.landed(ShardId(1), &xact(12, XactOutcome::Commit, &[(1, b"c"), (2, b"")]));
        let terminal = ledger.record(owed).unwrap();
        assert_eq!(ledger.reslot(holder, 5, Version(15), &terminal), Some(false), "a terminal keeps its slot too");
        assert_eq!(ledger.reslot(holder, 5, Version(16), &terminal), None);
    }

    #[test]
    fn x19_reservation_refuses_slots_that_do_not_bracket_the_decision() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 12, 1, &[1, 2]);
        for slots in [reserved_slots(5, 12, 15), reserved_slots(5, 10, 13)] {
            assert_eq!(ledger.reserve(Version(12), &BTreeMap::from([(ShardId(2), slots)])).unwrap_err().code,
                crate::errors::TOPOLOGY_INVALID);
        }
        assert!(ledger.reserve(Version(12), &BTreeMap::from([(ShardId(1), reserved_slots(5, 10, 15))])).is_err(),
            "the coordinator holds no slots");
    }

    #[test]
    fn x36_a_mark_certifies_below_every_unfilled_reserved_terminal_slot() {
        let (live, fenced) = (ShardId(2), ShardId(3));
        let mut ledger = XactLedger::default();
        assert_eq!(ledger.certifiable_through(), None, "nothing outstanding leaves the cut at the top");
        open(&mut ledger, 12, 1, &[1, 2, 3]);
        assert_eq!(ledger.certifiable_through(), Some(Version(11)), "a holder of unknown slots caps below the transaction's v");
        let xact = ledger.open.get_mut(&Version(12)).unwrap();
        xact.holder_slots.insert(live, take::HolderSlots { held_at: Version(9), terminal_at: Version(16) });
        xact.holder_slots.insert(fenced, take::HolderSlots { held_at: Version(10), terminal_at: Version(15) });
        assert_eq!(ledger.certifiable_through(), Some(Version(14)), "the oldest unfilled terminal slot caps the cut");
        ledger.open.get_mut(&Version(12)).unwrap().copied.insert(fenced);
        assert_eq!(ledger.certifiable_through(), Some(Version(15)), "a live holder caps as a fenced one does");
        ledger.undo_by_cut(ShardId(1), Version(11));
        assert_eq!(ledger.certifiable_through(), None, "a transaction undone by cut releases its slots");

        // CR6′: home's own copy caps below v even with its slots known, since it may carry a tenancy leaf folded at v.
        open(&mut ledger, 20, 1, &[0, 1]);
        let xact = ledger.open.get_mut(&Version(20)).unwrap();
        xact.holder_slots.insert(ShardId::HOME, take::HolderSlots { held_at: Version(18), terminal_at: Version(23) });
        assert_eq!(ledger.certifiable_through(), Some(Version(19)));
    }

    #[test]
    fn r87_a_holder_barrier_and_its_ack_are_ordered_in_the_same_ledger() {
        let holder = ShardId(2);
        let v = Version(10);
        let at = Version(11);
        for coordinator in [ShardId::HOME, ShardId(1)] {
            let record = |outcome| Record::Shard(ShardRecord::Xact {
                v: v.0, transaction: [4; 32], coordinator, outcome, scoped: None,
                writes: [coordinator, holder].into_iter().map(|shard| share(v.0, coordinator, shard, &[])).collect(),
            });
            let mut first_ack = XactLedger::default();
            open(&mut first_ack, v.0, coordinator.0, &[coordinator.0, holder.0]);
            let mut first_barrier = first_ack.clone();
            first_barrier.holder_barred(holder);
            assert_eq!(first_barrier.ack(holder, v).unwrap_err().code, crate::errors::HOLD_DEAD);
            assert_eq!(first_barrier.ready(v).unwrap().unwrap_err().code, crate::errors::HOLD_DEAD);
            assert_eq!(first_barrier.admit(coordinator, 3, at, &record(XactOutcome::Commit)).unwrap_err().code, crate::errors::HOLD_DEAD);
            assert_eq!(first_barrier.waiting_on(), BTreeSet::from([(coordinator, v)]));
            first_barrier.admit(coordinator, 3, at, &record(XactOutcome::Refuse)).unwrap();

            assert!(first_ack.ack(holder, v).unwrap());
            first_ack.holder_barred(holder);
            first_ack.ready(v).unwrap().unwrap();
            first_ack.admit(coordinator, 3, at, &record(XactOutcome::Commit)).unwrap();
        }
    }

    fn scoped_xact(v: u64, outcome: XactOutcome, writes: &[(u32, &[u8])], scoped: Option<ScopedErase>) -> Record {
        let Record::Shard(ShardRecord::Xact { v, transaction, coordinator, outcome, writes, .. }) = xact(v, outcome, writes) else { unreachable!() };
        Record::Shard(ShardRecord::Xact { v, transaction, coordinator, outcome, writes, scoped })
    }

    #[test]
    fn a_framed_decision_with_only_its_coordinator_closes_without_an_owed_copy() {
        let coordinator = ShardId(1);
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, coordinator.0, &[coordinator.0]);
        let decision = xact(10, XactOutcome::Commit, &[(coordinator.0, b"seat")]);
        assert!(ledger.admit(coordinator, 3, Version(11), &decision).is_ok());
        assert!(ledger.landed(coordinator, &decision));
        assert_eq!(ledger.end(Version(10)), Some(XactEnd::Commit));
        assert!(!ledger.holds(coordinator));
        assert!(ledger.take_waiting().is_empty());
    }

    #[test]
    fn durable_xact_void_recovers_its_outcome_and_admission_rejects_live_voids() {
        let coordinator = ShardId(1);
        let holder = ShardId(2);
        let void = xact(10, XactOutcome::Void, &[(1, b""), (2, b"")]);
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[1, 2]);
        for (epoch, at) in [(3, 11), (4, 18)] {
            assert!(ledger.admit(coordinator, epoch, Version(at), &void).is_err());
        }

        let resumed = XactLedger::resumed(&[(Version(18), coordinator, void)], &BTreeMap::new(), []);
        assert_eq!(resumed.end(Version(10)), Some(XactEnd::Void));
        assert!(!resumed.holds(coordinator));
        assert_eq!(resumed.record(Owed { shard: holder, v: Version(10) }).unwrap(),
            Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Void }));
    }

    /// SHARD-v2 §5.1 K5: a scoped erase's committed `Xact` carries exactly its grant's scope, its `Refuse` none, and no other
    /// `Xact` carries one; home keeps the landed outcome and shares for the entry until the mark passes it (K7, K8).
    #[test]
    fn k5_a_scoped_xact_carries_its_grant_s_scope_and_home_keeps_it_for_the_entry() {
        let mut ledger = XactLedger::default();
        ledger.open_scoped(Version(10), [4; 32], ShardId(1), 3, participants(&[1, 2]), scope()).unwrap();
        ledger.ack(ShardId(2), Version(10)).unwrap();
        let other = ScopedErase { plan: [9; 32], ..scope() };
        assert!(ledger.admit(ShardId(1), 3, Version(11), &scoped_xact(10, XactOutcome::Commit, &[(1, b"a"), (2, b"b")], None)).is_err());
        assert!(ledger.admit(ShardId(1), 3, Version(11), &scoped_xact(10, XactOutcome::Commit, &[(1, b"a"), (2, b"b")], Some(other))).is_err());
        assert!(ledger.admit(ShardId(1), 3, Version(11), &scoped_xact(10, XactOutcome::Refuse, &[(1, b""), (2, b"")], Some(scope()))).is_err());
        let committed = scoped_xact(10, XactOutcome::Commit, &[(1, b"a"), (2, b"b")], Some(scope()));
        ledger.admit(ShardId(1), 3, Version(11), &committed).unwrap();
        assert!(ledger.scoped_landed(Version(10)).is_none(), "undecided until the Xact lands");
        ledger.landed(ShardId(1), &committed);
        let landed = ledger.scoped_landed(Version(10)).unwrap();
        assert_eq!((landed.end, landed.writes.len(), landed.scope.clone()), (XactEnd::Commit, 2, Some(scope())));
        ledger.forget_scoped(Version(10));
        assert!(ledger.scoped_landed(Version(10)).is_none());

        let mut plain = XactLedger::default();
        open(&mut plain, 20, 1, &[1, 2]);
        assert!(plain.admit(ShardId(1), 3, Version(21), &scoped_xact(20, XactOutcome::Refuse, &[(1, b""), (2, b"")], Some(scope()))).is_err());
    }

    /// SHARD-v2 §5.1 K5: a scoped erase whose family, anchors and writes lie at its coordinator alone is still an `Xact`; one
    /// whose grant was never made durable is voided, and home records the void for the entry order (K8).
    #[test]
    fn k5_a_scoped_erase_may_hold_its_coordinator_alone_and_a_voided_one_is_settled() {
        let mut ledger = XactLedger::default();
        ledger.open_scoped(Version(10), [4; 32], ShardId(1), 3, participants(&[1]), scope()).unwrap();
        assert!(ledger.open(Version(12), [4; 32], ShardId(1), 3, participants(&[1])).is_err(), "an unscoped one names another");
        ledger.void(Version(10));
        assert_eq!(ledger.scoped_landed(Version(10)).map(|landed| landed.end), Some(XactEnd::Void));
    }

    #[test]
    fn a_transaction_holds_each_participant_until_its_copy_lands_and_commits_only_acknowledged() {
        let mut ledger = XactLedger::default();
        assert!(ledger.open(Version(10), [4; 32], ShardId(1), 3, participants(&[1])).is_err(), "a lone coordinator is no cross-shard transaction");
        open(&mut ledger, 10, 1, &[0, 1]);
        assert!(ledger.take_waiting().is_empty(), "nothing is owed before the decision");
        assert!(ledger.holds(ShardId(0)) && ledger.holds(ShardId(1)) && !ledger.holds(ShardId(2)));
        assert!(ledger.open_through(ShardId(0), Version(10)) && !ledger.open_through(ShardId(0), Version(9)));
        assert_eq!(ledger.unacked(ShardId(0)), vec![Version(10)]);
        assert_eq!(ledger.unacked(ShardId(1)), Vec::<Version>::new(), "the coordinator holds from the opening");
        assert_eq!(ledger.ready(Version(10)), None);
        assert_eq!(ledger.predicted_participants(Version(10)), Some(participants(&[0, 1])));
        let listed = ledger.owed_entries(&BTreeSet::new(), false);
        assert_eq!(listed, vec![(Version(10), MarkGrant { shard: ShardId(0), version: 10, owed: Some(ShardId(1)) })],
            "the Mark lists each participant but the coordinator at v, naming the coordinator");
        assert!(ledger.owed_entries(&BTreeSet::from([Version(10)]), false).is_empty(), "a delta lists a transaction once");
        assert_eq!(ledger.owed_entries(&BTreeSet::from([Version(10)]), true), listed, "a full Mark lists every open transaction");

        let committed = xact(10, XactOutcome::Commit, &[(0, &[9]), (1, &[8])]);
        assert_eq!(ledger.admit(ShardId(1), 3, Version(11), &committed).unwrap_err().code, rtdb_writer::errors::SHARD_STALE,
            "a committed Xact waits for every hold's acknowledgement");
        assert!(ledger.ack(ShardId(0), Version(10)).unwrap());
        assert!(!ledger.ack(ShardId(0), Version(10)).unwrap(), "an acknowledgement is new once");
        assert_eq!(ledger.ready(Version(10)), Some(Ok(())));
        assert!(ledger.admit(ShardId(2), 3, Version(11), &committed).is_err(), "only the coordinator appends the Xact");
        assert!(ledger.admit(ShardId(1), 2, Version(11), &committed).is_err(), "under the epoch the transaction opened under");
        assert!(ledger.admit(ShardId(1), 3, Version(12), &committed).is_err(), "at the version after v");
        let foreign = xact(10, XactOutcome::Commit, &[(0, &[9]), (5, &[9])]);
        assert!(ledger.admit(ShardId(1), 3, Version(11), &foreign).is_err(), "it names the participants exactly");
        let partial = xact(10, XactOutcome::Commit, &[(1, &[8])]);
        assert!(ledger.admit(ShardId(1), 3, Version(11), &partial).is_err(), "it names every participant");
        ledger.admit(ShardId(1), 3, Version(11), &committed).unwrap();
        let copy = Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Void });
        assert!(ledger.admit(ShardId(1), 3, Version(5), &copy).is_err(), "no writer submits a copy");

        assert!(ledger.landed(ShardId(1), &committed));
        assert_eq!(ledger.end(Version(10)), Some(XactEnd::Commit));
        assert!(ledger.admit(ShardId(1), 3, Version(11), &committed).is_err(), "a transaction is decided once");
        assert!(!ledger.holds(ShardId(1)), "the coordinator's Xact is its copy");
        assert_eq!(ledger.take_waiting(), vec![Owed { shard: ShardId(0), v: Version(10) }]);
        let share = ledger.record(Owed { shard: ShardId(0), v: Version(10) }).unwrap();
        assert_eq!(share, Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Xact { share: vec![9], sections: Vec::new() } }));
        assert!(ledger.landed(ShardId(0), &share));
        assert!(!ledger.holds(ShardId(0)) && !ledger.open_through(ShardId(0), Version(10)));
        assert_eq!(ledger.end(Version(10)), Some(XactEnd::Commit), "the end outlives the transaction");
    }

    /// SHARD-v2 R56: a participant whose share writes nothing only read. It owes no copy once the transaction commits, its
    /// hold lifts with the decision, no Mark lists it as owing `v` (V5′), and the transaction closes without it. A refusal
    /// is still copied by every participant.
    #[test]
    fn a_participant_whose_share_writes_nothing_owes_no_copy_and_does_not_hold_the_transaction_open() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[0, 1, 2]);
        assert!(ledger.holds(ShardId(2)), "a predicted participant is held until the decision");
        assert!(ledger.ack(ShardId(0), Version(10)).unwrap() && ledger.ack(ShardId(2), Version(10)).unwrap());
        let committed = xact(10, XactOutcome::Commit, &[(0, &[9]), (1, &[8]), (2, &[])]);
        ledger.admit(ShardId(1), 3, Version(11), &committed).unwrap();
        ledger.landed(ShardId(1), &committed);
        assert_eq!(ledger.end(Version(10)), Some(XactEnd::Commit));
        assert_eq!(ledger.take_waiting(), vec![Owed { shard: ShardId(0), v: Version(10) }], "only the writer is owed its copy");
        assert!(!ledger.holds(ShardId(2)) && !ledger.open_through(ShardId(2), Version(10)), "the reader takes no hold past the decision");
        assert!(ledger.holds(ShardId(0)), "the writer stays held until its copy lands (X4)");
        assert_eq!(ledger.owed_entries(&BTreeSet::new(), true),
            vec![(Version(10), MarkGrant { shard: ShardId(0), version: 10, owed: Some(ShardId(1)) })],
            "a Mark lists the writer at v and never the reader");
        assert!(ledger.may_end(ShardId(0), Version(10)));
        let share = Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Xact { share: vec![9], sections: Vec::new() } });
        assert!(ledger.landed(ShardId(0), &share));
        assert_eq!(ledger.end(Version(10)), Some(XactEnd::Commit));
        assert_eq!(ledger.open_floor(ShardId(1)), None, "the coordinator's trim floor no longer waits on the reader (X9)");

        let mut refused = XactLedger::default();
        open(&mut refused, 20, 1, &[0, 1, 2]);
        refused.landed(ShardId(1), &xact(20, XactOutcome::Refuse, &[(0, &[]), (1, &[]), (2, &[])]));
        let mut owed = refused.take_waiting();
        owed.sort_by_key(|owed| owed.shard);
        assert_eq!(owed, vec![Owed { shard: ShardId(0), v: Version(20) }, Owed { shard: ShardId(2), v: Version(20) }],
            "a Refuse is copied by every participant, readers included");
    }

    #[test]
    fn a_refusal_is_a_record_every_participant_copies() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[0, 1, 2]);
        let payload = xact(10, XactOutcome::Refuse, &[(0, &[1]), (1, &[]), (2, &[])]);
        assert!(ledger.admit(ShardId(1), 3, Version(11), &payload).is_err(), "a Refuse carries no writes");
        let refuse = xact(10, XactOutcome::Refuse, &[(0, &[]), (1, &[]), (2, &[])]);
        ledger.admit(ShardId(1), 3, Version(11), &refuse).unwrap();
        ledger.landed(ShardId(1), &refuse);
        assert_eq!(ledger.end(Version(10)), Some(XactEnd::Refuse));
        let mut owed = ledger.take_waiting();
        owed.sort_by_key(|owed| owed.shard);
        assert_eq!(owed.len(), 2, "the coordinator's Xact is its own copy");
        assert_eq!(ledger.record(owed[0]).unwrap(), Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Refuse }));
    }

    #[test]
    fn copies_land_in_version_order_on_each_participant() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[0, 1]);
        open(&mut ledger, 20, 2, &[0, 2]);
        ledger.landed(ShardId(2), &Record::Shard(ShardRecord::Xact {
            v: 20, transaction: [4; 32], coordinator: ShardId(2), outcome: XactOutcome::Refuse,
            writes: vec![share(20, ShardId(2), ShardId(2), &[])],
            scoped: None,
        }));
        assert!(!ledger.may_end(ShardId(0), Version(20)), "transaction 10 has not ended on shard 0");
        assert!(!ledger.may_end(ShardId(0), Version(10)), "transaction 10 is undecided");
        ledger.landed(ShardId(1), &xact(10, XactOutcome::Refuse, &[(0, &[]), (1, &[])]));
        assert!(!ledger.may_end(ShardId(0), Version(20)));
        ledger.landed(ShardId(0), &Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Refuse }));
        assert!(ledger.may_end(ShardId(0), Version(20)));
    }

    /// SHARD-v2 R60 L2, L3: a succession decides every undecided transaction above its cut that names the lost shard undone by cut,
    /// owing no copy (no `Void` over a `Commit`), releasing A20's wait and the X9 floor, and leaves the rest as they were.
    #[test]
    fn an_undecided_transaction_naming_an_owner_past_x8_is_found_below_a_version() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[0, 1]);
        open(&mut ledger, 20, 2, &[0, 2]);
        let unreachable = BTreeSet::from([ShardId(2)]);
        assert_eq!(ledger.undecided_naming(Version(15), &unreachable), None, "a global below the transaction never waits on it");
        assert_eq!(ledger.undecided_naming(Version(21), &unreachable), Some(ShardId(2)));
        assert_eq!(ledger.undecided_naming(Version(21), &BTreeSet::from([ShardId(0)])), Some(ShardId(0)), "a participant is named too");
        assert_eq!(ledger.undecided_naming(Version(21), &BTreeSet::new()), None);
        ledger.undo_by_cut(ShardId(2), Version(15));
        assert_eq!(ledger.undecided_naming(Version(21), &unreachable), None, "the declaration decides what M2 refused on");
    }

    #[test]
    fn a_succession_undoes_by_cut_the_lost_shard_s_transactions_above_the_cut() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[0, 1]);
        open(&mut ledger, 20, 1, &[1, 2]);
        open(&mut ledger, 30, 2, &[0, 2]);
        open(&mut ledger, 40, 2, &[1, 2]);
        ledger.undo_by_cut(ShardId(1), Version(15));
        assert_eq!(ledger.end(Version(10)), None, "a transaction at or below the cut stays for the successor to re-send");
        assert_eq!(ledger.end(Version(20)), Some(XactEnd::Void), "the lost coordinator's transaction above the cut is undone");
        assert_eq!(ledger.end(Version(40)), Some(XactEnd::Void), "one naming the lost shard as a participant is undone too");
        assert_eq!(ledger.end(Version(30)), None, "one that names no lost shard is not the cut's");
        assert!(ledger.take_waiting().iter().all(|owed| owed.v != Version(20) && owed.v != Version(40)), "no copy is owed for an undone one");
        assert!(ledger.undecided_below(Version(31)), "the transaction that names no lost shard still holds A20");
        assert!(!ledger.undecided_below(Version(10)) && ledger.undecided_below(Version(11)));
        assert_eq!(ledger.open_floor(ShardId(1)), Some(Version(10)), "the X9 floor above the cut is released");
    }

    /// X7: the installed end decides. A fence voids the fenced epoch's undecided transactions and leaves a decided one
    /// decided; a reseat voids every transaction whose `Xact` its log does not hold.
    #[test]
    fn the_installed_end_decides_a_transaction_its_xact_did_not() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[0, 1]);
        open(&mut ledger, 20, 1, &[1, 2]);
        open(&mut ledger, 30, 2, &[1, 2]);
        ledger.landed(ShardId(1), &xact(20, XactOutcome::Commit, &[(1, &[7]), (2, &[])]));
        assert_eq!(ledger.undecided_of(ShardId(1)), Some(Version(10)));
        assert!(ledger.undecided_below(Version(11)) && !ledger.undecided_below(Version(10)));
        ledger.installed(ShardId(1), 4);
        assert_eq!(ledger.end(Version(10)), Some(XactEnd::Void));
        assert_eq!(ledger.end(Version(20)), Some(XactEnd::Commit), "an Xact before the fence commits");
        assert_eq!(ledger.end(Version(30)), None, "another coordinator's transaction is not its fence's");
        assert!(ledger.ready(Version(10)).unwrap().is_err());

        let frames = vec![
            (Version(21), ShardId(2), Record::Shard(ShardRecord::Xact {
                v: 20, transaction: [20; 32], coordinator: ShardId(2), outcome: XactOutcome::Commit,
                writes: vec![share(20, ShardId(2), ShardId(1), &[7]), share(20, ShardId(2), ShardId(2), &[6])],
                scoped: None,
            })),
        ];
        let predicted = BTreeMap::from([(Version(10), Predicted { coordinator: ShardId(1), participants: participants(&[0, 1]) })]);
        let mut resumed = XactLedger::resumed(&frames, &predicted, []);
        assert_eq!(resumed.end(Version(10)), None, "no Xact in the log: the reseat does not void it, its coordinator's stream may hold it");
        assert_eq!(resumed.undecided_coordinators(), participants(&[1]));
        resumed.installed(ShardId(1), u64::MAX);
        assert_eq!(resumed.end(Version(10)), Some(XactEnd::Void), "the coordinator's installed end holds no Xact: it voids");
        assert_eq!(resumed.end(Version(20)), Some(XactEnd::Commit));
        let mut owed = resumed.take_waiting();
        owed.sort_by_key(|owed| (owed.v, owed.shard));
        assert_eq!(owed, vec![
            Owed { shard: ShardId(0), v: Version(10) }, Owed { shard: ShardId(1), v: Version(10) },
            Owed { shard: ShardId(1), v: Version(20) },
        ], "the coordinator of transaction 20 copied it with its Xact");
        assert_eq!(resumed.record(Owed { shard: ShardId(1), v: Version(20) }).unwrap(),
            Record::Shard(ShardRecord::Copy { v: 20, kind: CopyKind::Xact { share: vec![7], sections: Vec::new() } }));
    }

    #[test]
    fn a_refused_copy_is_owed_again_and_a_lost_one_waits_for_the_stream() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[0, 1]);
        ledger.landed(ShardId(1), &xact(10, XactOutcome::Refuse, &[(0, &[]), (1, &[])]));
        ledger.take_waiting();
        let refuse = Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Refuse });
        assert!(!ledger.refused(ShardId(0), &refuse, Some(Version(12))));
        assert!(ledger.take_waiting().is_empty(), "a lost copy may have landed");
        assert_eq!(ledger.lost(), vec![(ShardId(0), Version(10), Version(12))]);
        for _ in 0..IMMEDIATE_RETRIES {
            assert!(ledger.refused(ShardId(0), &refuse, None), "a refused copy is retried at once");
            assert_eq!(ledger.take_waiting(), vec![Owed { shard: ShardId(0), v: Version(10) }]);
        }
        assert!(!ledger.refused(ShardId(0), &refuse, None), "a refusal that keeps recurring waits for the next landing");
        assert_eq!(ledger.take_waiting(), vec![Owed { shard: ShardId(0), v: Version(10) }], "it stays owed");
    }

    /// A lost copy is decided by reading its participant's stream back once the log's end is final: one that landed
    /// ends the transaction there, one that did not is owed again, and neither is appended twice.
    #[test]
    fn a_lost_copy_is_owed_again_only_once_the_stream_shows_it_did_not_land() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[0, 1, 2]);
        ledger.landed(ShardId(1), &xact(10, XactOutcome::Refuse, &[(0, &[]), (1, &[]), (2, &[])]));
        ledger.take_waiting();
        let refuse = Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Refuse });
        ledger.refused(ShardId(0), &refuse, Some(Version(10)));
        ledger.refused(ShardId(2), &refuse, Some(Version(11)));
        assert!(ledger.holds(ShardId(0)) && ledger.holds(ShardId(2)), "a lost copy holds its participant");

        ledger.landed(ShardId(0), &refuse);
        ledger.not_landed(ShardId(0), Version(10));
        assert!(ledger.take_waiting().is_empty(), "the stream held it: it is not appended again");
        ledger.not_landed(ShardId(2), Version(10));
        assert_eq!(ledger.take_waiting(), vec![Owed { shard: ShardId(2), v: Version(10) }]);
        assert!(ledger.lost().is_empty());
    }

    fn unsettled(v: u64, held_at: u64, terminal_at: u64) -> held::UnsettledHold {
        held::UnsettledHold {
            v: Version(v), coordinator: ShardId(1), coordinator_epoch: 3, transaction: [4; 32],
            slots: take::HolderSlots { held_at: Version(held_at), terminal_at: Version(terminal_at) },
            terminal_time: rtdb_value::timestamp::Timestamp(215),
        }
    }

    fn undecided(v: u64, holders: &[(u32, u64, u64)]) -> crate::UndecidedGrant {
        crate::UndecidedGrant {
            v: Version(v),
            holders: holders.iter().map(|&(shard, held_at, terminal_at)| {
                (ShardId(shard), take::HolderSlots { held_at: Version(held_at), terminal_at: Version(terminal_at) })
            }).collect(),
        }
    }

    /// The Mark of a resumed home names holders 2 and 3 of the transaction 1 coordinates at 12.
    fn resumed_with_mark() -> XactLedger {
        let predicted = BTreeMap::from([(Version(12), Predicted { coordinator: ShardId(1), participants: participants(&[2, 3]) })]);
        XactLedger::resumed(&[], &predicted, [])
    }

    /// Shell `resumed-home-relearns-slots` (R87 X.37.2): home fails over with holders at h_p and t_p, holder 2's `Held` landed
    /// and holder 3's hold unsent. Holder 2 is relearned at its own slots and its terminal lands at t_p; holder 3 is released,
    /// owes nothing, and the coordinator is answered hold-dead.
    #[test]
    fn x37_resumed_home_relearns_a_landed_held_and_releases_an_unsent_one() {
        let mut ledger = resumed_with_mark();
        assert_eq!(ledger.ready(Version(12)), None, "a Mark acknowledges no holder");
        let terminal = ledger.relearn_held(ShardId(2), &unsettled(12, 8, 15), 7, rtdb_value::timestamp::Timestamp(208), Some(7)).unwrap();
        assert_eq!(terminal, Some(Version(15)));
        assert!(ledger.is_held(Version(12), ShardId(2)));
        assert_eq!(ledger.terminal_slot(Owed { shard: ShardId(2), v: Version(12) }, 7), Some((Version(15), rtdb_value::timestamp::Timestamp(215))));

        let listed = BTreeMap::from([(ShardId(1), vec![undecided(12, &[(2, 8, 15), (3, 9, 16)])])]);
        assert_eq!(ledger.fold_round(&listed).unwrap(), Vec::<Version>::new());
        let Some(Err(dead)) = ledger.ready(Version(12)) else { panic!("the coordinator is answered hold-dead") };
        assert_eq!(dead.code, crate::errors::HOLD_DEAD);
        assert_eq!(ledger.reserved(Version(12), ShardId(3)), None, "the released holder's slots are holes");

        assert!(ledger.landed(ShardId(1), &xact(12, XactOutcome::Refuse, &[(1, b""), (2, b""), (3, b"")])));
        assert_eq!(ledger.take_waiting(), vec![Owed { shard: ShardId(2), v: Version(12) }], "only the holder that held owes its terminal");
        assert_eq!(ledger.terminal_slot(Owed { shard: ShardId(2), v: Version(12) }, 7), Some((Version(15), rtdb_value::timestamp::Timestamp(215))));
    }

    /// Shell `resumed-home-relearns-slots`, mutant "admit a grant before the round folds holder answers": until the fold, a holder
    /// the Mark names is not acknowledged, so the coordinator's commit is not admitted on the Mark's word.
    #[test]
    fn x37_a_resumed_ledger_admits_no_commit_on_a_marks_word() {
        let mut ledger = resumed_with_mark();
        ledger.relearn_held(ShardId(2), &unsettled(12, 8, 15), 7, rtdb_value::timestamp::Timestamp(208), Some(7)).unwrap();
        let holder = |shard: u32, held_at: u64, terminal_at: u64, payload: &[u8]| Share {
            kind: ShareKind::Holder(take::HolderSlots { held_at: Version(held_at), terminal_at: Version(terminal_at) }),
            hold: None, shard: ShardId(shard), payload: payload.to_vec(), sections: Vec::new(),
        };
        let commit = Record::Shard(ShardRecord::Xact {
            v: 12, transaction: [4; 32], coordinator: ShardId(1), outcome: XactOutcome::Commit, scoped: None,
            writes: vec![
                Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: b"c".to_vec(), sections: Vec::new() },
                holder(2, 8, 15, b"a"), holder(3, 9, 16, b"b"),
            ],
        });
        // Guessed fixture: the frame lands at v + 1 under the coordinator epoch the relearned `Held` names.
        assert!(ledger.admit(ShardId(1), 3, Version(13), &commit).is_err(), "holder 3 has not acknowledged");
    }

    /// Mutant "slots taken from the Mark": a holder relearns its slots only from its own `Held`, and a coordinator that
    /// disagrees with them is `LOG_CORRUPTED`, as is another digest `xact-digest-mismatch`.
    #[test]
    fn x37_the_round_refuses_disagreeing_slots_and_digests() {
        let mut ledger = resumed_with_mark();
        ledger.relearn_held(ShardId(2), &unsettled(12, 8, 15), 7, rtdb_value::timestamp::Timestamp(208), Some(7)).unwrap();
        let disagreeing = BTreeMap::from([(ShardId(1), vec![undecided(12, &[(2, 9, 15)])])]);
        assert_eq!(ledger.fold_round(&disagreeing).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);

        let mut other = unsettled(12, 9, 16);
        other.transaction = [5; 32];
        assert_eq!(ledger.relearn_held(ShardId(3), &other, 7, rtdb_value::timestamp::Timestamp(209), Some(7)).unwrap_err().code,
            crate::errors::XACT_DIGEST_MISMATCH);
    }

    /// A fence since the `Held` released its slots (T1): the holder is relearned held, and its terminal takes the successor's
    /// first granted version (X.4), never the old terminal slot.
    #[test]
    fn x37_a_held_of_a_fenced_epoch_is_relearned_without_its_slots() {
        let mut ledger = resumed_with_mark();
        let terminal = ledger.relearn_held(ShardId(2), &unsettled(12, 8, 15), 7, rtdb_value::timestamp::Timestamp(208), Some(8)).unwrap();
        assert_eq!(terminal, None);
        assert!(ledger.is_held(Version(12), ShardId(2)));
        assert_eq!(ledger.terminal_slot(Owed { shard: ShardId(2), v: Version(12) }, 8), None);
    }

    /// XD, X.21.2: a Mark-only transaction its answering coordinator does not list, and no holder reported a `Held` of, is
    /// discharged never-held and ends `Void`.
    #[test]
    fn x37_a_mark_only_xact_nobody_reports_is_discharged_never_held() {
        let mut ledger = resumed_with_mark();
        let listed = BTreeMap::from([(ShardId(1), Vec::new())]);
        assert_eq!(ledger.fold_round(&listed).unwrap(), vec![Version(12)]);
        assert_eq!(ledger.end(Version(12)), Some(XactEnd::Void));
        assert!(!ledger.holds(ShardId(2)) && !ledger.holds(ShardId(3)));
    }

    /// Home's own durable `Held`, read from its data stream as it resumes, re-enters held and acknowledged; the home epoch
    /// moved, so no reserved slot of it is outstanding (X.4).
    #[test]
    fn x37_a_resumed_home_relearns_its_own_held_from_its_data_stream() {
        let held = Record::Shard(ShardRecord::Held {
            v: 12, coordinator: ShardId(1), coordinator_epoch: 3, transaction: [4; 32], terminal_at: 15,
            terminal_time: rtdb_value::timestamp::Timestamp(215), hold: None,
        });
        let predicted = BTreeMap::from([(Version(12), Predicted { coordinator: ShardId(1), participants: participants(&[0]) })]);
        let ledger = XactLedger::resumed(&[(Version(8), ShardId::HOME, held)], &predicted, []);
        assert!(ledger.is_held(Version(12), ShardId::HOME));
        assert_eq!(ledger.ready(Version(12)), Some(Ok(())));
        assert_eq!(ledger.reserved(Version(12), ShardId::HOME), None);
    }

    /// Shell `no-slotless-holder` (R87 X.37.3): only the coordinator holds from the opening; every other participant, one
    /// whose stream lies in home's log included, is unacknowledged until its `Held` lands.
    #[test]
    fn x37_only_the_coordinator_holds_from_the_opening() {
        let mut ledger = XactLedger::default();
        open(&mut ledger, 10, 1, &[1, 2]);
        assert_eq!(ledger.unacked(ShardId(2)), vec![Version(10)]);
        assert!(ledger.unacked(ShardId(1)).is_empty());
        assert_eq!(ledger.ready(Version(10)), None);
    }

    /// Shell `no-slotless-holder` (R87 X.37.3, T1): after the round, a holder the Mark names that listed no `Held` and holds
    /// no slots is released: the coordinator is answered hold-dead, and the refusal owes it nothing.
    #[test]
    fn x37_the_round_leaves_no_holder_slotless() {
        let mut ledger = resumed_with_mark();
        ledger.relearn_held(ShardId(2), &unsettled(12, 8, 15), 7, rtdb_value::timestamp::Timestamp(208), Some(7)).unwrap();
        let listed = BTreeMap::from([(ShardId(1), vec![undecided(12, &[(2, 8, 15)])])]);
        assert_eq!(ledger.fold_round(&listed).unwrap(), Vec::<Version>::new());
        let Some(Err(dead)) = ledger.ready(Version(12)) else { panic!("the coordinator is answered hold-dead") };
        assert_eq!(dead.code, crate::errors::HOLD_DEAD);
        assert!(ledger.landed(ShardId(1), &xact(12, XactOutcome::Refuse, &[(1, b""), (2, b""), (3, b"")])));
        assert_eq!(ledger.take_waiting(), vec![Owed { shard: ShardId(2), v: Version(12) }], "the released holder owes nothing");
    }

    /// Shell `no-slotless-holder`: a transaction the log decided, whose unheld holder's terminal already landed, owes that
    /// holder nothing after the round, and closes once its held holders copy.
    #[test]
    fn x37_the_round_settles_a_decided_transactions_unheld_holder() {
        let frames = [(Version(13), ShardId(1), xact(12, XactOutcome::Refuse, &[(1, b""), (2, b"")]))];
        let mut ledger = XactLedger::resumed(&frames, &BTreeMap::new(), []);
        assert_eq!(ledger.take_waiting(), vec![Owed { shard: ShardId(2), v: Version(12) }]);
        ledger.owe(Owed { shard: ShardId(2), v: Version(12) });
        ledger.fold_round(&BTreeMap::new()).unwrap();
        assert!(ledger.take_waiting().is_empty());
        assert_eq!(ledger.end(Version(12)), Some(XactEnd::Refuse));
        assert!(!ledger.holds(ShardId(2)));
    }
}
