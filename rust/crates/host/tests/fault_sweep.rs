//! History 8: a planted fault is caught in a seeded sweep.
//!
//! Every live control of `RTDB.System.Sim.registry` (`verification/rtdb/RTDB/System/Sim/Faults.lean`) is a [`Fault`]
//! here, with the oracle that judges it ([`Judge`], Lean `Control.judge`) and the law clause that must reject it
//! ([`Caught`], Lean `Control.law`). History, linearizability, budget, settlement and split controls mutate
//! observations to challenge the judges. Calling a scalar law on a drawn value does not run a writer or replica.
//! The retirement schedule below instead takes every observation from the production key home.
//!
//! `RTDB_FAULT_SWEEP_SEED=<n>` replays one seed; `RTDB_FAULT_SWEEP_SEEDS=<count>` sweeps seeds `1..=count` (default 64)
//! and `RTDB_FAULT_SWEEP_FIRST=<n>` moves the first seed. Every failure names the control, the seed and the clause.
//!
//! The system paths no fixed history reached (09 G9/G20: replica fence → publish → settle, loss → cold → wake, park and
//! wake after a loss) are seeded in `cell.rs` and judged by `storage_law::revocations` over the incident feed.
//! `verification/rtdb/TRACE.md` § Simulation oracles maps each control to its planter and law.

use rtdb_host::simulation::history_law;
#[path = "support/storage_law.rs"]
mod storage_law;

use std::collections::BTreeMap;

use history_law::{Act, Answer, Attempt, Clause, CutObservation, History, Linearized, Read, Receipt, Row, Version};
use rtdb_domain::time::DeadlineVerdict;
use {logkeeper_law::{Lease, Stamp, stamp, witness_before}, bijection_effects::Verdict as Settled};
use storage_law::{Law, LeaseJudgement, LeaseSide, LeaseWatch, SettlementWatch, SplitReads, TimeJudgement, TimeWatch};

/// SplitMix64: the whole schedule of a run is a function of its seed and its control.
struct Rng(u64);

impl Rng {
    fn new(seed: u64, fault: Fault) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (fault as u64).wrapping_mul(0xA24B_AED4_963E_E407) ^ 0x08_5EED)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A draw in `0..n`; `n` is at least 1.
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    /// A draw in `lo..=hi`.
    fn within(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo + 1)
    }

    fn index(&mut self, len: usize) -> usize {
        usize::try_from(self.below(len as u64)).unwrap_or(0)
    }

    fn signed(&mut self, lo: u64, hi: u64) -> i64 {
        i64::try_from(self.within(lo, hi)).unwrap_or(i64::MAX)
    }
}

/// The harnessed oracle that judges a control (Lean `OracleId`; `reclamation` judges no control).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Judge {
    History,
    Linearizable,
    Bounded,
    Loss,
    Settlement,
    Fold,
    Time,
    Lease,
}

/// The law clause a planted fault must be caught by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Caught {
    History(Clause),
    Storage(Law),
}

/// One live control of `RTDB.System.Sim.registry`, by name. The 14 controls Phase 20 deleted have no variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    EarlyAck,
    ParkTrim,
    Sync,
    Damaged,
    StaleCut,
    Rate,
    ClockCmp,
    Lambda,
    Lease,
    Release,
    ReadFence,
    L13,
    L4,
    ActivateUnaddressedDirect,
    Nc20,
    Overwrite,
    ObjFake,
    Expiry,
    Keys,
    Repeat,
    Stamp,
    Forget,
    Guard,
    Floor,
    Walk,
    Publish,
    Sp1StewardWrites,
    Declared,
    Charge,
    WakeUnadmitted,
    J8Nest,
    J20Regional,
    TwoDeciders,
    Sp3TwoLive,
    Sp3RenewRead,
    SameZoneCopies,
    Sp4LazyExtend,
    Sp4EarlyAck,
}

impl Fault {
    /// In registry order (`RTDB.System.Sim.controls`).
    const ALL: [Fault; 38] = [
        Fault::EarlyAck,
        Fault::ParkTrim,
        Fault::Sync,
        Fault::Damaged,
        Fault::StaleCut,
        Fault::Rate,
        Fault::ClockCmp,
        Fault::Lambda,
        Fault::Lease,
        Fault::Release,
        Fault::ReadFence,
        Fault::L13,
        Fault::L4,
        Fault::ActivateUnaddressedDirect,
        Fault::Nc20,
        Fault::Overwrite,
        Fault::ObjFake,
        Fault::Expiry,
        Fault::Keys,
        Fault::Repeat,
        Fault::Stamp,
        Fault::Forget,
        Fault::Guard,
        Fault::Floor,
        Fault::Walk,
        Fault::Publish,
        Fault::Sp1StewardWrites,
        Fault::Declared,
        Fault::Charge,
        Fault::WakeUnadmitted,
        Fault::J8Nest,
        Fault::J20Regional,
        Fault::TwoDeciders,
        Fault::Sp3TwoLive,
        Fault::Sp3RenewRead,
        Fault::SameZoneCopies,
        Fault::Sp4LazyExtend,
        Fault::Sp4EarlyAck,
    ];

    /// The control's name in `RTDB.System.Sim.registry`.
    fn name(self) -> &'static str {
        match self {
            Self::EarlyAck => "NC-EARLYACK",
            Self::ParkTrim => "NC-PARKTRIM",
            Self::Sync => "NC-SYNC",
            Self::Damaged => "NC-DAMAGED",
            Self::StaleCut => "NC-STALECUT",
            Self::Rate => "NC-RATE",
            Self::ClockCmp => "NC-CLOCKCMP",
            Self::Lambda => "NC-LAMBDA",
            Self::Lease => "NC-LEASE",
            Self::Release => "NC-RELEASE",
            Self::ReadFence => "NC-READFENCE",
            Self::L13 => "NC-L13",
            Self::L4 => "NC-L4",
            Self::ActivateUnaddressedDirect => "NC-ACTIVATE-UNADDRESSED-DIRECT",
            Self::Nc20 => "NC20",
            Self::Overwrite => "NC-OVERWRITE",
            Self::ObjFake => "NC-OBJ-FAKE",
            Self::Expiry => "NC-EXPIRY",
            Self::Keys => "NC-KEYS",
            Self::Repeat => "NC-REPEAT",
            Self::Stamp => "NC-STAMP",
            Self::Forget => "NC-FORGET",
            Self::Guard => "NC-GUARD",
            Self::Floor => "NC-FLOOR",
            Self::Walk => "NC-WALK",
            Self::Publish => "NC-PUBLISH",
            Self::Sp1StewardWrites => "NC-SP1-STEWARD-WRITES",
            Self::Declared => "NC-DECLARED",
            Self::Charge => "NC-CHARGE",
            Self::WakeUnadmitted => "NC-WAKE-UNADMITTED",
            Self::J8Nest => "NC-J8-NEST",
            Self::J20Regional => "NC-J20-REGIONAL",
            Self::TwoDeciders => "NC-TWO-DECIDERS",
            Self::Sp3TwoLive => "NC-SP3-TWOLIVE",
            Self::Sp3RenewRead => "NC-SP3-RENEWREAD",
            Self::SameZoneCopies => "NC-SAME-ZONE-COPIES",
            Self::Sp4LazyExtend => "NC-SP4-LAZYEXTEND",
            Self::Sp4EarlyAck => "NC-SP4-EARLYACK",
        }
    }

    /// `Control.judge`.
    fn judge(self) -> Judge {
        match self {
            Self::EarlyAck
            | Self::Sync
            | Self::Damaged
            | Self::Keys
            | Self::Repeat
            | Self::Guard
            | Self::Sp1StewardWrites
            | Self::SameZoneCopies => Judge::History,
            Self::StaleCut | Self::ReadFence => Judge::Linearizable,
            Self::Declared | Self::Charge | Self::WakeUnadmitted | Self::J8Nest => Judge::Bounded,
            Self::ParkTrim | Self::Forget | Self::Sp4LazyExtend | Self::Sp4EarlyAck => Judge::Loss,
            Self::L13 | Self::TwoDeciders | Self::Sp3TwoLive => Judge::Settlement,
            Self::Overwrite | Self::ObjFake | Self::Floor | Self::Walk | Self::Publish => Judge::Fold,
            Self::ClockCmp | Self::Lambda | Self::Expiry | Self::Stamp => Judge::Time,
            Self::Rate
            | Self::Lease
            | Self::Release
            | Self::L4
            | Self::ActivateUnaddressedDirect
            | Self::Nc20
            | Self::J20Regional
            | Self::Sp3RenewRead => Judge::Lease,
        }
    }

    /// The clause of `Control.law` that must reject the planted run.
    fn law(self) -> Caught {
        match self {
            Self::EarlyAck | Self::Sync | Self::Damaged | Self::SameZoneCopies => Caught::History(Clause::AcknowledgedDurable),
            Self::Keys | Self::Repeat => Caught::History(Clause::TagsNameOneVersion),
            Self::Guard => Caught::History(Clause::VersionsTile),
            Self::Sp1StewardWrites => Caught::History(Clause::VersionsHaveAuthors),
            Self::StaleCut => Caught::History(Clause::ReadsAtCut),
            Self::ReadFence => Caught::History(Clause::ReadsAboveFloor),
            _ => Caught::Storage(match self.judge() {
                Judge::Bounded => Law::BoundedResources,
                Judge::Loss => Law::DeclaredLoss,
                Judge::Settlement => Law::Settlement,
                Judge::Fold => Law::SplitReads,
                Judge::Time => Law::WitnessedTime,
                Judge::Lease => Law::Lease,
                Judge::History | Judge::Linearizable => unreachable!("history clauses are named above"),
            }),
        }
    }
}

/// What a judge said of one run: its whole verdict, and the verdict of the clause the control names.
struct Judged {
    whole: Result<(), Caught>,
    clause: Result<(), Caught>,
}

impl Judged {
    fn one(verdict: storage_law::Verdict) -> Self {
        let caught = verdict.map_err(|violation| Caught::Storage(violation.law));
        Self { whole: caught, clause: caught }
    }

    fn history(whole: history_law::Verdict, clause: history_law::Verdict) -> Self {
        Self {
            whole: whole.map_err(|violation| Caught::History(violation.clause)),
            clause: clause.map_err(|violation| Caught::History(violation.clause)),
        }
    }
}

/// Runs `fault`'s schedule for `seed`, lawful or with the fault planted.
fn sweep(fault: Fault, seed: u64, planted: bool) -> Judged {
    let mut rng = Rng::new(seed, fault);
    let plant = planted.then_some(fault);
    match fault.judge() {
        Judge::History => history_run(&mut rng, plant),
        Judge::Linearizable => linearized_run(&mut rng, plant),
        Judge::Bounded => bounded_run(&mut rng, plant),
        Judge::Loss => loss_run(&mut rng, plant),
        Judge::Settlement => settlement_run(&mut rng, plant),
        Judge::Fold => fold_run(&mut rng, plant),
        Judge::Time => time_run(&mut rng, plant),
        Judge::Lease => lease_run(&mut rng, plant),
    }
}

fn seeds() -> std::ops::RangeInclusive<u64> {
    let read = |name: &str| std::env::var(name).ok().and_then(|value| value.parse::<u64>().ok());
    if let Some(seed) = read("RTDB_FAULT_SWEEP_SEED") {
        return seed..=seed;
    }
    let first = read("RTDB_FAULT_SWEEP_FIRST").unwrap_or(1);
    first..=first + read("RTDB_FAULT_SWEEP_SEEDS").unwrap_or(64).max(1) - 1
}

#[test]
fn every_control_is_caught_in_a_seeded_sweep() {
    for fault in Fault::ALL {
        for seed in seeds() {
            let lawful = sweep(fault, seed, false);
            assert_eq!(
                lawful.whole,
                Ok(()),
                "{} seed {seed}: the lawful schedule is rejected (replay: RTDB_FAULT_SWEEP_SEED={seed})",
                fault.name()
            );
            let planted = sweep(fault, seed, true);
            assert_eq!(
                planted.clause,
                Err(fault.law()),
                "{} seed {seed}: the planted fault escapes its law (replay: RTDB_FAULT_SWEEP_SEED={seed})",
                fault.name()
            );
            assert!(planted.whole.is_err(), "{} seed {seed}: the judge accepts the planted run", fault.name());
        }
    }
}

/// The sweep's table is the registry's: 38 controls, unique names, each judged by its catalogue oracle. The Lean side is
/// `RTDB.System.Sim.unique_controls` and `every_class_controlled`; the names here must match `Control.name` literally.
#[test]
fn the_sweep_covers_every_live_control_once() {
    let mut names: Vec<&str> = Fault::ALL.iter().map(|fault| fault.name()).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), Fault::ALL.len());
    for fault in Fault::ALL {
        assert_eq!(Fault::ALL.iter().filter(|other| **other == fault).count(), 1, "{}", fault.name());
    }
}

// ---- history (`RTDB.System.Sim.HostHistory`) ---------------------------------------------------------------------

/// A seeded bitemporal history: keys inserted and incremented by acknowledged writes, each version tiling the next, and
/// one AS-OF read answered exactly. The plants drop acknowledged versions (`acknowledgedDurable`), apply a retried tag
/// twice or across keys (`tagsNameOneVersion`), let two custodians keep a row open at once (`versionsTile`) or let a
/// steward write a version no client wrote (`versionsHaveAuthors`).
fn history_run(rng: &mut Rng, plant: Option<Fault>) -> Judged {
    let mut attempts = Vec::new();
    let mut versions: Vec<Version> = Vec::new();
    let mut at = 1_000;
    let keys = 2 + rng.below(3);
    for key in 1..=i64::try_from(keys).unwrap_or(2) {
        at += rng.signed(1, 10);
        let tag = format!("k{key}-0");
        attempts.push(Attempt { act: Act::Insert { key, tag: tag.clone() }, answer: Answer::Committed(at) });
        versions.push(Version { row: Row { id: key, val: tag, n: 0 }, from: at, to: None });
        for n in 1..=i64::try_from(rng.below(4)).unwrap_or(0) {
            at += rng.signed(1, 10);
            let tag = format!("k{key}-{n}");
            attempts.push(Attempt { act: Act::Increment { key, tag: tag.clone() }, answer: Answer::Committed(at) });
            if let Some(last) = versions.iter_mut().rev().find(|version| version.row.id == key) {
                last.to = Some(at);
            }
            versions.push(Version { row: Row { id: key, val: tag, n }, from: at, to: None });
        }
    }
    let last_of = |versions: &[Version], key: i64| versions.iter().rposition(|version| version.row.id == key);
    let key_count = i64::try_from(keys).unwrap_or(2);
    let pick = |rng: &mut Rng| 1 + i64::try_from(rng.below(keys)).unwrap_or(0);
    match plant {
        None => {}
        Some(Fault::EarlyAck) => {
            versions.pop();
        }
        Some(Fault::Sync) => {
            let key = pick(rng);
            if let Some(index) = last_of(&versions, key) {
                versions.remove(index);
            }
        }
        Some(Fault::Damaged) => {
            let key = pick(rng);
            versions.retain(|version| version.row.id != key);
        }
        Some(Fault::SameZoneCopies) => {
            let first = pick(rng);
            let second = 1 + (first % key_count);
            for key in [first, second] {
                if let Some(index) = last_of(&versions, key) {
                    versions.remove(index);
                }
            }
        }
        Some(Fault::Repeat) => {
            let key = pick(rng);
            if let Some(index) = last_of(&versions, key) {
                at += rng.signed(1, 10);
                let again = Version { row: versions[index].row.clone(), from: at, to: None };
                versions[index].to = Some(at);
                versions.push(again);
            }
        }
        Some(Fault::Keys) => {
            let first = pick(rng);
            let second = 1 + (first % key_count);
            if let (Some(a), Some(b)) = (last_of(&versions, first), last_of(&versions, second)) {
                versions[a].row.val = versions[b].row.val.clone();
            }
        }
        Some(Fault::Guard) => {
            let key = pick(rng);
            if let Some(index) = last_of(&versions, key) {
                let held = versions[index].clone();
                let tag = format!("k{key}-guard");
                let from = held.from + 1;
                attempts.push(Attempt { act: Act::Increment { key, tag: tag.clone() }, answer: Answer::Committed(from) });
                versions.push(Version { row: Row { id: key, val: tag, n: held.row.n + 1 }, from, to: None });
            }
        }
        Some(Fault::Sp1StewardWrites) => {
            at += rng.signed(1, 10);
            versions.push(Version { row: Row { id: 999, val: "steward".into(), n: 0 }, from: at, to: None });
        }
        Some(other) => unreachable!("{} is not a history control", other.name()),
    }
    let cut = 1_000 + rng.signed(0, u64::try_from(at - 1_000).unwrap_or(0));
    let rows: Vec<Row> = versions
        .iter()
        .filter(|version| version.from <= cut && version.to.is_none_or(|to| cut < to))
        .map(|version| version.row.clone())
        .collect();
    let history = History {
        attempts: &attempts,
        versions: &versions,
        reads: vec![Read { label: "as-of", cut: Some(cut), rows: &rows }],
        balances: Vec::new(),
        opening_total: 0,
    };
    let clause = match plant {
        Some(Fault::EarlyAck | Fault::Sync | Fault::Damaged | Fault::SameZoneCopies) => history.acknowledged_durable(),
        Some(Fault::Keys | Fault::Repeat) => history.tags_name_one_version(),
        Some(Fault::Guard) => history_law::versions_tile(&versions),
        Some(Fault::Sp1StewardWrites) => history.versions_have_authors(),
        _ => history.judge(),
    };
    Judged::history(history.judge(), clause)
}

// ---- linearizable (`RTDB.System.Sim.Linearized`) -----------------------------------------------------------------

/// Seeded receipts over three keys and reads at cuts at or above each reader's causal floor, answered at the cut. The
/// plants answer one read with a value older than the cut's (or none: `readsAtCut`) or read below the floor the reader
/// already knew (`readsAboveFloor`).
fn linearized_run(rng: &mut Rng, plant: Option<Fault>) -> Judged {
    let mut receipts = Vec::new();
    let (mut version, mut time) = (0u64, 1_000i64);
    for _ in 0..3 + rng.below(6) {
        version += rng.within(1, 3);
        time += rng.signed(1, 10);
        receipts.push(Receipt { key: 1 + i64::try_from(rng.below(3)).unwrap_or(0), value: format!("v{version}"), version, time });
    }
    let answer = |cut: u64| -> BTreeMap<i64, String> {
        let mut rows = BTreeMap::new();
        for receipt in receipts.iter().filter(|receipt| receipt.version <= cut) {
            rows.insert(receipt.key, receipt.value.clone());
        }
        rows
    };
    let mut views = Vec::new();
    for _ in 0..2 + rng.below(3) {
        let floor = rng.index(receipts.len());
        let cut = floor + rng.index(receipts.len() - floor);
        views.push((floor, cut, answer(receipts[cut].version)));
    }
    let mut floors: Vec<(u64, i64)> = views.iter().map(|(floor, _, _)| (receipts[*floor].version, receipts[*floor].time)).collect();
    let target = rng.index(views.len());
    match plant {
        None => {}
        Some(Fault::StaleCut) => {
            let (_, cut, rows) = &mut views[target];
            let cut_version = receipts[*cut].version;
            let keys: Vec<i64> = rows.keys().copied().collect();
            let key = keys[rng.index(keys.len())];
            let older = receipts
                .iter()
                .filter(|receipt| receipt.key == key && receipt.version <= cut_version)
                .map(|receipt| receipt.value.clone())
                .rev()
                .nth(1);
            match older {
                Some(stale) => {
                    rows.insert(key, stale);
                }
                None => {
                    rows.remove(&key);
                }
            }
        }
        Some(Fault::ReadFence) => {
            let (_, cut, _) = &views[target];
            floors[target] = (receipts[*cut].version + rng.within(1, 3), receipts[*cut].time + 1);
        }
        Some(other) => unreachable!("{} is not a linearizable control", other.name()),
    }
    let in_doubt = BTreeMap::new();
    let last = receipts.last().map_or((0, 0), |receipt| (receipt.version, receipt.time));
    let final_rows = answer(last.0);
    let linearized = Linearized {
        receipts: &receipts,
        in_doubt: &in_doubt,
        reads: views
            .iter()
            .zip(&floors)
            .map(|((_, cut, rows), floor)| CutObservation {
                reader: "reader",
                floor_version: floor.0,
                floor_time: floor.1,
                cut_version: receipts[*cut].version,
                cut_time: receipts[*cut].time,
                rows,
            })
            .collect(),
        final_read: CutObservation {
            reader: "final",
            floor_version: 0,
            floor_time: 0,
            cut_version: last.0,
            cut_time: last.1,
            rows: &final_rows,
        },
    };
    let clause = match plant {
        Some(Fault::StaleCut) => linearized.reads_at_cut(),
        Some(Fault::ReadFence) => linearized.reads_above_floor(),
        _ => linearized.judge(),
    };
    Judged::history(linearized.judge(), clause)
}

// ---- bounded (`RTDB.System.Sim.resourceBudget`) ------------------------------------------------------------------

/// A seeded load of unit requests against a declared budget, admitted by the Budget law function
/// (`rtdb_storage_encoding::budget::slot_admits`, Lean `Budget.slots`'s `admit held 1`, the rule that `take_slot` of the pin
/// register decides by) on the charged count until it refuses. The plants admit against a limit above
/// the declared one (`NC-DECLARED`), lose one request's charge (`NC-CHARGE`), wake one request past admission
/// (`NC-WAKE-UNADMITTED`) or charge a nested request of two slots as one (`NC-J8-NEST`); the oracle judges the true
/// occupancy's peak against the declared envelope.
fn bounded_run(rng: &mut Rng, plant: Option<Fault>) -> Judged {
    let declared = usize::try_from(4 + rng.below(60)).unwrap_or(4);
    let requests = declared + 4 + rng.index(8);
    let limit = match plant {
        Some(Fault::Declared) => declared + 1 + rng.index(3),
        _ => declared,
    };
    let uncharged = rng.index(declared);
    let nested = rng.index(declared);
    let (mut charged, mut occupied, mut peak) = (0usize, 0usize, 0usize);
    for request in 0..requests {
        let (slots, charge) = match plant {
            Some(Fault::J8Nest) if request == nested => (2, 1),
            Some(Fault::Charge) if request == uncharged => (1, 0),
            _ => (1, 1),
        };
        if !rtdb_storage_encoding::budget::slot_admits(charged as u64, limit as u64) {
            continue;
        }
        charged += charge;
        occupied += slots;
        peak = peak.max(occupied);
    }
    if plant == Some(Fault::WakeUnadmitted) {
        occupied += 1;
        peak = peak.max(occupied);
    }
    Judged::one(storage_law::bounded_resources("swept budget", peak, declared))
}

// ---- loss (`RTDB.System.Sim.survivingPrefix`) --------------------------------------------------------------------

/// A seeded declared loss: acknowledged writes at increasing positions, a frontier below the last, and a successor
/// serving exactly the writes at or below it (`claim_survives_loss`). The plants trim the earliest surviving write
/// (`NC-PARKTRIM`) or the latest (`NC-SP4-EARLYACK`), serve a write above the frontier (`NC-SP4-LAZYEXTEND`), or forget
/// the loss: the lost database keeps answering, or the successor reuses its id (`NC-FORGET`).
fn loss_run(rng: &mut Rng, plant: Option<Fault>) -> Judged {
    let mut acknowledged = Vec::new();
    let mut position = 0u64;
    for key in 0..2 + rng.below(5) {
        position += rng.within(1, 4);
        acknowledged.push(storage_law::LossWrite { key: i64::try_from(key).unwrap_or(0), value: format!("w{key}"), position });
    }
    let cut = acknowledged[rng.index(acknowledged.len() - 1)].position;
    let surviving = |write: &&storage_law::LossWrite| logkeeper_law::claim_survives_loss(cut, write.position);
    let mut rows: BTreeMap<i64, String> =
        acknowledged.iter().filter(surviving).map(|write| (write.key, write.value.clone())).collect();
    let all: BTreeMap<i64, String> = acknowledged.iter().map(|write| (write.key, write.value.clone())).collect();
    let mut successor = 2 + u128::from(rng.below(1_000));
    let mut lost_answered_after = None;
    match plant {
        None => {}
        Some(Fault::ParkTrim) => {
            rows.pop_first();
        }
        Some(Fault::Sp4EarlyAck) => {
            rows.pop_last();
        }
        Some(Fault::Sp4LazyExtend) => {
            if let Some(above) = acknowledged.iter().find(|write| write.position > cut) {
                rows.insert(above.key, above.value.clone());
            }
        }
        Some(Fault::Forget) => {
            if rng.below(2) == 0 {
                lost_answered_after = Some(&all);
            } else {
                successor = 1;
            }
        }
        Some(other) => unreachable!("{} is not a loss control", other.name()),
    }
    Judged::one(storage_law::declared_loss(&storage_law::DeclaredLossObservation {
        lost: 1,
        successor,
        cut,
        acknowledged: &acknowledged,
        successor_rows: &rows,
        lost_answered_after,
    }))
}

// ---- settlement (`RTDB.System.Sim.settlementWatch`) ------------------------------------------------------------

/// Seeded claims, each read pending, then decided and read again (duplicate-safe), some then revoked and raising their
/// one incident, interleaved across claims by the seed, every read going through `observe_verdict`. The plants decide a
/// decided claim again otherwise: a duplicated deadline act (`NC-L13`), a second decider (`NC-TWO-DECIDERS`) or a second
/// live incarnation (`NC-SP3-TWOLIVE`).
fn settlement_run(rng: &mut Rng, plant: Option<Fault>) -> Judged {
    enum Event {
        Read(Settled<u64>),
        Incident,
    }
    let claims = 1 + rng.index(4);
    let target = rng.index(claims);
    let mut lines: Vec<Vec<Event>> = Vec::new();
    for claim in 0..claims {
        let mut line = Vec::new();
        for _ in 0..rng.below(3) {
            line.push(Event::Read(Settled::Pending));
        }
        let decision = rng.below(100);
        for read in 0..1 + rng.below(3) {
            line.push(Event::Read(Settled::Decided(decision)));
            if read == 0 && claim == target {
                let other = match plant {
                    Some(Fault::L13) => Some(decision + 1),
                    Some(Fault::TwoDeciders) => Some(decision + 1 + rng.below(5)),
                    Some(Fault::Sp3TwoLive) => Some(decision + 100 + rng.below(100)),
                    None => None,
                    Some(other) => unreachable!("{} is not a settlement control", other.name()),
                };
                if let Some(other) = other {
                    line.push(Event::Read(Settled::Decided(other)));
                }
            }
        }
        if rng.below(3) == 0 {
            line.push(Event::Read(Settled::Revoked));
            line.push(Event::Incident);
            line.push(Event::Read(Settled::Revoked));
        }
        lines.push(line);
    }
    let mut watch = SettlementWatch::default();
    let mut cursors = vec![0usize; claims];
    loop {
        let open: Vec<usize> = (0..claims).filter(|claim| cursors[*claim] < lines[*claim].len()).collect();
        if open.is_empty() {
            break;
        }
        let claim = open[rng.index(open.len())];
        let name = format!("claim-{claim}");
        let verdict = match &lines[claim][cursors[claim]] {
            Event::Read(read) => watch.observe(&name, read.clone()),
            Event::Incident => watch.incident(&name),
        };
        cursors[claim] += 1;
        if verdict.is_err() {
            return Judged::one(verdict);
        }
    }
    Judged::one(watch.settled())
}

// ---- fold (`RTDB.System.Sim.splitReads`) -------------------------------------------------------------------------

/// A seeded section of positioned events read at every cut through its hot split and two cold splits the seed draws
/// (`Fold.readCut_split`). The plants read one cut through a cold manifest that holds an overwritten object
/// (`NC-OVERWRITE`), misses one (`NC-OBJ-FAKE`), ignores the cut's floor (`NC-FLOOR`), skips a run of objects
/// (`NC-WALK`) or lists one twice (`NC-PUBLISH`).
fn fold_run(rng: &mut Rng, plant: Option<Fault>) -> Judged {
    let events: Vec<(u64, u64)> = (1..=3 + rng.below(6)).map(|position| (position, rng.below(1_000))).collect();
    let last = events.len() as u64;
    let read = |hot: &[(u64, u64)], cold: &[(u64, u64)], cut: u64| -> Vec<u64> {
        let mut answer: Vec<u64> =
            hot.iter().chain(cold).filter(|(position, _)| *position <= cut).map(|(_, value)| *value).collect();
        answer.sort_unstable();
        answer
    };
    let split = |at: u64| -> (Vec<(u64, u64)>, Vec<(u64, u64)>) {
        events.iter().copied().partition(|(position, _)| *position > at)
    };
    let mut reads = SplitReads::default();
    for cut in 1..=last {
        let verdict = reads.observe("section", cut as i64, "hot", read(&events, &[], cut));
        if verdict.is_err() {
            return Judged::one(verdict);
        }
    }
    for name in ["cold", "after-restart"] {
        let (hot, cold) = split(rng.within(1, last));
        for cut in 1..=last {
            let verdict = reads.observe("section", cut as i64, name, read(&hot, &cold, cut));
            if verdict.is_err() {
                return Judged::one(verdict);
            }
        }
    }
    if let Some(fault) = plant {
        let cut = rng.within(1, last - 1);
        let (hot, mut cold) = split(last);
        let target = rng.index(usize::try_from(cut).unwrap_or(1));
        let answer = match fault {
            Fault::Overwrite => {
                cold[target].1 += 1 + rng.below(10);
                read(&hot, &cold, cut)
            }
            Fault::ObjFake => {
                cold.remove(target);
                read(&hot, &cold, cut)
            }
            Fault::Floor => read(&hot, &cold, cut + 1),
            Fault::Walk => {
                let through = target + rng.index(usize::try_from(cut).unwrap_or(1) - target);
                cold.drain(target..=through);
                read(&hot, &cold, cut)
            }
            Fault::Publish => {
                cold.push(cold[target]);
                read(&hot, &cold, cut)
            }
            other => unreachable!("{} is not a fold control", other.name()),
        };
        return Judged::one(reads.observe("section", cut as i64, "cold-manifest", answer));
    }
    Judged::one(Ok(()))
}

// ---- time (`RTDB.System.Sim.timeWatch`) --------------------------------------------------------------------------

/// One keeper witness of a true span: its floor and ceiling, and the span `[begun, decided_at]`.
#[derive(Clone, Copy)]
struct Sample {
    floor: i64,
    ceiling: i64,
    begun: i64,
    decided_at: i64,
}

/// Seeded honest witnesses over true time: the first wide (its floor far below its span), the second tight at
/// `PROBE_DELAYS_US[1] - 1` after the first span began, then a seeded run, then one far later. Floors never fall and
/// ceilings never fall below the span they bound.
fn witnesses(rng: &mut Rng) -> Vec<Sample> {
    let mut samples = Vec::new();
    let begun = 1_000_000 + rng.signed(0, 1_000);
    let decided_at = begun + rng.signed(1, 2_000);
    samples.push(Sample { floor: begun - rng.signed(10_000, 20_000), ceiling: decided_at + rng.signed(0, 2_000), begun, decided_at });
    let tight = begun + i64::try_from(storage_law::PROBE_DELAYS_US[1]).unwrap_or(0) - 1;
    samples.push(Sample { floor: tight, ceiling: tight, begun: tight - 1, decided_at: tight });
    let (mut now, mut floor) = (tight, tight);
    for _ in 0..2 + rng.below(6) {
        let begun = now + rng.signed(1, 300_000);
        let decided_at = begun + rng.signed(1, 2_000);
        floor = floor.max(begun - rng.signed(0, 2_000));
        samples.push(Sample { floor, ceiling: decided_at + rng.signed(0, 2_000), begun, decided_at });
        now = decided_at;
    }
    let begun = now + 10_000_000 + rng.signed(0, 1_000_000);
    let decided_at = begun + rng.signed(1, 2_000);
    samples.push(Sample { floor: begun.max(floor), ceiling: decided_at + rng.signed(0, 2_000), begun, decided_at });
    samples
}

/// The probe deadlines armed from the first witness's stamp (01's `logkeeper_law::stamp`, `Stamp::arm`), judged by
/// `judge_witness` at every witness. The plants stamp at the witness floor (`NC-STAMP`, caught by
/// `Stamp.cutoff_not_early` at the tight witness), judge one deadline by a fast host clock (`NC-CLOCKCMP`) or by the
/// ceiling with no error bound (`NC-LAMBDA`), or, after every deadline passed, judge them on a witness a reboot forgot
/// (`NC-EXPIRY`: a passed verdict retracted).
fn time_run(rng: &mut Rng, plant: Option<Fault>) -> Judged {
    let samples = witnesses(rng);
    let first = samples[0];
    let stamping = |ceiling: Option<i64>, floor: i64| match plant {
        Some(Fault::Stamp) => Stamp::new(floor, floor),
        _ => stamp(ceiling, floor),
    };
    let deadlines =
        storage_law::armed_from_stamp(first.floor, first.ceiling, first.begun, &storage_law::PROBE_DELAYS_US, stamping);
    let target = 2 + rng.index(samples.len() - 2);
    let mut watch = TimeWatch::default();
    let judge = |watch: &mut TimeWatch, sample: &Sample, deadline: i64, origin: Option<(i64, u64)>, verdict: DeadlineVerdict| {
        watch.observe(
            "sweep",
            &TimeJudgement {
                holder: "keeper".into(),
                deadline,
                floor: Some(sample.floor),
                ceiling: Some(sample.ceiling),
                verdict,
                begun: sample.begun,
                decided_at: sample.decided_at,
                origin,
            },
        )
    };
    for (index, sample) in samples.iter().enumerate() {
        for (deadline, origin) in &deadlines {
            let verdict = DeadlineVerdict::at(Some(sample.floor), Some(sample.ceiling), *deadline);
            let judged = judge(&mut watch, sample, *deadline, Some(*origin), verdict);
            if judged.is_err() {
                return Judged::one(judged);
            }
        }
        if index != target {
            continue;
        }
        let planted = match plant {
            Some(Fault::ClockCmp) => {
                let host = sample.decided_at + 1_000_000 + rng.signed(0, 1_000_000);
                let deadline = sample.decided_at + rng.signed(1, u64::try_from(host - sample.decided_at).unwrap_or(1));
                let verdict = if host >= deadline { DeadlineVerdict::Past } else { DeadlineVerdict::NotYet };
                judge(&mut watch, sample, deadline, None, verdict)
            }
            Some(Fault::Lambda) => {
                let width = u64::try_from(sample.ceiling - sample.floor).unwrap_or(1);
                let deadline = sample.floor + rng.signed(1, width);
                let verdict = if sample.ceiling >= deadline { DeadlineVerdict::Past } else { DeadlineVerdict::NotYet };
                judge(&mut watch, sample, deadline, None, verdict)
            }
            _ => Ok(()),
        };
        if planted.is_err() {
            return Judged::one(planted);
        }
    }
    if plant == Some(Fault::Expiry) {
        let last = samples[samples.len() - 1];
        for (deadline, origin) in &deadlines {
            let forgot = watch.observe(
                "sweep",
                &TimeJudgement {
                    holder: "keeper".into(),
                    deadline: *deadline,
                    floor: None,
                    ceiling: None,
                    verdict: DeadlineVerdict::at(None, None, *deadline),
                    begun: last.begun,
                    decided_at: last.decided_at + 1,
                    origin: Some(*origin),
                },
            );
            if forgot.is_err() {
                return Judged::one(forgot);
            }
        }
    }
    Judged::one(Ok(()))
}

// ---- lease (`RTDB.System.Sim.leaseWatch`) ------------------------------------------------------------------------

/// A production `Lease` granted on the first witness's ceiling and judged at every witness from both sides
/// (`Lease::usable` at the ceiling, `Lease::expire` at the floor), renewed at the tight witness (`Lease::renew` keeps the
/// first arming), its holder rebooted once before the far witness (judged on no ceiling), with the host clock recorded
/// and never read; and the head lease's host-monotonic holder judged at its send and about one lease later on a slow
/// clock (`head_lease_rule`). The plants: the monotonic holder judges its raw count (`NC-RATE`); the holder keeps using
/// the lease at the far witness on its host clock (`NC-LEASE`), on the ceiling it held before the end (`NC-RELEASE`) or
/// on a stale witness after its fence passed in true time (`NC-L4`); the granter ends the lease before its fence
/// (`NC-ACTIVATE-UNADDRESSED-DIRECT`); the rebooted holder keeps its old ceiling (`NC20`); the renewal re-arms
/// (`NC-J20-REGIONAL`), or a reader renews from a read that saw no lease held (`NC-SP3-RENEWREAD`).
fn lease_run(rng: &mut Rng, plant: Option<Fault>) -> Judged {
    let samples = witnesses(rng);
    let length = storage_law::PROBE_LEASE_US;
    let Some(mut lease) = Lease::<()>::grant(Some(samples[0].ceiling), length) else {
        return Judged::one(Ok(()));
    };
    let skew = rng.signed(0, 5_000_000);
    let reboot_at = samples.len() - 2;
    let early_end = rng.index(2);
    let mut watch = LeaseWatch::default();
    // The last ceiling the holder held the lease under, before its reboot.
    let mut held_ceiling = samples[0].ceiling;
    let judge = |watch: &mut LeaseWatch,
                 sample: &Sample,
                 lease: &Lease<()>,
                 side: LeaseSide,
                 rebooted: bool,
                 verdict: bool,
                 ceiling: i64,
                 begun: i64| {
        watch.observe(
            "sweep",
            &LeaseJudgement {
                lease: "swept".into(),
                fence: lease.fence,
                side,
                floor: Some(sample.floor),
                ceiling: Some(ceiling),
                rebooted,
                verdict,
                host: sample.decided_at + skew,
                begun,
                decided_at: sample.decided_at,
                reading: None,
            },
        )
    };
    for (index, sample) in samples.iter().enumerate() {
        if index == 1 {
            let asked = Lease::<()>::grant(Some(sample.ceiling), length);
            let renewed = match plant {
                Some(Fault::J20Regional) => asked,
                Some(Fault::Sp3RenewRead) => Lease::renew(None, asked),
                _ => Lease::renew(Some(lease), asked),
            };
            if let Some(renewed) = renewed {
                lease = renewed;
            }
        }
        if index == reboot_at {
            // Rebooted, the holder relies on no ceiling; NC20 keeps judging the one it held.
            let verdict = plant == Some(Fault::Nc20) && witness_before(Some(held_ceiling), lease.fence);
            let judged = judge(&mut watch, sample, &lease, LeaseSide::Holder, true, verdict, held_ceiling, sample.begun);
            if judged.is_err() {
                return Judged::one(judged);
            }
        }
        let far = index == samples.len() - 1;
        let (ceiling, used) = match plant {
            // NC-LEASE: the far holder judges on its host clock, which still reads the first span.
            Some(Fault::Lease) if far => (sample.ceiling, samples[0].decided_at < lease.fence),
            // NC-L4: the far holder judges the stale witness it held, after its fence passed in true time.
            Some(Fault::L4) if far => (held_ceiling, witness_before(Some(held_ceiling), lease.fence)),
            _ => (sample.ceiling, lease.usable(logkeeper_law::WitnessedTime::at_most(sample.ceiling))),
        };
        let judged = judge(&mut watch, sample, &lease, LeaseSide::Holder, false, used, ceiling, sample.begun);
        if judged.is_err() {
            return Judged::one(judged);
        }
        lease = lease.expire(logkeeper_law::WitnessedTime::at_least(sample.floor), ());
        let ended = lease.end != Settled::Pending || (plant == Some(Fault::ActivateUnaddressedDirect) && index == early_end);
        let judged = judge(&mut watch, sample, &lease, LeaseSide::Granter, false, ended, sample.ceiling, sample.begun);
        if judged.is_err() {
            return Judged::one(judged);
        }
        if far && plant == Some(Fault::Release) {
            // NC-RELEASE: after the end, a holder that never saw it uses the lease on the ceiling it held, within the
            // span that ceiling bounds.
            let used = witness_before(Some(held_ceiling), lease.fence);
            let judged = judge(&mut watch, sample, &lease, LeaseSide::Holder, false, used, held_ceiling, held_ceiling);
            if judged.is_err() {
                return Judged::one(judged);
            }
        }
        if index < reboot_at && sample.ceiling < lease.fence {
            held_ceiling = sample.ceiling;
        }
    }
    let mut probe = storage_law::LeaseProbe::default();
    let send = samples[0].begun;
    let late = send + i64::try_from(length).unwrap_or(0) + rng.signed(0, 20_000);
    let head = |count: u64| match plant {
        Some(Fault::Rate) => count < length,
        _ => storage_law::head_lease_rule(count, length, storage_law::PROBE_RATE_PPM),
    };
    for now in [send, late] {
        let judged = probe.observe_monotonic("sweep", "head", now, length, head);
        if judged.is_err() {
            return Judged::one(judged);
        }
    }
    Judged::one(Ok(()))
}

#[tokio::test]
async fn retired_keyring_refuses_recreation_through_the_key_home() {
    use rtdb_blob::error::Error;
    use rtdb_keys::keyrings::{KeyringRegions, UnitKeyrings};
    use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};
    use rtdb_keys::names::{KeyringId, LineageId};

    async fn observe(
        watch: &mut storage_law::KeyringWatch, keys: &UnitKeyrings, ring: KeyringId,
        expected: KeyringRegions, label: String,
    ) {
        assert_eq!(keys.settle(ring).await.unwrap(), expected, "{label}");
        let mut sample = storage_law::KeyringSample { label, ..Default::default() };
        sample.read_ring(keys, ring).await.unwrap();
        assert_eq!(sample.names[&format!("{ring:?}")].is_some(), expected == KeyringRegions::Live, "{}", sample.label);
        watch.observe(sample).unwrap();
    }

    for seed in seeds() {
        let keys = memory_keyrings(std::sync::Arc::new(ManualLeaseClock::default())).unwrap();
        let ring = KeyringId { lineage: LineageId([1; 16]), keyring: (u128::from(seed) + 1).to_be_bytes() };
        let mut watch = storage_law::KeyringWatch::default();
        keys.ensure_keyring(ring).await.unwrap();
        observe(&mut watch, &keys, ring, KeyringRegions::Live, format!("seed {seed} created")).await;
        keys.retire(ring).await.unwrap();
        observe(&mut watch, &keys, ring, KeyringRegions::Retired, format!("seed {seed} retired")).await;
        if seed % 2 == 0 {
            keys.retire(ring).await.unwrap();
        }
        assert!(matches!(keys.ensure_keyring(ring).await, Err(Error::KeyPunctured { .. })), "seed {seed}");
        observe(&mut watch, &keys, ring, KeyringRegions::Retired, format!("seed {seed} refused recreation")).await;
    }
}
