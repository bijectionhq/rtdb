//! The host simulation history law as the executable oracle.
//!
//! `verification/rtdb/RTDB/System/Sim/Oracles/HostHistory.lean` states the law: `HostHistory` for the seeded model
//! simulation (`sim_model.rs`) and `Linearized` for the whole-cluster chaos simulation (`sim.rs`). Each function here
//! transliterates one clause of it and carries the clause's name, and a [`Violation`] names the clause and the
//! `spec/rtdb.allium` guarantee it refines. `verification/rtdb/TRACE.md` § Simulation oracles maps every oracle to its
//! law and back.

#![allow(clippy::indexing_slicing, reason = "The oracle indexes pairs from windows of two and cuts it has collected.")]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// One clause of `RTDB.System.Sim.HostHistory` or `RTDB.System.Sim.Linearized`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clause {
    ErasedVersionsInvisible,
    TagsNameOneVersion,
    VersionsHaveAuthors,
    AcknowledgedDurable,
    VersionsTile,
    IncrementsFollow,
    ExactCuts,
    CurrentIsOpen,
    ConservedTransfers,
    ReceiptsStrictlyIncrease,
    ReadsAboveFloor,
    ReadsAtCut,
    FinalReadComplete,
}

impl Clause {
    /// The Lean statement of the clause.
    pub(crate) fn law(self) -> &'static str {
        match self {
            Self::ErasedVersionsInvisible => "RTDB.System.Sim.HostHistory.erasedVersionsInvisible",
            Self::TagsNameOneVersion => "RTDB.System.Sim.HostHistory.tagsNameOneVersion",
            Self::VersionsHaveAuthors => "RTDB.System.Sim.HostHistory.versionsHaveAuthors",
            Self::AcknowledgedDurable => "RTDB.System.Sim.HostHistory.acknowledgedDurable",
            Self::VersionsTile => "RTDB.System.Sim.HostHistory.versionsTile",
            Self::IncrementsFollow => "RTDB.System.Sim.HostHistory.incrementsFollow",
            Self::ExactCuts => "RTDB.System.Sim.HostHistory.exactCuts",
            Self::CurrentIsOpen => "RTDB.System.Sim.HostHistory.currentIsOpen",
            Self::ConservedTransfers => "RTDB.System.Sim.HostHistory.conservedTransfers",
            Self::ReceiptsStrictlyIncrease => "RTDB.System.Sim.Linearized.receiptsStrictlyIncrease",
            Self::ReadsAboveFloor => "RTDB.System.Sim.Linearized.readsAboveFloor",
            Self::ReadsAtCut => "RTDB.System.Sim.Linearized.readsAtCut",
            Self::FinalReadComplete => "RTDB.System.Sim.Linearized.finalReadComplete",
        }
    }

    /// The `spec/rtdb.allium` system guarantees the clause refines.
    pub(crate) fn guarantee(self) -> &'static str {
        match self {
            Self::ErasedVersionsInvisible => "LogicalErasure",
            Self::TagsNameOneVersion => "KeyedRetryOnce, SerialHistory",
            Self::VersionsHaveAuthors => "DefiniteOutcome, DurableAcknowledgement",
            Self::AcknowledgedDurable | Self::FinalReadComplete => "DurableAcknowledgement",
            Self::VersionsTile | Self::ReceiptsStrictlyIncrease | Self::ReadsAboveFloor => "SerialHistory",
            Self::IncrementsFollow | Self::ConservedTransfers => "SerializableDecision",
            Self::ExactCuts => "ExactCut, ReferenceAnswer",
            Self::CurrentIsOpen | Self::ReadsAtCut => "ExactCut",
        }
    }
}

/// A clause the observed history violates, with the evidence.
#[derive(Debug)]
pub struct Violation {
    pub clause: Clause,
    pub detail: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (spec/rtdb.allium {}): {}", self.clause.law(), self.clause.guarantee(), self.detail)
    }
}

pub type Verdict = Result<(), Violation>;

fn violated(clause: Clause, detail: String) -> Verdict {
    Err(Violation { clause, detail })
}

/// `HostRow`: `_id`, the tag of the operation that wrote the version, and the counter `n`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Row {
    pub id: i64,
    pub val: String,
    pub n: i64,
}

/// `HostVersion`: a row over the system-time interval `[from, to)`, open while `to` is `None`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub row: Row,
    pub from: i64,
    pub to: Option<i64>,
}

impl Version {
    /// `HostVersion.openAt`.
    fn open_at(&self, cut: i64) -> bool {
        self.from <= cut && self.to.is_none_or(|to| cut < to)
    }

    /// `HostVersion.endsBy`.
    fn ends_by(&self, at: i64) -> bool {
        self.to.is_some_and(|to| self.from < to && to <= at)
    }

    /// `HostVersion.aliveBefore`.
    fn alive_before(&self, key: i64, at: i64) -> bool {
        self.row.id == key && self.from < at && self.to.is_none_or(|to| at <= to)
    }
}

/// `HostOp`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Act {
    Insert { key: i64, tag: String },
    Increment { key: i64, tag: String },
    RollbackInsert { key: i64, tag: String },
    Delete { key: i64 },
    Erase { key: i64 },
    Transfer,
}

impl Act {
    /// `HostOp.tag`.
    pub(crate) fn tag(&self) -> Option<&str> {
        match self {
            Self::Insert { tag, .. } | Self::Increment { tag, .. } | Self::RollbackInsert { tag, .. } => Some(tag),
            Self::Delete { .. } | Self::Erase { .. } | Self::Transfer => None,
        }
    }
}

/// `HostAnswer`: what the client was told, the commit's system time in micros when it committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Committed(i64),
    Refused,
    InDoubt,
}

impl Answer {
    /// `HostAnswer.committedTime`.
    fn committed_time(self) -> Option<i64> {
        match self {
            Self::Committed(at) => Some(at),
            Self::Refused | Self::InDoubt => None,
        }
    }
}

/// `HostAttempt`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attempt {
    pub act: Act,
    pub answer: Answer,
}

impl Attempt {
    /// `HostAttempt.closesAt`.
    fn closes_at(&self, key: i64, at: i64, skip: &str) -> bool {
        match (&self.act, self.answer) {
            (Act::Delete { key: k }, Answer::Committed(t)) => *k == key && t == at,
            (Act::Delete { key: k }, Answer::InDoubt) => *k == key,
            (Act::Insert { key: k, tag } | Act::Increment { key: k, tag }, Answer::Committed(t)) => {
                *k == key && t == at && tag != skip
            }
            _ => false,
        }
    }
}

/// `HostRead`: a labelled read of the current rows (`cut` is `None`) or `FOR SYSTEM_TIME AS OF cut`.
pub struct Read<'a> {
    pub label: &'a str,
    pub cut: Option<i64>,
    pub rows: &'a [Row],
}

/// A labelled read of the transfer table's total.
pub struct Balance<'a> {
    pub label: &'a str,
    pub cut: Option<i64>,
    pub total: i64,
}

/// `HostHistory`: what the clients were told and what the database's own bitemporal history holds.
pub struct History<'a> {
    pub attempts: &'a [Attempt],
    pub versions: &'a [Version],
    pub reads: Vec<Read<'a>>,
    pub balances: Vec<Balance<'a>>,
    pub opening_total: i64,
}

impl History<'_> {
    /// `HostHistory.Holds`, clause by clause.
    pub fn judge(&self) -> Verdict {
        self.erased_versions_invisible()?;
        self.tags_name_one_version()?;
        self.versions_have_authors()?;
        self.acknowledged_durable()?;
        versions_tile(self.versions)?;
        self.increments_follow()?;
        self.exact_cuts()?;
        self.conserved_transfers()
    }

    /// `HostHistory.touchedByErase`.
    fn touched_by_erase(&self, key: i64) -> bool {
        self.attempts.iter().any(|a| a.act == Act::Erase { key } && a.answer != Answer::Refused)
    }

    /// `HostHistory.erasedVersionsInvisible`.
    pub(crate) fn erased_versions_invisible(&self) -> Verdict {
        for version in self.versions {
            for attempt in self.attempts {
                if attempt.act != (Act::Erase { key: version.row.id }) {
                    continue;
                }
                if let Some(at) = attempt.answer.committed_time()
                    && version.from < at
                {
                    return violated(
                        Clause::ErasedVersionsInvisible,
                        format!("version {version:?} predates the erase of _id {} at {at} yet is still visible", version.row.id),
                    );
                }
            }
        }
        Ok(())
    }

    /// `HostHistory.tagsNameOneVersion`.
    pub fn tags_name_one_version(&self) -> Verdict {
        let mut by_tag: BTreeMap<&str, &Version> = BTreeMap::new();
        for version in self.versions {
            if let Some(previous) = by_tag.insert(version.row.val.as_str(), version) {
                return violated(
                    Clause::TagsNameOneVersion,
                    format!("tag {} names two versions: {previous:?} and {version:?}", version.row.val),
                );
            }
        }
        Ok(())
    }

    /// `HostHistory.versionsHaveAuthors`.
    pub fn versions_have_authors(&self) -> Verdict {
        for version in self.versions {
            let authors: Vec<&Attempt> =
                self.attempts.iter().filter(|a| a.act.tag() == Some(version.row.val.as_str())).collect();
            if authors.is_empty() {
                return violated(Clause::VersionsHaveAuthors, format!("version {version:?} carries a tag no client wrote"));
            }
            if authors.iter().all(|a| a.answer == Answer::Refused) {
                return violated(
                    Clause::VersionsHaveAuthors,
                    format!("version {version:?} was written by refused attempts {authors:?}"),
                );
            }
            for author in &authors {
                if let Some(at) = author.answer.committed_time()
                    && version.from != at
                {
                    return violated(
                        Clause::VersionsHaveAuthors,
                        format!("version {version:?} starts at {} but its write was acknowledged at {at}", version.from),
                    );
                }
            }
        }
        Ok(())
    }

    /// `HostHistory.acknowledgedDurable` through `HostHistory.acknowledgedAt`.
    pub fn acknowledged_durable(&self) -> Verdict {
        for attempt in self.attempts {
            let Some(at) = attempt.answer.committed_time() else { continue };
            match &attempt.act {
                Act::Insert { key, tag } if !self.touched_by_erase(*key) => {
                    if !self.versions.iter().any(|v| v.row.val == *tag) {
                        return violated(Clause::AcknowledgedDurable, format!("acknowledged insert {attempt:?} left no version"));
                    }
                }
                Act::Increment { key, tag } if !self.touched_by_erase(*key) => {
                    if self.versions.iter().any(|v| v.row.val == *tag) {
                        continue;
                    }
                    for present in self.versions.iter().filter(|v| v.alive_before(*key, at)) {
                        let already_ended =
                            present.to == Some(at) && self.attempts.iter().any(|o| o.closes_at(*key, at, tag));
                        if !already_ended {
                            return violated(
                                Clause::AcknowledgedDurable,
                                format!("acknowledged increment {attempt:?} left no version although {present:?} was present"),
                            );
                        }
                    }
                }
                Act::Delete { key } if !self.touched_by_erase(*key) => {
                    for present in self.versions.iter().filter(|v| v.alive_before(*key, at)) {
                        if present.to != Some(at) {
                            return violated(
                                Clause::AcknowledgedDurable,
                                format!("acknowledged delete {attempt:?} did not end {present:?} at its commit"),
                            );
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// `HostHistory.incrementsFollow`.
    pub(crate) fn increments_follow(&self) -> Verdict {
        for version in self.versions {
            let (id, tag) = (version.row.id, version.row.val.as_str());
            let increment = Act::Increment { key: id, tag: tag.to_owned() };
            if self.attempts.iter().any(|a| a.act == increment) {
                let follows = self.versions.iter().any(|prev| {
                    prev.row.id == id && prev.to == Some(version.from) && version.row.n == prev.row.n + 1
                });
                let first = self.versions.iter().all(|other| other.row.id != id || version.from <= other.from);
                if !follows && !(self.touched_by_erase(id) && first) {
                    return violated(
                        Clause::IncrementsFollow,
                        format!("_id {id}: increment {version:?} does not add one to the version it immediately follows (lost update)"),
                    );
                }
            }
            let insert = Act::Insert { key: id, tag: tag.to_owned() };
            if self.attempts.iter().any(|a| a.act == insert) && version.row.n != 0 {
                return violated(Clause::IncrementsFollow, format!("_id {id}: inserted version {version:?} does not hold n = 0"));
            }
        }
        Ok(())
    }

    /// `HostHistory.exactCuts` through `HostHistory.cutAnswered`.
    pub fn exact_cuts(&self) -> Verdict {
        // Index only this audit's independent history. Repeated observations of a cut still
        // get separate comparisons, including multiplicity, across all earlier phases.
        let mut cuts: BTreeMap<i64, Vec<&Row>> =
            self.reads.iter().filter_map(|read| read.cut.map(|cut| (cut, Vec::new()))).collect();
        let mut rows = BTreeSet::new();
        for version in self.versions {
            rows.insert(&version.row);
            for (&cut, expected) in cuts.range_mut(version.from..) {
                if !version.open_at(cut) {
                    break;
                }
                expected.push(&version.row);
            }
        }
        for expected in cuts.values_mut() {
            expected.sort_unstable();
        }
        for read in &self.reads {
            match read.cut {
                Some(cut) => {
                    let expected = &cuts[&cut];
                    let mut answered: Vec<_> = read.rows.iter().collect();
                    answered.sort_unstable();
                    if &answered != expected {
                        return violated(
                            Clause::ExactCuts,
                            format!("read {} at {cut} answered {answered:?}, the history holds {expected:?}", read.label),
                        );
                    }
                }
                None => {
                    for row in read.rows {
                        if !rows.contains(row) && !self.touched_by_erase(row.id) {
                            return violated(
                                Clause::ExactCuts,
                                format!("read {} answered {row:?}, which is no version of the history", read.label),
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// `HostHistory.conservedTransfers`.
    pub fn conserved_transfers(&self) -> Verdict {
        for balance in &self.balances {
            if balance.total != self.opening_total {
                return violated(
                    Clause::ConservedTransfers,
                    format!(
                        "transfer table read {} at {:?} sums to {}, not {}",
                        balance.label, balance.cut, balance.total, self.opening_total
                    ),
                );
            }
        }
        Ok(())
    }
}

/// `HostHistory.versionsTile`: every two versions of one row are ordered, the earlier non-empty and closed by the time
/// the later begins.
pub fn versions_tile(versions: &[Version]) -> Verdict {
    let mut per_key: BTreeMap<i64, Vec<&Version>> = BTreeMap::new();
    for version in versions {
        per_key.entry(version.row.id).or_default().push(version);
    }
    for (key, mut versions) in per_key {
        versions.sort_by_key(|v| v.from);
        for pair in versions.windows(2) {
            let (prev, next) = (pair[0], pair[1]);
            if !prev.ends_by(next.from) {
                return violated(
                    Clause::VersionsTile,
                    format!("_id {key}: {prev:?} is open, empty or overlaps the next version {next:?}"),
                );
            }
        }
    }
    Ok(())
}

/// `HostHistory.currentIsOpen`: the current answer is the history's open versions.
pub fn current_is_open(versions: &[Version], current: &[Row]) -> Verdict {
    let mut open: Vec<&Row> = versions.iter().filter(|v| v.to.is_none()).map(|v| &v.row).collect();
    open.sort_unstable();
    let mut current: Vec<&Row> = current.iter().collect();
    current.sort_unstable();
    if current != open {
        return violated(
            Clause::CurrentIsOpen,
            format!("the current answer {current:?} is not the history's open versions {open:?}"),
        );
    }
    Ok(())
}

/// `Receipt`: a committed write of `value` to `key` at commit `version` and system time `time` (micros).
pub struct Receipt {
    pub key: i64,
    pub value: String,
    pub version: u64,
    pub time: i64,
}

/// `CutObservation`: the causal floor a reader already knew and the cut its linearizable read observed.
pub struct CutObservation<'a> {
    pub reader: &'a str,
    pub floor_version: u64,
    pub floor_time: i64,
    pub cut_version: u64,
    pub cut_time: i64,
    pub rows: &'a BTreeMap<i64, String>,
}

/// `Linearized`: receipts, the values whose writes are in doubt, the reads made during the run and the quiescent read.
pub struct Linearized<'a> {
    pub receipts: &'a [Receipt],
    pub in_doubt: &'a BTreeMap<i64, BTreeSet<String>>,
    pub reads: Vec<CutObservation<'a>>,
    pub final_read: CutObservation<'a>,
}

/// `Linearized.valueAt`: the value of the receipt with the greatest version at or below `cut`.
fn value_at<'a>(index: &BTreeMap<(i64, u64), &'a str>, key: i64, cut: u64) -> Option<&'a str> {
    index.range((key, 0)..=(key, cut)).next_back().map(|(_, value)| *value)
}

impl Linearized<'_> {
    /// `Linearized.Holds`, clause by clause.
    pub fn judge(&self) -> Verdict {
        if self.receipts.is_empty() {
            return violated(Clause::ReceiptsStrictlyIncrease, "the simulation produced no committed writes".into());
        }
        self.receipts_strictly_increase()?;
        self.reads_above_floor()?;
        let index = self.receipt_index();
        self.check_reads_at_cut(&index)?;
        self.final_read_complete(&index)
    }

    fn all_reads(&self) -> impl Iterator<Item = &CutObservation<'_>> {
        std::iter::once(&self.final_read).chain(self.reads.iter())
    }

    /// Index this audit's receipts once. Every observation still checks both missing and phantom values.
    fn receipt_index(&self) -> BTreeMap<(i64, u64), &str> {
        self.receipts.iter().map(|r| ((r.key, r.version), r.value.as_str())).collect()
    }

    fn doubted(&self, key: i64, value: &str) -> bool {
        self.in_doubt.get(&key).is_some_and(|values| values.contains(value))
    }

    /// `Linearized.receiptsStrictlyIncrease`.
    pub(crate) fn receipts_strictly_increase(&self) -> Verdict {
        let mut sorted: Vec<&Receipt> = self.receipts.iter().collect();
        sorted.sort_by_key(|r| r.version);
        for pair in sorted.windows(2) {
            let (prev, next) = (pair[0], pair[1]);
            if prev.version >= next.version {
                return violated(Clause::ReceiptsStrictlyIncrease, format!("commit version {} was acknowledged twice", next.version));
            }
            if prev.time >= next.time {
                return violated(
                    Clause::ReceiptsStrictlyIncrease,
                    format!("system time regressed: v{} at {} then v{} at {}", prev.version, prev.time, next.version, next.time),
                );
            }
        }
        Ok(())
    }

    /// `Linearized.readsAboveFloor`.
    pub fn reads_above_floor(&self) -> Verdict {
        for read in self.all_reads() {
            if read.cut_version < read.floor_version || read.cut_time < read.floor_time {
                return violated(
                    Clause::ReadsAboveFloor,
                    format!(
                        "read '{}' observed v{} at {} below its causal floor v{} at {}",
                        read.reader, read.cut_version, read.cut_time, read.floor_version, read.floor_time
                    ),
                );
            }
        }
        Ok(())
    }

    /// `Linearized.readsAtCut`.
    pub fn reads_at_cut(&self) -> Verdict {
        self.check_reads_at_cut(&self.receipt_index())
    }

    fn check_reads_at_cut(&self, index: &BTreeMap<(i64, u64), &str>) -> Verdict {
        for read in self.all_reads() {
            for receipt in self.receipts.iter().filter(|r| r.version <= read.cut_version) {
                let expected = value_at(index, receipt.key, read.cut_version);
                let observed = read.rows.get(&receipt.key).map(String::as_str);
                if observed != expected && !observed.is_some_and(|v| self.doubted(receipt.key, v)) {
                    return violated(
                        Clause::ReadsAtCut,
                        format!(
                            "read '{}' at v{} missing/mismatched key {}: expected={expected:?}, observed={observed:?}",
                            read.reader, read.cut_version, receipt.key
                        ),
                    );
                }
            }
            for (key, value) in read.rows {
                if value_at(index, *key, read.cut_version) != Some(value.as_str()) && !self.doubted(*key, value) {
                    return violated(
                        Clause::ReadsAtCut,
                        format!("read '{}' at v{} observed phantom value ({key} -> {value:?})", read.reader, read.cut_version),
                    );
                }
            }
        }
        Ok(())
    }

    /// `Linearized.finalReadComplete`.
    fn final_read_complete(&self, index: &BTreeMap<(i64, u64), &str>) -> Verdict {
        let last = &self.final_read;
        for receipt in self.receipts {
            if last.cut_version < receipt.version || last.cut_time < receipt.time {
                return violated(
                    Clause::FinalReadComplete,
                    format!("final read v{} at {} is below receipt v{} at {}", last.cut_version, last.cut_time, receipt.version, receipt.time),
                );
            }
            let expected = value_at(index, receipt.key, last.cut_version);
            let observed = last.rows.get(&receipt.key).map(String::as_str);
            if observed != expected {
                return violated(
                    Clause::FinalReadComplete,
                    format!(
                        "final quiescent read lost or diverged key {}: expected={expected:?}, observed={observed:?}",
                        receipt.key
                    ),
                );
            }
        }
        Ok(())
    }
}
