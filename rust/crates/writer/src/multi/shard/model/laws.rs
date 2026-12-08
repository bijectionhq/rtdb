//! The laws a sharded history keeps (SHARD-v1 §2, §3, §4), checked from the [`History`] alone.
//!
//! - **V1** versions are unique and strictly increase along every stream.
//! - **V2** strict serializability: a transaction acknowledged before another was submitted has the lower version.
//! - **V3** at its version, each transaction's place is owned by the shard whose stream holds it.
//! - **V4** an acknowledged transaction is in its stream at the version it was answered with.
//! - **V5** completeness: a fresh read at `v` sees exactly the history through `v`; nothing at or below `v` lands later.
//! - **V11** (SHARD-v2 §6) `t` is non-decreasing in `v`, ties are ordered by `v`, and time-to-version answers the last version with `t ≤ x`.
//! - **V9** no frame is appended under a shard epoch or home epoch that is not current.
//! - **L-Serial** every live shard's applied state, and every answer, is the serial fold of the log in version order.

use std::collections::BTreeMap;
use std::fmt;

use rtdb_format::log_record::shard::ShardId;
use rtdb_log::frame_header::{FrameCoordinates, FrameStream};
use rtdb_value::coord::Version;

use super::history::{Body, History, LogRecord};
use super::placement::{Placement, Unit};
use super::workload::{Receipt, State, execute};

/// A broken law, and where.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub law: &'static str,
    pub detail: String,
}

impl Violation {
    pub fn new(law: &'static str, detail: impl Into<String>) -> Self {
        Self { law, detail: detail.into() }
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} violated: {}", self.law, self.detail)
    }
}

impl std::error::Error for Violation {}

pub type Checked = Result<(), Violation>;

/// Every law, in the order a failure is easiest to read.
pub fn check(history: &History) -> Checked {
    v1_one_line(history)?;
    v11_time(history)?;
    v9_epochs(history)?;
    v3_one_owner(history)?;
    v4_commit_point(history)?;
    v2_strict_serializability(history)?;
    v5_completeness(history)?;
    l_serial(history)
}

fn version(record: &LogRecord) -> Result<Version, Violation> {
    record.version().map_err(|error| Violation::new("F2", format!("the header at log position {} does not decode: {error}", record.lsn.0)))
}

/// The serial fold of `log`'s transactions in version order, through `through` when it is given.
pub fn serial(log: &[LogRecord], through: Option<Version>) -> Result<State, Violation> {
    let mut frames = Vec::new();
    for record in log {
        if let Body::Tx { txn, .. } = &record.body {
            let at = version(record)?;
            if through.is_none_or(|through| at <= through) { frames.push((at, txn)); }
        }
    }
    frames.sort_by_key(|(at, _)| *at);
    let mut state = State::default();
    for (at, txn) in frames {
        if let Some(earlier) = state.receipts.get(&txn.id) {
            return Err(Violation::new("L-Serial", format!(
                "transaction {} committed twice, at versions {} and {}", txn.id.0, earlier.version.0, at.0,
            )));
        }
        let results = execute(txn, &mut state.rows);
        state.receipts.insert(txn.id, Receipt { anchor: txn.anchor, version: at, results });
    }
    Ok(state)
}

/// The placement the log's global records leave, applied in version order.
pub fn placement(log: &[LogRecord]) -> Result<Placement, Violation> {
    let mut places = Vec::new();
    for record in log {
        if let Body::Place { spans, owner } = &record.body { places.push((version(record)?, spans, *owner)); }
    }
    places.sort_by_key(|(at, ..)| *at);
    let mut placement = Placement::single(0);
    for (_, spans, owner) in places {
        for span in spans { placement.assign(*span, owner); }
    }
    Ok(placement)
}

/// V1: unique versions, strictly increasing along each stream in log order.
pub fn v1_one_line(history: &History) -> Checked {
    let mut seen = BTreeMap::new();
    let mut streams: BTreeMap<ShardId, Version> = BTreeMap::new();
    for record in &history.log {
        let at = version(record)?;
        if let Some(other) = seen.insert(at, record.lsn) {
            return Err(Violation::new("V1", format!("version {} is held at log positions {} and {}", at.0, other.0, record.lsn.0)));
        }
        let stream = record.stream();
        if let Some(&last) = streams.get(&stream) {
            if at <= last {
                return Err(Violation::new("V1", format!(
                    "stream {} goes from version {} back to {} at log position {}", stream.0, last.0, at.0, record.lsn.0,
                )));
            }
        }
        streams.insert(stream, at);
    }
    Ok(())
}

/// The transactions' `(version, time)` in version order: V11 orders ties by version.
fn timed(history: &History) -> Result<Vec<(Version, i64)>, Violation> {
    let mut timed = Vec::new();
    for record in &history.log {
        if let Body::Tx { time, .. } = record.body { timed.push((version(record)?, time)); }
    }
    timed.sort_by_key(|(at, _)| *at);
    Ok(timed)
}

/// V11 time-to-version: the last version of `timed` (in version order, times non-decreasing) whose time is at or below
/// `time`, `None` below the first.
pub fn version_at_time(timed: &[(Version, i64)], time: i64) -> Option<Version> {
    timed[..timed.partition_point(|&(_, at)| at <= time)].last().map(|&(at, _)| at)
}

/// V11 feed resume by time: the versions a feed that last saw `time` delivers next, those above the last version with
/// `t <= time`.
pub fn resume_after_time(timed: &[(Version, i64)], time: i64) -> Vec<Version> {
    timed[timed.partition_point(|&(_, at)| at <= time)..].iter().map(|&(at, _)| at).collect()
}

/// V11 (SHARD-v2 §6): `t` is non-decreasing in `v`, so equal times at consecutive versions are lawful and ordered by
/// `v`; a time lookup answers the last version with `t <= x`; and a feed resumed by any time delivers exactly the
/// versions above that answer, so no version repeats or is skipped across a tie.
pub fn v11_time(history: &History) -> Checked {
    let timed = timed(history)?;
    for pair in timed.windows(2) {
        let [(low, low_time), (high, high_time)] = pair else { continue };
        if high_time < low_time {
            return Err(Violation::new("V11", format!(
                "version {} has time {} after version {} at time {}", high.0, high_time, low.0, low_time,
            )));
        }
    }
    for &(_, time) in &timed {
        for probe in [time.saturating_sub(1), time, time.saturating_add(1)] {
            let expected = timed.iter().filter(|&&(_, at)| at <= probe).map(|&(at, _)| at).max();
            let found = version_at_time(&timed, probe);
            if found != expected {
                return Err(Violation::new("V11", format!(
                    "time {probe} resolves to version {:?}, not the last version at or below it, {:?}", found.map(|at| at.0), expected.map(|at| at.0),
                )));
            }
            let resumed = resume_after_time(&timed, probe);
            let above: Vec<Version> = timed.iter().map(|&(at, _)| at).filter(|&at| expected.is_none_or(|last| at > last)).collect();
            if resumed != above {
                return Err(Violation::new("V11", format!(
                    "a feed resumed at time {probe} delivers {} versions, not the {} above {:?}", resumed.len(), above.len(), expected.map(|at| at.0),
                )));
            }
        }
    }
    Ok(())
}

/// V9: in log order, every frame of a shard's stream names its shard's current epoch and the current home epoch, both
/// read back from its header; home's own frames are on home's stream under the home epoch. A home epoch is taken by a
/// home seal in the log, or seated outside it from a log position ([`History::seals`]).
pub fn v9_epochs(history: &History) -> Checked {
    let mut home_epoch = None;
    let mut epochs: BTreeMap<ShardId, u64> = BTreeMap::new();
    let mut seals = history.seals.iter().peekable();
    for record in &history.log {
        while let Some(&&(at, epoch)) = seals.peek() {
            if at > record.lsn { break; }
            seat(epoch, at.0, &mut home_epoch, &mut epochs)?;
            seals.next();
        }
        let coordinates = record.coordinates()
            .map_err(|error| Violation::new("F2", format!("the header at log position {} does not decode: {error}", record.lsn.0)))?;
        let (shard, epoch, frame_home_epoch) = match &record.body {
            Body::Seal { home_epoch: epoch } => {
                seat(*epoch, record.lsn.0, &mut home_epoch, &mut epochs)?;
                continue;
            }
            Body::Place { owner, .. } => {
                if owner.shard != ShardId::HOME { epochs.insert(owner.shard, owner.epoch); }
                continue;
            }
            Body::Tx { shard, epoch, home_epoch, .. } | Body::Marker { shard, epoch, home_epoch } => (*shard, *epoch, *home_epoch),
        };
        let Some(current_home) = home_epoch else {
            return Err(Violation::new("V9", format!("a frame at log position {} precedes every home seal", record.lsn.0)));
        };
        let (header_shard, header_epoch, header_home) = match coordinates.stream {
            FrameStream::Home => (ShardId::HOME, current_home, current_home),
            FrameStream::Shard { shard, epoch, home_epoch } => (ShardId(shard.get()), epoch, home_epoch),
        };
        if header_shard != shard || (header_shard != ShardId::HOME && (header_epoch, header_home) != (epoch, frame_home_epoch)) {
            return Err(Violation::new("F2", format!("the header at log position {} names another stream than its frame", record.lsn.0)));
        }
        let current = epochs.get(&shard).copied();
        if frame_home_epoch != current_home || Some(epoch) != current {
            return Err(Violation::new("V9", format!(
                "shard {} appended at log position {} under (epoch {}, home epoch {}) while (epoch {:?}, home epoch {}) was current",
                shard.0, record.lsn.0, epoch, frame_home_epoch, current, current_home,
            )));
        }
    }
    Ok(())
}

/// A home seal of `epoch` at log position `lsn`: it must raise the home epoch, and home's places carry it from here.
fn seat(epoch: u64, lsn: u64, home_epoch: &mut Option<u64>, epochs: &mut BTreeMap<ShardId, u64>) -> Checked {
    if home_epoch.is_some_and(|current| epoch <= current) {
        return Err(Violation::new("V9", format!("a home seal at log position {lsn} does not raise the home epoch")));
    }
    *home_epoch = Some(epoch);
    epochs.insert(ShardId::HOME, epoch);
    Ok(())
}

/// V3: at its version, every transaction's anchor place belongs to the shard whose stream holds it.
pub fn v3_one_owner(history: &History) -> Checked {
    let mut ordered = Vec::new();
    for record in &history.log {
        ordered.push((version(record)?, record));
    }
    ordered.sort_by_key(|(at, _)| *at);
    let mut placement = Placement::single(0);
    for (at, record) in ordered {
        match &record.body {
            Body::Seal { .. } | Body::Marker { .. } => {}
            Body::Place { spans, owner } => {
                for span in spans { placement.assign(*span, *owner); }
            }
            Body::Tx { shard, txn, .. } => {
                let owner = placement.owner(txn.anchor).shard;
                if owner != *shard {
                    return Err(Violation::new("V3", format!(
                        "transaction {} ran on shard {} at version {} where shard {} owned its place", txn.id.0, shard.0, at.0, owner.0,
                    )));
                }
                if let Some(op) = txn.ops.iter().find(|op| op.key().place != txn.anchor) {
                    return Err(Violation::new("V3", format!("transaction {} writes {:?} away from its anchor", txn.id.0, op.key())));
                }
            }
        }
    }
    Ok(())
}

/// V4: every acknowledged transaction is in the log at the version it was answered with, and a transaction answered
/// twice was answered the same.
pub fn v4_commit_point(history: &History) -> Checked {
    let mut committed = BTreeMap::new();
    for record in &history.log {
        if let Body::Tx { txn, .. } = &record.body { committed.insert(txn.id, version(record)?); }
    }
    let mut answered = BTreeMap::new();
    for ack in &history.acks {
        if committed.get(&ack.txn) != Some(&ack.version) {
            return Err(Violation::new("V4", format!(
                "transaction {} was acknowledged at version {} but the log holds it at {:?}", ack.txn.0, ack.version.0, committed.get(&ack.txn),
            )));
        }
        if let Some((version, results)) = answered.insert(ack.txn, (ack.version, &ack.results)) {
            if (version, results) != (ack.version, &ack.results) {
                return Err(Violation::new("V4", format!("transaction {} was answered twice, differently", ack.txn.0)));
            }
        }
    }
    Ok(())
}

/// V2 (SHARD-v1 §3, strict serializability): if T1 was acknowledged before T2 was submitted, `v1 < v2`.
pub fn v2_strict_serializability(history: &History) -> Checked {
    let mut first: BTreeMap<_, &super::history::Ack> = BTreeMap::new();
    for ack in &history.acks {
        first.entry(ack.txn).or_insert(ack);
    }
    let mut by_step: Vec<_> = first.values().map(|ack| (ack.step, ack.version, ack.txn)).collect();
    by_step.sort();
    // The highest version, and its transaction, acknowledged at or before each entry.
    let mut prefix = Vec::with_capacity(by_step.len());
    let mut highest: Option<(Version, super::workload::TxnId)> = None;
    for &(_, version, txn) in &by_step {
        if highest.is_none_or(|(high, _)| version > high) { highest = Some((version, txn)); }
        prefix.push(highest.expect("set above"));
    }
    for ack in first.values() {
        let Some(&submitted) = history.submitted.get(&ack.txn) else {
            return Err(Violation::new("V2", format!("transaction {} was acknowledged but never submitted", ack.txn.0)));
        };
        let before = by_step.partition_point(|&(step, _, _)| step < submitted);
        if before == 0 { continue; }
        let (high, earlier) = prefix[before - 1];
        if high >= ack.version {
            return Err(Violation::new("V2", format!(
                "transaction {} was submitted at step {} after transaction {} was acknowledged at version {}, yet took version {}",
                ack.txn.0, submitted, earlier.0, high.0, ack.version.0,
            )));
        }
    }
    Ok(())
}

/// V5: a fresh read at `v` equals the serial fold of the final log through `v`, so no frame at or below `v` landed
/// after the read found every shard complete through it.
pub fn v5_completeness(history: &History) -> Checked {
    for read in &history.reads {
        let through = serial(&history.log, Some(read.version))?;
        if through != read.state {
            let late = history.log.iter().filter(|record| record.step > read.step)
                .filter_map(|record| record.version().ok().filter(|at| *at <= read.version).map(|at| (record.lsn.0, at.0)))
                .collect::<Vec<_>>();
            return Err(Violation::new("V5", format!(
                "the read at version {} (step {}) differs from the history through it; frames at or below it landed later at (lsn, version) {late:?}",
                read.version.0, read.step,
            )));
        }
    }
    Ok(())
}

/// L-Serial: each live shard's state over the units it owns, and every answer, is the serial fold in version order.
pub fn l_serial(history: &History) -> Checked {
    let truth = serial(&history.log, None)?;
    for applied in &history.applied {
        let holds = |place| applied.units.iter().any(|unit: &Unit| unit.holds(place));
        let expected = truth.filtered(holds);
        let actual = applied.state.filtered(holds);
        if expected.rows != actual.rows {
            let differing = expected.rows.iter().find(|(key, value)| actual.rows.get(key) != Some(value)).map(|(key, _)| *key)
                .or_else(|| actual.rows.keys().find(|key| !expected.rows.contains_key(key)).copied());
            return Err(Violation::new("L-Serial", format!(
                "shard {} (epoch {}) applied rows that differ from the serial fold, first at {differing:?}", applied.shard.0, applied.epoch,
            )));
        }
        if !applied.rows_only && expected.receipts != actual.receipts {
            return Err(Violation::new("L-Serial", format!("shard {} holds receipts the serial fold does not", applied.shard.0)));
        }
    }
    for ack in &history.acks {
        let Some(receipt) = truth.receipts.get(&ack.txn) else {
            return Err(Violation::new("L-Serial", format!("transaction {} was acknowledged but never folded", ack.txn.0)));
        };
        if (receipt.version, &receipt.results) != (ack.version, &ack.results) {
            return Err(Violation::new("L-Serial", format!(
                "transaction {} answered {:?} at version {}; the serial fold answers {:?} at {}",
                ack.txn.0, ack.results, ack.version.0, receipt.results, receipt.version.0,
            )));
        }
    }
    Ok(())
}

/// At N = 1 the log is today's: one stream, no global placement record, and every frame at its log position, with
/// coordinates the one-stream replay accepts.
pub fn n1_is_today(history: &History) -> Checked {
    for record in &history.log {
        let coordinates = record.coordinates()
            .map_err(|error| Violation::new("F2", format!("the header at log position {} does not decode: {error}", record.lsn.0)))?;
        if coordinates != FrameCoordinates::aligned(0) {
            return Err(Violation::new("N=1", format!("the frame at log position {} carries {coordinates:?}", record.lsn.0)));
        }
        if coordinates.require_aligned().is_err() {
            return Err(Violation::new("N=1", format!("one-stream replay refuses the frame at log position {}", record.lsn.0)));
        }
        if matches!(record.body, Body::Place { .. }) || record.stream() != ShardId::HOME {
            return Err(Violation::new("N=1", format!("the record at log position {} is not home's", record.lsn.0)));
        }
    }
    Ok(())
}
