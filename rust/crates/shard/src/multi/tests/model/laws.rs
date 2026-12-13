//! The laws a sharded history keeps (SHARD-v1 §2, §3, §4; SHARD-v2 §3 to §8), checked from the [`History`] alone.
//!
//! - **V1** versions are unique and strictly increase along every stream.
//! - **V2** strict serializability: a transaction acknowledged before another was submitted has the lower version.
//! - **V3** at its version, each transaction's place is owned by the shard whose stream holds it.
//! - **V4** an acknowledged transaction is in its stream at the version it was answered with.
//! - **V5** completeness: a fresh read at `v` sees exactly the history through `v`; nothing at or below `v` lands later.
//! - **V11** (SHARD-v2 §6) `t` is non-decreasing in `v`, ties are ordered by `v`, and time-to-version answers the last version with `t ≤ x`.
//! - **V9** no frame is appended under a shard epoch that is not current, and a frame granted under an old home epoch
//!   lands only below the successor's first beacon.
//! - **V5'** (SHARD-v2 §3) a reader never reports a shard complete through `v` while a committed frame or an owed `Xact`
//!   copy at or below `v` is missing.
//! - **V6'** (SHARD-v2 §5, §7 condition 4) a `Place` between a and b never delays a grant to c; an erase is applied on
//!   every shard before any grant above it; no grant to a shard a gating global reaches is issued above that global
//!   until it is committed (or, after a home crash, found never to have landed).
//! - **V7'** (SHARD-v2 §4) an `Xact` commits everywhere or nowhere: every participant has exactly one copy at `v`
//!   (`Xact`, `Refuse` or `Void`), written before any later frame of its stream, and a hold is acknowledged before a
//!   grant above it; a frame resolved over a held `Xact` is not kept over its `Void`. The coordinator may be home.
//! - **V9'** (SHARD-v2 §7) across home failover, with a zombie old home: every shard registers the new epoch or is
//!   failed over before the successor grants, a shard refuses older epochs once registered, no frame granted under an
//!   old epoch lands above the successor's first beacon, a frame over a home `Xact` above home's installed end is voided
//!   (condition 5), and strict serializability holds.
//! - **V10** (SHARD-v2 §2) a shard's log bytes are independent of other shards' traffic ([`stream_content`]).
//! - **L-Serial** every live shard's applied state, and every answer, is the serial fold of the log in version order.

use std::collections::BTreeMap;
use std::fmt;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::XactOutcome;
use rtdb_history::frame_header::{FrameCoordinates, FrameStream};
use rtdb_value::coord::Version;

use super::history::{Body, CopyOf, GlobalEnd, GlobalKind, History, LogRecord};
use super::placement::{Placement, Unit};
use super::workload::{Receipt, State, Txn, execute};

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
    v5_owed_completeness(history)?;
    v7_xact_atomic(history)?;
    v6_gate(history)?;
    v9_failover(history)?;
    l_serial(history)
}

/// The transaction a record commits: a shard's `Tx`, or a coordinator's committed `Xact`.
fn committed_txn(body: &Body) -> Option<&Txn> {
    match body {
        Body::Tx { txn, .. } | Body::Xact { outcome: XactOutcome::Commit, txn, .. } => Some(txn),
        _ => None,
    }
}

fn version(record: &LogRecord) -> Result<Version, Violation> {
    record.version().map_err(|error| Violation::new("F2", format!("the header at log position {} does not decode: {error}", record.lsn.0)))
}

/// The serial fold of `log`'s transactions in version order, through `through` when it is given.
pub fn serial(log: &[LogRecord], through: Option<Version>) -> Result<State, Violation> {
    let mut frames = Vec::new();
    for record in log {
        if let Some(txn) = committed_txn(&record.body) {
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

/// V1: unique versions except for copies owed by the same transaction, and strictly increasing versions in each stream.
pub fn v1_one_line(history: &History) -> Checked {
    let grants = history.xacts.iter().map(|grant| (grant.version, grant)).collect::<BTreeMap<_, _>>();
    let mut seen = BTreeMap::<Version, &LogRecord>::new();
    let mut streams: BTreeMap<ShardId, Version> = BTreeMap::new();
    for record in &history.log {
        let at = version(record)?;
        if let Some(other) = seen.insert(at, record) {
            let owed_copy = |entry: &LogRecord| match &entry.body {
                Body::Copy { shard, .. } => grants.get(&at).is_some_and(|grant| {
                    *shard != grant.coordinator && grant.participants.contains(shard)
                }),
                _ => false,
            };
            if !owed_copy(other) || !owed_copy(record) {
                return Err(Violation::new("V1", format!("version {} is held at log positions {} and {}", at.0, other.lsn.0, record.lsn.0)));
            }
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
        if let Body::Tx { time, .. } | Body::Xact { time, .. } = record.body { timed.push((version(record)?, time)); }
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

/// The version of every home seal in the log, by the home epoch it takes: the beacon the new home sends (SHARD-v2 §7).
fn beacon_versions(history: &History) -> Result<BTreeMap<u64, Version>, Violation> {
    let mut beacons = BTreeMap::new();
    for record in &history.log {
        if let Body::Seal { home_epoch } = &record.body { beacons.insert(*home_epoch, version(record)?); }
    }
    Ok(beacons)
}

/// The first beacon of an epoch above `epoch`.
fn successor_beacon(beacons: &BTreeMap<u64, Version>, epoch: u64) -> Option<Version> {
    beacons.range(epoch.saturating_add(1)..).map(|(_, beacon)| *beacon).min()
}

/// V9: in log order, every frame of a shard's stream names its shard's current epoch, read back from its header, and
/// the current home epoch, or an older one it was granted under whose version lies below the successor's first beacon
/// (SHARD-v2 §7: a zombie home's frames stay valid below the lease); home's own frames are on home's stream under the
/// home epoch. A home epoch is taken by a home seal in the log, or seated outside it from a log position
/// ([`History::seals`]); a shard's epoch by a `Place` naming it or a fence ([`History::fences`]).
pub fn v9_epochs(history: &History) -> Checked {
    let beacons = beacon_versions(history)?;
    let mut home_epoch = None;
    let mut epochs: BTreeMap<ShardId, u64> = BTreeMap::new();
    let mut seals = history.seals.iter().peekable();
    let mut fences = history.fences.iter().peekable();
    for record in &history.log {
        while let Some(&&(at, epoch)) = seals.peek() {
            if at > record.lsn { break; }
            seat(epoch, at.0, &mut home_epoch, &mut epochs)?;
            seals.next();
        }
        while let Some(&&(at, shard, epoch)) = fences.peek() {
            if at > record.lsn { break; }
            epochs.insert(shard, epoch);
            fences.next();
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
            Body::Tx { shard, epoch, home_epoch, .. } | Body::Xact { shard, epoch, home_epoch, .. }
            | Body::Copy { shard, epoch, home_epoch, .. } | Body::Control { shard, epoch, home_epoch } => (*shard, *epoch, *home_epoch),
            Body::Mark { home_epoch, .. } | Body::Global { home_epoch, .. } => (ShardId::HOME, *home_epoch, *home_epoch),
        };
        let Some(current_home) = home_epoch else {
            return Err(Violation::new("V9", format!("a frame at log position {} precedes every home seal", record.lsn.0)));
        };
        let (header_shard, header_epoch, header_home) = match coordinates.stream {
            FrameStream::Control => return Err(Violation::new("F2", "The writer emitted a Control frame before step 0b".to_owned())),
            FrameStream::Home => (ShardId::HOME, current_home, current_home),
            FrameStream::Shard { shard, epoch, home_epoch } => (ShardId(shard.get()), epoch, home_epoch),
        };
        if header_shard != shard || (header_shard != ShardId::HOME && (header_epoch, header_home) != (epoch, frame_home_epoch)) {
            return Err(Violation::new("F2", format!("the header at log position {} names another stream than its frame", record.lsn.0)));
        }
        let current = epochs.get(&shard).copied();
        let at = version(record)?;
        let granted_below_beacon = frame_home_epoch < current_home && shard != ShardId::HOME
            && successor_beacon(&beacons, frame_home_epoch).is_some_and(|beacon| at < beacon);
        if (frame_home_epoch != current_home && !granted_below_beacon) || Some(epoch) != current {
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
            Body::Seal { .. } | Body::Control { .. } | Body::Copy { .. } | Body::Mark { .. } | Body::Global { .. } => {}
            Body::Place { spans, owner } => {
                for span in spans { placement.assign(*span, *owner); }
            }
            Body::Tx { shard, txn, .. } | Body::Xact { shard, txn, .. } => {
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
        if let Some(txn) = committed_txn(&record.body) { committed.insert(txn.id, version(record)?); }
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
    real_time_order(history, "V2")
}

/// Real-time order: if T1 was acknowledged before T2 was submitted, T2's version is greater (V2, and V9' across a home
/// failover with a zombie old home).
fn real_time_order(history: &History, law: &'static str) -> Checked {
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
            return Err(Violation::new(law, format!("transaction {} was acknowledged but never submitted", ack.txn.0)));
        };
        let before = by_step.partition_point(|&(step, _, _)| step < submitted);
        if before == 0 { continue; }
        let (high, earlier) = prefix[before - 1];
        if high >= ack.version {
            return Err(Violation::new(law, format!(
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

/// The frames of a stream a reader counts: a shard's transaction, its coordinator's `Xact`, and its copy of one.
fn is_frame(body: &Body) -> bool {
    matches!(body, Body::Tx { .. } | Body::Xact { .. } | Body::Copy { .. })
}

/// V5' (SHARD-v2 §3): a reader that reported `shards` complete through `v` at some step saw every committed frame, and
/// every owed `Xact` copy (which counts as the participant's frame), at or below `v` of those shards: none lands later.
pub fn v5_owed_completeness(history: &History) -> Checked {
    for report in &history.reports {
        for record in history.log.iter().filter(|record| record.step > report.step) {
            if !is_frame(&record.body) || !report.shards.contains(&record.stream()) { continue; }
            let at = version(record)?;
            if at <= report.version {
                let kind = if matches!(record.body, Body::Copy { .. }) { "owed Xact copy" } else { "committed frame" };
                return Err(Violation::new("V5'", format!(
                    "the reader reported shard {} complete through version {} at step {}, yet its {kind} at version {} landed at step {}",
                    record.stream().0, report.version.0, report.step, at.0, record.step,
                )));
            }
        }
    }
    Ok(())
}

/// V7' (SHARD-v2 §4): every granted `Xact` commits everywhere or nowhere. A transaction granted `(v, v + 1)` has its
/// participants' copies at `v` and the coordinator's `Xact` at `v + 1`.
///
/// - X1 a grant to a participant above `v` follows its acknowledgement of the hold at `v`.
/// - X3, X7 every participant has exactly one copy at `v`: `Xact` where the coordinator's `Xact` is durable with outcome
///   `Commit`, `Refuse` where it is durable with `Refuse`, and `Void` where it is not durable at all.
/// - X4 the participant writes no frame above `v` before its copy.
/// - X7 a frame resolved over the transaction while it was held does not outlive its `Void` (it is re-resolved).
///
/// The coordinator may be home: its copy of the law is the same, and §7 condition 5 adds the failover cases to
/// [`v9_failover`].
pub fn v7_xact_atomic(history: &History) -> Checked {
    for grant in &history.xacts {
        let v = grant.version;
        let mut decision = None;
        for record in &history.log {
            if let Body::Xact { shard, outcome, .. } = &record.body {
                if *shard == grant.coordinator && version(record)? == Version(v.0 + 1) { decision = Some(*outcome); }
            }
        }
        for &participant in grant.participants.iter().filter(|&&participant| participant != grant.coordinator) {
            let mut copies = Vec::new();
            for (index, record) in history.log.iter().enumerate() {
                if let Body::Copy { shard, kind, .. } = &record.body {
                    if *shard == participant && version(record)? == v { copies.push((index, *kind)); }
                }
            }
            let [(copy_at, kind)] = copies[..] else {
                return Err(Violation::new("V7'", format!(
                    "participant {} holds {} copies of the transaction at version {}, not one", participant.0, copies.len(), v.0,
                )));
            };
            let expected = match decision {
                Some(XactOutcome::Commit) => CopyOf::Xact,
                Some(XactOutcome::Refuse) => CopyOf::Refuse,
                Some(XactOutcome::Void) | None => CopyOf::Void,
            };
            if kind != expected {
                return Err(Violation::new("V7'", format!(
                    "the transaction at version {} is {decision:?} at coordinator {}, yet participant {} holds a {kind:?} copy",
                    v.0, grant.coordinator.0, participant.0,
                )));
            }
            for record in history.log.iter().take(copy_at) {
                if record.stream() == participant && is_frame(&record.body) && version(record)? > v {
                    return Err(Violation::new("V7'", format!(
                        "participant {} wrote a frame at version {} (log position {}) before its copy at version {}",
                        participant.0, version(record)?.0, record.lsn.0, v.0,
                    )));
                }
            }
            let acked = history.hold_acks.iter().find(|ack| ack.shard == participant && ack.version == v).map(|ack| ack.step);
            for granted in history.grants.iter().filter(|granted| granted.shard == participant && granted.version > v) {
                if acked.is_none_or(|step| step > granted.step) {
                    return Err(Violation::new("V7'", format!(
                        "participant {} was granted version {} at step {} before it acknowledged the hold at version {}",
                        participant.0, granted.version.0, granted.step, v.0,
                    )));
                }
            }
        }
    }
    for frame in &history.dependents {
        for record in &history.log {
            if let Body::Copy { shard, kind: CopyOf::Void, .. } = &record.body {
                if *shard == frame.shard && version(record)? == frame.on {
                    return Err(Violation::new("V7'", format!(
                        "shard {} kept its frame at version {} (step {}) resolved over the transaction at version {}, whose copy it voided",
                        frame.shard.0, frame.version.0, frame.step, frame.on.0,
                    )));
                }
            }
        }
    }
    Ok(())
}

/// V6' (SHARD-v2 §5, §7 condition 4):
///
/// - a `Place` between a and b delays no grant to another shard, and home is never gated;
/// - an erase is applied on every shard it reaches before any grant above it to that shard;
/// - the gate invariant: for every grant `g` to a shard other than home, every gating global `vg < g` that reaches the
///   shard ended, committed or (after a home crash that lost its append) found never to have landed, before `g` was
///   issued, and a global that ended committed is in home's stream.
pub fn v6_gate(history: &History) -> Checked {
    for refusal in &history.gate_refusals {
        let delayed = match refusal.kind {
            GlobalKind::Place { from, to } => refusal.shard != from && refusal.shard != to,
            GlobalKind::Erase => false,
        };
        if delayed || refusal.shard == ShardId::HOME {
            return Err(Violation::new("V6'", format!(
                "the global at version {} ({:?}) delayed a grant to shard {} at step {}", refusal.vg.0, refusal.kind, refusal.shard.0, refusal.step,
            )));
        }
    }
    for global in &history.globals {
        if let Some((step, GlobalEnd::Committed)) = global.ended {
            let landed = history.log.iter().any(|record| {
                matches!(record.body, Body::Global { .. }) && record.version().is_ok_and(|at| at == global.vg) && record.step <= step
            });
            if !landed {
                return Err(Violation::new("V6'", format!("the global at version {} ended committed with no record in home's stream", global.vg.0)));
            }
        }
        for granted in history.grants.iter().filter(|granted| granted.shard != ShardId::HOME && granted.version > global.vg) {
            if !global.reach.contains(&granted.shard) { continue; }
            match global.ended {
                Some((step, _)) if step <= granted.step => {}
                ended => return Err(Violation::new("V6'", format!(
                    "shard {} was granted version {} at step {} while the gating global at version {} had not ended ({ended:?})",
                    granted.shard.0, granted.version.0, granted.step, global.vg.0,
                ))),
            }
            if global.kind == GlobalKind::Erase
                && matches!(global.ended, Some((_, GlobalEnd::Committed)))
                && !history.global_applied.iter().any(|applied| applied.shard == granted.shard && applied.vg == global.vg && applied.step <= granted.step)
            {
                return Err(Violation::new("V6'", format!(
                    "shard {} was granted version {} at step {} before it applied the erase at version {}",
                    granted.shard.0, granted.version.0, granted.step, global.vg.0,
                )));
            }
        }
    }
    Ok(())
}

/// V9' (SHARD-v2 §7): across home failover.
///
/// - the successor grants nothing until every shard registered its epoch or was failed over;
/// - a shard that registered an epoch accepts no grant of an older one afterwards;
/// - no frame granted under an old epoch lands above the successor's first beacon version;
/// - strict serializability holds in real time, with the zombie old home granting.
pub fn v9_failover(history: &History) -> Checked {
    let shards = history.shards.max(1);
    let successors = history.log.iter().filter_map(|record| match record.body {
        Body::Seal { home_epoch } => Some(home_epoch),
        _ => None,
    });
    for epoch in successors {
        let Some(first) = history.grants.iter().filter(|granted| granted.home_epoch == epoch).map(|granted| granted.step).min() else {
            continue;
        };
        for id in 0..shards {
            let shard = ShardId(id);
            if !history.registrations.iter().any(|registration| registration.home_epoch == epoch && registration.shard == shard && registration.step <= first) {
                return Err(Violation::new("V9'", format!(
                    "home epoch {epoch} granted at step {first} before shard {id} registered it or was failed over",
                )));
            }
        }
    }
    for granted in &history.grants {
        let newer = history.registrations.iter().find(|registration| {
            registration.shard == granted.shard && registration.home_epoch > granted.home_epoch && registration.step <= granted.step
        });
        if let Some(registration) = newer {
            return Err(Violation::new("V9'", format!(
                "shard {} accepted a grant at version {} under home epoch {} at step {}, after it registered epoch {} at step {}",
                granted.shard.0, granted.version.0, granted.home_epoch, granted.step, registration.home_epoch, registration.step,
            )));
        }
    }
    let beacons = beacon_versions(history)?;
    for record in &history.log {
        let stamped = match &record.body {
            Body::Tx { home_epoch, .. } | Body::Xact { home_epoch, .. } | Body::Copy { home_epoch, .. } => *home_epoch,
            _ => continue,
        };
        let at = version(record)?;
        if let Some(beacon) = successor_beacon(&beacons, stamped) {
            if at > beacon {
                return Err(Violation::new("V9'", format!(
                    "a frame granted under home epoch {stamped} landed at version {} above the successor's first beacon at version {}",
                    at.0, beacon.0,
                )));
            }
        }
    }
    home_xact_frames_are_at_or_below_the_installed_end(history)?;
    real_time_order(history, "V9'")
}

/// V9' condition 5 (SHARD-v2 §7): a frame resolved over an `Xact` that home coordinated stays valid across a home
/// failover only if the `Xact` is at or below home's installed end: its record precedes, in home's stream, the first seal
/// of an epoch above the one that granted it. An `Xact` above the installed end is voided, with the frames over it.
fn home_xact_frames_are_at_or_below_the_installed_end(history: &History) -> Checked {
    for frame in history.dependents.iter().filter(|frame| frame.coordinator == ShardId::HOME) {
        let Some(grant) = history.xacts.iter().find(|grant| grant.coordinator == ShardId::HOME && grant.version == frame.on) else { continue };
        let mut installed_end = None;
        let mut xact_at = None;
        for record in &history.log {
            match &record.body {
                Body::Seal { home_epoch } if *home_epoch > grant.home_epoch && installed_end.is_none() => installed_end = Some(record.lsn),
                Body::Xact { shard, .. } if *shard == ShardId::HOME && version(record)? == Version(frame.on.0 + 1) => xact_at = Some(record.lsn),
                _ => {}
            }
        }
        if let Some(end) = installed_end {
            if xact_at.is_none_or(|at| at > end) {
                return Err(Violation::new("V9'", format!(
                    "shard {} kept its frame at version {} over home's transaction at version {}, which lies above home's installed end",
                    frame.shard.0, frame.version.0, frame.on.0,
                )));
            }
        }
    }
    Ok(())
}

/// A shard's log as its bytes carry it, independent of the version line and the clock: each record's kind, epoch and
/// content, in stream order (V10). Home's stream is not comparable: its Marks and globals answer other shards' traffic.
pub fn stream_content(history: &History, shard: ShardId) -> Vec<String> {
    history.log.iter().filter(|record| record.stream() == shard).map(|record| match &record.body {
        Body::Tx { epoch, txn, .. } => format!("tx epoch {epoch} {}", txn.id.0),
        Body::Xact { epoch, outcome, participants, txn, .. } => format!(
            "xact epoch {epoch} {outcome:?} {} with {:?}", txn.id.0, participants.iter().map(|participant| participant.0).collect::<Vec<_>>(),
        ),
        Body::Copy { epoch, kind, .. } => format!("copy epoch {epoch} {kind:?}"),
        Body::Control { epoch, .. } => format!("control epoch {epoch}"),
        Body::Seal { home_epoch } => format!("seal {home_epoch}"),
        Body::Place { owner, .. } => format!("place {} epoch {}", owner.shard.0, owner.epoch),
        Body::Mark { full, last_grant, .. } => format!("mark full {full} of {}", last_grant.len()),
        Body::Global { kind, .. } => format!("global {kind:?}"),
    }).collect()
}

/// V10 (SHARD-v2 §2): shard `shard`'s log bytes, run beside other shards' traffic, are the bytes it holds alone.
pub fn v10_independent(alone: &History, beside: &History, shard: ShardId) -> Checked {
    let (left, right) = (stream_content(alone, shard), stream_content(beside, shard));
    if left != right {
        let first = left.iter().zip(&right).position(|(a, b)| a != b).unwrap_or(left.len().min(right.len()));
        return Err(Violation::new("V10", format!(
            "shard {} holds {} records alone and {} beside other traffic; they first differ at record {first}", shard.0, left.len(), right.len(),
        )));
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
        // R79 CR8: no `PLACED` bit and no `HEADER_CONTROL` commitment on a database never placed.
        let header = rtdb_history::frame_header::FrameHeader::decode(&record.header)
            .map_err(|error| Violation::new("F2", format!("the header at log position {} does not decode: {error}", record.lsn.0)))?;
        if header.requires_extension() {
            return Err(Violation::new("N=1", format!("the frame at log position {} carries a placed or control header", record.lsn.0)));
        }
        if matches!(record.body, Body::Place { .. }) || record.stream() != ShardId::HOME {
            return Err(Violation::new("N=1", format!("the record at log position {} is not home's", record.lsn.0)));
        }
    }
    Ok(())
}
