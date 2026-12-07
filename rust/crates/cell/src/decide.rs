//! The lifecycle's decisions (SPEC r4 §3.3): each takes what an act read (a head, the writer this node holds, the
//! operator's evidence, a refusal) and answers what the act does next.
//!
//! Nothing here reads or writes a register, a log or storage. [`crate::lifecycle::CellLifecycle`] is the act: it takes
//! the database's turn, reads, asks here, and executes the answer (the timers, the seal, the name, the writer).

use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use rtdb_unit_store::crypt::lineage::ChildBirth;
use rtdb_store::directory::{Db, Pool};
use crate::registers::due::DueKind;
use crate::registers::route::Tier;
use rtdb_store::directory::registers::terminal::TerminalCut;
use logkeeper_contract::{
    Checkpoint, DbId, EndCause, Ending, Head, HeadVersion, KeyDigest, Lsn, Member, Next, PoolId, Predecessor, Refusal,
    RootBasis, SegmentGenesis, SegmentId, SegmentRef, Versioned,
};
use rtdb_log::log_address;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::pool_of;

/// What a lifecycle request answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing is left for this request.
    Done,
    /// A new database (create, fork, a declared loss's successor) now exists and its name binds it.
    Created { db: Db },
    /// This node writes `db` now.
    Writing { db: Db },
    /// `writer` writes the database: send the request there.
    Redirect { writer: KeyDigest },
    /// The name or database lives in another pool.
    Elsewhere { pool: Pool },
    /// The database ended (dropped, or its name no longer binds one).
    Gone,
}

/// Non-zero declared-loss quiet window derived from required keeper limits (Pass C §3.2, I05-06).
///
/// Never constructible as 0 ms: missing or zero keeper quiet limits are refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuietWindow(Duration);

impl QuietWindow {
    pub fn from_limits(limits: Option<rtdb_log::LogLimits>) -> Result<Self> {
        let Some(limits) = limits else {
            return Err(Anomaly::incorrect(
                "rtdb.multi/quiet-window",
                "Declared loss requires configured keeper limits with a non-zero quiet window",
            ));
        };
        if limits.quiet_ms == 0 {
            return Err(Anomaly::incorrect(
                "rtdb.multi/quiet-window",
                "Keeper quiet_ms must be non-zero for a declared loss",
            ));
        }
        Ok(Self(Duration::from_millis(limits.quiet_ms)))
    }

    pub const fn duration(self) -> Duration { self.0 }
}

/// The operator's evidence for a declared loss (SPEC r4 §3.3, §9 Q11): the lost keepers' instances are terminated, so
/// their disks cannot return and serve the old quorum. Never produced automatically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LossEvidence {
    /// The lost keepers, by the ids the segment's genesis names its members by: at least two distinct members, which
    /// Logkeeper's seal checks against the genesis (`LossEvidence{keepers, statement}`).
    pub keepers: Vec<u128>,
    /// The terminated instances, as the cloud names them.
    pub terminated: Vec<String>,
    /// The operator's statement of how the termination was established, recorded with the seal.
    pub statement: String,
    /// The operator confirmed the termination, not just the loss of contact.
    pub confirmed: bool,
}

impl LossEvidence {
    /// Confirmed, naming at least two distinct keepers and at least one terminated instance, with a statement.
    pub fn is_complete(&self) -> bool {
        let keepers: BTreeSet<u128> = self.keepers.iter().copied().collect();
        self.confirmed && keepers.len() >= 2 && !self.terminated.is_empty() && !self.statement.trim().is_empty()
    }
}

// -------------------------------------------------------------------------------------------------
// Where a head leaves an act

/// Where `db`'s head leaves an act on it, as this node reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// Ended. `moved` is the pool a pool move sent it to; a dropped or declared-lost database names none.
    Ended { moved: Option<Pool> },
    /// Another node writes it.
    Writer(KeyDigest),
    /// Its `Hot` head names this node: the act runs on this node's writer.
    Here,
    /// Parked at `version` on `root`.
    Parked { version: HeadVersion, root: Bytes },
}

/// Where `current` leaves an act of the node `me`.
pub fn place(current: &Versioned<Head>, me: KeyDigest) -> Place {
    match &current.value {
        Head::End { cause: EndCause::Moved { to: (pool, _) }, .. } => Place::Ended { moved: Some(pool_of(pool)) },
        Head::End { .. } => Place::Ended { moved: None },
        Head::Hot { writer, .. } if *writer != me => Place::Writer(*writer),
        Head::Hot { .. } => Place::Here,
        Head::Cold(logkeeper_contract::ColdImage { root, .. }) => Place::Parked { version: current.version, root: root.clone() },
    }
}

// -------------------------------------------------------------------------------------------------
// Create, fork

/// The code of a planned create or fork whose earlier attempt's head its timer ended before the name bound: that
/// attempt made nothing, so the caller may plan another database.
pub const PLANNED_ENDED: &str = "rtdb.multi/planned-ended";

/// The code of a create that claims a caller's id something already used: a head, a birth root, or a live
/// concurrent claim of it. `Forbidden`: the id is another database's.
pub const CLAIMED_ID_TAKEN: &str = "rtdb.multi/claimed-id-taken";

/// Why a claimed id cannot be born, from what already holds it: an ended head is [`PLANNED_ENDED`], since nothing is
/// ever born under an ended id again, and any other head is another database's, [`CLAIMED_ID_TAKEN`].
pub fn claim_refused(name: &str, db: Db, existing: &Head) -> Anomaly {
    match existing {
        Head::End { .. } => Anomaly::new(AnomalyCategory::Conflict, PLANNED_ENDED, format!("{name}: {db} ended; no database is born under it again")),
        _ => Anomaly::new(AnomalyCategory::Forbidden, CLAIMED_ID_TAKEN, format!("{name}: {db} is another database's id")),
    }
}

/// A planned database's head from an earlier attempt, unless its timer ended it.
pub fn unended(name: &str, existing: Versioned<Head>) -> Result<Versioned<Head>> {
    if matches!(existing.value, Head::End { .. }) {
        return Err(Anomaly::new(AnomalyCategory::Conflict, PLANNED_ENDED, format!("{name}: the planned database ended before its name bound")));
    }
    Ok(existing)
}

/// Whether the head a create or fork made at `created` was ended or replaced by the time its name bound (`observed`,
/// read after the bind): the timer may end it between the two, and success is never reported on an ended database.
pub fn ended_before_bind(observed: Option<&Versioned<Head>>, created: HeadVersion) -> bool {
    observed.is_none_or(|head| head.version != created)
}

/// Whether a created database's head had ended by the time its name bound (`observed`, read after the bind). Unlike
/// [`ended_before_bind`] it reads a head that moved on without ending as live: once the name binds, a wake on any node
/// may seal the head onward before the re-read, and the create is decided all the same.
pub fn ended_by_bind(observed: Option<&Versioned<Head>>) -> bool {
    observed.is_none_or(|head| matches!(head.value, Head::End { .. }))
}

/// What an `unbound` or `fork` timer does with the head of a database no name binds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unbound {
    /// Parked at `through`: end it terminally at `version`, and dispose of it like any dropped database.
    End { version: HeadVersion, through: Lsn },
    /// Dropped already, by a seal whose disposal marker failed: arm that marker.
    Disposal,
    /// Never created, already ended otherwise, or awake (so it was bound once and woken): nothing to undo.
    Nothing,
}

pub fn unbound(current: Option<&Versioned<Head>>) -> Unbound {
    match current {
        Some(Versioned { version, value: Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }), .. }) => Unbound::End { version: *version, through: *through },
        Some(Versioned { value: Head::End { cause, .. }, .. }) if dropped(cause) => Unbound::Disposal,
        _ => Unbound::Nothing,
    }
}

// -------------------------------------------------------------------------------------------------
// Wake, failover, handoff

/// What a wake does with the head it read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wake {
    /// Nothing to seal: answer this.
    Answer(Outcome),
    /// Seal the head to `Hot{me}`: a wake of a parked head, a takeover with `failover`, or a self-seal.
    Seal,
}

pub fn wake(place: &Place, failover: bool) -> Wake {
    match place {
        Place::Ended { moved: Some(pool) } => Wake::Answer(Outcome::Elsewhere { pool: pool.clone() }),
        // Dropped, or a declared loss, whose successor is a new database of this pool that the name binds.
        Place::Ended { moved: None } => Wake::Answer(Outcome::Gone),
        Place::Writer(writer) if !failover => Wake::Answer(Outcome::Redirect { writer: *writer }),
        _ => Wake::Seal,
    }
}

/// Whether a wake keeps the writer this node holds. A takeover or the `awake` timer drops one storage withdrew on its
/// own (an adapter handoff whose successor never sealed), and seals the head onward like any `Hot{me}` with no writer.
pub fn keeps_writer(failover: bool, withdrawn: bool) -> bool { !(failover && withdrawn) }

/// What a wake does after the log refused its seal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WakeRefused {
    /// Another waker won, or the head moved or ended: read it again.
    Again,
    /// The writer is alive (S1): keepers refuse the fence. Send the request to it.
    Answer(Outcome),
    /// Not a lifecycle refusal: the wake fails with it.
    Fail,
}

/// After the seal of the head at `place` was refused `error`, definitely, by the node `me`. A seal whose outcome is
/// unknown is no refusal: the act re-reads the head first ([`after_unknown_seal`]).
pub fn wake_refused(error: &Refusal, place: &Place, me: KeyDigest) -> WakeRefused {
    match error {
        Refusal::HeadMoved { .. } | Refusal::Ended { .. } => WakeRefused::Again,
        Refusal::NotWriter | Refusal::NotSilent { .. } | Refusal::Fenced => match place {
            Place::Writer(writer) => WakeRefused::Answer(Outcome::Redirect { writer: *writer }),
            Place::Here => WakeRefused::Answer(Outcome::Redirect { writer: me }),
            Place::Ended { .. } | Place::Parked { .. } => WakeRefused::Again,
        },
        _ => WakeRefused::Fail,
    }
}

/// Whether `current` is still the head an adapter handoff left: `Hot{last_writer}` at `handed`. Only then does the
/// successor seal it with `handed` as the expected version; otherwise the request follows the head as a wake does.
pub fn handed_off(current: &Versioned<Head>, handed: HeadVersion, last_writer: KeyDigest) -> bool {
    current.version == handed && matches!(&current.value, Head::Hot { writer, .. } if *writer == last_writer)
}

/// Whether a handoff seal refused `error` follows the head as an ordinary wake does: someone else's CAS won, or the
/// old writer's segment is not fenced and its keepers still hear it. Any other refusal fails the handoff.
pub fn handoff_follows(error: &Refusal) -> bool {
    matches!(error, Refusal::HeadMoved { .. } | Refusal::Ended { .. } | Refusal::NotWriter | Refusal::NotSilent { .. } | Refusal::Fenced)
}

/// What a seal whose outcome Logkeeper could not settle (`WriteError::Unknown`) leaves, by the head read after it
/// (API-v1 §5.3). Never a refusal: the seal may have landed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AfterUnknown {
    /// The head is still at the version the seal expected: nothing landed, so the same seal is safe to send again.
    Retry,
    /// The head moved and records the seal's ending: it landed.
    Landed,
    /// The head moved otherwise: a `Hot` seal's head is `Hot` on a segment this node's seal may have installed but
    /// holds no capability for, or another act won. The act reads the head again and decides from it; a wake seals
    /// `Hot` again from the observed version, which fences that orphan.
    Moved,
}

/// [`AfterUnknown`] for a seal of `next` from `expected`, by the head `current` read after it.
pub fn after_unknown_seal(next: &Next, expected: HeadVersion, current: &Versioned<Head>) -> AfterUnknown {
    if current.version == expected {
        return AfterUnknown::Retry;
    }
    match next {
        Next::End(ending) if ending.settled_by(&current.value) => AfterUnknown::Landed,
        _ => AfterUnknown::Moved,
    }
}

/// The code a declared-loss successor answers until its parent's `End` names it as a lost successor.
pub const LOSS_UNDECLARED: &str = "rtdb.multi/loss-undeclared";

pub fn loss_undeclared(db: Db) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable, LOSS_UNDECLARED,
        format!("{db} succeeds a declared loss; it serves only once its parent's End names it as a lost successor"),
    )
}

// -------------------------------------------------------------------------------------------------
// Self-seal, park

/// What the writer tick does with a writer of this node, by what storage reports of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reseal {
    /// Its segment needs no reseal.
    Keep,
    /// Storage withdrew it on its own (an adapter handoff) and its segment is fenced: resealing would take the head
    /// back from under the successor's seal. Drop it; if the successor never seals, the `awake` timer seals the head
    /// onward.
    Drop,
    /// Its segment must roll: in place when it is unfenced, else by a teardown onto fresh members with this node as
    /// writer.
    Reseal,
}

pub fn reseal(needs_reseal: bool, withdrawn: bool) -> Reseal {
    match (needs_reseal, withdrawn) {
        (false, _) => Reseal::Keep,
        (true, true) => Reseal::Drop,
        (true, false) => Reseal::Reseal,
    }
}

/// Whether a refusal coded `code` says the segment expired under the act: Logkeeper refuses a segment's appends once
/// it is `D_SEG` old, before the writer tick rolls it, and the act appended nothing of the refused batch.
pub fn expired(code: &str) -> bool { code == rtdb_log::SEGMENT_EXPIRED }

/// What a park does after it was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParkRefused {
    /// The segment is fenced with a timed write that has no terminal record: only a writer can append it, so seal onto
    /// a new segment of this node (`Hot → Hot{me}`) and answer the refusal, rather than retry the park.
    SealOnward,
    /// The segment expired under the park, which released the writer: seal onto a fresh segment of this node and park
    /// from there, once.
    Again,
    /// The park fails with it.
    Fail,
}

pub fn park_refused(code: &str) -> ParkRefused {
    if code == "rtdb/park-unsettled" {
        ParkRefused::SealOnward
    } else if expired(code) {
        ParkRefused::Again
    } else {
        ParkRefused::Fail
    }
}

/// Whether an `End` was a drop: terminal, with no memo (a `seal_terminal` decision carries one). Only a drop is
/// disposed of.
pub fn dropped(cause: &EndCause) -> bool {
    matches!(cause, EndCause::Terminal { memo, .. } if memo.is_empty())
}

/// The segment a park of `head` leaves behind, which the parker drops once the `Cold` head is confirmed: the one a
/// `Hot{me}` head names as the park begins.
pub fn parked_segment(head: &Head, me: KeyDigest) -> Option<SegmentRef> {
    match head {
        Head::Hot { writer, genesis, .. } if *writer == me => Some(SegmentRef::new(genesis.clone())),
        _ => None,
    }
}

// -------------------------------------------------------------------------------------------------
// Terminal seal (TERM-v1)

/// The code of a `seal_terminal` whose successor this domain's lineage manifests list as a fork child of the sealed
/// database but whose own manifest, the record of its cut, is not here.
pub const TERMINAL_SUCCESSOR_UNRECORDED: &str = "rtdb.multi/terminal-successor-unrecorded";

/// A terminal order compares the entire time option, including an absent cut time.
pub fn expected_time_holds(expected: Option<i64>, recorded: Option<i64>) -> bool { expected == recorded }

/// What TERM-v1's successor check answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuccessorFork {
    /// A direct fork of the sealed database at the expected cut.
    At,
    /// Not one; `fork` is its own cut in the sealed database, position and as-of time, when it forks it at all.
    NotAt { fork: Option<(u64, Option<i64>)> },
    /// Its cut is not recorded in this domain: refused, retryable ([`successor_unrecorded`]).
    Unrecorded,
}

/// The successor check over what the lineage manifests record of the successor's birth, read wherever it is placed.
/// A fork at the expected position passes unless it read the parent as of a time before the expected head's.
pub fn successor_fork(birth: ChildBirth, expected: &TerminalCut) -> SuccessorFork {
    match birth {
        ChildBirth::Forked { at, as_of }
            if at == expected.position && as_of.is_none_or(|as_of| expected.time_micros.is_none_or(|time| as_of >= time)) =>
        {
            SuccessorFork::At
        }
        ChildBirth::Forked { at, as_of } => SuccessorFork::NotAt { fork: Some((at, as_of)) },
        ChildBirth::NotForked => SuccessorFork::NotAt { fork: None },
        ChildBirth::Unrecorded => SuccessorFork::Unrecorded,
    }
}

pub fn successor_unrecorded(successor: Db) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, TERMINAL_SUCCESSOR_UNRECORDED, format!(
        "The cut of {successor}, which this database forked, is not recorded in this domain; retry once it is readable here"))
}

// -------------------------------------------------------------------------------------------------
// Drop, pool move

/// The `End` a drop seals from the parked head at `through`: terminal, with no memo (API-v1 OQ-13). Every `End`'s
/// basis is a checkpoint (IDEAL §0.2), so a `Hot` head is parked first and ends on that root, which carries over.
pub fn end(through: Lsn) -> Next {
    Next::End(Ending::Terminal { expected_end: through, memo: Bytes::new() })
}

/// The `End` a pool move seals from the parked head: `to` names the pool and database that continue it, and the cold
/// root and basis carry over.
pub fn moved_out(to: (PoolId, DbId)) -> Next {
    Next::End(Ending::Moved { to, checkpoint: None })
}

/// `A`'s checked `End` of `db`, read by `B` (the pool `to`): what `B` adopts, if `A` moved `db` out to `B`.
pub fn moved_in(head: Head, db: Db, from: &Pool, to: &Pool) -> Result<logkeeper_contract::ColdImage> {
    let Head::End { end, root: Some(root), chain, basis, cause: EndCause::Moved { to: moved }, last_masking } = head else {
        return Err(Anomaly::incorrect("rtdb.multi/move", format!("{db} has not been moved out of {from}")));
    };
    let (pool, successor) = log_address::successor(&moved);
    if pool_of(&pool) != *to || successor != db.0 {
        return Err(Anomaly::incorrect("rtdb.multi/move", format!("{db} moved to {pool}, not to {to}")));
    }
    Ok(logkeeper_contract::ColdImage { root, cut: logkeeper_contract::Cut { through: end, chain, last_masking }, basis })
}

/// Whether a timer of kind `kind` that `A` holds for a database is owed again in `B` once the database moved there: `A`'s
/// runners settle a sweep, pin expiry, erasure, collect or source poll on the moved `End` without acting.
pub fn owed_after_move(kind: DueKind) -> bool {
    matches!(kind, DueKind::Sweep | DueKind::PinExpiry | DueKind::Erasure | DueKind::Collect)
}

// -------------------------------------------------------------------------------------------------
// Declared loss

pub fn check_loss_evidence(evidence: &LossEvidence) -> Result<()> {
    if evidence.is_complete() { return Ok(()); }
    Err(Anomaly::new(
        AnomalyCategory::Forbidden, "rtdb.multi/loss-unconfirmed",
        "A declared loss needs the operator's confirmation that at least two of the segment's keepers are terminated, \
         naming them, their instances and how the termination was established",
    ))
}

/// What a declared loss of `db` does with its head.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Loss {
    /// Awake on `segment`: declare it lost.
    Declare { segment: SegmentId, genesis: SegmentGenesis },
    /// Already sealed lost to this successor: the declaration only finishes.
    Declared,
    /// A retry after a refused declaration: the head names a segment that continues, by a quorum's fence, the one the
    /// evidence names, which was sealed onward and so not lost.
    SealedOnward,
    /// Refused: parked (nothing of its keeper state can be lost), or ended.
    Refused(Anomaly),
}

/// A declared loss of `name`'s database `db` to `successor`, under `evidence`, over its head.
pub fn loss(name: &str, db: Db, head: Head, successor: Db, evidence: &LossEvidence) -> Loss {
    match head {
        Head::Hot { genesis, .. } if sealed_by_quorum(&genesis.predecessor, &evidence.keepers) => Loss::SealedOnward,
        Head::Hot { segment, genesis, .. } => Loss::Declare { segment, genesis },
        Head::End { cause: EndCause::Lost { successor: Some(named) }, .. } if log_address::successor(&named).1 == successor.0 => Loss::Declared,
        // A retry after a refused declaration whose failover the database has since parked lands here too.
        Head::Cold(..) => Loss::Refused(not_lost(name, db)),
        Head::End { .. } => Loss::Refused(not_hot(name)),
    }
}

/// What continues a declared loss: `successor`, from `root`, the root of the lost database's newest durable point,
/// whose checkpoint is `durable` (`None` for its birth basis).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Continued {
    pub successor: (PoolId, DbId),
    pub root: Bytes,
    pub durable: Option<Checkpoint>,
}

/// The `End` a declared loss seals: the CAS without a quorum fence, carrying `evidence`, at the durable point
/// `continued` names (its checkpoint, or the birth basis). Without `continued`, the database had no durable point, and
/// nothing continues it.
pub fn lost(evidence: &LossEvidence, continued: Option<Continued>) -> Next {
    let evidence = log_evidence(evidence);
    match continued {
        Some(Continued { successor, durable, .. }) => Next::End(Ending::Lost { evidence, durable, successor: Some(successor) }),
        None => Next::End(Ending::Lost { evidence, durable: None, successor: None }),
    }
}

fn log_evidence(evidence: &LossEvidence) -> logkeeper_contract::LossEvidence {
    logkeeper_contract::LossEvidence {
        keepers: evidence.keepers.iter().copied().map(logkeeper_contract::KeeperId).collect(),
        statement: Bytes::from(evidence.statement.clone()),
    }
}

/// Whether `predecessor` is a segment sealed by a quorum's fence that at least two of `keepers` were members of: the
/// segment a loss declaration names was sealed onward, so it was not lost.
pub fn sealed_by_quorum(predecessor: &Predecessor, keepers: &[u128]) -> bool {
    let Predecessor::Segment { members, .. } = predecessor else { return false };
    names_two(members, keepers)
}

/// Whether at least two distinct `keepers` are among `members`.
fn names_two(members: &[Member], keepers: &[u128]) -> bool {
    let named: BTreeSet<u128> = keepers.iter().copied().filter(|keeper| members.iter().any(|member| member.keeper.0 == *keeper)).collect();
    named.len() >= 2
}

pub fn not_hot(name: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.multi/loss-not-hot", format!("{name} is not awake: an ended database has no keeper state to lose"))
}

/// The code of a loss whose prepared successor was ended before the seal: nothing was decided.
pub const LOSS_SUCCESSOR_ENDED: &str = "rtdb.multi/loss-successor-ended";

pub fn successor_ended(successor: Db) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, LOSS_SUCCESSOR_ENDED,
        format!("The loss successor {successor} was ended before the loss was sealed; declare the loss again"))
}

/// The code of a declared loss whose segment a quorum still answers: nothing was lost, the name still binds the
/// database, and it failed over as a takeover does.
pub const NOT_LOST: &str = "rtdb.multi/not-lost";

pub fn not_lost(name: &str, db: Db) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict, NOT_LOST,
        format!("{name} ({db}) was not lost: its keepers' quorum is reachable, so the loss evidence was wrong. Nothing was \
                 declared, the name still binds the same database, and it failed over normally"),
    )
}

// -------------------------------------------------------------------------------------------------
// History window (O7)

/// The bounds of a history window (O7): more than zero (storage reads zero as "the default"), at most
/// [`rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW`] (35 days). A name's tier may cap it lower ([`check_window`]).
pub fn check_history_window(window: Duration) -> Result<()> {
    if window.is_zero() || window > rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW {
        return Err(Anomaly::incorrect("rtdb.multi/history-window", format!(
            "A database's history window is more than 0 and at most 35 days ({} s); {} s was asked",
            rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW.as_secs(), window.as_secs(),
        )));
    }
    Ok(())
}

/// A history window within `tier`'s cap (O7): 1 day for `Free`, 35 days for `Standard`. Refused
/// `rtdb.multi/history-window`, by the control process and again by the node that applies it.
pub fn check_window(tier: Tier, window: Duration) -> Result<()> {
    check_history_window(window)?;
    let cap = tier.max_history_window();
    if window > cap {
        return Err(Anomaly::incorrect("rtdb.multi/history-window", format!(
            "A {tier} database keeps at most {} s of history; {} s was asked", cap.as_secs(), window.as_secs(),
        )));
    }
    Ok(())
}

/// The window a new database is born with: `asked` (checked against `tier`), else the tier's default.
pub fn create_window(tier: Tier, asked: Option<Duration>) -> Result<Duration> {
    match asked {
        Some(window) => {
            check_window(tier, window)?;
            Ok(window)
        }
        None => Ok(tier.default_history_window()),
    }
}

#[cfg(test)]
mod tests;
