//! The lifecycle's decisions (SPEC r4 §3.3): each takes what an act read (a head, the writer this node holds, the
//! operator's evidence, a refusal) and answers what the act does next.
//!
//! Nothing here reads or writes a register, a log or storage. [`crate::lifecycle::CellLifecycle`] is the act: it takes
//! the database's turn, reads, asks here, and executes the answer (the timers, the seal, the name, the writer).

use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use rtdb_directory::{Db, DueKind, Pool, Tier};
use rtdb_logkeeper::log::{
    Checkpoint, DbId, Digest32, Head, HeadVersion, LogError, Lsn, Member, Next, PoolId, Predecessor, RootBasis, SegmentGenesis,
    SegmentId, SegmentRef, Versioned, WriterKey,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::{db_id, pool_of};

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
    Redirect { writer: WriterKey },
    /// The name or database lives in another pool.
    Elsewhere { pool: Pool },
    /// The database ended (dropped, or its name no longer binds one).
    Gone,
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
    Writer(WriterKey),
    /// Its `Hot` head names this node: the act runs on this node's writer.
    Here,
    /// Parked at `version` on `root`.
    Parked { version: HeadVersion, root: Bytes },
}

/// Where `current` leaves an act of the node `me`.
pub fn place(current: &Versioned, me: WriterKey) -> Place {
    match &current.head {
        Head::End { successor: Some((pool, _)), lost: false, .. } => Place::Ended { moved: Some(pool_of(pool)) },
        Head::End { .. } => Place::Ended { moved: None },
        Head::Hot { writer, .. } if *writer != me => Place::Writer(*writer),
        Head::Hot { .. } => Place::Here,
        Head::Cold { root, .. } => Place::Parked { version: current.version, root: root.clone() },
    }
}

// -------------------------------------------------------------------------------------------------
// Create, fork

/// The code of a planned create or fork whose earlier attempt's head its timer ended before the name bound: that
/// attempt made nothing, so the caller may plan another database.
pub const PLANNED_ENDED: &str = "rtdb.multi/planned-ended";

/// A planned database's head from an earlier attempt, unless its timer ended it.
pub fn unended(name: &str, existing: Versioned) -> Result<Versioned> {
    if matches!(existing.head, Head::End { .. }) {
        return Err(Anomaly::new(AnomalyCategory::Conflict, PLANNED_ENDED, format!("{name}: the planned database ended before its name bound")));
    }
    Ok(existing)
}

/// Whether the head a create or fork made at `created` was ended or replaced by the time its name bound (`observed`,
/// read after the bind): the timer may end it between the two, and success is never reported on an ended database.
pub fn ended_before_bind(observed: Option<&Versioned>, created: HeadVersion) -> bool {
    observed.is_none_or(|head| head.version != created)
}

/// Whether a created database's head had ended by the time its name bound (`observed`, read after the bind). Unlike
/// [`ended_before_bind`] it reads a head that moved on without ending as live: once the name binds, a wake on any node
/// may seal the head onward before the re-read, and the create is decided all the same.
pub fn ended_by_bind(observed: Option<&Versioned>) -> bool {
    observed.is_none_or(|head| matches!(head.head, Head::End { .. }))
}

/// What an `unbound` or `fork` timer does with the head of a database no name binds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unbound {
    /// Parked: end it at `version` on `root`, and dispose of it like any dropped database.
    End { version: HeadVersion, root: Bytes },
    /// Dropped already, by a seal whose disposal marker failed: arm that marker.
    Disposal,
    /// Never created, already ended otherwise, or awake (so it was bound once and woken): nothing to undo.
    Nothing,
}

pub fn unbound(current: Option<&Versioned>) -> Unbound {
    match current {
        Some(Versioned { version, head: Head::Cold { root, .. } }) => Unbound::End { version: *version, root: root.clone() },
        Some(Versioned { head: Head::End { successor: None, lost: false, .. }, .. }) => Unbound::Disposal,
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

/// After the seal of the head at `place` was refused `error`, by the node `me`.
pub fn wake_refused(error: &LogError, place: &Place, me: WriterKey) -> WakeRefused {
    match error {
        LogError::Moved { .. } | LogError::Ended => WakeRefused::Again,
        LogError::NotWriter | LogError::NotSilent { .. } | LogError::Fenced => match place {
            Place::Writer(writer) => WakeRefused::Answer(Outcome::Redirect { writer: *writer }),
            Place::Here => WakeRefused::Answer(Outcome::Redirect { writer: me }),
            Place::Ended { .. } | Place::Parked { .. } => WakeRefused::Again,
        },
        _ => WakeRefused::Fail,
    }
}

/// Whether `current` is still the head an adapter handoff left: `Hot{last_writer}` at `handed`. Only then does the
/// successor seal it with `handed` as the expected version; otherwise the request follows the head as a wake does.
pub fn handed_off(current: &Versioned, handed: HeadVersion, last_writer: WriterKey) -> bool {
    current.version == handed && matches!(&current.head, Head::Hot { writer, .. } if *writer == last_writer)
}

/// Whether a handoff seal refused `error` follows the head as an ordinary wake does: someone else's CAS won, or the
/// old writer's segment is not fenced and its keepers still hear it. Any other refusal fails the handoff.
pub fn handoff_follows(error: &LogError) -> bool {
    matches!(error, LogError::Moved { .. } | LogError::Ended | LogError::NotWriter | LogError::NotSilent { .. } | LogError::Fenced)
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
    /// A member fenced its segment or was lost: seal onto fresh members with this node as writer.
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

/// The segment a park of `head` leaves behind, which the parker drops once the `Cold` head is confirmed: the one a
/// `Hot{me}` head names as the park begins.
pub fn parked_segment(head: &Head, me: WriterKey) -> Option<SegmentRef> {
    match head {
        Head::Hot { writer, genesis, .. } if *writer == me => Some(SegmentRef::new(genesis.clone())),
        _ => None,
    }
}

// -------------------------------------------------------------------------------------------------
// Drop, pool move

/// The `End` a drop seals (no `successor`) or a pool move (`successor` names the pool and database that continue it),
/// on `root`: every `End`'s basis is a checkpoint (IDEAL §0.2), so a `Hot` head is parked first and ends on that root.
pub fn end(root: Bytes, successor: Option<(PoolId, DbId)>) -> Next {
    Next::End { root: Some(root), successor, lost: false, evidence: None, durable: None }
}

/// What a pool move's `B` adopts from `A`'s `End`: the head `head/<B>/<db> = Cold{root, through: end}`, carrying the
/// `End`'s chain, basis and last masking position on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MovedIn {
    pub root: Bytes,
    pub end: Lsn,
    pub chain: Digest32,
    pub basis: RootBasis,
    pub last_masking: Lsn,
}

/// `A`'s checked `End` of `db`, read by `B` (the pool `to`): what `B` adopts, if `A` moved `db` out to `B`.
pub fn moved_in(head: Head, db: Db, from: &Pool, to: &Pool) -> Result<MovedIn> {
    let Head::End { end, root: Some(root), chain, basis, successor: Some((pool, successor)), lost: false, last_masking } = head else {
        return Err(Anomaly::incorrect("rtdb.multi/move", format!("{db} has not been moved out of {from}")));
    };
    if pool_of(&pool) != *to || successor != db_id(db) {
        return Err(Anomaly::incorrect("rtdb.multi/move", format!("{db} moved to {pool}, not to {to}")));
    }
    Ok(MovedIn { root, end, chain, basis, last_masking })
}

/// Whether a timer of kind `kind` that `A` holds for a database is owed again in `B` once the database moved there: `A`'s
/// runners settle a sweep, pin expiry, erasure, collect or source poll on the moved `End` without acting.
pub fn owed_after_move(kind: DueKind) -> bool {
    matches!(kind, DueKind::Sweep | DueKind::PinExpiry | DueKind::Erasure | DueKind::Collect | DueKind::Source)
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
        Head::End { successor: Some((_, named)), lost: true, .. } if named == db_id(successor) => Loss::Declared,
        // A retry after a refused declaration whose failover the database has since parked lands here too.
        Head::Cold { .. } => Loss::Refused(not_lost(name, db)),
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

/// The `End` a declared loss seals: the CAS without a quorum fence, carrying `evidence`. Without `continued`, the
/// database had no durable point, and nothing continues it.
pub fn lost(evidence: &LossEvidence, continued: Option<Continued>) -> Next {
    let evidence = Some(log_evidence(evidence));
    match continued {
        Some(Continued { successor, root, durable }) => Next::End { root: Some(root), successor: Some(successor), lost: true, evidence, durable },
        None => Next::End { root: None, successor: None, lost: true, evidence, durable: None },
    }
}

fn log_evidence(evidence: &LossEvidence) -> rtdb_logkeeper::log::LossEvidence {
    rtdb_logkeeper::log::LossEvidence {
        keepers: evidence.keepers.iter().copied().map(rtdb_logkeeper::log::KeeperId).collect(),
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
/// [`rtdb_db::MAX_HISTORY_WINDOW`] (35 days). A name's tier may cap it lower ([`check_window`]).
pub fn check_history_window(window: Duration) -> Result<()> {
    if window.is_zero() || window > rtdb_db::MAX_HISTORY_WINDOW {
        return Err(Anomaly::incorrect("rtdb.multi/history-window", format!(
            "A database's history window is more than 0 and at most 35 days ({} s); {} s was asked",
            rtdb_db::MAX_HISTORY_WINDOW.as_secs(), window.as_secs(),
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
