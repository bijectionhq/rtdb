//! The lifecycle's decisions (SPEC r4 §3.3): each takes what an act read (a head, the writer this node holds, the
//! operator's evidence, a refusal) and answers what the act does next.
//!
//! Nothing here reads or writes a register, a log or storage. [`crate::lifecycle::acts::LifecycleActs`] is the act: it takes
//! the database's turn, reads, asks here, and executes the answer (the timers, the seal, the name, the writer).

use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use rtdb_lineage::lineage::ChildBirth;
use rtdb_store::register::{Db, Pool};
use rtdb_cell_records::records::HistoryPolicy;
use rtdb_value::coord::{DatabaseId, Version};
use logkeeper_contract::{
    Checkpoint, DbId, DurablePoint, EndCause, Ending, Head, HeadVersion, IdentityVerifier, KeyDigest, Lsn, Next, PoolId,
    Predecessor, Replication, RootBasis, SegmentGenesis, SegmentId, SegmentRef, Versioned,
};
use rtdb_log::log_address;
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result, UnavailableKind};

use rtdb_cell_membership::outcome::Outcome;

use crate::lifecycle::succession::{LossRoute, Stage, Stand, loss_route, loss_waits_fit, stand};
use crate::lifecycle::tenure::Permit;

pub(crate) fn pool_of(id: &PoolId) -> Pool { Pool::new(id.name.as_str()) }

/// Non-zero declared-loss wait derived from required keeper limits (Pass C §3.2, I05-06), on this host's own clock:
/// the keepers' quiet window inflated by the rate this host's clock is admitted at. The head lease reserves the rate
/// the keepers signed, which does not bound the clock that times this wait.
///
/// Never constructible as 0 ms: missing or zero keeper quiet limits are refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuietWindow(Duration);

impl QuietWindow {
    pub fn from_limits(limits: rtdb_log::CellLimits, host_rate_ppm: u32) -> Result<Self> {
        if limits.quiet_micros == 0 {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::QUIET_WINDOW, "Keeper quiet_micros must be non-zero for a declared loss"));
        }
        Ok(Self(rtdb_value::lapse::rate_inflated(Duration::from_micros(limits.quiet_micros), host_rate_ppm)))
    }

    pub const fn duration(self) -> Duration { self.0 }

    /// Refuses the keepers' `quiet` if a declared loss could not wait it out twice and still answer within `ACT_TIMEOUT`
    /// ([`loss_waits_fit`]). It is judged when a deployment is read, not in the outage that needs the loss. Logkeeper waits at
    /// the largest rate any policy admits, so both waits count at it.
    pub fn admit(quiet: Duration) -> Result<()> {
        let wait = rtdb_value::lapse::rate_inflated(quiet, logkeeper_contract::MAX_CLOCK_RATE_PPM);
        let micros = |duration: Duration| u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        let call = rtdb_cell_records::timing::ACT_TIMEOUT;
        if loss_waits_fit(micros(wait), micros(call)) {
            return Ok(());
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::QUIET_WINDOW, format!(
            "A keeper quiet window of {} ms is too long: a declared loss waits it out twice and must answer within {} s",
            quiet.as_millis(), call.as_secs(),
        )))
    }
}

/// The operator's evidence for a declared loss (SPEC r4 §3.3, §9 Q11): the lost keepers' instances are terminated, so
/// their disks cannot return and serve the old quorum. Never produced automatically.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LossEvidence {
    /// The lost keepers, by the ids the segment's genesis names its members by. How many lose a quorum is Logkeeper's
    /// to say, over the segment being lost and the log's replication ([`loss`]). A keeper's id lives and dies with its
    /// disk and key, so a named keeper never answers again for any segment, and one that does refutes the evidence.
    /// Stored as hexadecimal text: the terminal record is an untagged JSON enum, and serde cannot hold an integer above 64
    /// bits while it chooses the variant.
    #[serde(with = "keeper_ids")]
    pub keepers: Vec<u128>,
    /// The members of the segment that the lost one replaced whose instances are terminated and whose stores are gone,
    /// when that segment is lost as well and no checkpoint covers its end. Empty otherwise. Each is named by its own id.
    /// The statement counts only for a named member that does not answer (premise X-4). With every member settled, the
    /// records of the segment above the newest checkpoint are given up, although they were acknowledged.
    #[serde(with = "keeper_ids")]
    pub replaced: Vec<u128>,
    /// The terminated instances, as the cloud names them.
    pub terminated: Vec<String>,
    /// The operator's statement of how the termination was established, recorded with the seal.
    pub statement: String,
    /// The operator confirmed the termination, not just the loss of contact.
    pub confirmed: bool,
}

mod keeper_ids {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(ids: &[u128], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(ids.iter().map(|id| format!("{id:032x}")))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u128>, D::Error> {
        Vec::<String>::deserialize(deserializer)?.iter()
            .map(|id| u128::from_str_radix(id, 16).map_err(D::Error::custom))
            .collect()
    }
}

impl LossEvidence {
    /// Parses the operator's hexadecimal keeper identifiers.
    pub fn from_operator(
        keepers: Vec<String>, replaced: Vec<String>, terminated: Vec<String>, statement: String, confirmed: bool,
    ) -> Result<Self> {
        let ids = |keepers: Vec<String>| keepers.into_iter().map(|hex| {
            u128::from_str_radix(&hex, 16).map_err(|_| {
                Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, format!("Malformed keeper id {hex}"))
            })
        }).collect::<Result<Vec<_>>>();
        Ok(Self { keepers: ids(keepers)?, replaced: ids(replaced)?, terminated, statement, confirmed })
    }

    /// Whether every keeper that `replaced` names is a member of the segment `predecessor` names.
    pub fn names_members_of(&self, predecessor: &Predecessor) -> bool {
        let Predecessor::Segment { members, .. } = predecessor else { return false };
        self.replaced.iter().all(|named| members.iter().any(|member| member.keeper.0 == *named))
    }

    /// Confirmed, naming distinct keepers and their terminated instances, with a statement. Whether the keepers are a
    /// lost quorum is not decided here, before any segment is read.
    pub fn is_complete(&self) -> bool {
        let keepers: BTreeSet<u128> = self.keepers.iter().copied().collect();
        self.confirmed && !keepers.is_empty() && keepers.len() == self.keepers.len()
            && self.replaced.iter().collect::<BTreeSet<_>>().len() == self.replaced.len()
            && !self.terminated.is_empty() && !self.statement.trim().is_empty()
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

pub(crate) fn stage(head: &Head) -> Stage {
    match head {
        Head::Hot { .. } => Stage::Hot,
        Head::Cold(_) => Stage::Cold,
        Head::End { .. } => Stage::End,
    }
}

/// Where `current` leaves an act of the node `me`.
pub fn place(current: &Versioned<Head>, me: KeyDigest, here: &Pool) -> Place {
    let in_pool = current.pool.name.as_str() == here.as_str();
    let mine = matches!(&current.value, Head::Hot { writer, .. } if *writer == me);
    match (stand(in_pool, stage(&current.value), mine), &current.value) {
        (Stand::Elsewhere, _) => Place::Ended { moved: Some(pool_of(&current.pool)) },
        (Stand::Here, _) => Place::Here,
        (Stand::Other, Head::Hot { writer, .. }) => Place::Writer(*writer),
        (Stand::Parked, Head::Cold(image)) => Place::Parked { version: current.version, root: image.root.clone() },
        (Stand::Ended | Stand::Other | Stand::Parked, _) => Place::Ended { moved: None },
    }
}

// -------------------------------------------------------------------------------------------------
// Create, fork

/// Why a claimed id cannot be born, from what already holds it: an ended head is [`rtdb_cell_records::errors::PLANNED_ENDED`], since nothing is
/// ever born under an ended id again, and any other head is another database's, [`rtdb_cell_records::errors::CLAIMED_ID_TAKEN`].
pub fn claim_refused(name: &str, db: Db, existing: &Head) -> Anomaly {
    match existing {
        Head::End { .. } => Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("{name}: {db} ended; no database is born under it again")),
        _ => Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, format!("{name}: {db} is another database's id")),
    }
}

/// A planned database's head from an earlier attempt, unless its timer ended it.
pub fn unended(name: &str, existing: Versioned<Head>) -> Result<Versioned<Head>> {
    if matches!(existing.value, Head::End { .. }) {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("{name}: the planned database ended before its name bound")));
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
    /// Seal the head to `Hot{me}`: a wake of a parked head, a takeover the wake's basis admits, or a self-seal.
    Seal,
}

/// `permit` is what the wake's basis establishes about the writer of the head at `version`. The seat judges it again
/// (`tenure::SealOver::admit`) against the head it replaces.
pub fn wake(place: &Place, version: u64, permit: Permit) -> Wake {
    match place {
        Place::Ended { moved: Some(pool) } => Wake::Answer(Outcome::Elsewhere { pool: pool.clone() }),
        // Dropped, or a declared loss, whose successor is a new database of this pool that the name binds.
        Place::Ended { moved: None } => Wake::Answer(Outcome::Gone),
        Place::Writer(writer) if !permit.reaches(version, writer) => Wake::Answer(Outcome::Redirect { writer: *writer }),
        _ => Wake::Seal,
    }
}

/// Whether a wake keeps the writer this node holds. A takeover or the `awake` timer drops one storage withdrew on its
/// own (an adapter handoff whose successor never sealed), and seals the head onward like any `Hot{me}` with no writer.
pub fn keeps_writer(drops_withdrawn: bool, withdrawn: bool) -> bool { !(drops_withdrawn && withdrawn) }

/// How many times a wake of this node's own `Hot` head waits out the keepers' `NotSilent` and seals again before it
/// answers the refusal (N-Q): one wait covers a predecessor process of this node that stopped within `q`, and a second
/// covers one member restart (its quiet window restarts at process start) within the first.
pub const SILENCE_WAITS: usize = 2;

/// What a wake does after the log refused its seal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WakeRefused {
    /// Another waker won, or a seal of a parked or ended head was refused: read the head again.
    Again,
    /// The keepers still hear a writer of this node's own segment, which no writer here holds: a predecessor process
    /// of this node, or a duplicate one, spoke within `q`. Wait this long (Logkeeper's `fence_retry_after`), then read
    /// and seal again. Never a redirect to this node.
    Wait(Duration),
    /// Another node's writer is alive (S1): the keepers refuse the fence. Send the request to it.
    Answer(Outcome),
    /// The wake fails with the refusal: not a lifecycle refusal, or this node's own segment kept speaking after
    /// [`SILENCE_WAITS`] full waits (a live duplicate process under this node's identity, or member restarts).
    Fail,
}

/// After a seal of the head at `place` was refused `error`, definitely, once a wake already waited `silence_waits`
/// times. A moved head is read again by the act before it reaches here; a seal whose outcome is unknown is no refusal:
/// the seat re-reads the head and settles it by Logkeeper's `Next::settle_unknown`.
pub fn wake_refused(error: &Anomaly, place: &Place, silence_waits: usize) -> WakeRefused {
    let not_silent = error.code == rtdb_cell_records::errors::WRITER_NOT_SILENT;
    if !not_silent && !error.is_not_here() {
        return WakeRefused::Fail;
    }
    match place {
        Place::Writer(writer) => WakeRefused::Answer(Outcome::Redirect { writer: *writer }),
        Place::Here if not_silent => match error.retry_after() {
            Some(wait) if silence_waits < SILENCE_WAITS => WakeRefused::Wait(wait),
            _ => WakeRefused::Fail,
        },
        Place::Here | Place::Ended { .. } | Place::Parked { .. } => WakeRefused::Again,
    }
}

/// The code a declared-loss successor answers until its parent's `End` names it as a lost successor.

// -------------------------------------------------------------------------------------------------
// Self-seal, park

/// What the writer tick does with a writer of this node, by what storage reports of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reseal {
    /// Its segment needs no reseal.
    Keep,
    /// Its seat no longer holds it (`SeatOccupancy` is handed off or vacated: an adapter handoff, a fence, a failed roll
    /// or recovery withdrew it) and its segment is fenced or owes a boundary cut: resealing would take the head back
    /// from under a successor's seal or roll a writer that is gone. Drop it; if no successor seals, the `awake` timer
    /// seals the head onward.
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

/// What a park does after it was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParkRefused {
    /// The segment is fenced with a timed write that has no terminal record: only a writer can append it, so seal onto
    /// a new segment of this node (`Hot → Hot{me}`) and answer the refusal, rather than retry the park.
    SealOnward,
    /// The segment expired under the park, which released the writer: seal onto a fresh segment of this node and park
    /// from there, once. Logkeeper refuses a segment's appends once it is `D_SEG` old, before the writer tick rolls it,
    /// and the park appended nothing of the refused batch.
    Again,
    /// The park fails with it.
    Fail,
}

pub fn park_refused(kind: &Kind) -> ParkRefused {
    match kind {
        Kind::Busy(BusyKind::ParkUnsettled) => ParkRefused::SealOnward,
        Kind::Unavailable(UnavailableKind::SegmentExpired) => ParkRefused::Again,
        _ => ParkRefused::Fail,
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
pub fn successor_fork(birth: ChildBirth, expected: Version, time_micros: Option<i64>) -> SuccessorFork {
    match birth {
        ChildBirth::Forked { at, as_of }
            if Version(at) == expected && as_of.is_none_or(|as_of| time_micros.is_none_or(|time| as_of >= time)) =>
        {
            SuccessorFork::At
        }
        ChildBirth::Forked { at, as_of } => SuccessorFork::NotAt { fork: Some((at, as_of)) },
        ChildBirth::NotForked => SuccessorFork::NotAt { fork: None },
        ChildBirth::Unrecorded => SuccessorFork::Unrecorded,
    }
}

pub fn successor_unrecorded(successor: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::TERMINAL_SUCCESSOR_UNRECORDED, format!(
        "The cut of {successor}, which this database forked, is not recorded in this domain; retry once it is readable here"))
}

// -------------------------------------------------------------------------------------------------
// Drop

/// The `End` a drop seals from the parked head at `through`: terminal, with no memo (API-v1 OQ-13). Every `End`'s
/// basis is a checkpoint (IDEAL §0.2). A parked head ends on its root, which carries over.
pub fn end(through: Lsn) -> Next {
    Next::End(Ending::Terminal { expected_end: through, memo: Bytes::new() })
}

/// The operator's statement about one silent member of the segment before the lost one.
impl rtdb_log::unread::DestroyedStores for LossEvidence {
    fn statement<'a>(&'a self, member: &'a logkeeper_contract::Member) -> logkeeper_contract::BoxFuture<'a, Result<Option<String>>> {
        let stated = self.confirmed && self.replaced.contains(&member.keeper.0);
        Box::pin(std::future::ready(Ok(stated.then(|| self.statement.clone()))))
    }
}

// -------------------------------------------------------------------------------------------------
// Declared loss

pub fn check_loss_evidence(evidence: &LossEvidence) -> Result<()> {
    if evidence.is_complete() { return Ok(()); }
    Err(Anomaly::from_code(rtdb_cell_records::errors::LOSS_UNCONFIRMED, "A declared loss needs the operator's confirmation that the segment's lost keepers are terminated, \
         naming each once, their instances and how the termination was established. It ends the lost log for good, and no legal \
         hold is asked: the keys are destroyed soon after the successor has its first root, and an encrypted copy cannot be read then"))
}

/// What a declared loss of `db` does with its head.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Loss {
    /// Awake on `segment`: declare it lost.
    Declare { segment: SegmentId, genesis: SegmentGenesis },
    /// Already sealed lost to this successor: the declaration only finishes.
    Declared,
    /// The evidence does not cover the hot segment, and covers the one it continues by a quorum's fence: that segment
    /// was sealed onward and so not lost.
    SealedOnward,
    /// Refused: parked (nothing of its keeper state can be lost), ended, or hot on a segment the evidence does not show
    /// to be lost.
    Refused(Anomaly),
}

/// A declared loss of `name`'s database `db` to `successor`, under `evidence`, over its head, where the database's log
/// replicates as `replication`.
///
/// The hot segment's own members are judged first (Logkeeper `LossEvidence::covers_with_replication`, the cover its
/// loss seal judges). Neighbouring segments often share their members, so evidence that also covers the predecessor
/// says nothing against a loss of the hot segment (13 F5-1). Evidence left over from a segment sealed onward onto the
/// same members passes here. Logkeeper's seal then fences the hot segment and refuses, because its keepers answer.
pub fn loss(name: &str, db: Db, head: Head, successor: Db, evidence: &LossEvidence, replication: Replication) -> Loss {
    let (covered, onward) = match &head {
        Head::Hot { genesis, .. } => (
            log_evidence(evidence).covers_with_replication(&genesis.members, replication),
            sealed_by_quorum(&genesis.predecessor, evidence, replication),
        ),
        _ => (false, false),
    };
    let declared = matches!(&head, Head::End { cause: EndCause::Lost { successor: Some(named) }, .. }
        if log_address::successor(named).1 == successor.0);
    match (loss_route(stage(&head), covered, onward, declared), head) {
        (LossRoute::Declare, Head::Hot { segment, genesis, .. }) => Loss::Declare { segment, genesis },
        (LossRoute::SealedOnward, _) => Loss::SealedOnward,
        (LossRoute::Unproven, Head::Hot { genesis, .. }) => Loss::Refused(loss_unproven(name, db, &genesis)),
        (LossRoute::Declared, _) => Loss::Declared,
        // A retry after a refused declaration whose failover the database has since parked lands here too.
        (LossRoute::NotLost, _) => Loss::Refused(not_lost(name, db)),
        (LossRoute::NotHot | LossRoute::Declare | LossRoute::Unproven, _) => Loss::Refused(not_hot(name)),
    }
}

/// What continues a declared loss: `successor`, from the lost database's newest durable point, whose checkpoint is
/// `durable` (`None` for its birth basis). [`Self::of`] alone makes one, once the successor's birth is compared with it.
/// When the segment before the lost one is given up as well, `durable` is that segment's recorded end, without a root and
/// above the point the successor starts at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Continued {
    successor: (PoolId, DbId),
    durable: Option<Checkpoint>,
}

impl Continued {
    /// `None` when `successor`, born on `basis`, does not continue exactly `durable`, the durable point of `lost`.
    /// `given_up` is the recorded end of the segment that the operator gave up with the lost one.
    pub fn of(
        lost: Db, successor: (PoolId, DbId), durable: &DurablePoint, given_up: Option<Checkpoint>, basis: &RootBasis,
    ) -> Option<Self> {
        if !rtdb_log::seat::matches_loss_basis(DatabaseId::from(lost.0), durable, basis) { return None; }
        let durable = match durable {
            DurablePoint::Checkpoint(checkpoint) => Some((**checkpoint).clone()),
            DurablePoint::Empty | DurablePoint::Fork { .. } => None,
        };
        Some(Self { successor, durable: given_up.or(durable) })
    }
}

/// The `End` a declared loss seals: the CAS without a quorum fence, carrying `evidence`, at the durable point
/// `continued` names (its checkpoint, or the birth basis). Without `continued`, the database had no durable point, and
/// nothing continues it.
pub fn lost(evidence: &LossEvidence, continued: Option<Continued>) -> Next {
    let evidence = log_evidence(evidence);
    match continued {
        Some(Continued { successor, durable }) => Next::End(Ending::Lost { evidence, durable, successor: Some(successor) }),
        None => Next::End(Ending::Lost { evidence, durable: None, successor: None }),
    }
}

pub fn log_evidence(evidence: &LossEvidence) -> logkeeper_contract::LossEvidence {
    logkeeper_contract::LossEvidence {
        keepers: evidence.keepers.iter().copied().map(logkeeper_contract::KeeperId).collect(),
        statement: Bytes::from(evidence.statement.clone()),
    }
}

/// Whether `head`, the `End` a declared loss of `name`'s database `db` sealed, carries Logkeeper's `LossCertificate` of
/// exactly the loss this node admitted: over the hot segment `genesis` (its id and members), at the head version
/// `round` the admission read, and under the operator's `evidence` as this node sent it ([`log_evidence`]).
///
/// The certificate's signed `Fenced` positions account for every member the evidence does not name, each signed by the
/// store incarnation its member joined with. The named members are accounted by the attestation alone (X-4,
/// `spec/rtdb.allium` Premise ledger), never by their silence. A holder of the certificate counts no answer of the lost
/// segment: it reads the segment only through the `End`, and a claim read without it settles by the loss frontier
/// (`LostClaim::covered`, read by `rtdb_log::seat`'s settlement). The certificate establishes neither the keepers' termination nor any
/// provider cancellation, and a certificate of another segment, membership or round admits nothing here. Withdrawal
/// never waits for it: a writer gives up its seat on any fence signal.
pub fn certified_loss(
    name: &str, db: Db, head: &Head, genesis: &SegmentGenesis, round: HeadVersion, evidence: &LossEvidence,
    verifier: &dyn IdentityVerifier,
) -> Result<()> {
    let Head::End { cause: EndCause::Lost { .. }, basis: RootBasis::Lost { certificate, .. }, .. } = head else {
        return Err(loss_uncertified(name, db, "its head is not a declared loss"));
    };
    if certificate.evidence != log_evidence(evidence) {
        return Err(loss_uncertified(name, db, "the certificate carries another attestation"));
    }
    certificate
        .verify(&SegmentRef::new(genesis.clone()), round, verifier)
        .map_err(|refusal| loss_uncertified(name, db, &format!("the certificate does not verify: {refusal:?}")))
}

fn loss_uncertified(name: &str, db: Db, why: &str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, format!(
        "{name} ({db})'s declared loss is not the one this node admitted: {why}",
    ))
}

/// Whether `predecessor` is a segment sealed by a quorum's fence that `evidence` names a quorum-losing set of keepers
/// of (Logkeeper `LossEvidence::covers_with_replication`, the same cover its loss seal judges): the segment a loss
/// declaration names was sealed onward, so it was not lost.
pub fn sealed_by_quorum(predecessor: &Predecessor, evidence: &LossEvidence, replication: Replication) -> bool {
    let Predecessor::Segment { members, .. } = predecessor else { return false };
    log_evidence(evidence).covers_with_replication(members, replication)
}

/// What an operator reads who declares a loss once more after it finished: the name then leads to the healthy successor.
const LOSS_MAY_BE_FINISHED: &str = "If an earlier declaration of this loss already finished, the name now leads to its successor and \
    there is nothing left to declare. To see that outcome, repeat the earlier declaration with its own retry key";

/// The evidence does not name a lost quorum of the hot segment `genesis` opens, or names a keeper outside it.
pub(crate) fn loss_unproven(name: &str, db: Db, genesis: &SegmentGenesis) -> Anomaly {
    let members: Vec<_> = genesis.members.iter().map(|member| format!("{:032x}", member.keeper.0)).collect();
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, format!(
        "The evidence does not name a lost quorum of {name} ({db})'s current segment and only its members, which are {}. \
         Nothing was declared. {LOSS_MAY_BE_FINISHED}", members.join(", "),
    ))
}

/// A keeper the evidence names as terminated answered the loss's fence.
pub fn loss_contradicted(name: &str, db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_REFUTED, format!(
        "A keeper named as terminated still answers for {name} ({db}), so the loss evidence is wrong. Nothing was declared and \
         the name still binds the same database. Let it fail over, or terminate that keeper and declare the loss again",
    ))
}

/// Keepers that had to answer a declared loss of `db` gave no answer: a member that the evidence does not name, or, when
/// it names every member, any other keeper at all (Logkeeper `Log::seal`). All keepers fall silent at once when their hint
/// bucket cannot be reached, and then nothing is lost.
pub fn loss_unanswered(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, format!(
        "The loss of {db} is not settled, because keepers that had to answer gave no answer. Silence is no sign of a lost store: \
         look first whether the hint bucket of the keepers, the registers bucket of the cell, can be reached. While it cannot, \
         every keeper is silent and holds its records, so name none as lost and repeat this call once it is back. If the bucket \
         answers, every member that the evidence does not name must answer too, and when it names all of them, one other keeper \
         of the cell must. Bring that keeper back or start a new one, and repeat this call",
    ))
}

/// Whether the recovery of the boundary failed because no keeper supplied the sealed segment. Only then can its members be
/// asked whether it is lost. An error of the object store, a register, a key or a permission says nothing about them.
pub fn keepers_gave_nothing(error: &Anomaly) -> bool {
    [rtdb_log::errors::LOG_UNAVAILABLE, rtdb_writer::errors::GENESIS_MISSING].contains(&error.code)
}

/// `replaced` names a keeper outside the segment before the lost one.
pub fn replaced_misnamed(db: Db, predecessor: &Predecessor) -> Anomaly {
    let members: &[logkeeper_contract::Member] = match predecessor {
        Predecessor::Segment { members, .. } => members,
        _ => &[],
    };
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, format!(
        "replaced names a keeper that is no member of the segment before the lost one of {db}. Its members are {}. Nothing was declared",
        keepers(members),
    ))
}

/// The segment before the lost one is not proven lost, so its acknowledged records are not given up.
pub fn replaced_stands(db: Db, waits: &rtdb_log::unread::UndecidedOn) -> Anomaly {
    use rtdb_log::unread::UndecidedOn;
    match waits {
        UndecidedOn::Members { answering, .. } if !answering.is_empty() => Anomaly::from_code(rtdb_cell_records::errors::LOSS_REFUTED, format!(
            "Keeper {} answers for the segment before the lost one of {db} and may hold its records, so that segment is not lost, \
             whatever the declaration says. Nothing was declared. Let the keeper finish its start and declare the loss again \
             under a new retry key: the records are then recovered from it", keepers(answering),
        )),
        UndecidedOn::Members { silent, .. } => Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, format!(
            "Keeper {} of the segment before the lost one of {db} does not answer, and replaced does not name it. It may hold \
             acknowledged records that no checkpoint covers. Nothing was declared. Bring it back, or name it in replaced under a \
             new retry key once the provider's own record shows its instance terminated and its store deleted", keepers(silent),
        )),
        UndecidedOn::OtherPool { pool } => Anomaly::from_code(rtdb_cell_records::errors::LOSS_UNCOVERED, format!(
            "The segment before the lost one of {db} is on keepers of pool {pool}, which this node cannot ask. Nothing was declared",
        )),
    }
}

fn keepers(members: &[logkeeper_contract::Member]) -> String {
    members.iter().map(|member| format!("{:032x}", member.keeper.0)).collect::<Vec<_>>().join(", ")
}

/// The declaration ended a pending restore whose own segment lost its keepers. The database under it was never lost.
pub fn restore_given_up(name: &str, db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_REFUTED, format!(
        "{name} ({db}) was not lost, and nothing was declared. Only a pending restore had lost its keepers, and it was given up: \
         the database is complete as it was before that restore, under the same name. To restore it, order the restore again \
         under a new retry key",
    ))
}

pub fn not_hot(name: &str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_NOT_HOT, format!("{name} is not awake: an ended database has no keeper state to lose"))
}

/// A declared loss of `db` was recorded for the head at `expected`, which the head at `found` has replaced.
pub fn loss_superseded(db: Db, expected: u64, found: u64) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LIFECYCLE_CONFLICT, format!(
        "This retry key declares the loss of {db} at head version {expected}, and the head is now at version {found}. Nothing was \
         declared. If the database is still lost, declare the loss again under a new retry key",
    ))
}

pub fn successor_ended(successor: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_SUCCESSOR_ENDED, format!("The loss successor {successor} was ended before the loss was sealed; declare the loss again under a new retry key"))
}

/// Whether a declared loss of `name`'s database `db` may continue `durable`: while the head is `Hot` on a segment based
/// at `hot_base`, the point must reach `hot_base - 1`, the end of every segment a quorum sealed (Logkeeper
/// `DurablePoint::covers`, Lean `Ideal.Step.declareLoss` `hcov`). Over an `End` (`None`) the seal already fixed it.
pub fn loss_cover(name: &str, db: Db, durable: &DurablePoint, hot_base: Option<Lsn>) -> Result<()> {
    match hot_base {
        Some(base) if !durable.covers(base) => Err(loss_uncovered(name, db, durable.through(), base)),
        _ => Ok(()),
    }
}

/// A declared loss of `name`'s database `db` whose durable point, ending at `through`, is below the frontier of its
/// hot segment based at `base`: the end of a segment a quorum sealed, whose keepers the evidence does not name.
pub fn loss_uncovered(name: &str, db: Db, through: Lsn, base: Lsn) -> Anomaly {
    let frontier = base.0.saturating_sub(1);
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_UNCOVERED, format!("{name} ({db}) cannot be declared lost yet: its newest durable point ends at {}, \
                 below {frontier}, the end of a segment a quorum sealed whose keepers still hold its records. Nothing was declared and no successor \
                 was born. No sealed segment of the awake head supplies a checkpoint through {frontier}; restore one, then declare the loss again", through.0))
}

pub fn not_lost(name: &str, db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_REFUTED, format!(
        "{name} ({db}) was not lost: it is parked, or a quorum of its keepers answers. Nothing was declared, and the name still binds the same database. {LOSS_MAY_BE_FINISHED}",
    ))
}

// -------------------------------------------------------------------------------------------------
// History window (O7)

/// The bounds of a history window (O7): more than zero (storage reads zero as "the default"), at most
/// [`rtdb_history::history_pin::MAX_HISTORY_WINDOW`]. A name's tier may cap it lower ([`check_window`]).
pub fn check_history_window(window: Duration) -> Result<()> {
    if window.is_zero() || window > rtdb_history::history_pin::MAX_HISTORY_WINDOW {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::HISTORY_WINDOW, format!(
            "A database's history window is more than 0 and at most {} s; {} s was asked",
            rtdb_history::history_pin::MAX_HISTORY_WINDOW.as_secs(), window.as_secs(),
        )));
    }
    Ok(())
}

/// A history window within `policy`'s cap (Pass C §3.1, T6). Refused `rtdb.multi/history-window`
/// at admission and again by the node that applies it.
pub fn check_window(policy: HistoryPolicy, window: Duration) -> Result<()> {
    check_history_window(window)?;
    policy.check(window)
}

/// The window a new database is born with: `asked` (checked against `policy`), else the policy's default.
pub fn create_window(policy: HistoryPolicy, asked: Option<Duration>) -> Result<Duration> {
    policy.resolve(asked)
}

#[cfg(test)]
mod tests;
