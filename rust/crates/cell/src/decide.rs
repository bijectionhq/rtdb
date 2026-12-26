//! The lifecycle's decisions (SPEC r4 §3.3): each takes what an act read (a head, the writer this node holds, the
//! operator's evidence, a refusal) and answers what the act does next.
//!
//! Nothing here reads or writes a register, a log or storage. [`crate::lifecycle::acts::LifecycleActs`] is the act: it takes
//! the database's turn, reads, asks here, and executes the answer (the timers, the seal, the name, the writer).

use std::time::Duration;

use bytes::Bytes;
use rtdb_store::register::{Db, Pool};
use logkeeper_contract::{
    DurablePoint, EndCause, Ending, Head, HeadVersion, EvidenceVerifier, KeyDigest, Lsn, Next, PoolId,
    Predecessor, Replication, RootBasis, SegmentGenesis, SegmentId, SegmentRef, Versioned,
};
use rtdb_log::log_address;
use rtdb_value::error::{Anomaly, Result};

use rtdb_cell_membership::outcome::Outcome;

use crate::lifecycle::succession::{LossRoute, Stage, Stand, loss_route, stand};
use crate::lifecycle::tenure::Permit;
use crate::lifecycle::wake_step::{HeadAt, RefusedStep, WakeStep, refused_step, wake_step};
pub use crate::lifecycle::wake_step::{Reseal, keeps_writer, reseal};

mod continued;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decide_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;
pub use continued::Continued;
mod quiet_window;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod terminal_step;
pub use quiet_window::QuietWindow;

pub(crate) fn pool_of(id: &PoolId) -> Pool { Pool::new(id.name.as_str()) }

/// The operator's evidence for a declared loss (SPEC r4 §3.3, §9 Q11): the lost keepers' instances are terminated, so
/// their disks cannot return and serve the old quorum. Never produced automatically.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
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
        let (is_segment, all_named) = match predecessor {
            Predecessor::Segment { members, .. } => {
                let ids: Vec<_> = members.iter().map(|member| member.keeper.0).collect();
                (true, evidence_step::names_only(&self.replaced, &ids))
            }
            _ => (false, false),
        };
        decide_step::names_members_predecessor_admitted(is_segment, all_named)
    }

    /// Confirmed, naming distinct keepers and their terminated instances, with a statement. Whether the keepers are a
    /// lost quorum is not decided here, before any segment is read.
    pub fn is_complete(&self) -> bool {
        let stated = evidence_step::Stated {
            confirmed: self.confirmed, instances: !self.terminated.is_empty(), grounds: !self.statement.trim().is_empty(),
        };
        evidence_step::complete(stated, &self.keepers, &self.replaced)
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

impl Place {
    fn tag(&self) -> decide_step::PlaceTag {
        match self {
            Self::Ended { moved: None } => decide_step::PlaceTag::EndedNoMove,
            Self::Ended { moved: Some(_) } => decide_step::PlaceTag::EndedMoved,
            Self::Writer(_) => decide_step::PlaceTag::Writer,
            Self::Here => decide_step::PlaceTag::Here,
            Self::Parked { .. } => decide_step::PlaceTag::Parked,
        }
    }

    fn at(&self) -> HeadAt {
        match decide_step::place_head_at(self.tag()) {
            decide_step::HeadAtTag::Ended => HeadAt::Ended,
            decide_step::HeadAtTag::OtherPool => HeadAt::OtherPool,
            decide_step::HeadAtTag::OtherWriter => HeadAt::OtherWriter,
            decide_step::HeadAtTag::Here => HeadAt::Here,
            decide_step::HeadAtTag::Parked => HeadAt::Parked,
        }
    }
}

pub(crate) fn stage(head: &Head) -> Stage {
    let kind = match head {
        Head::Hot { .. } => decide_step::HeadKindTag::Hot,
        Head::Cold(_) => decide_step::HeadKindTag::Cold,
        Head::End { .. } => decide_step::HeadKindTag::End,
    };
    match decide_step::head_stage_tag(kind) {
        decide_step::StageTag::Hot => Stage::Hot,
        decide_step::StageTag::Cold => Stage::Cold,
        decide_step::StageTag::End => Stage::End,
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
    let (is_writer, reaches) = match place {
        Place::Writer(writer) => (true, permit.reaches(version, writer)),
        _ => (false, false),
    };
    let reached = decide_step::wake_permit_reaches(is_writer, reaches);
    match (wake_step(place.at(), reached), place) {
        (WakeStep::Elsewhere, Place::Ended { moved: Some(pool) }) => Wake::Answer(Outcome::Elsewhere { pool: pool.clone() }),
        // Dropped, or a declared loss, whose successor is a new database of this pool that the name binds.
        (WakeStep::Gone | WakeStep::Elsewhere, _) => Wake::Answer(Outcome::Gone),
        (WakeStep::Redirect, Place::Writer(writer)) => Wake::Answer(Outcome::Redirect { writer: *writer }),
        (WakeStep::Redirect | WakeStep::Seal, _) => Wake::Seal,
    }
}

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
    let hint = error.retry_after();
    match (refused_step(place.at(), not_silent, error.is_not_here(), hint.is_some(), silence_waits, SILENCE_WAITS), place, hint) {
        (RefusedStep::Redirect, Place::Writer(writer), _) => WakeRefused::Answer(Outcome::Redirect { writer: *writer }),
        (RefusedStep::Wait, _, Some(wait)) => WakeRefused::Wait(wait),
        (RefusedStep::Again, _, _) => WakeRefused::Again,
        (RefusedStep::Fail | RefusedStep::Redirect | RefusedStep::Wait, _, _) => WakeRefused::Fail,
    }
}

// -------------------------------------------------------------------------------------------------
// Park

/// Whether an `End` was a drop: terminal, with no memo (a `seal_terminal` decision carries one). Only a drop is
/// disposed of.
pub fn dropped(cause: &EndCause) -> bool {
    rtdb_head_look::read_cause(cause) == rtdb_head_look::told_end::EndRead::Dropped
}

/// The segment a park of `head` leaves behind, which the parker drops once the `Cold` head is confirmed: the one a
/// `Hot{me}` head names as the park begins.
pub fn parked_segment(head: &Head, me: KeyDigest) -> Option<SegmentRef> {
    match head {
        Head::Hot { writer, genesis, .. } if decide_step::parked_segment_owned(true, *writer == me) => {
            Some(SegmentRef::new(genesis.clone()))
        }
        _ => {
            let _ = decide_step::parked_segment_owned(false, false);
            None
        }
    }
}

// -------------------------------------------------------------------------------------------------
// Terminal seal (TERM-v1)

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

    fn answered(&self, member: &logkeeper_contract::Member, statement: &str) {
        crate::disposal::destroyed_store_answered(member, statement);
    }
}

// -------------------------------------------------------------------------------------------------
// Declared loss

pub fn check_loss_evidence(evidence: &LossEvidence) -> Result<()> {
    if evidence.is_complete() { return Ok(()); }
    Err(Anomaly::from_code(rtdb_cell_records::errors::LOSS_UNCONFIRMED, "A declared loss needs the operator's confirmation that the segment's lost keepers are terminated, \
         naming each once, their instances and how the termination was established. It ends the lost log for good. What is left \
         of it waits for a decision about legal holds, and after that its keys are destroyed and an encrypted copy cannot be read"))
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
fn loss_head_facts(head: &Head, successor: Db, evidence: &LossEvidence, replication: Replication) -> (bool, bool, bool) {
    let (covered, onward) = match head {
        Head::Hot { genesis, .. } => (
            log_evidence(evidence).covers_with_replication(&genesis.members, replication),
            sealed_by_quorum(&genesis.predecessor, evidence, replication),
        ),
        _ => (false, false),
    };
    let (is_lost_end, has_named, succ_eq) = match head {
        Head::End { cause: EndCause::Lost { successor: Some(named) }, .. } => {
            (true, true, log_address::successor(named).1 == successor.0)
        }
        Head::End { cause: EndCause::Lost { successor: None }, .. } => (true, false, false),
        _ => (false, false, false),
    };
    (covered, onward, decide_step::loss_successor_matches(is_lost_end, has_named, succ_eq))
}

pub fn loss(name: &str, db: Db, head: Head, successor: Db, evidence: &LossEvidence, replication: Replication) -> Loss {
    let (covered, onward, declared) = loss_head_facts(&head, successor, evidence, replication);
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

/// The `End` a declared loss seals: the CAS without a quorum fence, carrying `evidence`, at the durable point
/// `continued` names (its checkpoint, or the birth basis). A loss that nothing continues is never sealed: no release would
/// ever free what the lost database stored.
pub fn lost(evidence: &LossEvidence, continued: Continued) -> Next {
    let (successor, durable) = continued.into_parts();
    Next::End(Ending::Lost { evidence: log_evidence(evidence), durable, successor: Some(successor) })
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
///
/// Fresh evidence, although it is read from a head: the call that asks has just declared this loss.
pub fn certified_loss(
    name: &str, db: Db, head: &Head, genesis: &SegmentGenesis, round: HeadVersion, evidence: &LossEvidence,
    verifier: &dyn EvidenceVerifier,
) -> Result<()> {
    let cert = match head {
        Head::End { cause: EndCause::Lost { .. }, basis: RootBasis::Lost { certificate, .. }, .. } => Some(certificate),
        _ => None,
    };
    let evidence_eq = cert.is_some_and(|certificate| certificate.evidence == log_evidence(evidence));
    match (decide_step::certified_loss_check(cert.is_some(), evidence_eq), cert) {
        (decide_step::CertifiedLossCheck::NotDeclaredLoss, _) | (_, None) => {
            Err(loss_uncertified(name, db, "its head is not a declared loss"))
        }
        (decide_step::CertifiedLossCheck::OtherAttestation, _) => {
            Err(loss_uncertified(name, db, "the certificate carries another attestation"))
        }
        (decide_step::CertifiedLossCheck::Admitted, Some(certificate)) => certificate
            .verify(&SegmentRef::new(genesis.clone()), round, verifier.now())
            .map_err(|refusal| loss_uncertified(name, db, &format!("the certificate does not verify: {refusal:?}"))),
    }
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
    let (is_segment, covered) = match predecessor {
        Predecessor::Segment { members, .. } => (true, log_evidence(evidence).covers_with_replication(members, replication)),
        _ => (false, false),
    };
    decide_step::sealed_by_quorum_covered(is_segment, covered)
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
    decide_step::keepers_gave_nothing_code(
        error.code == rtdb_log::errors::LOG_UNAVAILABLE,
        error.code == rtdb_writer::errors::GENESIS_MISSING,
    )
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
    let (is_members, has_answering) = match waits {
        UndecidedOn::Members { answering, .. } => (true, !answering.is_empty()),
        UndecidedOn::OtherPool { .. } => (false, false),
    };
    match (decide_step::replaced_stands_kind(is_members, has_answering), waits) {
        (decide_step::ReplacedStandsKind::Refuted, UndecidedOn::Members { answering, .. }) => Anomaly::from_code(rtdb_cell_records::errors::LOSS_REFUTED, format!(
            "Keeper {} answers for the segment before the lost one of {db} and may hold its records, so that segment is not lost, \
             whatever the declaration says. Nothing was declared. Let the keeper finish its start and declare the loss again \
             under a new retry key: the records are then recovered from it", keepers(answering),
        )),
        (decide_step::ReplacedStandsKind::SilentUnlisted | decide_step::ReplacedStandsKind::Refuted, UndecidedOn::Members { silent, .. }) => Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, format!(
            "Keeper {} of the segment before the lost one of {db} does not answer, and replaced does not name it. It may hold \
             acknowledged records that no checkpoint covers. Nothing was declared. Bring it back, or name it in replaced under a \
             new retry key once the provider's own record shows its instance terminated and its store deleted", keepers(silent),
        )),
        (decide_step::ReplacedStandsKind::OtherPool | decide_step::ReplacedStandsKind::Refuted | decide_step::ReplacedStandsKind::SilentUnlisted, UndecidedOn::OtherPool { pool }) => Anomaly::from_code(rtdb_cell_records::errors::LOSS_UNCOVERED, format!(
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

/// The refusal of a declaration over a loss that is recorded with another decision. An End never changes, and neither does
/// the plan of a retry key, so no repeat succeeds.
pub fn loss_decided(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_DECIDED, format!(
        "The loss of {db} is already recorded with another successor or statement. This call declared nothing, and no repeat of it can",
    ))
}

/// Whether `durable` reaches `base - 1`, the end of everything below the segment based there (Logkeeper `DurablePoint::covers`,
/// Lean `Ideal.Step.declareLoss` `hcov`). Over an `End` (`None`) the seal already fixed the point.
pub fn loss_covers(durable: &DurablePoint, base: Option<Lsn>) -> bool {
    match base {
        Some(base) => decide_step::loss_covers_base(true, durable.covers(base)),
        None => decide_step::loss_covers_base(false, false),
    }
}

/// A declared loss of `name`'s database `db` whose durable point, ending at `through`, is below the frontier of its
/// hot segment based at `base`: the end of a segment a quorum sealed, whose keepers the evidence does not name.
pub fn loss_uncovered(name: &str, db: Db, through: Lsn, base: Lsn) -> Anomaly {
    let frontier = decide_step::loss_uncovered_frontier(base.0);
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_UNCOVERED, format!("{name} ({db}) cannot be declared lost yet: its newest durable point ends at {}, \
                 below {frontier}, the end of a segment a quorum sealed whose keepers still hold its records. Nothing was declared and no successor \
                 was born. No sealed segment of the awake head supplies a checkpoint through {frontier}; restore one, then declare the loss again", through.0))
}

pub fn not_lost(name: &str, db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::LOSS_REFUTED, format!(
        "{name} ({db}) was not lost: it is parked, or a quorum of its keepers answers. Nothing was declared, and the name still binds the same database. {LOSS_MAY_BE_FINISHED}",
    ))
}

#[cfg(test)]
mod tests;
