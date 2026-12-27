//! The head-register half of the node's [`HeadAuthority`](super::acts::HeadAuthority) over
//! [`PoolLog`] (Pass C §3.1, §3.2, Amendment 8).
//!
//! [`PoolHeads`] owns every act on `head/<domain>/<hh>/<db>` that needs no seated writer: reading the
//! committed [`Standing`], the versioned CAS of `Standing` in the head annex's control section, the
//! `End` seal of a parked (`Sealed`) head or a Drop's from `Open`, reading the `Live` standing carried by a rehome, and the retirement of an unborn fork child. The writer-bound half (seat, park of an `Open` head,
//! restore, declared loss, births and derivation over a seated writer) composes with it in the node's
//! `HeadAuthority`.
//!
//! `Standing` is the annex's control section on a `Live` head. An `End` head is final: Logkeeper
//! refuses every later annex write, so what [`head_end`] reads from the head
//! is the authority for [`Standing::Ended`] and `terminal_standing` derives the
//! [`TerminalDecision`] from it. A `seal_terminal` decision's evidence digest is the digest of the
//! create-only [`TerminalSealEvidenceRecord`](rtdb_cell_registers::records::TerminalSealEvidenceRecord) written
//! before the `End` that references it.

#[path = "pool_heads_w34_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_heads_w34_step;

use std::convert::Infallible;
use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{
    BatchSeal, Checkpoint, EndCause, FeedKey, Head, HeadRecord, HeadVersion, Lsn, Next, Refusal, SealSends, SealSettlement,
    Sealed, SegmentGenesis, SegmentRef, UnknownCause, Versioned, WriteError,
};
use rtdb_cell_bridge::standing_admission::StandingAdmission;
use rtdb_cell_registers::pool_name::holder;
use rtdb_cell_registers::standing::errors::STANDING_STATE;
use rtdb_domain::placement::DbRef;
use rtdb_effects::plan::{drive, lent};
use rtdb_erase_ledger::failed_read::FailedRead;
use rtdb_reclaim::kernel_step::{drop_fence_step, drop_writer_step};
use rtdb_log::ended::{HeadEnd, head_end};
use rtdb_log::head_annex::{Control, ControlKind, HeadAnnex};
use rtdb_log::refusal::is_retired_unborn;
use rtdb_log::scoped_head::HeadObservation;
use rtdb_log::succession::{SplitChild, Successor};
use rtdb_log::terminal::LogEnding;
use rtdb_log::terminal_memo::TerminalMemo;
use rtdb_log::terminal_register::{TerminalCause, TerminalDecision as RecordedTerminalDecision};
use rtdb_log::unborn::{RetireUnborn, RetireUnbornOutcome};
use rtdb_log::{DatabaseLog, EvidenceKind, PoolLog, log_address, log_error, no_head};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::counter::{follows, next_u64};
use rtdb_value::coord::{DatabaseId, TerminalCut, Version};
use rtdb_value::error::{Anomaly, HEAD_MOVED, Result};

use super::{OwnWrite, own_write, acts::{DropEvidence, SealOutcome, Unsealed}};
use super::incident::excludes_dispute;
use super::ledger_loss::LedgerReads;
use super::desk::DropScope;
use super::drop_judge_step::{
    Hidden, Incident, LedgerWord, Ledgers, Ordered, UnderRestore, Unparkable, fits_incident, is_of_ledger, ledger_word, may_precede_commits,
    drop_epoch_for, names_no_freeze, takes_no_suspension, under_restore,
};
use super::end_run::{self, Settlement};
use super::move_fence::{MoveFence, move_id};
use super::node_heads::waits_for_counters;
use super::place_run::{self, At};
use super::pool_heads_step;
use super::succession::{EndRoute, MoveRefusal, MoveStep, end_route, move_refusal};
use crate::PoolLogs;
use rtdb_cell_registers::records::{ControlRecords, ForkDiscard, QuarantineEvidenceRecord};
use rtdb_writer::WriterAdmission;
use rtdb_cell_registers::standing::{Standing, TerminalDecision};

/// How many times a seal whose outcome is unknown is sent again from a head that did not move.
const SEAL_ATTEMPTS: u64 = 3;

/// How many head revisions one incident report is judged against before its caller must report it again.
const INCIDENT_ATTEMPTS: usize = 8;

/// One committed head as the control plane reads it.
#[derive(Clone, Debug)]
pub struct Committed {
    pub head: Versioned<Head>,
    pub writer_epoch: u64,
    pub time_micros: Option<i64>,
    pub standing: Standing,
    /// The head version that the last seal installed. A takeover gives it to its writer epoch, and a roll moves past it.
    pub sealed_at: u64,
}

impl Committed {
    pub fn version(&self) -> u64 { self.head.version.0 }

    pub fn position(&self) -> u64 { self.head.value.recorded().0 }

    fn sealed(&self) -> SealOutcome {
        SealOutcome::Sealed { version: self.version(), lsn: self.position(), writer_epoch: self.writer_epoch }
    }
}

fn terminal_decision_of_end(end: HeadEnd, end_position: u64, sealed_evidence: Option<[u8; 32]>) -> Result<TerminalDecision> {
    match end {
        HeadEnd::Lost { successor: Some(successor) } => Ok(TerminalDecision::Lost { successor: successor.db, end_position }),
        HeadEnd::Lost { successor: None } => {
            Err(Anomaly::from_code(rtdb_cell_registers::errors::STANDING_STEP, "A declared loss ended with no successor"))
        }
        HeadEnd::Dropped => Ok(TerminalDecision::Dropped { end_position }),
        HeadEnd::Decided(TerminalMemo { successor, capture_digest }) => {
            let evidence_digest = sealed_evidence.ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, "The terminal decision's evidence is not readable yet; retry")
            })?;
            Ok(TerminalDecision::Sealed { successor, capture_digest, end_position, evidence_digest })
        }
        HeadEnd::Split { children } => {
            let evidence_digest = sealed_evidence.ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, "The split terminal decision's evidence is not readable yet; retry")
            })?;
            let children = children.into_iter().map(|child| (child.successor.db, child.filter)).collect();
            Ok(TerminalDecision::Split { children, end_position, evidence_digest })
        }
    }
}

/// The committed [`Standing`] of `head`. A `Live` head answers its annex's control section; an
/// `End` head answers the decision that [`head_end`] reads from it. `sealed_evidence` is the digest of the
/// terminal-seal evidence record, read only for a `seal_terminal` `End`.
fn terminal_standing(head: &Versioned<Head>, sealed_evidence: Option<[u8; 32]>) -> Result<Standing> {
    let end = head_end(head).map_err(log_error)?.ok_or_else(|| log_error(Refusal::InvalidBasis))?;
    Ok(Standing::Ended(terminal_decision_of_end(end, head.value.recorded().0, sealed_evidence)?))
}

/// The `End` a parked database seals for `decision` at its recorded `through`.
pub fn ending_for(db: Db, decision: &TerminalDecision, through: Lsn) -> Result<LogEnding> {
    if decision_end(decision) != through.0 {
        return Err(head_moved(db, format!("its head recorded {}, not the decided end", through.0)));
    }
    Ok(match decision {
        TerminalDecision::Dropped { .. } => LogEnding::Drop { through },
        TerminalDecision::Sealed { successor, capture_digest, .. } => LogEnding::Decision {
            expected_end: through,
            memo: TerminalMemo { successor: *successor, capture_digest: *capture_digest }.encode(),
        },
        TerminalDecision::Lost { .. } => {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::LOSS_EVIDENCE_REQUIRED, format!("{db}: a declared loss seals only a Hot head, over operator evidence of a lost quorum")));
        }
        TerminalDecision::Split { .. } => {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::SEAL_TERMINAL_SPLIT, format!("{db}: a split ending requires resolving each child's pool via PoolHeads")));
        }
    })
}

/// The last masking record of a log that ends at `end` over `head`. A parked head states it. Over an open one nobody read the
/// records up to the end, so it may be the last of them.
fn last_masking(head: &Versioned<Head>, end: Lsn) -> Result<Lsn> {
    if !matches!(head.value, Head::Sealed { .. }) { return Ok(end); }
    HeadAnnex::decode(&head.annex).map(|annex| annex.last_masking).ok_or_else(|| log_error(Refusal::Corrupted))
}

const fn decision_end(decision: &TerminalDecision) -> u64 {
    match decision {
        TerminalDecision::Dropped { end_position }
        | TerminalDecision::Sealed { end_position, .. }
        | TerminalDecision::Split { end_position, .. }
        | TerminalDecision::Lost { end_position, .. } => *end_position,
    }
}

fn head_moved(db: Db, detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved: {detail}"))
}

fn fork_conflict() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation")
}

fn not_parked(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_attachment::errors::DATABASE_NOT_HELD, format!("{db} is not parked; its writer parks it before it ends"))
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum PreparedTerminal {
    Successor { predecessor: u64, evidence: rtdb_cell_registers::records::TerminalSealEvidenceRecord },
    /// `over_restore` says why the End took a committed restore with it, which may have stored its pack and its root at the
    /// position after `cut`.
    Drop { predecessor: u64, database: Db, cut: u64, over_restore: Option<Unfinishable>, evidence: super::acts::DropEvidence },
    HeldDrop { predecessor: u64, held: Vec<u8>, sent: Vec<u8>, evidence: DropEvidence },
    /// A Drop sealed straight from `Open` at the end a keeper fence recovered: one that no writer can park ([`Unparkable`]), or one
    /// of a quarantined database whose `incident` selects no corroborated held batch of the last segment. `held` is the
    /// last segment's final batch, or `None` if nothing was appended to it. It never says which history of an incident
    /// was honest. The incident can name an earlier segment than the last one.
    HotDrop {
        predecessor: u64, database: Db, cut: u64, held: Option<Vec<u8>>, incident: Option<Box<QuarantineEvidenceRecord>>,
        evidence: DropEvidence,
    },
    Loss {
        predecessor: u64,
        database: Db,
        cut: rtdb_cell_registers::standing::ParkedCut,
        order: Box<super::acts::LossOrder>,
        /// What the collector destroys once the successor is rooted ([`rtdb_log::DatabaseLog::lost_segment`]).
        segment: rtdb_log::lost_end::LostSegment,
        /// The version that the position of `survivor` has. Clients name versions, and the log counts positions
        /// ([`rtdb_log::DatabaseLog::loss_line`]).
        start_version: rtdb_value::coord::Version,
        /// Where the successor was born to start. The End alone does not show it when it has no root.
        survivor: rtdb_log::lost_end::Survivor,
        /// What is lost of the segment before the lost one, when it is given up as well.
        given_up: Option<rtdb_log::lost_end::GivenUp>,
    },
}

/// Why nobody can finish the restore that a Drop ended with the database. The End keeps it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Unfinishable {
    /// A ledger that every writer reads lost an erase entry.
    LostEraseEntry,
    /// A ledger that every writer reads lists an entry that cannot be read, under a mark at no position. It is damaged for
    /// good, or the order gave up what only a writer could still tell.
    UnreadEraseEntry,
    /// The receipt that decides the restore of `retry` is proven unreadable.
    UnreadableReceipt { retry: [u8; 32] },
    /// The receipt that decides the restore of `retry` could not be read, and the order gave up what only a writer could tell.
    UnreadReceipt { retry: [u8; 32] },
    /// What the restore of `retry` has to be finished from, a root or the history below it, is damaged or gone. The try to
    /// finish it failed with `code`, and the order gave up what only a writer could tell.
    DamagedBase { retry: [u8; 32], code: String },
    /// The restore is a stamp with a receipt, and its segment lost its keepers under the operator's evidence.
    LostStamp { evidence: crate::decide::LossEvidence },
}

pub(super) fn encode_terminal(prepared: &PreparedTerminal) -> Result<Bytes> {
    serde_json::to_vec(prepared).map(Bytes::from)
        .map_err(|error| Anomaly::from_code(rtdb_store::errors::CODEC, error.to_string()))
}

/// The envelope of a drop of the parked `db` that RTDB ordered itself, for tests.
#[cfg(test)]
pub(crate) fn unordered_drop_envelope(db: uuid::Uuid, parked: &Versioned<Head>, record: DropRecord) -> Bytes {
    serde_json::to_vec(&PreparedTerminal::Drop {
        predecessor: parked.version.0, database: Db(db), cut: parked.value.recorded().0, over_restore: None,
        evidence: DropEvidence::Unbound { record },
    }).unwrap().into()
}

/// Whether the Drop whose checked envelope is `bytes` ended the database under a restore.
pub(crate) fn ended_over_restore(bytes: &[u8]) -> bool {
    matches!(serde_json::from_slice(bytes), Ok(PreparedTerminal::Drop { over_restore: Some(_), .. }))
}

fn decode_parked_drop_envelope(
    db: Db,
    head: &Versioned<Head>,
    end: Lsn,
    selected_none: bool,
    predecessor: u64,
    database: Db,
    cut: u64,
    evidence: DropEvidence,
) -> Result<(DropEvidence, Option<BatchSeal>)> {
    let quarantine_ok = !matches!(&evidence, DropEvidence::Named { scope: DropScope::Quarantined { version, .. }, .. } if *version != predecessor);
    if pool_heads_step::parked_drop_envelope_valid(selected_none, database == db, follows(head.version.0, predecessor), cut == end.0, quarantine_ok) {
        Ok((evidence, None))
    } else {
        Err(terminal_unsettled())
    }
}

pub(crate) fn decode_drop_envelope(address: &DbRef, head: &Versioned<Head>, bytes: &[u8]) -> Result<(DropEvidence, Option<BatchSeal>)> {
    let db = Db(address.db);
    let Head::Ended { cut, cause: EndCause::Closed { last, held: selected, .. } } = &head.value else {
        return Err(terminal_unsettled());
    };
    let (end, rooted) = (cut.through, Checkpoint::names_root(&cut.opaque_root_digest));
    let dropped = head_end(head).map_err(log_error)? == Some(HeadEnd::Dropped);
    if !pool_heads_step::drop_envelope_header_valid(dropped, log_address::pool_id(&head.owner)? == address.pool) {
        return Err(terminal_unsettled());
    }
    let prepared = serde_json::from_slice(bytes).map_err(|_| terminal_unsettled())?;
    match (prepared, rooted, last) {
        (PreparedTerminal::Drop { predecessor, database, cut, evidence, .. }, true, None) => {
            decode_parked_drop_envelope(db, head, end, selected.is_none(), predecessor, database, cut, evidence)
        }
        (PreparedTerminal::HeldDrop { predecessor, held, sent, evidence }, false, Some(last)) => {
            decode_held_drop_envelope(address, db, head, last, predecessor, held, sent, evidence)
        }
        (PreparedTerminal::HotDrop { predecessor, database, cut, held, incident, evidence }, false, Some(last)) => {
            decode_hot_drop_envelope(address, db, head, end, selected.is_none(), last, predecessor, database, cut, held, incident, evidence)
        }
        _ => Err(terminal_unsettled()),
    }
}

fn decode_held_drop_envelope(
    address: &DbRef,
    db: Db,
    head: &Versioned<Head>,
    last: &SegmentGenesis,
    predecessor: u64,
    held: Vec<u8>,
    sent: Vec<u8>,
    evidence: DropEvidence,
) -> Result<(DropEvidence, Option<BatchSeal>)> {
    let DropEvidence::Named { scope: DropScope::Quarantined { version, evidence_digest }, .. } = &evidence
        else { return Err(terminal_unsettled()); };
    let batch = BatchSeal::decode(&held).ok_or_else(terminal_unsettled)?;
    // Reconstruct from the actual last genesis. The incident directory
    // may already have been collected when register cleanup retries.
    let incident = rtdb_cell_registers::records::QuarantineEvidenceRecord {
        database: db, genesis: last.bytes(), held: Some(held), sent,
    };
    if *version != predecessor || !follows(head.version.0, predecessor)
        || incident.digest() != *evidence_digest || !head.value.matches_held_terminal(&log_address::log_ref(address), &batch)
    {
        return Err(terminal_unsettled());
    }
    Ok((evidence, Some(batch)))
}

#[allow(clippy::too_many_arguments)]
fn decode_hot_drop_envelope(
    address: &DbRef,
    db: Db,
    head: &Versioned<Head>,
    end: Lsn,
    selected_none: bool,
    last: &SegmentGenesis,
    predecessor: u64,
    database: Db,
    cut: u64,
    held: Option<Vec<u8>>,
    incident: Option<Box<QuarantineEvidenceRecord>>,
    evidence: DropEvidence,
) -> Result<(DropEvidence, Option<BatchSeal>)> {
    if !pool_heads_step::parked_drop_envelope_valid(true, database == db, follows(head.version.0, predecessor), cut == end.0, true) {
        return Err(terminal_unsettled());
    }
    let (ordered, named) = match &evidence {
        DropEvidence::Named { scope: DropScope::Quarantined { version, evidence_digest }, .. } =>
            (Ordered::Quarantine { replaced: *version == predecessor }, Some(evidence_digest)),
        DropEvidence::Named { scope: DropScope::Ordinary, .. } => (Ordered::Ordinary, None),
        DropEvidence::Unbound { .. } | DropEvidence::ForkDiscard { .. } => (Ordered::ByNobody, None),
    };
    let kept = incident.map_or(Incident::None, |incident| Incident::Kept {
        of_this: incident.database == db, named: named == Some(&incident.digest()),
    });
    if !fits_incident(ordered, kept) { return Err(terminal_unsettled()); }
    decode_hot_drop_tail(address, head, end, selected_none, last, held, evidence)
}

fn decode_hot_drop_tail(
    address: &DbRef,
    head: &Versioned<Head>,
    end: Lsn,
    selected_none: bool,
    last: &SegmentGenesis,
    held: Option<Vec<u8>>,
    evidence: DropEvidence,
) -> Result<(DropEvidence, Option<BatchSeal>)> {
    let Some(held) = held else {
        return if pool_heads_step::hot_drop_empty_tail_valid(selected_none, last.log_ref == log_address::log_ref(address), end == last.predecessor_end()) {
            Ok((evidence, None))
        } else {
            Err(terminal_unsettled())
        };
    };
    let batch = BatchSeal::decode(&held).ok_or_else(terminal_unsettled)?;
    if !head.value.matches_held_terminal(&log_address::log_ref(address), &batch) { return Err(terminal_unsettled()); }
    Ok((evidence, Some(batch)))
}

/// The log position of the final cut that `evidence` names by its version. The frame that it keeps states both numbers. Only
/// version zero has no frame, and stands at position zero.
fn kept_cut(
    log: &DatabaseLog, db: Db, evidence: &rtdb_cell_registers::records::TerminalSealEvidenceRecord,
) -> Result<Lsn> {
    let Some(kept) = &evidence.sealed_batch else {
        return if evidence.cut_version == Version(0) { Ok(Lsn(0)) } else { Err(terminal_unsettled()) };
    };
    let frame = kept.opened(log.verifier.now().replication())?;
    let at = frame.position()?;
    if frame.checked_home_version(DatabaseId::from(db.0), at, log.facts())? != evidence.cut_version {
        return Err(terminal_unsettled());
    }
    Ok(at)
}

fn terminal_cause_of(evidence: &rtdb_cell_registers::records::TerminalSealEvidenceRecord) -> TerminalCause {
    if evidence.is_split() {
        TerminalCause::Split { children: evidence.split_children.clone(), source: evidence.split_source }
    } else {
        TerminalCause::Successor(Db(evidence.successor))
    }
}

fn needs_sealed_terminal_evidence(head: &Versioned<Head>) -> Result<bool> {
    let end = head_end(head).map_err(log_error)?;
    let (decided, split) = (matches!(end, Some(HeadEnd::Decided(_))), matches!(end, Some(HeadEnd::Split { .. })));
    Ok(pool_heads_step::sealed_terminal_needs_evidence(decided, split))
}

/// The evidence named by the committed End, including its keeper-witnessed hold.
pub(crate) async fn open_sealed_terminal(log: &DatabaseLog, db: Db, head: &Versioned<Head>)
    -> Result<Option<rtdb_cell_registers::records::TerminalSealEvidenceRecord>>
{
    if !needs_sealed_terminal_evidence(head)? {
        return Ok(None);
    }
    let envelope = log.terminal_evidence(head).await.map_err(terminal_unread)?;
    let prepared: PreparedTerminal = serde_json::from_slice(&envelope).map_err(|_| terminal_unsettled())?;
    let PreparedTerminal::Successor { predecessor, evidence } = prepared else { return Err(terminal_unsettled()); };
    if !follows(head.version.0, predecessor) { return Err(terminal_unsettled()); }
    let recorded = RecordedTerminalDecision {
        cause: terminal_cause_of(&evidence),
        expected: TerminalCut { position: kept_cut(log, db, &evidence)?.0, time_micros: evidence.cut_time_micros },
        capture_digest: evidence.capture_digest,
        retain_for: evidence.retain_for,
    };
    if evidence.database != db || !recorded.matches_head(head) {
        return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED,
            "The versioned terminal evidence disagrees with the committed End"));
    }
    if !pool_heads_step::terminal_retention_consistent(evidence.retain_for, evidence.retain_until_micros.is_some()) {
        return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_RETENTION,
            "The sealed terminal decision and its retention deadline disagree"));
    }
    Ok(Some(evidence))
}

/// Whether `head` is `Open` with only its terminal reserve left, so that no roll, wake or takeover can install another
/// segment. If its segment then expires, or its writer is gone, no Park can run either.
pub(super) fn only_ends(head: &Versioned<Head>) -> bool {
    matches!(&head.value, Head::Open { .. })
        && matches!(
            head.seal_over(head.version, &Next::Open { checkpoint: None, last_allowed: None }),
            Err(Refusal::Exhausted)
        )
}

/// The writes of the head annex that a Resume makes beside its seat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ResumeWrite {
    Select,
    Complete,
    /// Take the selection back. Only the parked head that it stands on allows that: no writer was seated under it.
    Withdraw,
}

/// What a refusal of a move stands on: the head that it was read from.
struct MoveGround {
    id: uuid::Uuid,
    version: u64,
    sealed: SealOutcome,
    standing: Standing,
    /// The step of the fence that selects the move, and the id that the fence names.
    selected: Option<(MoveStep, uuid::Uuid)>,
}

/// What a reading of [`LedgerReads::unread_entry`] says of the ledgers, once no entry is known to be lost.
fn unread_ledgers(refused: Option<&Anomaly>) -> Ledgers {
    refused.map_or(Ledgers::Whole, |refused| Ledgers::Unread { for_good: FailedRead::of(refused).is_final() })
}

async fn unparkable(db: Db, committed: &Committed, ledgers: LedgerReads<'_>, evidence: &DropEvidence) -> Result<Option<Unparkable>> {
    if !pool_heads_step::resume_open(matches!(&committed.head.value, Head::Open { .. }), committed.standing.is_quarantined()) { return Ok(None); }
    if only_ends(&committed.head) { return Ok(Some(Unparkable::LastVersions)); }
    if ledgers.lost_entry(db, &committed.head.value).await?.is_some() { return Ok(Some(Unparkable::LostEntry)); }
    let unread = ledgers.unread_entry(db, &committed.head.value).await?;
    match (ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), unread) {
        (LedgerWord::Opens, _) => Ok(None),
        (LedgerWord::Never(why), _) => Ok(Some(why)),
        (LedgerWord::NotNow, Some(refused)) => Err(super::seats::counters_unread(db, refused)),
        (LedgerWord::NotNow, None) => Err(terminal_unsettled()),
    }
}

/// Whether the order in `evidence` can have been issued before a commit of the writer epoch it names. Without a suspension
/// nothing else orders the statement that it carries after the last commit. `tail` is the batch that ends the fenced segment,
/// and a roll keeps the epoch over the segments before this one.
fn order_may_precede_commits(
    committed: &Committed, unparkable: Option<Unparkable>, evidence: &DropEvidence, tail: Option<&BatchSeal>,
) -> bool {
    let DropEvidence::Named { record, .. } = evidence else { return false };
    let decided = pool_heads_step::drop_decided(record.origin.scope_epoch.is_some(), record.basis.fence_told().is_some());
    let suspended = matches!(committed.standing.writer_admission(), WriterAdmission::Suspended { .. });
    may_precede_commits(unparkable, suspended, decided, tail.is_some(), committed.sealed_at != committed.writer_epoch)
}

/// A Drop that was judged over the head in `committed`, for the acts that end it there.
#[derive(Clone, Copy)]
struct JudgedDrop<'a> {
    log: &'a DatabaseLog,
    db: Db,
    committed: &'a Committed,
    unparkable: Option<Unparkable>,
    /// The incident that the quarantine of an `Open` head names.
    incident: Option<&'a QuarantineEvidenceRecord>,
    evidence: &'a DropEvidence,
}

/// The held batch of an incident as it was signed, and as it reads.
type HeldBatch = (Vec<u8>, BatchSeal);

/// The batch `held` encodes, if a keeper quorum corroborates it as a bound of `genesis`'s segment.
async fn corroborated_batch(log: &DatabaseLog, genesis: &SegmentGenesis, held: &[u8]) -> Option<BatchSeal> {
    let batch = BatchSeal::decode(held)?;
    let verified = log.segments().recovery_bound(&SegmentRef::new(genesis.clone()), &batch).await.ok()?;
    (verified == batch).then_some(batch)
}

/// Fences `segment` and answers its end, with the batch that ends there unless nothing was appended.
async fn fenced_tail(log: &DatabaseLog, db: Db, segment: &SegmentRef) -> Result<(Lsn, Option<BatchSeal>)> {
    let certificate = log.fence(segment).await.map_err(|error| match error {
        WriteError::Definite(refusal) => super::seats::seat_refused(db, refusal),
        unknown => rtdb_log::write_error(unknown),
    })?;
    let (end, chain) = rtdb_log::fenced_end(log.verifier.as_ref(), segment, certificate)?;
    if end == segment.genesis.predecessor_end() { return Ok((end, None)); }
    let batch = log.segments().latest_seal(segment).await.map_err(log_error)?
        .filter(|batch| pool_heads_step::fenced_batch(batch.last.0, end.0, batch.chain == chain))
        .ok_or_else(|| log_error(Refusal::Busy))?;
    Ok((end, Some(batch)))
}

fn collect_disputed_guesses(
    segment: &SegmentRef,
    incident: &QuarantineEvidenceRecord,
    latest: Option<BatchSeal>,
) -> Vec<BatchSeal> {
    // Neither batch of an incident of an earlier segment is signed for this one.
    let disputed = [incident.held.as_deref(), Some(incident.sent.as_slice())].map(|seal| {
        seal.and_then(BatchSeal::decode).filter(|batch| {
            pool_heads_step::disputed_batch_candidate_valid(
                batch.previous_last < batch.last, segment.signed(batch), latest != Some(*batch),
            )
        })
    });
    // The plan tries the last one first: the newest seal, then the sent batch, then the held one.
    disputed.into_iter().chain([latest]).flatten().collect()
}

/// Fences the disputed segment of a quarantined database, so nothing more commits, and answers that it is empty or which
/// batches may be its last one.
///
/// The batches are only guesses. At any time at most one batch has a quorum of the fenced keepers, and it follows every
/// acknowledged record: two quorums share a keeper, and no keeper replaces a record. No record is opened, and no root is
/// built from this history.
async fn disputed_tails(
    log: &DatabaseLog, db: Db, genesis: &SegmentGenesis, incident: &QuarantineEvidenceRecord,
) -> Result<place_run::Told<HeldBatch, BatchSeal, SealOutcome, Anomaly>> {
    let segment = SegmentRef::new(genesis.clone());
    let empty = match log.fence(&segment).await {
        Ok(certificate) => {
            rtdb_log::fenced_end(log.verifier.as_ref(), &segment, certificate)?.0 == genesis.predecessor_end()
        }
        // The keepers disagree about the last position, or one of them cannot take the longest history. A quorum
        // may still hold one batch.
        Err(WriteError::Unknown(_) | WriteError::Definite(Refusal::InvalidFence | Refusal::Equivocated { .. })) => false,
        Err(WriteError::Definite(refusal)) => return Err(super::seats::seat_refused(db, refusal)),
    };
    if empty { return Ok(place_run::Told::Bare); }
    let latest = log.segments().latest_seal(&segment).await.ok().flatten();
    Ok(place_run::Told::Guesses(collect_disputed_guesses(&segment, incident, latest)))
}

fn seal_bytes(batch: BatchSeal) -> Vec<u8> {
    let mut bytes = Vec::new();
    batch.put(&mut bytes);
    bytes
}

fn terminal_unsettled() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, "The keeper head's selected terminal envelope is unavailable")
}

/// Whether the evidence object that a head names is gone. Nothing else says so, and a read that failed never does.
fn evidence_missing(refusal: &Refusal) -> bool {
    matches!(refusal, Refusal::JudgeRefused { code, .. } if code == rtdb_log::errors::EVIDENCE_MISSING.name)
}

/// Why the evidence object that an End names could not be read. A damaged or a missing one stays so, so nobody is told to ask
/// again.
fn terminal_unread(refusal: Refusal) -> Anomaly {
    if evidence_missing(&refusal) || refusal == Refusal::Corrupted {
        return Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_DAMAGED,
            "The record that the End of this database names is damaged or gone. The End itself stands");
    }
    terminal_unsettled()
}

/// A won CAS binds the prepared bytes directly. After reply loss the
/// checked head must name the digest of those same bytes in its Terminal control.
fn require_held_selection(
    address: &DbRef, head: &Versioned<Head>, selected: &[u8], batch: BatchSeal,
) -> Result<()> {
    let (_, reopened) = decode_drop_envelope(address, head, selected)?;
    if reopened != Some(batch) { return Err(terminal_unsettled()); }
    Ok(())
}

/// One End seal: the seal of `db` from `expected` to `ending`, which selects `envelope`.
struct EndSeal<'a> {
    log: &'a DatabaseLog,
    db: Db,
    expected: HeadVersion,
    ending: LogEnding,
    /// The last masking record of the log, for the annex of the End.
    last_masking: Lsn,
    envelope: Bytes,
    held: Option<BatchSeal>,
}

/// The `End` seal of `db` from `expected` to `ending`, selecting the prepared `envelope` in the same register CAS: the one
/// settlement of an End seal's outcome, for drops, terminal decisions, splits and declared losses alike.
///
/// A seal Logkeeper could not settle is never answered as a refusal (API-v1 §5.3). The sends of the envelope are kept
/// together by Logkeeper's `SealSends` (SPEC §9.4): a definite refusal is the answer only while no send was unknown.
/// After an unknown send, a refusal of a resend speaks for that resend only (the delayed original may be the head, 13
/// N-M). A retried act (a drop, decision, split or loss whose earlier call ended unknown) sends the same `envelope`
/// again in a new call, so a `HeadMoved` or `Ended` is read for that earlier send too (13 F13-2); every other refusal
/// with no send in doubt is this call's answer. The head is settled by [`LogEnding::settle_unknown`]:
/// - `Resend` and `Stale` (a read below `expected`, 13 N-N) decide nothing, and the same envelope is sent again;
/// - an End at exactly `expected + 1`, `Landed` or `Moved`, is this act's only if its selected Terminal control is
///   `envelope` by its digest, the RTDB meaning of the selection; otherwise another act won there. `Moved` is read too because the
///   act's earlier call may have sealed another ending under the same envelope: a declared loss recomputes the durable
///   point its ending names (13 F13-11). The committed head, not `ending`, then says what the act sealed;
/// - any other `Moved`, and `Reprepare`, prove that this act never landed over `expected` (an End admits no later
///   write), answered `HeadMoved` with the observed head.
///
/// [`end_run`] decides what follows each answer.
/// A head or selection that cannot be read, a `Superseded` answer (never given for an End) and sends exhausted without
/// a settlement leave the outcome unknown: [`end_unsettled`] or [`terminal_unsettled`], never a refusal.
fn finish_seal_end(
    db: Db,
    ending: &LogEnding,
    end: std::result::Result<Versioned<Head>, end_run::Unfinished<Versioned<Head>, Refusal, WriteError, Anomaly>>,
) -> Result<std::result::Result<Versioned<Head>, Refusal>> {
    match end {
        Ok(head) => Ok(Ok(head)),
        Err(end_run::Unfinished::Refused(refusal)) => Ok(Err(refusal)),
        Err(end_run::Unfinished::Passed(head)) => Ok(Err(Refusal::HeadMoved { current: Box::new(head) })),
        Err(end_run::Unfinished::Unsettled(sent)) => Err(end_unsettled(db, ending, &sent)),
        Err(end_run::Unfinished::Unclear | end_run::Unfinished::Mixed) => Err(seal_unsettled(db)),
        Err(end_run::Unfinished::Failed(error)) => Err(error),
    }
}

pub(in crate::lifecycle) async fn seal_end(
    log: &DatabaseLog, db: Db, expected: HeadVersion, ending: LogEnding, last_masking: Lsn, envelope: Bytes,
    held: Option<BatchSeal>,
) -> Result<std::result::Result<Versioned<Head>, Refusal>> {
    let seal = &EndSeal { log, db, expected, ending, last_masking, envelope, held };
    let port = |(act, mut sends): (end_run::Act<Versioned<Head>>, SealSends)| async move {
        let told = end_act(seal, act, &mut sends).await.unwrap_or_else(end_run::Told::Failed);
        Ok::<_, Infallible>((told, sends))
    };
    let sealing = drive(lent(end_run::begin::<_, Refusal, WriteError, Anomaly>(SEAL_ATTEMPTS - 1), SealSends::default()), port);
    let Ok((end, _)) = own_write(sealing, |ended| matches!(ended,
        Ok((Err(end_run::Unfinished::Refused(_) | end_run::Unfinished::Passed(_)), _)))).await;
    finish_seal_end(db, &seal.ending, end)
}

/// Logkeeper's settlement of an unanswered seal, as the plans name it.
pub(in crate::lifecycle) fn settlement(settled: SealSettlement) -> Settlement {
    match settled {
        SealSettlement::Landed => Settlement::Landed,
        SealSettlement::Moved => Settlement::Moved,
        SealSettlement::Resend => Settlement::Resend,
        SealSettlement::Reprepare => Settlement::Reprepare,
        SealSettlement::Stale => Settlement::Stale,
        SealSettlement::Superseded => Settlement::Superseded,
    }
}

/// Carries out one act of an End seal. `sends` keeps every send of the envelope, so a refusal counts only while none of them
/// was unknown.
async fn end_act(
    seal: &EndSeal<'_>, act: end_run::Act<Versioned<Head>>, sends: &mut SealSends,
) -> Result<end_run::Told<Versioned<Head>, Refusal, WriteError, Anomaly>> {
    use end_run::{Act, Told};
    let EndSeal { log, expected, ending, .. } = seal;
    let expected = *expected;
    Ok(match act {
        Act::Send => return end_act_send(seal, sends).await,
        Act::Look => {
            let Ok(observed) = log.observe_head().await else { return Ok(Told::Silent) };
            rtdb_log::checked_head(log, &observed.head.value)?;
            let ended_next = matches!(&observed.head.value, Head::Ended { .. })
                && follows(observed.head.version.0, expected.0);
            let says = settlement(ending.settle_unknown(expected, &observed.head, observed.last_seal));
            Told::Seen { says, ended_next, head: observed.into_head() }
        }
        Act::Select(head) => selected_end(seal, head)?,
    })
}

fn selected_end(
    seal: &EndSeal<'_>, head: Versioned<Head>,
) -> Result<end_run::Told<Versioned<Head>, Refusal, WriteError, Anomaly>> {
    use end_run::Told;
    let EndSeal { log, envelope, held, .. } = seal;
    let annex = HeadAnnex::decode(&head.annex).ok_or_else(terminal_unsettled)?;
    let Some(Control::Terminal { digest }) = annex.selected_control(ControlKind::Terminal) else { return Err(terminal_unsettled()) };
    let same = *digest == EvidenceKind::Terminal.digest(envelope);
    if same && let Some(batch) = *held { require_held_selection(&log.db, &head, envelope, batch)?; }
    Ok(Told::Selected { same, head })
}

async fn end_act_send(
    seal: &EndSeal<'_>, sends: &mut SealSends,
) -> Result<end_run::Told<Versioned<Head>, Refusal, WriteError, Anomaly>> {
    use end_run::Told;
    let EndSeal { log, db, expected, ending, last_masking, envelope, held } = seal;
    let (expected, last_masking) = (*expected, *last_masking);
    let send = async {
        match *held {
            Some(batch) => log.seal_held_terminal_at(expected, batch, last_masking, envelope.clone()).await,
            None => log.seal_terminal_at(expected, ending.clone(), last_masking, envelope.clone()).await,
        }
    };
    let unsettled = match sends.send(send).await {
        Ok(Ok(Sealed::Settled(head))) => {
            if let Some(batch) = *held {
                rtdb_log::checked_head(log, &head.value)?;
                require_held_selection(&log.db, &head, envelope, batch)?;
            }
            return Ok(Told::Sealed(head));
        }
        Ok(Ok(Sealed::Hot { .. })) => {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::SEAL, "An End seal installed a Hot head"));
        }
        Ok(Err(refusal @ (Refusal::HeadMoved { .. } | Refusal::Ended { .. }))) => WriteError::Definite(refusal),
        Ok(Err(refusal)) => return Ok(Told::Refused(refusal)),
        Err(unsettled) => unsettled,
    };
    tracing::debug!(target: "rtdb_multi::cell", %db, sent = ?unsettled,
        "An End seal's outcome is unsettled, and the head is read for it");
    Ok(Told::Unsettled(unsettled))
}

/// An End seal that no read settled, after its last send. A declared loss that ended because keepers gave no answer says so.
fn end_unsettled(db: Db, ending: &LogEnding, sent: &WriteError) -> Anomaly {
    let keepers = matches!(sent, WriteError::Unknown(unknown) if matches!(unknown.cause, UnknownCause::Keepers));
    match ending {
        LogEnding::Lost { .. } if keepers => crate::decide::loss_unanswered(db),
        _ => seal_unsettled(db),
    }
}

/// A seal whose outcome no read settled: it may or may not have landed, and the caller retries (API-v1 §5.3).
pub(in crate::lifecycle) fn seal_unsettled(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, format!("{db}: the log could not settle a seal's outcome; retry"))
}

/// What a database's create-only head slot says about a birth under its id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BirthSlot {
    /// Nothing was born, and an attempt can still be.
    Free,
    /// A head stands. A sealed, split or lost database names a successor, and one that moved lives in its new pool.
    Held,
    /// Fenced before birth, for good.
    Fenced,
    /// Born and dropped, for good.
    Dropped,
}

impl BirthSlot {
    /// Whether no database lives under the id and none ever will.
    pub fn is_over(self) -> bool { matches!(self, Self::Fenced | Self::Dropped) }
}

/// Result of retiring a reserved fork child: either the keepers fenced it unborn with a receipt,
/// or a head already exists for it (so its discard verifies the birth and ends it by drop).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RetireOutcome {
    Unborn(Vec<u8>),
    Occupied,
}

/// Passive head-register authority of one pool node (Pass C §3.2: the acting node owns head
/// authority).
pub struct PoolHeads {
    cell: Cell,
    pool: Pool,
    own: PoolLog,
    pools: Arc<dyn PoolLogs>,
    records: ControlRecords,
}

impl PoolHeads {
    pub fn new(cell: Cell, pool: Pool, own: PoolLog, pools: Arc<dyn PoolLogs>, records: ControlRecords) -> Self {
        Self { cell, pool, own, pools, records }
    }

    fn log(&self, db: Db) -> DatabaseLog { self.own.database(db.0) }

    async fn read_end_standing(&self, db: Db, observed: &HeadObservation) -> Result<Standing> {
        let log = self.log(db);
        let end = head_end(&observed.head).map_err(log_error)?;
        if end == Some(HeadEnd::Dropped) {
            self.open_drop(db, &observed.head).await?;
        }
        if matches!(end, Some(HeadEnd::Lost { .. })) {
            // The head itself names the successor. Whoever needs the order is told that its record is damaged.
            if let Err(unread) = self.open_loss(db, &observed.head).await
                    && unread.code != rtdb_cell_registers::errors::TERMINAL_EVIDENCE_DAMAGED
            {
                return Err(unread);
            }
        }
        let standing: Standing = {
            let sealed = open_sealed_terminal(&log, db, &observed.head).await?.map(|evidence| evidence.digest());
            terminal_standing(&observed.head, sealed)?
        };
        Ok(standing)
    }

    /// `db`'s checked committed head, or `None` before its birth.
    pub async fn read(&self, db: Db) -> Result<Option<Committed>> {
        let log = self.log(db);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(log_error(error)),
        };
        rtdb_log::checked_head(&log, &observed.head.value)?;
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        if !log.holds_pool(&observed.head) {
            return Err(self.records.departure(&self.cell, &self.pool, db, &observed.head).await?.refusal());
        }
        let standing = if matches!(&observed.head.value, Head::Ended { .. }) {
            self.read_end_standing(db, &observed).await?
        } else {
            Standing::read_live(&log, &observed.head).await?
        };
        Ok(Some(Committed {
            writer_epoch: observed.writer_epoch.0, time_micros: observed.cut.time_micros, standing,
            sealed_at: observed.last_seal.0, head: observed.into_head(),
        }))
    }

    async fn open_drop(&self, db: Db, head: &Versioned<Head>) -> Result<super::acts::DropEvidence> {
        let log = self.log(db);
        let bytes = log.terminal_evidence(head).await.map_err(terminal_unread)?;
        decode_drop_envelope(&log.db, head, &bytes).map(|(evidence, _)| evidence)
    }

    async fn open_loss(&self, db: Db, head: &Versioned<Head>) -> Result<super::acts::LossOrder> {
        let Some(HeadEnd::Lost { successor: Some(successor) }) = head_end(head).map_err(log_error)? else {
            return Err(terminal_unsettled());
        };
        let bytes = self.log(db).terminal_evidence(head).await.map_err(terminal_unread)?;
        let PreparedTerminal::Loss { predecessor, database, cut, order, segment: _, start_version: _, survivor: _, given_up: _ } =
            serde_json::from_slice(&bytes).map_err(|_| terminal_unsettled())?
        else {
            return Err(terminal_unsettled());
        };
        if !pool_heads_step::loss_header(
            database == db, follows(head.version.0, predecessor), predecessor, cut.head_version, order.successor.0 == successor.db,
        )
            || !pool_heads_step::loss_envelope_tail_valid(successor.pool == log_address::pool_id(&head.owner)?, order.evidence.is_complete())
        {
            return Err(terminal_unsettled());
        }
        Ok(*order)
    }

    pub(super) async fn selected_loss(&self, db: Db, version: u64) -> Result<super::acts::LossOrder> {
        let committed = self.expect(db, version).await?;
        self.open_loss(db, &committed.head).await
    }

    pub(crate) async fn selected_drop(&self, db: Db, version: u64) -> Result<super::acts::DropEvidence> {
        let committed = self.expect(db, version).await?;
        self.open_drop(db, &committed.head).await
    }

    /// Whether a Drop of `db` at `version` must end its `Open` head directly, because no writer can park it.
    pub(super) async fn ends_from_hot(&self, db: Db, version: u64, evidence: &DropEvidence, ledgers: LedgerReads<'_>) -> Result<bool> {
        let Some(committed) = self.read(db).await?.filter(|committed| committed.version() == version) else { return Ok(false) };
        Ok(unparkable(db, &committed, ledgers, evidence).await?.is_some())
    }

    /// Whether no writer can open `db` from its head at `version`, parked or not, so that nobody can deliver an owner counter that
    /// it owes. A head that moved says nothing, and whoever reads it next finds that.
    pub(super) async fn never_opens(&self, db: Db, version: u64, ledgers: LedgerReads<'_>) -> Result<bool> {
        let Some(committed) = self.read(db).await?.filter(|committed| committed.version() == version) else { return Ok(false) };
        Ok(only_ends(&committed.head) || ledgers.lost_entry(db, &committed.head.value).await?.is_some())
    }

    /// Whether a Drop waits for no park of `db`'s head at `version`, also not of a writer that is open: no writer opens it, or a
    /// ledger that a park reads lists an entry that is damaged for good. An entry that can only not be read now says nothing of
    /// the next park, unless the order in `evidence` gives up what only a writer could tell, as in [`unparkable`].
    pub(super) async fn never_parks(
        &self, db: Db, version: u64, ledgers: LedgerReads<'_>, evidence: &DropEvidence,
    ) -> Result<bool> {
        if self.never_opens(db, version, ledgers).await? { return Ok(true); }
        let Some(committed) = self.read(db).await?.filter(|committed| committed.version() == version) else { return Ok(false) };
        let unread = ledgers.unread_entry(db, &committed.head.value).await?;
        Ok(matches!(ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), LedgerWord::Never(_)))
    }

    /// Judges a Drop of `db` over the head at `version`, and marks the suspension it was judged over as relied on. From then
    /// on no hosted caller resumes the database or restores it, so nobody can keep an ordered Drop from its end. It answers
    /// the head version and the standing that the Drop goes on from.
    ///
    /// A Drop that is refused here leaves no mark. Its caller can still resume a database whose legal hold it found after the
    /// freeze. The mark is made after every refusal that is final, so a Drop that left one is refused later only if an
    /// operator ended the suspension, and the mark with it. A quarantined head takes no Resume, and one that [`only_ends`] has
    /// no version left for a mark.
    pub(super) async fn rely_for_drop(&self, db: Db, version: u64, evidence: &DropEvidence, ledgers: LedgerReads<'_>) -> Result<(u64, Standing)> {
        let committed = self.expect(db, version).await?;
        let unparkable = unparkable(db, &committed, ledgers, evidence).await?;
        self.judge_drop(db, version, &committed, unparkable, evidence, None)?;
        if pool_heads_w34_step::takes_no_mark(committed.standing.is_quarantined(), only_ends(&committed.head)) {
            return Ok((version, committed.standing));
        }
        let next_version = next_u64(version, || log_error(Refusal::Exhausted))?;
        let Some(next) = committed.standing.relied_on_by(rtdb_cell_registers::records::SuspensionOrder::Drop, next_version)? else {
            return Ok((version, committed.standing));
        };
        match self.commit_standing(db, version, &next).await? {
            SealOutcome::Sealed { version, .. } => Ok((version, next)),
            SealOutcome::Equivocated(_) => Err(rtdb_cell_registers::standing::quarantined(db)),
        }
    }

    /// Refuses a Drop whose order was not made over the suspension that stands on `committed`. A head that no writer can open
    /// over a lost erase entry takes no suspension, so without one its order names the epoch of the head and no fence.
    /// `hidden` is the restore that hides `committed`, and the statement has to name it.
    fn judge_drop(
        &self, db: Db, version: u64, committed: &Committed, unparkable: Option<Unparkable>, evidence: &DropEvidence,
        hidden: Option<[u8; 32]>,
    ) -> Result<()> {
        let DropEvidence::Named { record, scope, .. } = evidence else {
            // Only a database that nobody was told of ends without an order. Its publication is a write of the head, and the
            // End compares the version that is judged here, so one of the two wins.
            return if committed.standing.is_unbound() { Ok(()) } else { Err(head_moved(db, "its birth was published")) };
        };
        if *scope != DropScope::observed(version, &committed.standing) { return Err(rtdb_cell_registers::standing::quarantined(db)); }
        let (suspended, fence) = match committed.standing.writer_admission() {
            WriterAdmission::Suspended { scope, fence, .. } => (Some(scope.writer_epoch), fence.map(|cut| cut.version)),
            WriterAdmission::Serving { .. } => (None, None),
        };
        let barred = takes_no_suspension(committed.standing.is_quarantined(), unparkable, suspended.is_some());
        self.check_drop_freeze_and_writer(db, committed, unparkable, record, suspended, fence, barred, hidden)?;
        if record.basis.fence_told().is_some_and(|told| {
            !drop_fence_step(told.fence.map(|at| at.0), fence.map(|at| at.0), barred)
        }) {
            return Err(rtdb_writer::errors::writer_epoch_stale(
                &self.log(db).db, drop_epoch_for(suspended, committed.writer_epoch),
                format!("The statement for the drop of {db} was not made over the suspension that stands. Decide again now, \
                    and carry the version of the suspension's fence in the statement{}",
                    restore_drop_detail(hidden, suspended, committed.writer_epoch, fence)),
            ));
        }
        record.basis.require_restore(db, hidden)
    }

    #[allow(clippy::too_many_arguments)]
    fn check_drop_freeze_and_writer(
        &self,
        db: Db,
        committed: &Committed,
        unparkable: Option<Unparkable>,
        record: &rtdb_cell_registers::records::DropRecord,
        suspended: Option<u64>,
        fence: Option<Version>,
        barred: bool,
        hidden: Option<[u8; 32]>,
    ) -> Result<()> {
        if names_no_freeze(
            unparkable, suspended.is_some(), record.origin.scope_epoch, committed.writer_epoch,
            record.basis.fence_told().is_some_and(|told| told.fence.is_some()),
        ) {
            return Err(self.order_precedes_commits(db, committed.writer_epoch));
        }
        if record.origin.scope_epoch.is_some_and(|named| !drop_writer_step(named, committed.writer_epoch, suspended, barred)) {
            return Err(rtdb_writer::errors::writer_epoch_stale(
                &self.log(db).db, drop_epoch_for(suspended, committed.writer_epoch),
                format!("The drop of {db} names a writer epoch that is not frozen, or that has moved. Suspend the database, decide \
                    again and order the drop with the suspended epoch{}",
                    restore_drop_detail(hidden, suspended, committed.writer_epoch, fence)),
            ));
        }
        Ok(())
    }

    /// The parked base under a restore that nobody can finish, the log that can end the database there, and why nobody can.
    /// `None` where no restore hides the head or somebody may still finish it. `lost` is the operator's evidence of lost
    /// keepers, which only a stamp needs. A ledger, a receipt or a keeper that cannot be asked is an error: it proves nothing.
    /// `gives_up_counters` is the order's statement. As over a head that no restore hides ([`unparkable`]), it ends the database
    /// also where the first entry of a ledger or the receipt can only not be read now, and the refusal names it.
    /// `damaged` is the code of the last try to finish the restore, if that says that something is damaged or gone. The ledgers
    /// and the receipt can be whole then, and still nobody can finish it. It ends the database only with the statement, because
    /// the code does not name what is damaged. A try that may still pass ends nothing, also with the statement.
    pub(super) async fn under_lost_restore(
        &self, db: Db, ledgers: LedgerReads<'_>, lost: Option<&crate::decide::LossEvidence>, gives_up_counters: bool,
        damaged: Option<&str>,
    ) -> Result<Option<(rtdb_log::HiddenBase, Committed, Unfinishable)>> {
        let Some(hidden) = self.log(db).hidden_base().await? else { return Ok(None) };
        let base = &hidden.base;
        let standing = Standing::read_live(&hidden.log, &base.head).await?;
        standing.require_unquarantined(db)?;
        standing.require_not_resuming()?;
        let why = if ledgers.lost_entry(db, &base.head.value).await?.is_some() {
            Unfinishable::LostEraseEntry
        } else {
            let unread = ledgers.unread_entry(db, &base.head.value).await?;
            if matches!(ledger_word(unread_ledgers(unread.as_ref()), gives_up_counters), LedgerWord::Never(_)) {
                Unfinishable::UnreadEraseEntry
            } else {
                let observed = Self::read_restore_receipt(ledgers, &hidden, lost).await;
                let Some(reason) = self.restore_obstacle(
                    db, &hidden, observed, lost, unread, damaged, gives_up_counters,
                ).await? else { return Ok(None) };
                reason
            }
        };
        let committed = Committed {
            head: base.head.clone(), writer_epoch: base.writer_epoch.0, time_micros: base.cut.time_micros, standing,
            sealed_at: base.last_seal.0,
        };
        Ok(Some((hidden, committed, why)))
    }

    async fn read_restore_receipt(
        ledgers: LedgerReads<'_>, hidden: &rtdb_log::HiddenBase, lost: Option<&crate::decide::LossEvidence>,
    ) -> (Hidden, Result<rtdb_writer::HiddenReceipt>) {
        let receipt = rtdb_writer::HiddenReceipt::read(ledgers.store, ledgers.domain, hidden).await;
        let read = match &receipt {
            Err(_) => Hidden::Unread,
            Ok(rtdb_writer::HiddenReceipt::Unreadable) => Hidden::Unreadable,
            Ok(rtdb_writer::HiddenReceipt::Stamp) => Hidden::Stamp { lost: lost.is_some() },
            Ok(rtdb_writer::HiddenReceipt::Settles) => Hidden::Settles,
        };
        (read, receipt)
    }

    async fn restore_obstacle(
        &self, db: Db, hidden: &rtdb_log::HiddenBase, (read, receipt): (Hidden, Result<rtdb_writer::HiddenReceipt>),
        lost: Option<&crate::decide::LossEvidence>, unread: Option<Anomaly>, damaged: Option<&str>, gives_up_counters: bool,
    ) -> Result<Option<Unfinishable>> {
        let retry = hidden.retry;
        Ok(Some(match (under_restore(read, unread.is_none(), damaged.is_some(), gives_up_counters), receipt, lost, unread, damaged) {
            (UnderRestore::Finishable, ..) => return Ok(None),
            (UnderRestore::UnreadReceipt, ..) => Unfinishable::UnreadReceipt { retry },
            (UnderRestore::UnreadableReceipt, ..) => Unfinishable::UnreadableReceipt { retry },
            (UnderRestore::LostStamp, _, Some(evidence), ..) => {
                self.require_lost_stamp(db, hidden, evidence).await?;
                Unfinishable::LostStamp { evidence: evidence.clone() }
            }
            (UnderRestore::DamagedBase, _, _, _, Some(code)) => Unfinishable::DamagedBase { retry, code: code.to_owned() },
            (UnderRestore::AskReceipt, Err(unread), ..) | (UnderRestore::AskLedgers, _, _, Some(unread), _) =>
                return Err(super::seats::counters_unread(db, unread)),
            (UnderRestore::AskOwner, _, _, _, Some(code)) => return Err(super::seats::counters_unread(db, Anomaly::from_code(
                rtdb_writer::errors::RESTORE_EVIDENCE,
                format!("a restore hides its head, and what the restore has to be finished from is damaged or gone ({code})"),
            ))),
            // The contract of the step leaves none of these.
            (UnderRestore::LostStamp | UnderRestore::DamagedBase | UnderRestore::AskReceipt | UnderRestore::AskLedgers
                | UnderRestore::AskOwner, ..) => return Err(terminal_unsettled()),
        }))
    }

    /// Refuses a Drop over the stamp in `hidden` unless `evidence` shows its segment lost, as a declared loss would. A quorum
    /// that answers can finish the stamp.
    async fn require_lost_stamp(
        &self, db: Db, hidden: &rtdb_log::HiddenBase, evidence: &crate::decide::LossEvidence,
    ) -> Result<()> {
        crate::decide::check_loss_evidence(evidence)?;
        match self.log(db).hidden_restore(&crate::decide::log_evidence(evidence)).await? {
            rtdb_log::HiddenRestore::Lost(lost) if lost.retry == hidden.retry && lost.base == hidden.base.head => Ok(()),
            rtdb_log::HiddenRestore::Lost(_) => Err(head_moved(db, "another restore hides it now")),
            rtdb_log::HiddenRestore::Settles => Err(Anomaly::from_code(rtdb_cell_registers::errors::LOSS_REFUTED,
                "The keepers of the restore's segment answer, so the loss evidence is wrong and the restore can be finished. \
                 Nothing was dropped. Ask again without that evidence")),
            rtdb_log::HiddenRestore::Unproven { refusal: Refusal::UnprovenLoss | Refusal::InvalidFence, segment } =>
                Err(crate::decide::loss_unproven(&db.to_string(), db, &segment.genesis)),
            rtdb_log::HiddenRestore::Unproven { refusal, .. } => Err(log_error(refusal)),
        }
    }

    /// Seals `db`'s Drop at the parked base under a restore that nobody can finish. The End replaces the very object that the
    /// base, its standing and the ledgers were judged on. A restore that moved, ended or was given up since then refuses it,
    /// and nothing changes.
    ///
    /// Nobody can suspend a head that a restore hides. Without a suspension the order names the writer epoch of the base. No
    /// caller could read that epoch before the base was parked, and a parked head takes no commit of a writer, so the order
    /// follows every commit that placed or lifted a hold. The restore's own record was never on a head that anybody could read.
    ///
    /// The private segment holds at most one record, of a rewind or a stamp, and that record places or lifts no legal hold
    /// itself. A rewind undoes the commits above its cut, though, and a hold and its lift are commits: a hold that was lifted
    /// above the cut stands again after it. Nobody can read that head, and the base does not show it. So the statement has
    /// to name the restore ([`DropBasis::require_restore`](rtdb_cell_registers::records::DropBasis::require_restore)). The mark that
    /// hides the head carries the id beside the base, so a restore whose id cannot be read has no base that a Drop could end.
    pub(super) async fn drop_under_restore(
        &self, db: Db, version: u64, evidence: DropEvidence, ledgers: LedgerReads<'_>, lost: Option<&crate::decide::LossEvidence>,
        damaged: Option<&str>,
    ) -> Result<SealOutcome> {
        let (hidden, base, why) = self.under_lost_restore(db, ledgers, lost, !waits_for_counters(&evidence), damaged).await?
            .filter(|(_, base, _)| base.version() == version)
            .ok_or_else(|| head_moved(db, "the restore that hid it moved or ended"))?;
        self.judge_drop(db, version, &base, Some(Unparkable::LostEntry), &evidence, Some(hidden.retry))?;
        let through = base.head.value.recorded();
        let envelope = encode_terminal(&PreparedTerminal::Drop {
            predecessor: version, database: db, cut: through.0, over_restore: Some(why), evidence,
        })?;
        let masking = last_masking(&base.head, through)?;
        match seal_end(&hidden.log, db, base.head.version, LogEnding::Drop { through }, masking, envelope, None).await? {
            Ok(ended) => Ok(SealOutcome::Sealed { version: ended.version.0, lsn: through.0, writer_epoch: base.writer_epoch }),
            Err(Refusal::HeadMoved { .. }) => Err(head_moved(db, "another seal won, or the restore that hid it moved or ended")),
            Err(refusal) => Err(log_error(refusal)),
        }
    }

    /// The refusal of an order that [`order_may_precede_commits`]. Nothing was committed under `epoch`, unless an order that
    /// names it is refused again.
    pub(super) fn order_precedes_commits(&self, db: Db, epoch: u64) -> Anomaly {
        rtdb_writer::errors::writer_epoch_stale(&self.log(db).db, epoch, format!(
            "{db} cannot be opened and so cannot be suspended, and it may have committed after this drop was ordered. Look at its \
                legal holds again, carry no fence in the decision and order the drop with the writer epoch told here"
        ))
    }

    /// Whether [`Self::drop_selected`] would refuse the order in `evidence` because its writer epoch may hold later commits.
    /// It fences the segment, so its caller has proved the writer gone.
    pub(super) async fn needs_empty_epoch(&self, db: Db, version: u64, evidence: &DropEvidence, ledgers: LedgerReads<'_>) -> Result<bool> {
        let committed = self.expect(db, version).await?;
        let Head::Open { genesis, .. } = &committed.head.value else { return Ok(false) };
        let unparkable = unparkable(db, &committed, ledgers, evidence).await?;
        if !is_of_ledger(unparkable) { return Ok(false); }
        let (_, tail) = fenced_tail(&self.log(db), db, &SegmentRef::new(genesis.clone())).await?;
        Ok(order_may_precede_commits(&committed, unparkable, evidence, tail.as_ref()))
    }

    fn finish_drop_unfinished(&self, db: Db, writer_epoch: u64, unfinished: place_run::Unfinished<Anomaly>) -> Anomaly {
        match unfinished {
            place_run::Unfinished::NotParked => not_parked(db),
            place_run::Unfinished::Late => self.order_precedes_commits(db, writer_epoch),
            place_run::Unfinished::NoQuorum => Anomaly::from_code(rtdb_log::errors::REFUSED_UNAVAILABLE, format!(
                "{db}: no quorum of fenced keepers was seen to hold one last batch of its disputed segment; the Drop can be retried")),
            place_run::Unfinished::Unsettled => seal_unsettled(db),
            place_run::Unfinished::Failed(error) => error,
        }
    }

    /// Seals `db`'s Drop over its parked head. A quarantined head, and one that no writer can park, ends straight from `Open`:
    /// at the incident's held batch if a keeper quorum corroborates it on the current segment, else at the end the
    /// keepers' fence recovers. So a quarantined database can always be dropped once its keepers answer, also when a
    /// successor replaced the disputed segment, no quorum holds the held batch, or no operator can name the database.
    /// [`place_run`] decides which of these ends is sent, and when another one may be.
    ///
    /// `ledgers` are judged here, on the head that the End compares.
    pub(super) async fn drop_selected(
        &self, db: Db, version: u64, evidence: super::acts::DropEvidence, ledgers: LedgerReads<'_>,
    ) -> Result<SealOutcome> {
        let committed = self.expect(db, version).await?;
        let unparkable = unparkable(db, &committed, ledgers, &evidence).await?;
        self.judge_drop(db, version, &committed, unparkable, &evidence, None)?;
        let selected = DropScope::observed(version, &committed.standing);
        let log = self.log(db);
        let route = end_route(
            crate::decide::stage(&committed.head.value), matches!(&selected, DropScope::Quarantined { .. }), unparkable.is_some(),
        );
        let (incident, held) = self.load_disputed_drop_incident(db, &log, route, &committed.head.value, &selected, &evidence).await?;
        let judged = JudgedDrop { log: &log, db, committed: &committed, unparkable, incident: incident.as_ref(), evidence: &evidence };
        let port = |act| async move {
            Ok::<_, Infallible>(self.place_act(judged, act).await.unwrap_or_else(place_run::Told::Failed))
        };
        let Ok(end) = drive(place_run::begin(route, held), port).await;
        end.map_err(|unfinished| self.finish_drop_unfinished(db, committed.writer_epoch, unfinished))
    }

    async fn load_disputed_drop_incident(
        &self,
        db: Db,
        log: &DatabaseLog,
        route: EndRoute,
        head: &Head,
        selected: &DropScope,
        evidence: &DropEvidence,
    ) -> Result<(Option<QuarantineEvidenceRecord>, bool)> {
        match (route, head, selected) {
            (EndRoute::Disputed, Head::Open { genesis, .. }, DropScope::Quarantined { evidence_digest, .. }) => {
                let incident = self.records.read_quarantine_evidence(&self.cell, db, evidence_digest).await?;
                if genesis.log_ref != log.log_ref() {
                    return Err(head_moved(db, "the disputed segment is in another pool"));
                }
                let named = matches!(evidence, DropEvidence::Named { .. });
                let held = incident.held.is_some() && named && genesis.bytes() == incident.genesis;
                Ok((Some(incident), held))
            }
            _ => Ok((None, false)),
        }
    }

    /// Carries out one act of the Drop in `judged`. An error says nothing of whether a write landed.
    async fn place_act(
        &self, judged: JudgedDrop<'_>, act: place_run::Act<HeldBatch, BatchSeal>,
    ) -> Result<place_run::Told<HeldBatch, BatchSeal, SealOutcome, Anomaly>> {
        let JudgedDrop { log, db, committed, unparkable, incident, evidence } = judged;
        match (act, &committed.head.value, incident) {
            (place_run::Act::End(at), _, _) => self.place_end_act(judged, at).await,
            (place_run::Act::Corroborate, Head::Open { genesis, .. }, Some(QuarantineEvidenceRecord { held: Some(held), .. })) => {
                let batch = corroborated_batch(log, genesis, held).await;
                Ok(place_run::Told::Corroborated(batch.map(|batch| (held.clone(), batch))))
            }
            (place_run::Act::Dispute, Head::Open { genesis, .. }, Some(incident)) => disputed_tails(log, db, genesis, incident).await,
            (place_run::Act::Fence, Head::Open { genesis, .. }, _) => {
                let (_, tail) = fenced_tail(log, db, &SegmentRef::new(genesis.clone())).await?;
                let late = order_may_precede_commits(committed, unparkable, evidence, tail.as_ref());
                Ok(place_run::Told::Fenced { tail, late })
            }
            _ => Err(not_parked(db)),
        }
    }

    async fn place_end_act(
        &self,
        judged: JudgedDrop<'_>,
        at: At<HeldBatch, BatchSeal>,
    ) -> Result<place_run::Told<HeldBatch, BatchSeal, SealOutcome, Anomaly>> {
        let JudgedDrop { db, committed, incident, evidence, .. } = judged;
        match (at, &committed.head.value, incident) {
            (At::Recorded, head, _) => {
                let through = head.recorded();
                let prepared = PreparedTerminal::Drop {
                    predecessor: committed.version(), database: db, cut: through.0, over_restore: None, evidence: evidence.clone(),
                };
                self.end_dropped(judged, through, prepared, None).await
            }
            (At::Held((held, batch)), _, Some(incident)) => {
                let prepared = PreparedTerminal::HeldDrop {
                    predecessor: committed.version(), held, sent: incident.sent.clone(), evidence: evidence.clone(),
                };
                self.end_dropped(judged, batch.last, prepared, Some(batch)).await
            }
            (At::Fenced(tail) | At::Disputed(tail), Head::Open { genesis, .. }, incident) => {
                let through = tail.map_or(genesis.predecessor_end(), |batch| batch.last);
                let prepared = PreparedTerminal::HotDrop {
                    predecessor: committed.version(), database: db, cut: through.0, held: tail.map(seal_bytes),
                    incident: incident.cloned().map(Box::new), evidence: evidence.clone(),
                };
                self.end_dropped(judged, through, prepared, tail).await
            }
            _ => Err(not_parked(db)),
        }
    }

    /// Sends the End of `prepared` at `through`. Logkeeper counts the fenced keepers of `bound` itself and refuses
    /// `InvalidFence` before the head changes ([`DatabaseLog::seal_held_terminal_at`]).
    async fn end_dropped(
        &self, judged: JudgedDrop<'_>, through: Lsn, prepared: PreparedTerminal, bound: Option<BatchSeal>,
    ) -> Result<place_run::Told<HeldBatch, BatchSeal, SealOutcome, Anomaly>> {
        let JudgedDrop { log, db, committed, .. } = judged;
        let guessed = bound.is_some() && matches!(&prepared, PreparedTerminal::HotDrop { incident: Some(_), .. });
        let envelope = encode_terminal(&prepared)?;
        let masking = last_masking(&committed.head, through)?;
        match seal_end(log, db, committed.head.version, LogEnding::Drop { through }, masking, envelope, bound).await? {
            Ok(ended) => Ok(place_run::Told::Ended(
                SealOutcome::Sealed { version: ended.version.0, lsn: through.0, writer_epoch: committed.writer_epoch })),
            Err(Refusal::InvalidFence) if guessed => Ok(place_run::Told::NotLast),
            Err(Refusal::HeadMoved { .. }) => Err(head_moved(db, "another seal won, or the predecessor no longer admits the End")),
            Err(refusal) => Err(log_error(refusal)),
        }
    }

    /// `(version, position, standing)` of `db`'s committed head; an unborn database answers the
    /// default standing at version 0.
    pub async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        Ok(match self.read(db).await? {
            Some(committed) => (committed.version(), committed.position(), committed.standing),
            None => (0, 0, Standing::default()),
        })
    }

    async fn expect(&self, db: Db, expected_version: u64) -> Result<Committed> {
        let committed = self.read(db).await?.ok_or_else(no_head)?;
        if committed.version() != expected_version {
            return Err(head_moved(db, format!("expected version {expected_version}, found {}", committed.version())));
        }
        Ok(committed)
    }

    async fn settle_commit_standing_err(
        &self, db: Db, expected_version: u64, next: &Standing, error: WriteError,
    ) -> Result<SealOutcome> {
        if let WriteError::Definite(Refusal::HeadMoved { current }) = error {
            return Err(head_moved(db, format!("found version {}", current.version.0)));
        }
        // An unsettled annex put is settled by re-reading the annex. A head that cannot be read settles
        // nothing, so the put's own answer stands: its read failure is never the refusal of an unknown put.
        match self.read(db).await {
            Ok(Some(reread)) if pool_heads_step::standing_reread_confirms_commit(
                reread.standing == *next, reread.version(), expected_version,
            ) => Ok(reread.sealed()),
            _ => Err(rtdb_log::write_error(error)),
        }
    }

    /// Commits `next` as `db`'s `Standing` by versioned CAS of the annex's control section on the
    /// `Live` head at `expected_version`. A head already carrying `next` answers it unchanged.
    pub async fn commit_standing(&self, db: Db, expected_version: u64, next: &Standing) -> Result<SealOutcome> {
        let committed = self.expect(db, expected_version).await?;
        if committed.standing.is_ended() {
            return Err(Anomaly::from_code(STANDING_STATE, format!("{db} has ended")));
        }
        if committed.standing == *next {
            return Ok(committed.sealed());
        }
        committed.standing.require_annex_preserves_suspension(next)?;
        let log = self.log(db);
        let control = next.encode()?;
        match log.compare_control_annex(committed.head.clone(), control).ours().await {
            Ok(head) => Ok(SealOutcome::Sealed {
                version: head.version.0,
                lsn: head.value.recorded().0,
                writer_epoch: committed.writer_epoch,
            }),
            Err(error) => self.settle_commit_standing_err(db, expected_version, next, error).await,
        }
    }

    async fn expect_parked_for_end(
        &self, db: Db, expected_version: u64, decision: &TerminalDecision,
    ) -> Result<std::result::Result<Committed, SealOutcome>> {
        let committed = self.read(db).await?.ok_or_else(no_head)?;
        if let Standing::Ended(ended) = &committed.standing {
            return if ended == decision {
                Ok(Err(committed.sealed()))
            } else {
                Err(Anomaly::from_code(STANDING_STATE, format!("{db} has ended otherwise")))
            };
        }
        if committed.version() != expected_version {
            return Err(head_moved(db, format!("expected version {expected_version}, found {}", committed.version())));
        }
        // A terminal decision names a position its writer parked at. Only a Drop may end an Open head.
        if end_route(crate::decide::stage(&committed.head.value), false, false) != EndRoute::Parked {
            return Err(not_parked(db));
        }
        Ok(Ok(committed))
    }

    /// Seals `End` for `decision` over `db`'s parked (`Sealed`) head at `expected_version`. A retry that
    /// finds the `End` this decision records answers it.
    pub async fn end_parked(&self, db: Db, expected_version: u64, decision: &TerminalDecision) -> Result<SealOutcome> {
        let committed = match self.expect_parked_for_end(db, expected_version, decision).await? {
            Ok(committed) => committed,
            Err(sealed) => return Ok(sealed),
        };
        let through = committed.head.value.recorded();
        let ending = self.ending_for_decision(db, decision, through).await?;
        let masking = last_masking(&committed.head, through)?;
        let envelope = match decision {
            TerminalDecision::Sealed { evidence_digest, .. } | TerminalDecision::Split { evidence_digest, .. } => {
                let predecessor = committed.version();
                let key = self.records.terminal_evidence_key(&self.cell, db, predecessor)?;
                let evidence = self.records.terminal_evidence().read(&key).await?.map(|record| record.value)
                    .filter(|record| record.database == db && record.digest() == *evidence_digest)
                    .ok_or_else(terminal_unsettled)?;
                encode_terminal(&PreparedTerminal::Successor { predecessor, evidence })?
            }
            TerminalDecision::Dropped { .. } | TerminalDecision::Lost { .. } => {
                return Err(log_error(Refusal::InvalidBasis));
            }
        };
        let ended = self.seal(db, committed.head.version, ending, masking, envelope).await?;
        Ok(SealOutcome::Sealed { version: ended.version.0, lsn: ended.value.recorded().0, writer_epoch: committed.writer_epoch })
    }

    async fn ending_for_decision(&self, db: Db, decision: &TerminalDecision, through: Lsn) -> Result<LogEnding> {
        let TerminalDecision::Split { children, end_position, .. } = decision else {
            return ending_for(db, decision, through);
        };
        if *end_position != through.0 {
            return Err(head_moved(db, format!("its head recorded {}, not the decided end", through.0)));
        }
        let log = self.log(db);
        let mut named_children = Vec::with_capacity(children.len());
        for (child, filter_digest) in children {
            let child_db = Db(*child);
            let named = self.records.named(&self.cell, child_db).await?.map(|tagged| tagged.value);
            let pool_name = named
                .and_then(|record| record.provisioned)
                .map(|reservation| reservation.pool)
                .unwrap_or_else(|| self.pool.clone());
            let pool = self.records.log_pool(&pool_name).await?;
            if pool.domain != log.db.pool.domain { return Err(log_error(Refusal::InvalidBasis)); }
            named_children.push(SplitChild { successor: Successor { pool, db: *child }, filter: *filter_digest });
        }
        Ok(LogEnding::Split { expected_end: through, children: named_children })
    }

    /// Seals `db` from `expected` to `ending` through [`seal_end`], answering a lost predecessor `HeadMoved`.
    async fn seal(&self, db: Db, expected: HeadVersion, ending: LogEnding, last_masking: Lsn, envelope: Bytes) -> Result<Versioned<Head>> {
        match seal_end(&self.log(db), db, expected, ending, last_masking, envelope, None).await? {
            Ok(head) => Ok(head),
            Err(Refusal::HeadMoved { .. }) => Err(head_moved(db, "another seal won, or the predecessor no longer admits the End")),
            Err(refusal) => Err(log_error(refusal)),
        }
    }

    pub(super) async fn resume_control(
        &self, db: Db, expected_version: u64, next: &Standing, write: ResumeWrite,
    ) -> std::result::Result<SealOutcome, Unsealed> {
        let log = self.log(db);
        let observed = Self::resume_predecessor(&log, db, expected_version, &write).await.map_err(Unsealed::NotWritten)?;
        let next = next.encode().map_err(Unsealed::NotWritten)?;
        let changed = match write {
            ResumeWrite::Select => log.begin_resume(&observed, next).ours().await,
            ResumeWrite::Complete => log.complete_resume(&observed, next).ours().await,
            // It releases the selected Resume under the compare of this head and writes `next`, which holds no quarantine here.
            ResumeWrite::Withdraw => log.quarantine_resume(&observed, next).ours().await,
        }.map_err(Unsealed::of)?;
        Ok(SealOutcome::Sealed {
            version: changed.version.0, lsn: changed.value.recorded().0, writer_epoch: observed.writer_epoch.0,
        })
    }

    fn selected_resume_epoch(current: &Standing) -> Option<u64> {
        match current {
            Standing::Live { service: rtdb_cell_registers::standing::Service::Resuming { selected, .. }, .. } => Some(selected.successor_epoch),
            _ => None,
        }
    }

    fn check_resume_write_predecessor(
        db: Db,
        observed: &HeadObservation,
        current: &Standing,
        write: &ResumeWrite,
    ) -> Result<()> {
        let selected_epoch = Self::selected_resume_epoch(current);
        match write {
            ResumeWrite::Select => Ok(()),
            ResumeWrite::Complete => {
                let successor_epoch = selected_epoch.ok_or_else(terminal_unsettled)?;
                if !pool_heads_step::resume_complete_predecessor_valid(
                    observed.writer_epoch.0 == successor_epoch,
                    matches!(&observed.head.value, Head::Open { .. }),
                ) {
                    return Err(head_moved(db, "the selected Resume successor is not installed"));
                }
                Ok(())
            }
            ResumeWrite::Withdraw => {
                if !pool_heads_step::resume_withdraw_predecessor_valid(
                    selected_epoch.is_some(),
                    matches!(&observed.head.value, Head::Sealed { .. }),
                ) {
                    return Err(head_moved(db, "no Resume without a writer is selected"));
                }
                Ok(())
            }
        }
    }

    /// The head at `expected_version` that `write` replaces. It only reads.
    async fn resume_predecessor(
        log: &DatabaseLog, db: Db, expected_version: u64, write: &ResumeWrite,
    ) -> Result<HeadObservation> {
        let observed = log.observe_head().await.map_err(log_error)?;
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        rtdb_log::checked_head(log, &observed.head.value)?;
        if observed.head.version.0 != expected_version { return Err(head_moved(db, "the Resume predecessor changed")); }
        let current = Standing::read_live(log, &observed.head).await?;
        current.require_unquarantined(db)?;
        Self::check_resume_write_predecessor(db, &observed, &current, write)?;
        Ok(observed)
    }

    /// Quarantines `db` over the incident `mark` names, unless its head proves that its history left the disputed batch
    /// out ([`excludes_dispute`]). Then the head stays as it is: the create-only evidence record and an incident log
    /// line are what an operator sees, and the successor that replaced the reporting writer goes on. A head that decides
    /// nothing is marked, so an unknown history stops writing.
    ///
    /// The head judged is the head marked: each write is a CAS at the judged version, and a moved head is judged again.
    /// An excluded history stays excluded, because no later seal changes where it left the disputed segment.
    pub(super) async fn record_quarantine(&self, db: Db, mark: rtdb_cell_registers::standing::Quarantine) -> Result<SealOutcome> {
        let incident = self.records.read_quarantine_evidence(&self.cell, db, &mark.evidence_digest).await?;
        let mut attempt = 1;
        loop {
            match self.judge_incident(db, mark, &incident).await {
                Err(error) if pool_heads_step::quarantine_retry_continues(
                    attempt, INCIDENT_ATTEMPTS,
                    error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::HeadMoved)),
                ) => {
                    attempt += 1;
                }
                judged => return judged,
            }
        }
    }

    /// Records `report` and the quarantine it causes. The create-only evidence lands first, and repeating it is harmless.
    pub(super) async fn record_equivocation(&self, db: Db, report: &rtdb_writer::EquivocationReport) -> Result<()> {
        let evidence = super::equivocation::evidence(db, report);
        let evidence_digest = evidence.digest();
        let key = self.records.quarantine_evidence_key(&self.cell, db, &evidence_digest)?;
        self.records.quarantine_evidence().create(&key, &evidence).await?;
        self.record_quarantine(db, rtdb_cell_registers::standing::Quarantine { evidence_digest, verified_through: None }).await?;
        Ok(())
    }

    async fn quarantine_live_head(
        &self,
        local: &DatabaseLog,
        db: Db,
        observed: &HeadObservation,
        mark: rtdb_cell_registers::standing::Quarantine,
    ) -> Result<SealOutcome> {
        use rtdb_cell_registers::standing::StandingEvent;
        let current = Standing::read_live(local, &observed.head).await?;
        let resuming = matches!(&current, Standing::Live { service: rtdb_cell_registers::standing::Service::Resuming { .. }, .. });
        let event = if pool_heads_step::incident_quarantine_unseated_resume(resuming, matches!(&observed.head.value, Head::Sealed { .. })) {
            let next_head_version = next_u64(observed.head.version.0, || log_error(Refusal::Exhausted))?;
            StandingEvent::QuarantineUnseatedResume { mark, next_head_version }
        } else {
            StandingEvent::RecordQuarantine(mark)
        };
        let next = current.step(event).map_err(rtdb_cell_registers::standing::StandingRefusal::into_anomaly)?;
        if resuming {
            let changed = local.quarantine_resume(observed, next.encode()?).await.map_err(rtdb_log::write_error)?;
            return Ok(SealOutcome::Sealed {
                version: changed.version.0, lsn: changed.value.recorded().0, writer_epoch: observed.writer_epoch.0,
            });
        }
        self.commit_standing(db, observed.head.version.0, &next).await
    }

    /// One judgment of `incident` against one head revision, with the mark it decides written at that revision.
    async fn judge_incident(
        &self, db: Db, mark: rtdb_cell_registers::standing::Quarantine, incident: &QuarantineEvidenceRecord,
    ) -> Result<SealOutcome> {
        use rtdb_cell_registers::standing::StandingEvent;

        let local = self.log(db);
        let observed = local.observe_head().await.map_err(log_error)?;
        rtdb_log::checked_head(&local, &observed.head.value)?;
        if matches!(&observed.head.value, Head::Ended { .. })
            || excludes_dispute(&observed.head.value, incident, local.verifier.as_ref())
        {
            tracing::error!(target: "rtdb::incident", %db, version = observed.head.version.0, incident = ?mark.evidence_digest,
                "A replaced writer equivocated; the current history left the disputed batch out, so the database is not quarantined");
            return Ok(SealOutcome::Sealed {
                version: observed.head.version.0, lsn: observed.head.value.recorded().0, writer_epoch: observed.writer_epoch.0,
            });
        }
        if let Some((mut fence, phase)) = MoveFence::open(&local, &observed).await? {
            let at = holder(&observed.head)?;
            let owner = self.pools.of(&at).await?.database(db.0);
            let id = fence.id()?;
            fence.standing = fence.standing.step(StandingEvent::RecordQuarantine(mark))
                .map_err(rtdb_cell_registers::standing::StandingRefusal::into_anomaly)?;
            let changed = match phase {
                MoveStep::Fenced => owner.finish_move(&observed, id, fence.standing.encode()?).await,
                MoveStep::Adopted => {
                    fence.original_digest = Some(fence.selected_digest(&observed.head)?);
                    owner.revise_move(&observed, id, fence.encode()?).await
                }
            }.map_err(rtdb_log::write_error)?;
            return Ok(SealOutcome::Sealed {
                version: changed.version.0, lsn: changed.value.recorded().0, writer_epoch: observed.writer_epoch.0,
            });
        }
        self.quarantine_live_head(&local, db, &observed, mark).await
    }

    /// Refuses the move of `db` to `to` for good on its source's head ([`move_refusal`]), or fails while the move can still be
    /// made or was made. A quarantine alone is no reason, since an operator can clear it: the head then names the move as
    /// retired, so a fence that another desk still sends for it finds a newer head, or finds the mark. A fenced head gets the
    /// mark and loses the fence in one write, which replaces the version that an adoption would replace.
    ///
    /// The head is read before the route is checked and written at the version read. So a late refusal cannot overwrite the
    /// mark of a later move: that move's admission released this one, and the check fails.
    pub(super) async fn refuse_move(
        &self, db: Db, to: &Pool, authority: &rtdb_cell_registers::records::MoveAuthority,
    ) -> Result<SealOutcome> {
        use rtdb_cell_registers::records::MoveAuthority;

        let log = self.log(db);
        let id = move_id(db, authority)?;
        let observed = log.observe_head().await.map_err(log_error)?;
        rtdb_log::checked_head(&log, &observed.head.value)?;
        let selecting = MoveFence::open(&log, &observed).await?;
        // An attach ends a prepared fork in its own way, and no route is given back for it.
        if pool_heads_w34_step::fork_keeps_move(selecting.is_some(), matches!(authority, MoveAuthority::PreparedFork(_))) {
            return Err(rtdb_log::moving(id));
        }
        let ground = self.move_ground((db, id), to, authority, &observed, selecting).await?;
        self.refuse_on(db, to, authority, &log, observed, ground).await
    }

    async fn move_ground(
        &self, (db, id): (Db, uuid::Uuid), to: &Pool, authority: &rtdb_cell_registers::records::MoveAuthority,
        observed: &HeadObservation, selecting: Option<(MoveFence, MoveStep)>,
    ) -> Result<MoveGround> {
        if let Some((fence, step)) = selecting {
            fence.require_order(&self.pool, to, authority)?;
            let sealed = SealOutcome::Sealed {
                version: observed.head.version.0, lsn: observed.head.value.recorded().0, writer_epoch: observed.writer_epoch.0,
            };
            let selected = Some((step, fence.id()?));
            return Ok(MoveGround { id, version: observed.head.version.0, sealed, standing: fence.standing, selected });
        }
        let committed = self.read(db).await?.ok_or_else(no_head)?;
        Ok(MoveGround { id, version: committed.version(), sealed: committed.sealed(), standing: committed.standing, selected: None })
    }

    async fn refuse_on(
        &self, db: Db, to: &Pool, authority: &rtdb_cell_registers::records::MoveAuthority, log: &DatabaseLog,
        observed: HeadObservation, ground: MoveGround,
    ) -> Result<SealOutcome> {
        use rtdb_cell_registers::records::{MoveGuard, MovePhase};
        use rtdb_cell_registers::standing::{StandingEvent, StandingRefusal};

        let MoveGround { id, version, sealed, standing, selected } = ground;
        MoveGuard::new(&self.records, &self.cell, db, &self.pool, to, authority, MovePhase::Adopt).check().await?;
        let step = selected.map(|(step, _)| step);
        match move_refusal(standing.is_ended(), standing.retired_move(id), standing.is_quarantined(), step) {
            MoveRefusal::Refused => Ok(sealed),
            MoveRefusal::Retire => {
                let fenced = selected.map(|(_, fenced)| fenced);
                let next = standing.step(StandingEvent::RetireMove { id, fenced }).map_err(StandingRefusal::into_anomaly)?;
                if fenced.is_none() { return self.commit_standing(db, version, &next).await; }
                let freed = log.finish_move(&observed, id, next.encode()?).ours().await.map_err(rtdb_log::write_error)?;
                Ok(SealOutcome::Sealed {
                    version: freed.version.0, lsn: freed.value.recorded().0, writer_epoch: observed.writer_epoch.0,
                })
            }
            MoveRefusal::Stands => Err(Anomaly::from_code(
                rtdb_cell_registers::errors::MOVE_CONFLICT, format!("The move of {db} can still be made, or its destination made it"),
            )),
        }
    }

    pub(super) async fn prepared_move_version(
        &self, db: Db, from: &Pool, authority: &rtdb_cell_registers::records::MoveAuthority,
    ) -> Result<u64> {
        let log = self.log(db);
        let observed = log.observe_head().await.map_err(log_error)?;
        rtdb_log::checked_head(&log, &observed.head.value)?;
        let (fence, _) = MoveFence::open(&log, &observed).await?
            .ok_or_else(|| head_moved(db, "the admitted Move does not have a keeper fence"))?;
        fence.require_order(from, &self.pool, authority)?;
        Ok(fence.cut.head_version)
    }

    async fn attach_move_phase(&self, db: Db) -> Result<rtdb_cell_registers::records::MovePhase> {
        use rtdb_cell_registers::records::MovePhase;
        Ok(if self.records.read_route(&self.cell, db).await?.is_some() { MovePhase::MarkSource } else { MovePhase::Adopt })
    }

    pub(super) async fn read_for_attach(&self, db: Db) -> Result<Option<Committed>> {
        use rtdb_cell_registers::records::{MoveAuthority, MoveGuard};
        let log = self.log(db);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(log_error(error)),
        };
        rtdb_log::checked_head(&log, &observed.head.value)?;
        let Some((fence, phase)) = MoveFence::open(&log, &observed).await? else {
            return self.read(db).await;
        };
        if !pool_heads_step::attach_move_fence_valid(
            matches!(&fence.authority, MoveAuthority::PreparedFork(_)),
            phase == MoveStep::Adopted,
            fence.destination == self.pool,
        ) {
            return Err(rtdb_log::moving(fence.id()?));
        }
        let phase = self.attach_move_phase(db).await?;
        MoveGuard::new(&self.records, &self.cell, db, &fence.source, &self.pool, &fence.authority, phase).check().await?;
        // A quarantined fork attaches too, as one that stays in its pool does, and then waits for its resolution. Only the
        // published route ends the move, and no End passes a selected Move, so refusing here would keep the mark for good.
        Ok(Some(Committed {
            writer_epoch: observed.writer_epoch.0, time_micros: observed.cut.time_micros,
            standing: fence.standing, sealed_at: observed.last_seal.0, head: observed.into_head(),
        }))
    }

    fn check_retire_unborn_occupied(
        log: &DatabaseLog,
        reserved: &FeedKey,
        born: &HeadRecord,
    ) -> Result<RetireOutcome> {
        if !pool_heads_step::retire_unborn_occupied_matches(log_address::names(&born.log_ref, &log.db), born.feed_key == *reserved) {
            return Err(fork_conflict());
        }
        Ok(RetireOutcome::Occupied)
    }

    /// Retires `child`, a reserved fork never born, by the keepers' create-only fence keyed by its
    /// reserved feed key and `order`, answering [`RetireOutcome::Unborn`] with the fence receipt's
    /// bytes, or [`RetireOutcome::Occupied`] when `child` was already born (so its discard verifies
    /// its birth and ends it by drop).
    pub async fn retire_unborn(&self, child: Db, order: ForkDiscard, expected_feed_key: &[u8]) -> Result<RetireOutcome> {
        let named = self.records.named(&self.cell, child).await?.ok_or_else(fork_conflict)?.value;
        if named.feed_key != expected_feed_key { return Err(fork_conflict()); }
        let feed_key = FeedKey::new(named.feed_key).ok_or_else(fork_conflict)?;
        let log = self.log(child);
        let retirement = RetireUnborn {
            child: log.db.clone(), feed_key: feed_key.clone(), reservation: order.reservation, decision: order.decision,
        };
        let retired = own_write(log.retire_unborn(retirement), |answer| matches!(answer,
            Err(WriteError::Definite(_)) | Ok(RetireUnbornOutcome::Occupied(_)))).await;
        match retired.map_err(rtdb_log::write_error)? {
            RetireUnbornOutcome::RetiredUnborn(receipt) => Ok(RetireOutcome::Unborn(receipt.bytes())),
            RetireUnbornOutcome::Occupied(record) => Self::check_retire_unborn_occupied(&log, &feed_key, &record),
        }
    }

    /// What `db`'s create-only head slot holds.
    pub async fn birth_slot(&self, db: Db) -> Result<BirthSlot> {
        match self.log(db).head().await {
            Ok(head) => Ok(match head_end(&head).map_err(log_error)? {
                Some(HeadEnd::Dropped) => BirthSlot::Dropped,
                _ => BirthSlot::Held,
            }),
            Err(refusal) if is_retired_unborn(&refusal) => Ok(BirthSlot::Fenced),
            Err(Refusal::NotFound) => Ok(BirthSlot::Free),
            Err(error) => Err(log_error(error)),
        }
    }

    /// How `db` ended, as its create-only head slot says. `None` while it lives, and for an id that nothing was born under.
    pub async fn database_end(&self, db: Db) -> Result<Option<rtdb_cell_registers::records::DatabaseEnd>> {
        match self.log(db).head().await {
            Ok(head) => crate::head_evidence::database_end(&self.records, &self.cell, db, &head).await,
            Err(Refusal::NotFound) => Ok(None),
            Err(refusal) if is_retired_unborn(&refusal) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    async fn abandoned_birth_feed_key(&self, db: Db) -> Result<FeedKey> {
        let feed_bytes = match self.records.named(&self.cell, db).await? {
            Some(named) if !named.value.feed_key.is_empty() => named.value.feed_key,
            _ => rtdb_log::feed_key::at_birth(b"rtdb-abandoned-birth", db.0),
        };
        FeedKey::new(feed_bytes)
            .or_else(|| FeedKey::new(rtdb_log::feed_key::at_birth(b"rtdb-abandoned-birth", db.0)))
            .ok_or_else(fork_conflict)
    }

    /// Durably fences an abandoned birth that never created a Logkeeper head, by the create-only write of
    /// [`DatabaseLog::retire_unborn`]. If a head already occupies the slot (concurrent birth won), answers
    /// [`super::acts::AbandonedUnborn::Occupied`]; if an earlier discard or cleanup already fenced the slot unborn,
    /// answers [`super::acts::AbandonedUnborn::Retired`]. Unknown or transient failures propagate so no reference is
    /// ever released without durable proof.
    ///
    /// The head slot is one per storage domain (Logkeeper's `head_key` leaves the pool out), so the fence proves that no pool
    /// of the domain has a head for `db`, and none ever gets one.
    pub async fn retire_abandoned_unborn(&self, db: Db) -> Result<super::acts::AbandonedUnborn> {
        let log = self.log(db);
        match log.head().await {
            Ok(_) => return Ok(super::acts::AbandonedUnborn::Occupied),
            Err(Refusal::NotFound) => {}
            Err(refusal) if is_retired_unborn(&refusal) => return Ok(super::acts::AbandonedUnborn::Retired),
            Err(error) => return Err(log_error(error)),
        }
        let feed_key = self.abandoned_birth_feed_key(db).await?;
        let retirement = abandoned_birth_retirement(&log, db, feed_key);
        match log.retire_unborn(retirement).await {
            Ok(RetireUnbornOutcome::RetiredUnborn(_)) => Ok(super::acts::AbandonedUnborn::Retired),
            Ok(RetireUnbornOutcome::Occupied(_)) => Ok(super::acts::AbandonedUnborn::Occupied),
            Err(error) => reconcile_unborn_retirement(&log, error).await,
        }
    }

    fn observed_successor(
        head: Versioned<Head>, successor: Db, seals_at: Option<u64>,
    ) -> Result<super::acts::LossSuccessorStatus> {
        match head_end(&head).map_err(log_error)? {
            Some(HeadEnd::Lost { successor: Some(named) }) if named.db == successor.0 =>
                Ok(super::acts::LossSuccessorStatus::Accepted),
            _ if super::succession::loss_can_land(crate::decide::stage(&head.value), head.version.0, seals_at) =>
                Ok(super::acts::LossSuccessorStatus::SealPending),
            _ => Ok(super::acts::LossSuccessorStatus::Superseded),
        }
    }

    /// Classifies `lost`'s committed head relative to a candidate declared-loss `successor`, whose seal replaces the
    /// version `seals_at`.
    pub async fn loss_successor_status(
        &self, lost: Db, successor: Db, seals_at: Option<u64>,
    ) -> Result<super::acts::LossSuccessorStatus> {
        let log = self.log(lost);
        match log.head().await {
            Ok(head) => Self::observed_successor(head, successor, seals_at),
            Err(refusal) if pool_heads_step::predecessor_gone(matches!(&refusal, Refusal::NotFound), is_retired_unborn(&refusal)) =>
                Ok(super::acts::LossSuccessorStatus::Superseded),
            Err(error) => Err(log_error(error)),
        }
    }
}

/// Another decision may have fenced the slot since the initial head read.
async fn reconcile_unborn_retirement(log: &DatabaseLog, error: WriteError) -> Result<super::acts::AbandonedUnborn> {
    match log.unborn_receipt().await {
        Ok(Some(_)) => Ok(super::acts::AbandonedUnborn::Retired),
        Ok(None) | Err(_) => Err(rtdb_log::write_error(error)),
    }
}

fn restore_drop_detail(hidden: Option<[u8; 32]>, suspended: Option<u64>, writer_epoch: u64, fence: Option<Version>) -> String {
    // Nothing reads or suspends a head that a restore hides. So only a refusal tells the suspension that an order over it names.
    if hidden.is_none() {
        return String::new();
    }
    let fence_str = match fence { Some(fence) => fence.0.to_string(), None => "null".to_owned() };
    format!(
        ". While the restore hides the head, nobody can suspend it or read its suspension. The order names writer epoch {}, and the fence \
         in the statement is {}", drop_epoch_for(suspended, writer_epoch), fence_str,
    )
}

fn abandoned_birth_retirement(log: &DatabaseLog, db: Db, feed_key: FeedKey) -> RetireUnborn {
    use sha2::{Digest as _, Sha256};
    let hash = |label: &[u8]| -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(label);
        hasher.update(db.0.as_bytes());
        hasher.finalize().into()
    };
    RetireUnborn {
        child: log.db.clone(),
        feed_key,
        reservation: hash(b"rtdb/abandoned-birth-reservation"),
        decision: hash(b"rtdb/abandoned-birth-decision"),
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{DurablePoint, SealedCut};
    use rtdb_log::memory::named;

    use super::*;
    use rtdb_cell_registers::standing::{ParkedCut, SuspensionCut, SuspensionId};

    #[test]
    fn a_loss_that_keepers_did_not_answer_names_the_hint_bucket() {
        let db = Db(uuid::Uuid::from_u128(1));
        let lost = LogEnding::Lost {
            evidence: logkeeper_contract::LossEvidence { keepers: Vec::new(), statement: Bytes::new() }, durable: None, successor: None,
        };
        let sent = WriteError::unknown(UnknownCause::Keepers);
        assert_eq!(end_unsettled(db, &lost, &sent).message, crate::decide::loss_unanswered(db).message);
        let register = WriteError::unknown(UnknownCause::Register);
        assert_eq!(end_unsettled(db, &lost, &register).message, seal_unsettled(db).message);
    }

    fn suspended() -> Standing {
        let id = SuspensionId { database_id: uuid::Uuid::from_u128(1), writer_epoch: 4, retry_key: b"k".to_vec(), began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
        let cut = SuspensionCut { head_position: 9, cut_version: rtdb_value::coord::Version(9), head_version: 5, time_micros: None, frame_digest: None };
        Standing::default()
            .step(rtdb_cell_registers::standing::StandingEvent::BeginSuspend { identity: id.clone(), cut })
            .and_then(|suspending| suspending.step(rtdb_cell_registers::standing::StandingEvent::CompleteSuspend { identity: id, cut, fence_sealed: None }))
            .unwrap()
    }

    fn headed(value: Head, annex: HeadAnnex) -> Versioned<Head> {
        Versioned { version: HeadVersion(7), value, owner: log_address::group_id(&named("cell", "p1").pool), annex: annex.encode().unwrap() }
    }

    fn annexed(value: Head, standing: &Standing) -> Versioned<Head> {
        let mut annex = rtdb_log::head_annex::HeadAnnex::default();
        annex.control = Control::standing(standing.encode().unwrap());
        headed(value, annex)
    }

    fn cold(through: u64) -> Head {
        Head::Sealed { cut: SealedCut { through: Lsn(through), ..SealedCut::empty([1; 32]) }, proof: DurablePoint::Empty }
    }

    #[test]
    fn an_annex_edit_can_carry_only_the_suspension_selected_by_park() {
        use rtdb_cell_registers::standing::{Quarantine, Service, StandingEvent};

        let sealed = suspended();
        let Standing::Live { service: Service::Suspended { identity, fence, .. }, .. } = &sealed else {
            panic!("expected a sealed suspension");
        };
        let serving = Standing::default();
        let suspending = serving.step(StandingEvent::BeginSuspend { identity: identity.clone(), cut: *fence }).unwrap();
        for invalid in [&suspending, &sealed] {
            assert_eq!(serving.require_annex_preserves_suspension(invalid).unwrap_err().code, STANDING_STATE);
        }
        let ended = Standing::Ended(TerminalDecision::Dropped { end_position: fence.head_position });
        for invalid in [&serving, &suspending, &ended] {
            assert_eq!(sealed.require_annex_preserves_suspension(invalid).unwrap_err().code, STANDING_STATE, "no edit ends a suspension");
        }
        assert_eq!(serving.require_annex_preserves_suspension(&ended).unwrap_err().code, STANDING_STATE, "no edit ends a database");

        let amended = sealed.step(StandingEvent::RecordQuarantine(Quarantine {
            evidence_digest: [1; 32], verified_through: None,
        })).unwrap();
        sealed.require_annex_preserves_suspension(&amended).unwrap();

        let other_id = SuspensionId { retry_key: b"other".to_vec(), ..identity.clone() };
        let later_fence = SuspensionCut { head_version: fence.head_version + 1, ..*fence };
        for changed in [serving.suspend_at(other_id, *fence, None).unwrap(), serving.suspend_at(identity.clone(), later_fence, None).unwrap(),
            serving.suspend_at(identity.clone(), *fence, Some(rtdb_log::EvidenceDigest::stored([1; 32]))).unwrap()] {
            assert_eq!(sealed.require_annex_preserves_suspension(&changed).unwrap_err().code, STANDING_STATE);
        }
    }

    struct TestPools(Pool, PoolLog, PoolLog);

    #[async_trait::async_trait]
    impl PoolLogs for TestPools {
        async fn of(&self, pool: &Pool) -> Result<PoolLog> {
            Ok(if pool == &self.0 { self.1.clone() } else { self.2.clone() })
        }
    }

    /// Two pools over one cell's registers and keepers.
    struct TwoPools {
        cell: Cell,
        source: Pool,
        destination: Pool,
        source_log: PoolLog,
        destination_log: PoolLog,
        pools: Arc<TestPools>,
        records: rtdb_cell_registers::records::ControlRecords,
    }

    fn two_pools() -> TwoPools {
        use logkeeper::LogConfig;
        use logkeeper_contract::NodeId;
        use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
        use rtdb_log::keeper::{LogTier, Placement};

        let cell = Cell::new("cell");
        let cluster = log_address::cluster(&named("cell", "source").cell);
        let source = Pool::new("source");
        let destination = Pool::new("destination");
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(cluster.clone()).unwrap();
        let raw = Arc::new(logkeeper::MemoryRegisters::new());
        let keys = Arc::new(MemorySegmentKeys::new());
        keepers.read_keys(keys.copies());
        let open = |pool: &Pool, node: u8| {
            let scope = named("cell", pool.as_str());
            let port = keepers.port([node; 32], NodeId(node.into()), cluster.clone(), log_address::group_id(&scope.pool));
            let tier = LogTier::new(
                rtdb_log::keeper::KeeperBoundary::standard(port, Placement::Static(keepers.members())),
                raw.clone(), scope.cell.clone(), scope.pool.clone(), 1_000,
                LogConfig::new(std::time::Duration::from_secs(1)), keepers.identities(), keys.clone(),
                rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
            ).unwrap();
            PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
                .with_scoped_heads(tier.scoped_heads())
        };
        let source_log = open(&source, 1);
        let destination_log = open(&destination, 2);
        let pools = Arc::new(TestPools(source.clone(), source_log.clone(), destination_log.clone()));
        let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
        TwoPools { cell, source, destination, source_log, destination_log, pools, records }
    }

    #[tokio::test]
    async fn a_recorded_quarantine_cancels_only_the_unadopted_move() {
        use rtdb_cell_registers::records::{
            MoveAdmission, MoveAuthority, MoveReservation, NamedRecord, QuarantineEvidenceRecord,
            Relocation, RouteClaim, RouteGeneration,
        };
        use rtdb_cell_registers::standing::Quarantine;
        use uuid::Uuid;

        let TwoPools { cell, source, destination, source_log, destination_log, pools, records } = two_pools();
        let heads = PoolHeads::new(cell.clone(), source.clone(), source_log.clone(), pools, records.clone());

        for (database, already_adopted) in [(12, false), (13, true)] {
            let db = Db(Uuid::from_u128(database));
            let source_db = source_log.database(db.0);
            let destination_db = destination_log.database(db.0);
            source_db.create(Bytes::new()).await.unwrap();
            let before = source_db.observe_head().await.unwrap();
            let name = format!("orders-{database}");
            records.create_named(&cell, db, &NamedRecord::new(&name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
            records.bind_name(&cell, &source, &name, db, RouteClaim::Claim).await.unwrap();
            let order = Relocation::Balance(Uuid::from_u128(42));
            let MoveReservation::Selected(admission) = records.reserve_route_move(
                &cell, &source, &destination, db, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
            ).await.unwrap() else { panic!("expected an admitted route move") };
            let id = admission.destination();
            let fence = MoveFence {
                database: db, source: source.clone(), destination: destination.clone(), original_digest: None,
                authority: MoveAuthority::Route(admission),
                predecessor_head_version: before.head.version.0,
                cut: ParkedCut { head_version: before.head.version.0 + 1, head_position: 0, time_micros: None, frame_digest: None },
                standing: Standing::default(),
            };
            let encoded = fence.encode().unwrap();
            let fields: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(fields["predecessor"], before.head.version.0);
            assert!(fields.get("predecessor_head_version").is_none());
            let mut different = fence.clone();
            different.predecessor_head_version += 1;
            assert!(!different.same_selection(&fence));
            source_db.fence_parked_for_move(&before, id, encoded).await.unwrap();
            let fenced = source_db.observe_head().await.unwrap();
            let incident = QuarantineEvidenceRecord { database: db, genesis: vec![1], held: Some(vec![2]), sent: vec![3] };
            let mark = Quarantine { evidence_digest: incident.digest(), verified_through: None };
            assert_eq!(heads.record_quarantine(db, mark).await.unwrap_err().code, rtdb_cell_registers::errors::QUARANTINE_EVIDENCE);
            assert_eq!(source_db.observe_head().await.unwrap().head, fenced.head);
            let key = records.quarantine_evidence_key(&cell, db, &mark.evidence_digest).unwrap();
            records.quarantine_evidence().create(&key, &incident).await.unwrap();

            if already_adopted { destination_db.adopt_move_at(&fenced, id).await.unwrap(); }
            let selected = source_db.observe_head().await.unwrap();
            heads.record_quarantine(db, mark).await.unwrap();
            let quarantined = source_db.observe_head().await.unwrap();
            assert_eq!(quarantined.head.owner, selected.head.owner);
            assert_eq!(quarantined.head.version.0, selected.head.version.0 + 1);
            assert_eq!(quarantined.cut, selected.cut);
            if already_adopted {
                let (amended, phase) = MoveFence::open(&destination_db, &quarantined).await.unwrap().unwrap();
                assert!(phase == MoveStep::Adopted && amended.same_selection(&fence));
                assert_eq!(amended.original_digest, Some(fence.selected_digest(&fenced.head).unwrap()));
                assert!(amended.standing.is_quarantined());
            } else {
                assert!(source_db.move_control(&quarantined.head).await.unwrap().is_none());
                assert!(heads.read(db).await.unwrap().unwrap().standing.is_quarantined());
                assert!(matches!(destination_db.adopt_move_at(&fenced, id).await,
                    Err(WriteError::Definite(Refusal::HeadMoved { .. }))));
            }
        }
    }

    /// The source takes a fenced head back in one write, and the adoption that comes after it is refused. Over a head that the
    /// destination adopted first, the refusal fails and changes nothing. Unrun.
    #[tokio::test]
    async fn the_adoption_and_the_way_back_exclude_each_other() {
        use rtdb_cell_registers::records::{
            MoveAdmission, MoveAuthority, MoveReservation, NamedRecord, Relocation, RouteClaim, RouteGeneration,
        };

        let TwoPools { cell, source, destination, source_log, destination_log, pools, records } = two_pools();
        let heads = PoolHeads::new(cell.clone(), source.clone(), source_log.clone(), pools, records.clone());
        for (database, adopted_first) in [(15, false), (16, true)] {
            let db = Db(uuid::Uuid::from_u128(database));
            let (from, to) = (source_log.database(db.0), destination_log.database(db.0));
            from.create(Bytes::new()).await.unwrap();
            let before = from.observe_head().await.unwrap();
            let name = format!("orders-{database}");
            records.create_named(&cell, db, &NamedRecord::new(&name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
            records.bind_name(&cell, &source, &name, db, RouteClaim::Claim).await.unwrap();
            let order = Relocation::Balance(uuid::Uuid::from_u128(42));
            let MoveReservation::Selected(admission) = records.reserve_route_move(
                &cell, &source, &destination, db, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
            ).await.unwrap() else { panic!("expected an admitted route move") };
            let (id, authority) = (admission.destination(), MoveAuthority::Route(admission));
            let fence = MoveFence {
                database: db, source: source.clone(), destination: destination.clone(), original_digest: None,
                authority: authority.clone(), predecessor_head_version: before.head.version.0,
                cut: ParkedCut { head_version: before.head.version.0 + 1, head_position: 0, time_micros: None, frame_digest: None },
                standing: Standing::default(),
            };
            from.fence_parked_for_move(&before, id, fence.encode().unwrap()).await.unwrap();
            let fenced = from.observe_head().await.unwrap();
            if adopted_first {
                to.adopt_move_at(&fenced, id).await.unwrap();
                let adopted = to.observe_head().await.unwrap();
                assert!(heads.refuse_move(db, &destination, &authority).await.is_err());
                assert_eq!(to.observe_head().await.unwrap().head, adopted.head);
                continue;
            }
            heads.refuse_move(db, &destination, &authority).await.unwrap();
            let back = heads.read(db).await.unwrap().unwrap();
            assert_eq!((back.version(), &back.head.owner), (fenced.head.version.0 + 1, &fenced.head.owner));
            assert!(back.standing.retired_move(id) && !back.standing.is_quarantined());
            assert!(matches!(to.adopt_move_at(&fenced, id).await, Err(WriteError::Definite(Refusal::HeadMoved { .. }))));
            heads.refuse_move(db, &destination, &authority).await.unwrap();
            assert_eq!(heads.read(db).await.unwrap().unwrap().version(), back.version(), "a repeat writes nothing");
        }
    }

    /// The mark lands after the destination adopted the prepared fork. The attach still publishes the fork, which ends the
    /// Move and gives an operator a way to it, and the Drop then ends it.
    #[tokio::test]
    async fn a_fork_quarantined_after_its_adoption_attaches_and_is_dropped() {
        use rtdb_cell_registers::records::{ForkDisposition, ForkPublication, MoveAuthority, QuarantineEvidenceRecord};
        use rtdb_cell_registers::standing::{Quarantine, ReceiptKey, StandingEvent};

        let TwoPools { cell, source, destination, source_log, destination_log, pools, records } = two_pools();
        let db = Db(uuid::Uuid::from_u128(14));
        let (from, to) = (source_log.database(db.0), destination_log.database(db.0));
        from.create(Bytes::new()).await.unwrap();
        let before = from.observe_head().await.unwrap();
        let owner = ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "fork".into() };
        let claim = ForkDisposition::Claimed { binding: ForkPublication {
            name: None, owner: owner.clone(), placement: destination.clone(), birth_bytes: Vec::new(), export: None, ceilings: Default::default(),
            audience: rtdb_domain::tenant::TenantSelectors::for_local(
                "cell".to_owned().try_into().unwrap(), "owner", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None,
            ).unwrap(),
        } };
        records.put_fork_disposition(&source, db, None, &claim).await.unwrap();
        let claimed = records.fork_disposition(&source, db).await.unwrap().unwrap();
        assert_eq!(records.name_attach(&cell, &source, db, &claimed).await.unwrap(), rtdb_cell_registers::records::AttachName::Taken);
        records.reserve_birth_pool(&cell, &destination, db).await.unwrap();
        let fence = MoveFence {
            database: db, source: source.clone(), destination: destination.clone(), original_digest: None,
            authority: MoveAuthority::PreparedFork(owner), predecessor_head_version: before.head.version.0,
            cut: ParkedCut { head_version: before.head.version.0 + 1, head_position: 0, time_micros: None, frame_digest: None },
            standing: Standing::default(),
        };
        let id = fence.id().unwrap();
        from.fence_parked_for_move(&before, id, fence.encode().unwrap()).await.unwrap();
        to.adopt_move_at(&from.observe_head().await.unwrap(), id).await.unwrap();

        let incident = QuarantineEvidenceRecord { database: db, genesis: vec![1], held: Some(vec![2]), sent: vec![3] };
        let mark = Quarantine { evidence_digest: incident.digest(), verified_through: None };
        let key = records.quarantine_evidence_key(&cell, db, &mark.evidence_digest).unwrap();
        records.quarantine_evidence().create(&key, &incident).await.unwrap();
        let heads = PoolHeads::new(cell.clone(), destination.clone(), destination_log, pools, records.clone());
        heads.record_quarantine(db, mark).await.unwrap();

        assert!(heads.read_for_attach(db).await.unwrap().unwrap().standing.is_quarantined());
        records.publish_unnamed_route(&cell, &destination, db).await.unwrap();
        assert!(heads.read_for_attach(db).await.unwrap().unwrap().standing.is_quarantined(), "a repeated attach reads it too");
        let adopted = to.observe_head().await.unwrap();
        let (marked, _) = MoveFence::open(&to, &adopted).await.unwrap().unwrap();
        let next_head_version = adopted.head.version.0 + 1;
        let standing = marked.standing.step(StandingEvent::PoolMove { next_head_version }).unwrap();
        to.finish_move(&adopted, id, standing.encode().unwrap()).await.unwrap();

        let settled = heads.read(db).await.unwrap().unwrap();
        assert!(settled.standing.is_quarantined());
        let version = settled.version();
        let evidence = DropEvidence::Named {
            name: rtdb_cell_registers::name::DatabaseName::parse("fork").unwrap(), record: Disputed::drop_record(77),
            scope: DropScope::Quarantined { version, evidence_digest: mark.evidence_digest },
        };
        heads.drop_selected(db, version, evidence.clone(), unmarked()).await.unwrap();
        assert_eq!(heads.selected_drop(db, version + 1).await.unwrap(), evidence);
    }

    /// A register store that answers the next put of one armed key `Ambiguous` without applying it, and applies it
    /// just before the following put of that key: a delayed original that wins over its resend.
    struct DelayedPut {
        inner: logkeeper::MemoryRegisters,
        armed: std::sync::Mutex<Option<String>>,
        lose_after_apply: std::sync::Mutex<Option<String>>,
        held: std::sync::Mutex<Option<(String, Bytes, logkeeper::Condition)>>,
    }

    impl logkeeper::Objects for DelayedPut {
        fn get<'a>(
            &'a self, key: &'a str,
        ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<(Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
            logkeeper::Objects::get(&self.inner, key)
        }

        fn put_if<'a>(
            &'a self, key: &'a str, bytes: Bytes, condition: logkeeper::Condition,
        ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper::Tag, logkeeper::RegisterError>> {
            Box::pin(async move {
                if self.lose_after_apply.lock().unwrap().take_if(|armed| armed.as_str() == key).is_some() {
                    logkeeper::Objects::put_if(&self.inner, key, bytes, condition).await?;
                    return Err(logkeeper::RegisterError::Ambiguous);
                }
                if self.armed.lock().unwrap().take_if(|armed| armed.as_str() == key).is_some() {
                    *self.held.lock().unwrap() = Some((key.to_owned(), bytes, condition));
                    return Err(logkeeper::RegisterError::Ambiguous);
                }
                let delayed = self.held.lock().unwrap().take_if(|(held, ..)| held.as_str() == key);
                if let Some((_, original, over)) = delayed {
                    logkeeper::Objects::put_if(&self.inner, key, original, over).await?;
                }
                logkeeper::Objects::put_if(&self.inner, key, bytes, condition).await
            })
        }
    }

    /// The system's entropy, keeping every 32-byte draw. A segment's writer key is one of them, so a test can sign as
    /// its second holder.
    #[derive(Default)]
    struct RecordedDraws(std::sync::Mutex<Vec<[u8; 32]>>);

    impl logkeeper_effects::Entropy for RecordedDraws {
        fn fill_bytes(&self, dest: &mut [u8]) -> std::result::Result<(), logkeeper_effects::EntropyFailed> {
            rtdb_effects::system::effects().entropy().fill_bytes(dest)?;
            if let Ok(draw) = <[u8; 32]>::try_from(&*dest) { self.0.lock().unwrap().push(draw); }
            Ok(())
        }
    }

    /// One pool's three keepers and its registers, which several nodes open.
    struct World {
        scope: rtdb_domain::placement::Scope,
        keepers: logkeeper_testkit::MemoryKeepers,
        store: Arc<DelayedPut>,
        keys: Arc<logkeeper_testkit::MemorySegmentKeys>,
        draws: Arc<RecordedDraws>,
    }

    impl World {
        fn new() -> Self { Self::with_keepers(3) }

        /// `keepers` keepers in three zones. A new segment needs one in each zone, so with three of them no takeover
        /// succeeds while one is stopped.
        fn with_keepers(keepers: u128) -> Self {
            let scope = named("cell", "pool");
            let keepers = logkeeper_testkit::MemoryKeepers::new(keepers, 3, 1_000).in_cluster(log_address::cluster(&scope.cell)).unwrap();
            let keys = Arc::new(logkeeper_testkit::MemorySegmentKeys::new());
            keepers.read_keys(keys.copies());
            Self {
                keepers,
                scope,
                store: Arc::new(DelayedPut {
                    inner: logkeeper::MemoryRegisters::new(), armed: Default::default(), held: Default::default(),
                    lose_after_apply: Default::default(),
                }),
                keys,
                draws: Arc::default(),
            }
        }

        fn port(&self, node: u8) -> Arc<logkeeper_testkit::MemoryPort> {
            self.keepers.port(
                [node; 32], logkeeper_contract::NodeId(node.into()), log_address::cluster(&self.scope.cell),
                log_address::group_id(&self.scope.pool),
            )
        }

        /// The pool's log as `node` opens it.
        fn log(&self, node: u8) -> PoolLog {
            use rtdb_log::keeper::{KeeperBoundary, LogTier, Placement};

            let port = self.port(node);
            let mut ports = rtdb_log::keeper::node_ports(&rtdb_effects::system::effects());
            ports.entropy = self.draws.clone();
            let tier = LogTier::new(
                KeeperBoundary::standard(port, Placement::Static(self.keepers.members())),
                self.store.clone(), self.scope.cell.clone(), self.scope.pool.clone(), 1_000,
                logkeeper::LogConfig::new(std::time::Duration::from_secs(1)), self.keepers.identities(),
                self.keys.clone(), ports,
            ).unwrap();
            PoolLog::new(tier.log().unwrap(), self.keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, self.scope.clone())
                .with_scoped_heads(tier.scoped_heads())
        }

        /// The writer key of `segment`, as whoever stole it would hold it.
        fn writer_key(&self, segment: &SegmentRef) -> Arc<logkeeper_contract::Signer> {
            self.draws.0.lock().unwrap().iter().map(logkeeper_contract::Signer::from_seed)
                .find(|signer| signer.public_key() == segment.genesis.segment_key)
                .map(Arc::new).expect("the segment's writer key was drawn here")
        }
    }

    /// A born, parked database over a [`DelayedPut`] store, with its next head put armed.
    async fn delayed_end() -> (Arc<DelayedPut>, Db, DatabaseLog, HeadVersion, Arc<logkeeper_testkit::MemorySegmentKeys>) {
        let world = World::new();
        let db = Db(uuid::Uuid::from_u128(21));
        let log = world.log(1).database(db.0);
        let born = log.create(Bytes::new()).await.unwrap();
        *world.store.armed.lock().unwrap() = Some(logkeeper::head_key(&log.log_ref()));
        (world.store, db, log, born.version, world.keys)
    }

    #[tokio::test(start_paused = true)]
    async fn held_drop_reopens_the_winning_incident_and_waits_for_regional_settlement() {
        exercise_held_drop(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn held_drop_reopens_after_the_applied_cas_reply_is_lost() {
        exercise_held_drop(true).await;
    }

    struct Local(PoolLog);

    #[async_trait::async_trait]
    impl PoolLogs for Local {
        async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
    }

    fn frame(writer: &dyn logkeeper_contract::Writer, position: u64) -> logkeeper_contract::Record {
        use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening};
        use rtdb_log::segment_log::commitment::StoredFrame;
        use rtdb_value::timestamp::Timestamp;

        let header = FrameHeader::Continuing(ContinuingHeader {
            segment: writer.segment().id, idle_rounds: Vec::new(), time: ContinuingTime::Committed(Timestamp(position as i64)),
            coordinates: FrameCoordinates::aligned(0), digest: [3; 32], commitment: None,
        });
        let opening = FrameOpening { header, record_leaf: [7; 32] };
        let commit = opening.commitment().unwrap();
        let stored = StoredFrame { opening, ciphertext: b"record" }.encode().unwrap();
        logkeeper_contract::Record::new(stored, commit)
    }

    /// Commits one frame at each of positions 1 and 2, and answers the two batch seals.
    async fn commit_two_frames(writer: &dyn logkeeper_contract::Writer) -> Vec<Vec<u8>> {
        let mut seals = Vec::new();
        for position in 1..=2 {
            writer.send(Lsn(position), vec![frame(writer, position)]).unwrap().await.unwrap();
            let mut bytes = Vec::new();
            writer.committed_seal(Lsn(position)).unwrap().put(&mut bytes);
            seals.push(bytes);
        }
        seals
    }

    async fn exercise_held_drop(lose_after_apply: bool) {
        use logkeeper_contract::SegmentKeyRetirement;
        use rtdb_cell_registers::records::{DropOrigin, DropRecord, QuarantineEvidenceRecord};
        use rtdb_cell_registers::standing::Quarantine;
        use rtdb_log::ended::{EndWitness, LogEnded};

        let (store, db, log, cold, keys) = delayed_end().await;
        *store.armed.lock().unwrap() = None;
        let Sealed::Hot { writer, .. } = log.seal_hot_at(cold).await.unwrap() else { panic!() };
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        drop(writer);
        let cell = Cell::new("cell");
        let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
        let heads = PoolHeads::new(cell.clone(), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())), records.clone());
        let incident = QuarantineEvidenceRecord {
            database: db, genesis: segment.genesis.bytes(), held: Some(seals[1].clone()), sent: seals[0].clone(),
        };
        let evidence_digest = incident.digest();
        let key = records.quarantine_evidence_key(&cell, db, &evidence_digest).unwrap();
        records.quarantine_evidence().create(&key, &incident).await.unwrap().applied().unwrap();
        heads.record_quarantine(db, Quarantine { evidence_digest, verified_through: None }).await.unwrap();
        let version = heads.read(db).await.unwrap().unwrap().version();
        let evidence = DropEvidence::Named {
            name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(),
            record: DropRecord { admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: DropOrigin::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound },
            scope: DropScope::Quarantined { version, evidence_digest },
        };
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let fault = if lose_after_apply { &store.lose_after_apply } else { &store.armed };
        *fault.lock().unwrap() = Some(logkeeper::head_key(&log.log_ref()));
        heads.drop_selected(db, version, evidence.clone(), unmarked()).await.unwrap();
        assert!(fault.lock().unwrap().is_none());
        assert!(store.held.lock().unwrap().is_none());
        let head = log.head().await.unwrap();
        assert_eq!(head.version.0, version + 1);
        for _ in 0..2 {
            assert_eq!(heads.selected_drop(db, head.version.0).await.unwrap(), evidence);
        }
        let bytes = log.terminal_evidence(&head).await.unwrap();
        let (_, batch) = decode_drop_envelope(&log.db, &head, &bytes).unwrap();
        let mut replaced: PreparedTerminal = serde_json::from_slice(&bytes).unwrap();
        let PreparedTerminal::HeldDrop { sent, .. } = &mut replaced else { panic!() };
        *sent = seals[1].clone();
        assert!(decode_drop_envelope(&log.db, &head, &encode_terminal(&replaced).unwrap()).is_err());
        let batch = batch.unwrap();
        require_held_selection(&log.db, &head, &bytes, batch).unwrap();
        let mut substituted = head.clone();
        let Head::Ended { cause: EndCause::Closed { held, .. }, .. } = &mut substituted.value else { panic!() };
        assert_eq!(held.as_deref(), Some(&batch));
        *held = None;
        assert!(decode_drop_envelope(&log.db, &substituted, &bytes).is_err());
        let earlier = BatchSeal::decode(&seals[0]).unwrap();
        assert!(require_held_selection(&log.db, &head, &bytes, earlier).is_err());
        let ending = LogEnding::Drop { through: batch.last };
        let replay = seal_end(&log, db, HeadVersion(version), ending.clone(), batch.last, bytes.clone(), Some(batch)).await.unwrap();
        assert_eq!(replay.unwrap(), head);
        let other = encode_terminal(&replaced).unwrap();
        let moved = seal_end(&log, db, HeadVersion(version), ending, batch.last, other, Some(batch)).await.unwrap();
        assert!(matches!(moved, Err(Refusal::HeadMoved { .. })));
        let ended = LogEnded::checked(db.0, EndWitness::Drop(&head)).unwrap();
        let DropEvidence::Named { record, .. } = &evidence else { panic!() };
        let pool = Pool::new("pool");
        use crate::disposal::published_held_tail;
        assert_eq!(published_held_tail(&records, &pool, Some(record), ended, &log, &head, &batch).await.unwrap(), None);
        records.record_drop(&pool, db, record).await.unwrap();
        let other = DropRecord { unreadable_by_micros: 78, ..record.clone() };
        assert_eq!(published_held_tail(&records, &pool, Some(&other), ended, &log, &head, &batch).await.unwrap(), None);
        // One failed read leaves the last segment uncertified. It opens, so it is out of reach and not lost, also where nobody
        // else reads the family.
        use rtdb_log::unread::{Accounting, Asked, NoneDestroyed};
        let accounting = log.account_uncovered(ended, &[(1, ended.end().0)], Asked::LastSegment, None, &NoneDestroyed).await.unwrap();
        assert!(matches!(&accounting, Accounting::Whole(history) if history.last_segment_opens() && history.unreadable().is_empty()));
        let ended = published_held_tail(&records, &pool, Some(record), ended, &log, &head, &batch).await.unwrap().unwrap();
        assert_eq!(ended.certified_from(), Some(Lsn(1)));
        let rtdb_log::database_scope::TerminalSegments::Local { segments, ended: ended_log } = log.terminal_segments(
            &rtdb_log::database_scope::HistoryGivenUp::fixture(db.0, ended.end()),
            &rtdb_log::SettledChildren::of(db.0, &head, &[]).unwrap(),
        ).await.unwrap() else { panic!() };
        assert_eq!(segments[0].id(), segment.id);
        keys.set_observe_override(log_address::log_id(log.db.db), segment.id, Some(Ok(SegmentKeyRetirement::Unsettled)));
        let journal = rtdb_unit_store::memory::units();
        let ledger = rtdb_reclaim_ledger::collection::CollectionRecords::new(&journal);
        let receipt = ledger.journal_fixture(segments[0].keepers().unwrap()).await.unwrap();
        assert!(log.drop_terminal_segment(&ended_log, &segments[0], &receipt).await.is_err());
        assert_eq!(keys.deletes(), 1);
        keys.set_observe_override(log_address::log_id(log.db.db), segment.id, None);
        log.drop_terminal_segment(&ended_log, &segments[0], &receipt).await.unwrap();
        assert_eq!(keys.deletes(), 1);
        assert_eq!(heads.selected_drop(db, head.version.0).await.unwrap(), evidence);
    }

    /// The ledgers of a node that keeps no masking marks, which judges none of them.
    fn unmarked() -> LedgerReads<'static> {
        static STORE: std::sync::LazyLock<rtdb_unit_store::unit_store::UnitStore> = std::sync::LazyLock::new(rtdb_unit_store::memory::units);
        LedgerReads { store: &STORE, domain: "test", marks: None }
    }

    fn marks(registers: &rtdb_store::register::RegisterStore) -> rtdb_erase_ledger::erase_ledger::MaskingMarks {
        rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            registers.clone(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()),
        )
    }

    /// A lost entry leaves an Open head that nobody can suspend. The End needs an order that was issued after the last commit:
    /// over a segment that was written or rolled, no order of its epoch is known to be one.
    #[tokio::test(start_paused = true)]
    async fn a_drop_ends_a_hot_head_directly_once_no_writer_can_open_over_a_lost_erase_entry() {
        use rtdb_cell_registers::records::{DropBasis, DropCoverage, DropStatement};

        for (appended, resealed) in [(false, false), (false, true), (true, false), (true, true)] {
            let (store, db, log, cold, _) = delayed_end().await;
            *store.armed.lock().unwrap() = None;
            let Sealed::Hot { writer, .. } = log.seal_hot_at(cold).await.unwrap() else { panic!() };
            if appended { commit_two_frames(writer.as_ref()).await; }
            drop(writer);
            let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())),
                rtdb_cell_registers::registers::Registers::in_memory().control_records());
            let hot = heads.read(db).await.unwrap().unwrap();
            assert_eq!(hot.sealed_at, hot.writer_epoch, "a takeover starts its epoch");
            let order = |epoch, fence| {
                let mut record = Disputed::drop_record(77);
                record.origin.scope_epoch = Some(epoch);
                record.basis = DropBasis::ordered(DropStatement {
                    dropped: db, listed: db, restore: None, coverage: DropCoverage::Family { statement: [9; 32], fence_version: fence },
                }, db).unwrap();
                DropEvidence::Named {
                    name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
                }
            };
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;

            let registers = rtdb_store::register::RegisterStore::in_memory();
            let (units, marks) = (rtdb_unit_store::memory::units(), marks(&registers));
            let ledgers = LedgerReads { store: &units, domain: "test", marks: Some(&marks) };
            assert!(!heads.ends_from_hot(db, hot.version(), &order(hot.writer_epoch, None), ledgers).await.unwrap());
            let parkable = heads.drop_selected(db, hot.version(), order(hot.writer_epoch, None), ledgers).await.unwrap_err();
            assert_eq!(parkable.code, rtdb_writer::errors::WRITER_EPOCH_STALE, "a whole ledger leaves the head to a suspension");
            assert!(heads.rely_for_drop(db, hot.version(), &order(hot.writer_epoch, None), ledgers).await.is_err());

            crate::test_support::hosted_cell::lose_erase_entry(&registers, "test", db.0, 5).await;
            assert!(heads.ends_from_hot(db, hot.version(), &order(hot.writer_epoch, None), ledgers).await.unwrap());
            for (epoch, fence) in [(hot.writer_epoch + 1, None), (hot.writer_epoch, Some(rtdb_value::coord::Version(0)))] {
                let stale = heads.drop_selected(db, hot.version(), order(epoch, fence), ledgers).await.unwrap_err();
                assert_eq!(stale.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
                assert_eq!(stale.context["writer-epoch"], hot.writer_epoch);
            }
            let evidence = order(hot.writer_epoch, None);
            assert_eq!(heads.rely_for_drop(db, hot.version(), &evidence, ledgers).await.unwrap(), (hot.version(), hot.standing.clone()),
                "no suspension stands that the Drop could rely on");
            assert_eq!(heads.needs_empty_epoch(db, hot.version(), &evidence, ledgers).await.unwrap(), appended);
            if appended {
                let refused = heads.drop_selected(db, hot.version(), evidence.clone(), ledgers).await.unwrap_err();
                assert_eq!(refused.code, rtdb_writer::errors::WRITER_EPOCH_STALE, "the epoch holds a commit the order may precede");
                assert_eq!(log.head().await.unwrap().version.0, hot.version());
            }
            if !resealed {
                // Only a drop that nobody ordered read no holds. It ends only a database that nobody was told of.
                let (over, selected) = if appended {
                    let unordered = DropEvidence::Unbound { record: Disputed::drop_record(77) };
                    let published = heads.drop_selected(db, hot.version(), unordered.clone(), ledgers).await.unwrap_err();
                    assert_eq!(published.code, rtdb_log::errors::HEAD_MOVED);
                    let marked = log.compare_control_annex(hot.head.clone(), Standing::at_birth().encode().unwrap()).await.unwrap();
                    (marked.version.0, unordered)
                } else {
                    (hot.version(), evidence)
                };
                heads.drop_selected(db, over, selected.clone(), ledgers).await.unwrap();
                assert_eq!(heads.selected_drop(db, over + 1).await.unwrap(), selected);
                continue;
            }
            // The node sealed an empty segment and stopped before it answered, or a wake that read the ledger before the loss
            // sealed one and could not open.
            let Sealed::Hot { writer, .. } = log.seal_hot_decided(&hot.head).await.unwrap() else { panic!() };
            drop(writer);
            let moved = heads.drop_selected(db, hot.version(), evidence.clone(), ledgers).await.unwrap_err();
            assert_eq!(moved.code, rtdb_log::errors::HEAD_MOVED, "the End compares the head that was judged");
            let fresh = heads.read(db).await.unwrap().unwrap();
            assert_eq!((fresh.sealed_at, fresh.writer_epoch), (fresh.version(), fresh.version()));
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            assert!(!heads.needs_empty_epoch(db, fresh.version(), &evidence, ledgers).await.unwrap(), "a retry seals nothing more");
            let told = heads.drop_selected(db, fresh.version(), evidence, ledgers).await.unwrap_err();
            assert_eq!(told.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
            assert_eq!(told.context["writer-epoch"], fresh.writer_epoch);
            heads.drop_selected(db, fresh.version(), order(fresh.writer_epoch, None), ledgers).await.unwrap();
        }
    }

    /// Unrun. The only entry of the ledger stands under a mark at no position and does not decode, which a newer build could
    /// still read. Nobody can open the head or park it. The Drop is refused with the way out, and the order that takes it ends the head.
    #[tokio::test(start_paused = true)]
    async fn a_drop_ends_a_hot_head_over_an_unread_first_entry_only_with_the_statement() {
        let (store, db, log, cold, _) = delayed_end().await;
        *store.armed.lock().unwrap() = None;
        let registers = rtdb_store::register::RegisterStore::in_memory();
        let (units, marks) = (rtdb_unit_store::memory::writer(), marks(&registers));
        let ledgers = LedgerReads { store: &units, domain: "test", marks: Some(&marks) };
        rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::new(&registers).open_masking_mark("test", db).await.unwrap();
        let cold_head = log.head().await.unwrap();
        assert!(ledgers.refusal(db, &cold_head.value).await.unwrap().is_none());
        let entry = rtdb_blob::ObjectKey::new(format!("data/test/erase-ledger/{}/{:016x}", db.0.simple(), 5)).unwrap();
        rtdb_erase_ledger::erase_ledger::put_unit(&units, entry, Bytes::from_static(b"of a newer build")).await.unwrap();
        assert!(ledgers.lost_entry(db, &cold_head.value).await.unwrap().is_none(), "nothing is counted, so nothing is lost");
        assert!(ledgers.refusal(db, &cold_head.value).await.unwrap().is_some(), "no seat goes over the parked head");

        let Sealed::Hot { writer, .. } = log.seal_hot_at(cold).await.unwrap() else { panic!() };
        drop(writer);
        let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())),
            rtdb_cell_registers::registers::Registers::in_memory().control_records());
        let hot = heads.read(db).await.unwrap().unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let order = |abandoned| {
            let mut record = Disputed::drop_record(77);
            record.origin.scope_epoch = Some(hot.writer_epoch);
            record.counters = rtdb_cell_registers::records::DropCounters::ordered(abandoned);
            DropEvidence::Named {
                name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
            }
        };
        for refused in [
            heads.rely_for_drop(db, hot.version(), &order(false), ledgers).await.map(|_| ()).unwrap_err(),
            heads.ends_from_hot(db, hot.version(), &order(false), ledgers).await.map(|_| ()).unwrap_err(),
            heads.drop_selected(db, hot.version(), order(false), ledgers).await.map(|_| ()).unwrap_err(),
        ] {
            assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
            assert!(refused.message.is_some_and(|text| text.contains("owed_counters_abandoned")));
        }
        assert_eq!(log.head().await.unwrap().version.0, hot.version());
        assert!(heads.ends_from_hot(db, hot.version(), &order(true), ledgers).await.unwrap());
        heads.drop_selected(db, hot.version(), order(true), ledgers).await.unwrap();
        assert_eq!(heads.selected_drop(db, hot.version() + 1).await.unwrap(), order(true));
    }

    /// The writer that this node holds keeps a Drop from the end only while a later park can still work. A damaged entry has the
    /// code of its damage, and an outage has the same kind of place and ends nothing.
    #[tokio::test(start_paused = true)]
    async fn a_held_writer_is_given_up_over_a_damaged_first_entry_and_over_an_unread_one_only_with_the_statement() {
        use rtdb_blob::error::Error;

        let (store, db, log, cold, _) = delayed_end().await;
        *store.armed.lock().unwrap() = None;
        let registers = rtdb_store::register::RegisterStore::in_memory();
        let memory = rtdb_unit_store::memory::MemoryUnits::new();
        let probe = rtdb_blob::probe::Probe::new();
        let (units, marks) = (memory.reader(|leaf| probe.decorate(leaf)), marks(&registers));
        let ledgers = LedgerReads { store: &units, domain: "test", marks: Some(&marks) };
        rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::new(&registers).open_masking_mark("test", db).await.unwrap();
        let entry = rtdb_blob::ObjectKey::new(format!("data/test/erase-ledger/{}/{:016x}", db.0.simple(), 5)).unwrap();
        rtdb_erase_ledger::erase_ledger::put_unit(memory.writer(), entry.clone(), Bytes::from_static(b"entry")).await.unwrap();
        let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())),
            rtdb_cell_registers::registers::Registers::in_memory().control_records());
        let key = entry.to_string();
        for (error, ends) in [
            (Error::CorruptUnit { key: key.clone(), reason: "test".into() }, true),
            (Error::Remote { key: key.clone(), message: "no answer".into() }, false),
            (Error::KeyHomeDamaged { key: key.clone(), reason: "test".into() }, false),
        ] {
            for abandoned in [false, true] {
                let mut record = Disputed::drop_record(77);
                record.counters = rtdb_cell_registers::records::DropCounters::ordered(abandoned);
                let order = DropEvidence::Named {
                    name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
                };
                probe.fail_next_read(&key, error.clone());
                assert_eq!(heads.never_parks(db, cold.0, ledgers, &order).await.unwrap(), ends || abandoned, "{error:?}");
            }
        }
    }

    /// A committed restore hides the head, and no writer can finish it over a lost entry. The Drop ends the parked base under
    /// it, for an order that names the epoch of that base, or the frozen epoch of a suspension.
    #[tokio::test(start_paused = true)]
    async fn a_drop_ends_the_base_under_a_restore_that_nobody_can_finish_over_a_lost_erase_entry() {
        for suspended in [false, true] {
            let (store, db, log, _, _) = delayed_end().await;
            *store.armed.lock().unwrap() = None;
            if suspended {
                let cold = log.head().await.unwrap();
                let cut = SuspensionCut { head_position: 0, cut_version: rtdb_value::coord::Version(0), head_version: cold.version.0, time_micros: None, frame_digest: None };
                let standing = Standing::default().suspend_at(SuspensionId {
                    database_id: db.0, writer_epoch: 0, retry_key: b"k".to_vec(),
                    began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner"),
                }, cut, None).unwrap();
                log.compare_control_annex(cold, standing.encode().unwrap()).await.unwrap();
            }
            let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())),
                rtdb_cell_registers::registers::Registers::in_memory().control_records());
            let base = heads.read(db).await.unwrap().unwrap();
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let (units, marks) = (rtdb_unit_store::memory::units(), marks(&registers));
            let writer_units = rtdb_unit_store::memory::writer();
            let ledgers = LedgerReads { store: &units, domain: "test", marks: Some(&marks) };
            assert!(heads.under_lost_restore(db, ledgers, None, false, None).await.unwrap().is_none(), "no restore hides the head");

            let scoped = log.scoped_heads().unwrap();
            let (_, _, claim) = scoped.begin_restore(&log.db, base.head.version, [9; 32], base.writer_epoch).await.unwrap();
            let private = log.for_restore(&claim).unwrap();
            let Sealed::Hot { writer, .. } = private.seal(base.head.version, Next::Open { checkpoint: None, last_allowed: None })
                .await.unwrap() else { panic!() };
            let first = frame(writer.as_ref(), 1);
            writer.send(writer.segment().genesis.base, vec![first]).unwrap().await.unwrap();
            drop(writer);
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;

            use rtdb_cell_registers::records::{DropBasis, DropCoverage, DropStatement};
            let decided = |epoch, restore| {
                let mut record = Disputed::drop_record(77);
                record.origin.scope_epoch = Some(epoch);
                record.basis = DropBasis::ordered(DropStatement {
                    dropped: db, listed: db, restore, coverage: DropCoverage::TargetOnly,
                }, db).unwrap();
                DropEvidence::Named {
                    name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
                }
            };
            let order = |epoch| decided(epoch, Some([9; 32]));
            let epoch = if suspended { 0 } else { base.writer_epoch };
            assert!(heads.under_lost_restore(db, ledgers, None, false, None).await.unwrap().is_none(), "a whole ledger leaves the restore to a writer");
            let whole = heads.drop_under_restore(db, base.version(), order(epoch), ledgers, None, None).await.unwrap_err();
            assert_eq!(whole.code, rtdb_log::errors::HEAD_MOVED);
            // A damaged root or history ends the database with the statement alone. Without a damage the statement ends nothing.
            let damaged = Some(rtdb_blob::error::CORRUPT_UNIT.name);
            assert!(heads.under_lost_restore(db, ledgers, None, true, None).await.unwrap().is_none(), "somebody may still finish it");
            let refused = heads.under_lost_restore(db, ledgers, None, false, damaged).await.map(|_| ()).unwrap_err();
            assert!(refused.message.is_some_and(|text| text.contains("owed_counters_abandoned")));
            assert_eq!(heads.under_lost_restore(db, ledgers, None, true, damaged).await.unwrap().unwrap().2,
                Unfinishable::DamagedBase { retry: [9; 32], code: rtdb_blob::error::CORRUPT_UNIT.name.to_owned() });

            // An entry that a later read may still give ends nothing without the statement.
            let entry = rtdb_blob::ObjectKey::new(format!("data/test/erase-ledger/{}/{:016x}", db.0.simple(), 5)).unwrap();
            rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::new(&registers).open_masking_mark("test", db).await.unwrap();
            rtdb_erase_ledger::erase_ledger::put_unit(&writer_units, entry, Bytes::from_static(b"of a newer build")).await.unwrap();
            let unread = LedgerReads { store: &writer_units, ..ledgers };
            let refused = heads.under_lost_restore(db, unread, None, false, None).await.map(|_| ()).unwrap_err();
            assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
            assert!(refused.message.is_some_and(|text| text.contains("owed_counters_abandoned")));
            heads.drop_under_restore(db, base.version(), order(epoch), unread, None, None).await.map(|_| ()).unwrap_err();
            assert_eq!(heads.under_lost_restore(db, unread, None, true, None).await.unwrap().unwrap().2, Unfinishable::UnreadEraseEntry);

            crate::test_support::hosted_cell::lose_erase_entry(&registers, "test", db.0, 5).await;
            let (_, found, why) = heads.under_lost_restore(db, ledgers, None, false, None).await.unwrap().unwrap();
            assert_eq!(why, Unfinishable::LostEraseEntry);
            assert_eq!((found.version(), found.head.value.recorded(), &found.standing), (base.version(), Lsn(0), &base.standing));
            let stale = heads.drop_under_restore(db, base.version(), order(epoch + 7), ledgers, None, None).await.unwrap_err();
            assert_eq!(stale.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
            assert_eq!(stale.context["writer-epoch"], epoch);
            assert!(stale.message.is_some_and(|text| text.contains(&format!("names writer epoch {epoch}, and the fence"))),
                "nothing else tells the suspension under a restore");

            // A decision over the base alone is not enough: a hold that was lifted above the restore's cut stands again after it.
            for named in [None, Some([8; 32])] {
                let unnamed = heads.drop_under_restore(db, base.version(), decided(epoch, named), ledgers, None, None).await.unwrap_err();
                assert_eq!(unnamed.code, rtdb_cell_registers::errors::DROP_RESTORE);
                assert_eq!(unnamed.remedy(), Some(rtdb_value::error::Remedy::HoldsOverRestore { restore: Some([9; 32]) }));
            }
            assert!(heads.under_lost_restore(db, ledgers, None, false, None).await.unwrap().is_some(), "a refused order changes nothing");
            // The same base with no restore over it: the restore was shown or given up, and the decision is void.
            let void = heads.judge_drop(db, base.version(), &base, Some(Unparkable::LostEntry), &order(epoch), None).unwrap_err();
            assert_eq!(void.remedy(), Some(rtdb_value::error::Remedy::HoldsOverRestore { restore: None }));

            heads.drop_under_restore(db, base.version(), order(epoch), ledgers, None, None).await.unwrap();
            let ended = log.head().await.unwrap();
            assert_eq!((ended.version.0, ended.value.recorded()), (base.version() + 1, Lsn(0)), "the restore's record is above the end");
            assert_eq!(heads.selected_drop(db, ended.version.0).await.unwrap(), order(epoch));
            let bytes = log.terminal_evidence(&ended).await.unwrap();
            assert!(ended_over_restore(&bytes));
        }
    }

    /// The register reads the order in the record that this crate writes, and by types of its own.
    #[test]
    fn the_register_reads_the_order_of_every_drop_that_is_written_here() {
        use rtdb_cell_registers::records::{DropBasis, DropRecord, DropCoverage, DropStatement};
        use rtdb_log::end_order::stated_order;
        use rtdb_domain::end_order::EndOrder;

        let db = Db(uuid::Uuid::from_u128(1));
        let evidence = |restore, coverage, scope| DropEvidence::Named {
            name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(),
            record: DropRecord {
                basis: DropBasis::Ordered(DropStatement { dropped: db, listed: db, restore, coverage }), ..Disputed::drop_record(77)
            },
            scope,
        };
        let forms = |evidence: DropEvidence| [
            PreparedTerminal::Drop { predecessor: 4, database: db, cut: 3, over_restore: None, evidence: evidence.clone() },
            PreparedTerminal::HeldDrop { predecessor: 4, held: vec![1], sent: vec![2], evidence: evidence.clone() },
            PreparedTerminal::HotDrop { predecessor: 4, database: db, cut: 3, held: None, incident: None, evidence },
        ].map(|record| stated_order(&encode_terminal(&record).unwrap()).unwrap());
        let family = DropCoverage::Family { statement: [5; 32], fence_version: None };
        let quarantined = DropScope::Quarantined { version: 3, evidence_digest: [6; 32] };

        let order = EndOrder::on_statement(&[5; 32], Some(&[4; 32]), Some(&[6; 32]));
        assert_eq!(forms(evidence(Some([4; 32]), family, quarantined)), [Some(order); 3]);
        let unread = forms(evidence(None, DropCoverage::TargetOnly, DropScope::Ordinary));
        assert!(unread[0].is_some_and(|order| unread == [Some(order); 3]));
        let ended = forms(evidence(None, DropCoverage::EndedBranch { parent: db }, DropScope::Ordinary));
        assert!(ended[0].is_some() && ended != unread);
        assert_eq!(forms(DropEvidence::Unbound { record: Disputed::drop_record(77) }), [None; 3]);
    }

    /// A keeper's id is a random 128-bit number. The record of a Drop and of a declared loss must be read back with one.
    #[test]
    fn a_terminal_record_keeps_keeper_ids_of_128_bits() {
        let evidence = || crate::decide::LossEvidence {
            keepers: vec![u128::MAX, 1], replaced: vec![u128::MAX - 1], terminated: vec!["i-1".into()], statement: "gone".into(), confirmed: true,
        };
        let why = Unfinishable::LostStamp { evidence: evidence() };
        let bytes = encode_terminal(&PreparedTerminal::Drop {
            predecessor: 4, database: Db(uuid::Uuid::from_u128(1)), cut: 3, over_restore: Some(why.clone()),
            evidence: DropEvidence::Unbound { record: Disputed::drop_record(77) },
        }).unwrap();
        assert!(matches!(
            serde_json::from_slice(&bytes), Ok(PreparedTerminal::Drop { over_restore: Some(kept), .. }) if kept == why
        ));

        let name = || rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap();
        let order = crate::lifecycle::acts::LossOrder {
            name: name(), successor_name: name(), successor: Db(uuid::Uuid::from_u128(2)),
            window: std::time::Duration::from_secs(1), custody_edep: None, evidence: evidence(),
            stated: rtdb_cell_registers::records::LossStated {
                stated_by: "operator.c1.alice".into(), stated_at_millis: 1_000,
            },
            born: crate::lifecycle::acts::Born { version: 1, lsn: 0, writer_epoch: 1, birth_bytes: Vec::new(), loss_cut: None },
        };
        let segment: rtdb_log::lost_end::LostSegment = serde_json::from_str("[1]").unwrap();
        let survivor = rtdb_log::lost_end::Survivor::of(&rtdb_log::RootBasis::Empty).unwrap();
        let bytes = encode_terminal(&PreparedTerminal::Loss {
            predecessor: 4, database: Db(uuid::Uuid::from_u128(1)),
            cut: ParkedCut { head_position: 3, head_version: 4, time_micros: None, frame_digest: None },
            order: Box::new(order.clone()), segment, start_version: Version(100), survivor, given_up: None,
        }).unwrap();
        assert!(matches!(serde_json::from_slice(&bytes), Ok(PreparedTerminal::Loss { order: kept, .. }) if *kept == order));
    }

    /// The two other restores that nobody can finish: one whose receipt is proven unreadable, and a stamp with a receipt whose
    /// segment lost its keepers. A receipt that the store does not give proves nothing.
    #[tokio::test(start_paused = true)]
    async fn a_drop_ends_the_base_under_a_restore_with_an_unreadable_receipt_or_a_stamp_without_keepers() {
        use rtdb_unit_store::{memory::{WRITER_LINEAGE, units_of}, publication::UploadTag};
        use rtdb_value::coord::WriterEpoch;
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Case { Whole, Damaged, KeyDestroyed, AbsentAfterPark, Stamp }

        const RETRY: [u8; 32] = [9; 32];
        for case in [Case::Whole, Case::Damaged, Case::KeyDestroyed, Case::AbsentAfterPark, Case::Stamp] {
            let world = World::new();
            let db = Db(uuid::Uuid::from_u128(22));
            let log = world.log(1).database(db.0);
            log.create(Bytes::new()).await.unwrap();
            let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())),
                rtdb_cell_registers::registers::Registers::in_memory().control_records());
            let base = heads.read(db).await.unwrap().unwrap();
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let marks = marks(&registers);
            let leaf = rtdb_blob::memory::MemoryBlobStore::new("receipts");
            let units = units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
            let ledgers = LedgerReads { store: &units, domain: "test", marks: Some(&marks) };

            let scoped = log.scoped_heads().unwrap();
            let (_, _, claim) = scoped.begin_restore(&log.db, base.head.version, RETRY, base.writer_epoch).await.unwrap();
            let private = log.for_restore(&claim).unwrap();
            let Sealed::Hot { head, writer } = private.seal(base.head.version, Next::Open { checkpoint: None, last_allowed: None })
                .await.unwrap() else { panic!() };
            let segment = writer.segment().clone();
            let at = segment.genesis.base;
            let record = frame(writer.as_ref(), 1);
            writer.send(at, vec![record]).unwrap().await.unwrap();
            drop(writer);
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            assert!(heads.under_lost_restore(db, ledgers, None, false, None).await.unwrap().is_none(), "{case:?}: no receipt is stored yet");

            let (keys, publisher) = units.clone().confined_to(WRITER_LINEAGE)
                .publication(UploadTag::writer(Arc::new(units.clone()), db.0, WriterEpoch::GENESIS));
            let stamp = rtdb_writer::RecordedHeadRestore::stored_for_test(db.0, RETRY, at.0).unwrap();
            let receipt = match case {
                Case::Whole | Case::KeyDestroyed | Case::Stamp => Some(stamp),
                Case::Damaged => Some(stamp.slice(..stamp.len() - 1)),
                Case::AbsentAfterPark => None,
            };
            if let Some(receipt) = receipt {
                rtdb_reclaim_ledger::receipt_seals::record_restore(&publisher, "test", db.0, &RETRY, receipt).await.unwrap();
                keys.publish().await.unwrap();
                let other = units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
                let blind = LedgerReads { store: &other, ..ledgers };
                let unread = heads.under_lost_restore(db, blind, None, false, None).await.map(|_| ()).unwrap_err();
                assert!(unread.message.is_some_and(|text| text.contains("owed_counters_abandoned")));
                assert_eq!(heads.under_lost_restore(db, blind, None, true, None).await.unwrap().unwrap().2,
                    Unfinishable::UnreadReceipt { retry: RETRY }, "{case:?}: the statement is the way out");
            }
            if case == Case::KeyDestroyed {
                let key = rtdb_blob::key::ObjectKey::new(format!("{}/restores/{}",
                    rtdb_reclaim_ledger::receipt_seals::prefix("test", db.0).unwrap(), rtdb_reclaim_ledger::collection::hex(&RETRY))).unwrap();
                units.puncture_object(&key, units.seal_of(&key).await.unwrap()).await.unwrap();
            }
            if case == Case::AbsentAfterPark {
                let fence = private.fence_restore(&segment).await.unwrap();
                let previous = Lsn(at.0 - 1);
                let (end, seal) = private.restored_end(&segment, previous, at, fence.recovered().1).await.unwrap().unwrap();
                let kept = private.keep_end(&segment, end, seal, fence.certificate().clone()).unwrap();
                let root = rtdb_log::ParkedRoot::assumed(Bytes::from_static(b"restored"), at, end.chain(), at);
                let cut = rtdb_log::scoped_head::RecordedCut::parked(None, [3; 32]);
                private.seal_parked_rewind(head.version, root, cut, None, None, &kept).await.unwrap();
            }
            use rtdb_cell_registers::records::{DropBasis, DropCoverage, DropStatement};
            let decided = |epoch, restore| {
                let mut record = Disputed::drop_record(77);
                record.origin.scope_epoch = Some(epoch);
                record.basis = DropBasis::ordered(DropStatement {
                    dropped: db, listed: db, restore, coverage: DropCoverage::TargetOnly,
                }, db).unwrap();
                DropEvidence::Named {
                    name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
                }
            };
            let order = |epoch| decided(epoch, Some(RETRY));
            let evidence = |keepers: Vec<u128>| crate::decide::LossEvidence {
                keepers, replaced: Vec::new(), terminated: vec!["i-1".into()], statement: "terminated by the operator".into(), confirmed: true,
            };
            let members: Vec<u128> = segment.genesis.members.iter().map(|member| member.keeper.0).collect();
            let (lost, why) = match case {
                Case::Whole => {
                    let answers = heads.under_lost_restore(db, ledgers, Some(&evidence(members)), false, None).await.map(|_| ()).unwrap_err();
                    assert_eq!(answers.code, rtdb_cell_registers::errors::LOSS_REFUTED, "its keepers can finish the stamp");
                    assert!(heads.under_lost_restore(db, ledgers, None, false, None).await.unwrap().is_none());
                    continue;
                }
                Case::Damaged | Case::KeyDestroyed | Case::AbsentAfterPark => (None, Unfinishable::UnreadableReceipt { retry: RETRY }),
                Case::Stamp => {
                    for member in &segment.genesis.members { world.keepers.stop(member.keeper); }
                    assert!(heads.under_lost_restore(db, ledgers, None, false, None).await.unwrap().is_none(), "silence is no evidence");
                    let other = heads.under_lost_restore(db, ledgers, Some(&evidence(vec![u128::MAX])), false, None).await.map(|_| ()).unwrap_err();
                    assert_eq!(other.code, rtdb_cell_registers::errors::LOSS_EVIDENCE);
                    let lost = evidence(members);
                    (Some(lost.clone()), Unfinishable::LostStamp { evidence: lost })
                }
            };
            let lost = lost.as_ref();
            assert_eq!(heads.under_lost_restore(db, ledgers, lost, false, None).await.unwrap().unwrap().2, why, "{case:?}");
            let stale = heads.drop_under_restore(db, base.version(), order(base.writer_epoch + 7), ledgers, lost, None).await.unwrap_err();
            assert_eq!(stale.code, rtdb_writer::errors::WRITER_EPOCH_STALE, "{case:?}");
            let moved = heads.drop_under_restore(db, base.version() + 1, order(base.writer_epoch), ledgers, lost, None).await.unwrap_err();
            assert_eq!(moved.code, rtdb_log::errors::HEAD_MOVED, "{case:?}");

            heads.drop_under_restore(db, base.version(), order(base.writer_epoch), ledgers, lost, None).await.unwrap();
            let ended = log.head().await.unwrap();
            assert_eq!((ended.version.0, ended.value.recorded()), (base.version() + 1, Lsn(0)), "{case:?}");
            let bytes = log.terminal_evidence(&ended).await.unwrap();
            assert!(matches!(
                serde_json::from_slice(&bytes), Ok(PreparedTerminal::Drop { over_restore: Some(kept), .. }) if kept == why
            ), "{case:?}: the End keeps why");
        }
    }

    /// An erase wake seats a writer under a suspension, and the ledger can lose an entry then. The suspension admitted no other
    /// commit, so the epoch and the fence that it froze stay the ones an order names.
    #[tokio::test(start_paused = true)]
    async fn a_lost_erase_entry_leaves_the_order_to_the_suspension_that_stands() {
        let (store, db, log, cold, _) = delayed_end().await;
        *store.armed.lock().unwrap() = None;
        let cut = SuspensionCut { head_position: 0, cut_version: rtdb_value::coord::Version(0), head_version: cold.0, time_micros: None, frame_digest: None };
        let suspended = Standing::default()
            .suspend_at(SuspensionId { database_id: db.0, writer_epoch: 0, retry_key: b"k".to_vec(), began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") }, cut, None).unwrap();
        log.compare_control_annex(log.head().await.unwrap(), suspended.encode().unwrap()).await.unwrap();
        let parked = log.head().await.unwrap();
        let Sealed::Hot { writer, .. } = log.seal_hot_decided(&parked).await.unwrap() else { panic!() };
        drop(writer);
        let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())),
            rtdb_cell_registers::registers::Registers::in_memory().control_records());
        let hot = heads.read(db).await.unwrap().unwrap();
        assert_ne!(hot.writer_epoch, 0);
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let registers = rtdb_store::register::RegisterStore::in_memory();
        let (units, marks) = (rtdb_unit_store::memory::units(), marks(&registers));
        let ledgers = LedgerReads { store: &units, domain: "test", marks: Some(&marks) };
        crate::test_support::hosted_cell::lose_erase_entry(&registers, "test", db.0, 5).await;
        let order = |epoch| {
            let mut record = Disputed::drop_record(77);
            record.origin.scope_epoch = Some(epoch);
            DropEvidence::Named {
                name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
            }
        };
        let unfrozen = heads.drop_selected(db, hot.version(), order(hot.writer_epoch), ledgers).await.unwrap_err();
        assert_eq!(unfrozen.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
        assert_eq!(unfrozen.context["writer-epoch"], 0);
        let (marked, _) = heads.rely_for_drop(db, hot.version(), &order(0), ledgers).await.unwrap();
        assert_eq!(marked, hot.version() + 1);
        assert!(!heads.needs_empty_epoch(db, marked, &order(0), ledgers).await.unwrap());
        heads.drop_selected(db, marked, order(0), ledgers).await.unwrap();
    }

    /// Rewrites `log`'s stored head at `version`, as if that many head writes had preceded it.
    async fn advance_head(store: &DelayedPut, log: &DatabaseLog, version: HeadVersion) {
        let key = logkeeper::head_key(&log.log_ref());
        let (stored, tag) = logkeeper::Objects::get(store, &key).await.unwrap().unwrap();
        let mut record = rtdb_log::scoped_head::decode_head_record(&stored).unwrap();
        let mut advanced = stored.strip_suffix(record.bytes().as_slice()).unwrap().to_vec();
        record.version = version;
        advanced.extend_from_slice(&record.bytes());
        logkeeper::Objects::put_if(store, &key, advanced.into(), logkeeper::Condition::Matches(tag)).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_drop_ends_a_hot_head_directly_once_only_its_terminal_reserve_is_left() {
        use rtdb_cell_registers::records::{DropOrigin, DropRecord};
        use rtdb_log::ended::{EndWitness, LogEnded};

        for appended in [false, true] {
            let (store, db, log, cold, _) = delayed_end().await;
            *store.armed.lock().unwrap() = None;
            let Sealed::Hot { writer, .. } = log.seal_hot_at(cold).await.unwrap() else { panic!() };
            let seals = if appended { commit_two_frames(writer.as_ref()).await } else { Vec::new() };
            drop(writer);
            let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
            let pool = Pool::new("pool");
            let heads = PoolHeads::new(Cell::new("cell"), pool.clone(), log.pool(), Arc::new(Local(log.pool())), records.clone());
            let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: DropOrigin::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
            let evidence = DropEvidence::Named {
                name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(),
                record: record.clone(), scope: DropScope::Ordinary,
            };
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;

            let rollable = HeadVersion(u64::MAX - 3);
            advance_head(&store, &log, rollable).await;
            assert!(!heads.ends_from_hot(db, rollable.0, &evidence, unmarked()).await.unwrap());
            let refused = heads.drop_selected(db, rollable.0, evidence.clone(), unmarked()).await.unwrap_err();
            assert_eq!(refused.code, rtdb_attachment::errors::DATABASE_NOT_HELD);

            let last = HeadVersion(u64::MAX - 2);
            advance_head(&store, &log, last).await;
            assert!(heads.ends_from_hot(db, last.0, &evidence, unmarked()).await.unwrap());
            let roll = log.seal(last, Next::Open { checkpoint: None, last_allowed: None }).await;
            assert!(matches!(roll, Err(WriteError::Definite(Refusal::Exhausted))));
            heads.drop_selected(db, last.0, evidence.clone(), unmarked()).await.unwrap();

            let head = log.head().await.unwrap();
            assert_eq!(head.version, HeadVersion(u64::MAX - 1));
            assert_eq!(heads.selected_drop(db, head.version.0).await.unwrap(), evidence);
            let bytes = log.terminal_evidence(&head).await.unwrap();
            let (_, batch) = decode_drop_envelope(&log.db, &head, &bytes).unwrap();
            assert_eq!(batch, seals.last().map(|seal| BatchSeal::decode(seal).unwrap()));

            let mut replaced: PreparedTerminal = serde_json::from_slice(&bytes).unwrap();
            let PreparedTerminal::HotDrop { held, .. } = &mut replaced else { panic!() };
            *held = if appended { None } else { Some(vec![1]) };
            assert!(decode_drop_envelope(&log.db, &head, &encode_terminal(&replaced).unwrap()).is_err());

            let Some(batch) = batch else { continue };
            let ended = LogEnded::checked(db.0, EndWitness::Drop(&head)).unwrap();
            records.record_drop(&pool, db, &record).await.unwrap();
            let ended = crate::disposal::published_held_tail(&records, &pool, Some(&record), ended, &log, &head, &batch)
                .await.unwrap().unwrap();
            assert_eq!(ended.certified_from(), Some(Lsn(1)));
        }
    }

    /// A database quarantined by an incident that records no held batch, as `node` 1 sees it.
    struct Disputed {
        world: World,
        db: Db,
        log: DatabaseLog,
        records: rtdb_cell_registers::records::ControlRecords,
        segment: SegmentRef,
        incident: rtdb_cell_registers::records::QuarantineEvidenceRecord,
        version: u64,
    }

    /// A database with a hot segment and its writer.
    async fn hot() -> (World, Db, DatabaseLog, Box<dyn logkeeper_contract::Writer>) { hot_in(World::new()).await }

    async fn hot_in(world: World) -> (World, Db, DatabaseLog, Box<dyn logkeeper_contract::Writer>) {
        hot_born(world, &Standing::default()).await
    }

    async fn hot_born(world: World, standing: &Standing) -> (World, Db, DatabaseLog, Box<dyn logkeeper_contract::Writer>) {
        let db = Db(uuid::Uuid::from_u128(21));
        let log = world.log(1).database(db.0);
        let annex = rtdb_log::scoped_head::BirthAnnex { standing: standing.encode().unwrap(), ..Default::default() };
        let born = log.create_with_deadlines(Bytes::new(), annex).await.unwrap();
        let Sealed::Hot { writer, .. } = log.seal_hot_at(born.version).await.unwrap() else { panic!() };
        (world, db, log, writer)
    }

    impl Disputed {
        async fn record(world: World, db: Db, log: DatabaseLog, segment: SegmentRef, sent: Vec<u8>) -> Self {
            Self::report(world, db, log, segment, None, sent).await
        }

        async fn report(
            world: World, db: Db, log: DatabaseLog, segment: SegmentRef, held: Option<Vec<u8>>, sent: Vec<u8>,
        ) -> Self {
            let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
            let incident = rtdb_cell_registers::records::QuarantineEvidenceRecord {
                database: db, genesis: segment.genesis.bytes(), held, sent,
            };
            let evidence_digest = incident.digest();
            let key = records.quarantine_evidence_key(&Cell::new("cell"), db, &evidence_digest).unwrap();
            records.quarantine_evidence().create(&key, &incident).await.unwrap().applied().unwrap();
            let mut disputed = Self { world, db, log, records, segment, incident, version: 0 };
            let heads = disputed.heads(1);
            heads.record_quarantine(db, rtdb_cell_registers::standing::Quarantine { evidence_digest, verified_through: None })
                .await.unwrap();
            disputed.version = heads.read(db).await.unwrap().unwrap().version();
            disputed
        }

        fn heads(&self, node: u8) -> PoolHeads {
            let log = self.world.log(node);
            PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.clone(), Arc::new(Local(log)), self.records.clone())
        }

        fn drop_record(unreadable_by_micros: i64) -> rtdb_cell_registers::records::DropRecord {
            rtdb_cell_registers::records::DropRecord { admitted_at_micros: None, unreadable_by_micros, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound }
        }

        fn evidence(&self, record: rtdb_cell_registers::records::DropRecord) -> DropEvidence {
            DropEvidence::Named {
                name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record,
                scope: DropScope::Quarantined { version: self.version, evidence_digest: self.incident.digest() },
            }
        }

        /// Longer than the keepers wait for a silent writer.
        async fn silence() { tokio::time::sleep(std::time::Duration::from_secs(3)).await; }

        async fn head_version(&self) -> u64 { self.log.head().await.unwrap().version.0 }

        /// The committed End, its stored envelope and the final batch it names.
        async fn selected(&self) -> (Versioned<Head>, Bytes, Option<BatchSeal>) {
            let head = self.log.head().await.unwrap();
            assert_eq!(head.version.0, self.version + 1);
            let bytes = self.log.terminal_evidence(&head).await.unwrap();
            let (_, batch) = decode_drop_envelope(&self.log.db, &head, &bytes).unwrap();
            (head, bytes, batch)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_drop_without_a_held_batch_ends_at_the_fenced_tail_and_binds_its_incident() {
        use rtdb_log::ended::{EndWitness, LogEnded};

        for reply in ["arrives", "is lost after the End applied", "is lost before a delayed End applied"] {
            let (world, db, log, writer) = hot().await;
            let segment = writer.segment().clone();
            let seals = commit_two_frames(writer.as_ref()).await;
            drop(writer);
            let disputed = Disputed::record(world, db, log, segment, seals[0].clone()).await;
            let record = Disputed::drop_record(77);
            let evidence = disputed.evidence(record.clone());
            Disputed::silence().await;
            let key = Some(logkeeper::head_key(&disputed.log.log_ref()));
            match reply {
                "arrives" => {}
                "is lost after the End applied" => *disputed.world.store.lose_after_apply.lock().unwrap() = key,
                _ => *disputed.world.store.armed.lock().unwrap() = key,
            }
            let heads = disputed.heads(1);
            heads.drop_selected(db, disputed.version, evidence.clone(), unmarked()).await.unwrap();
            assert!(disputed.world.store.held.lock().unwrap().is_none(), "the reply {reply}");

            let (head, bytes, batch) = disputed.selected().await;
            assert_eq!(heads.selected_drop(db, head.version.0).await.unwrap(), evidence);
            assert!(matches!(&head.value, Head::Ended { cut, .. } if !Checkpoint::names_root(&cut.opaque_root_digest)), "no root is built from the disputed history");
            let batch = batch.unwrap();
            assert!(batch.reseals(&BatchSeal::decode(&seals[1]).unwrap()));

            for tamper in ["sent", "no incident", "held", "digest", "version"] {
                let mut replaced: PreparedTerminal = serde_json::from_slice(&bytes).unwrap();
                let PreparedTerminal::HotDrop { incident, held, evidence, .. } = &mut replaced else { panic!() };
                let DropEvidence::Named { scope: DropScope::Quarantined { version, evidence_digest }, .. } = evidence
                    else { panic!() };
                match tamper {
                    "sent" => incident.as_mut().unwrap().sent = seals[1].clone(),
                    "no incident" => *incident = None,
                    "held" => *held = Some(seals[0].clone()),
                    "digest" => *evidence_digest = [9; 32],
                    _ => *version -= 1,
                }
                let replaced = encode_terminal(&replaced).unwrap();
                assert!(decode_drop_envelope(&disputed.log.db, &head, &replaced).is_err(), "{tamper}");
            }

            disputed.records.record_drop(&Pool::new("pool"), db, &record).await.unwrap();
            let ended = LogEnded::checked(db.0, EndWitness::Drop(&head)).unwrap();
            let ended = crate::disposal::published_held_tail(
                &disputed.records, &Pool::new("pool"), Some(&record), ended, &disputed.log, &head, &batch,
            ).await.unwrap().unwrap();
            assert_eq!(ended.certified_from(), Some(Lsn(1)));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_drop_without_a_held_batch_ends_an_empty_disputed_segment() {
        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        drop(writer);
        let disputed = Disputed::record(world, db, log, segment, vec![3]).await;
        Disputed::silence().await;
        disputed.heads(1).drop_selected(db, disputed.version, disputed.evidence(Disputed::drop_record(77)), unmarked()).await.unwrap();
        let (head, _, batch) = disputed.selected().await;
        assert_eq!((head.value.recorded(), batch), (disputed.segment.genesis.predecessor_end(), None));
    }

    /// No operator can name this database, so the Drop carries no order. It ends the disputed segment all the same.
    #[tokio::test(start_paused = true)]
    async fn an_unnamed_quarantined_database_is_dropped_without_an_order() {
        let (world, db, log, writer) = hot_born(World::new(), &Standing::at_birth()).await;
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        drop(writer);
        let disputed = Disputed::record(world, db, log, segment, seals[0].clone()).await;
        Disputed::silence().await;
        let evidence = DropEvidence::Unbound { record: Disputed::drop_record(77) };
        disputed.heads(2).drop_selected(db, disputed.version, evidence.clone(), unmarked()).await.unwrap();
        let (head, _, batch) = disputed.selected().await;
        assert_eq!(batch.unwrap().last, Lsn(2));
        assert_eq!(disputed.heads(1).selected_drop(db, head.version.0).await.unwrap(), evidence);
    }

    #[tokio::test(start_paused = true)]
    async fn another_node_finishes_a_disputed_drop_that_stopped_after_its_fence() {
        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        drop(writer);
        let disputed = Disputed::record(world, db, log, segment, seals[0].clone()).await;
        Disputed::silence().await;
        disputed.log.fence(&disputed.segment).await.unwrap();
        assert_eq!(disputed.head_version().await, disputed.version, "a fence alone ends nothing");

        disputed.heads(2).drop_selected(db, disputed.version, disputed.evidence(Disputed::drop_record(77)), unmarked()).await.unwrap();
        assert_eq!(disputed.selected().await.2.unwrap().last, Lsn(2));
    }

    #[tokio::test(start_paused = true)]
    async fn two_concurrent_disputed_drops_commit_one_end() {
        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        drop(writer);
        let disputed = Disputed::record(world, db, log, segment, seals[0].clone()).await;
        Disputed::silence().await;
        let (first, second) = (disputed.heads(1), disputed.heads(2));
        let orders = [77, 78].map(|micros| disputed.evidence(Disputed::drop_record(micros)));
        let (one, two) = tokio::join!(
            first.drop_selected(db, disputed.version, orders[0].clone(), unmarked()),
            second.drop_selected(db, disputed.version, orders[1].clone(), unmarked()),
        );
        let (winner, refused) = match (one, two) {
            (Ok(_), Err(refused)) => (&orders[0], refused),
            (Err(refused), Ok(_)) => (&orders[1], refused),
            _ => panic!("exactly one Drop commits"),
        };
        assert_eq!(refused.code, rtdb_log::errors::HEAD_MOVED);
        let (head, ..) = disputed.selected().await;
        assert_eq!(first.selected_drop(db, head.version.0).await.unwrap(), *winner);
    }

    #[tokio::test(start_paused = true)]
    async fn a_disputed_drop_refuses_a_live_writer_and_any_other_incident_version_or_epoch() {
        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        let disputed = Disputed::record(world, db, log, segment, seals[0].clone()).await;
        let heads = disputed.heads(2);
        let evidence = disputed.evidence(Disputed::drop_record(77));

        let live = heads.drop_selected(db, disputed.version, evidence.clone(), unmarked()).await.unwrap_err();
        assert_eq!(live.code, rtdb_cell_registers::errors::WRITER_NOT_SILENT);
        assert_eq!(disputed.head_version().await, disputed.version);
        drop(writer);
        Disputed::silence().await;

        let mut other = evidence.clone();
        let DropEvidence::Named { scope: DropScope::Quarantined { evidence_digest, .. }, .. } = &mut other else { panic!() };
        *evidence_digest = [9; 32];
        let refused = heads.drop_selected(db, disputed.version, other, unmarked()).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);

        let stale = heads.drop_selected(db, disputed.version - 1, evidence.clone(), unmarked()).await.unwrap_err();
        assert_eq!(stale.code, rtdb_log::errors::HEAD_MOVED);

        let mut retired = Disputed::drop_record(77);
        retired.origin.scope_epoch = Some(heads.read(db).await.unwrap().unwrap().writer_epoch + 1);
        let retired = heads.drop_selected(db, disputed.version, disputed.evidence(retired), unmarked()).await.unwrap_err();
        assert_eq!(retired.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
        assert_eq!(disputed.head_version().await, disputed.version);

        heads.drop_selected(db, disputed.version, evidence, unmarked()).await.unwrap();
    }

    /// A suspension parks the head, which moves its epoch. The drop names the epoch that was frozen.
    /// A wake of a parked database can commit a legal hold, so its epoch is not frozen.
    #[tokio::test]
    async fn a_drop_that_names_a_parked_head_is_refused() {
        let world = World::new();
        let db = Db(uuid::Uuid::from_u128(23));
        let log = world.log(1).database(db.0);
        log.create(Bytes::new()).await.unwrap();
        let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
        let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())), records);
        let parked = heads.read(db).await.unwrap().unwrap();
        let mut record = Disputed::drop_record(77);
        record.origin.scope_epoch = Some(parked.writer_epoch);
        let refused = heads.drop_selected(db, parked.version(), DropEvidence::Named {
            name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
        }, unmarked()).await.unwrap_err();
        assert_eq!(refused.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
        assert_eq!(refused.context["writer-epoch"], parked.writer_epoch, "the refusal names the epoch to suspend");
    }

    #[test]
    fn an_unfrozen_drop_checks_the_named_epoch_even_at_zero() {
        let barred = Some(Unparkable::LostEntry);
        assert!(!names_no_freeze(barred, false, None, u64::MAX, false));
        assert!(!names_no_freeze(barred, false, Some(u64::MAX), u64::MAX, false));
        assert!(names_no_freeze(barred, false, Some(0), u64::MAX, false));
        assert!(names_no_freeze(barred, false, None, u64::MAX, true));
        assert!(!names_no_freeze(barred, true, Some(0), u64::MAX, true));
        assert_eq!(drop_epoch_for(Some(0), u64::MAX), 0);
        assert_eq!(drop_epoch_for(None, u64::MAX), u64::MAX);
    }

    #[tokio::test]
    async fn a_drop_names_the_writer_that_the_suspension_froze() {
        let world = World::new();
        let db = Db(uuid::Uuid::from_u128(22));
        let log = world.log(1).database(db.0);
        let born = log.create(Bytes::new()).await.unwrap();
        // The versions of this database lie a hundred above its log positions, as after an import.
        let cut = SuspensionCut { head_position: 0, cut_version: Version(100), head_version: born.version.0, time_micros: None, frame_digest: None };
        let suspended = Standing::default()
            .suspend_at(SuspensionId { database_id: db.0, writer_epoch: 0, retry_key: b"k".to_vec(), began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") }, cut, None).unwrap();
        log.compare_control_annex(born, suspended.encode().unwrap()).await.unwrap();
        let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
        let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())), records);
        let parked = heads.read(db).await.unwrap().unwrap();
        assert_ne!(parked.writer_epoch, 0, "the parked head has an epoch of its own");
        let order = |epoch| {
            let mut record = Disputed::drop_record(77);
            record.origin.scope_epoch = Some(epoch);
            DropEvidence::Named {
                name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
            }
        };
        let moved = heads.drop_selected(db, parked.version(), order(parked.writer_epoch + 1), unmarked()).await.unwrap_err();
        assert_eq!(moved.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
        assert_eq!(moved.context["writer-epoch"], 0, "the refusal names the suspended scope");
        assert_eq!((&moved.context["pool"], &moved.context["cell"]), (&log.db.pool.name.as_str().into(), &log.db.cell.as_str().into()));
        let unfrozen = heads.drop_selected(db, parked.version(), order(parked.writer_epoch), unmarked()).await.unwrap_err();
        assert_eq!(unfrozen.code, rtdb_writer::errors::WRITER_EPOCH_STALE, "the suspension froze another epoch than the head's");
        // The statement was made over an earlier suspension, or over none, and its order names the epoch that is frozen now.
        let decided = |fence: Option<u64>| {
            use rtdb_cell_registers::records::{DropBasis, DropCoverage, DropStatement};
            let DropEvidence::Named { name, mut record, scope } = order(0) else { panic!("a named drop") };
            record.basis = DropBasis::ordered(DropStatement {
                dropped: db, listed: db, restore: None, coverage: DropCoverage::Family { statement: [9; 32], fence_version: fence.map(Version) },
            }, db).unwrap();
            DropEvidence::Named { name, record, scope }
        };
        // The fence is the version alone: its log position, 0, names nothing.
        for order in [decided(None), decided(Some(0)), decided(Some(99)), decided(Some(101))] {
            let stale = heads.drop_selected(db, parked.version(), order.clone(), unmarked()).await.unwrap_err();
            assert_eq!(stale.code, rtdb_writer::errors::WRITER_EPOCH_STALE);
            assert!(heads.rely_for_drop(db, parked.version(), &order, unmarked()).await.is_err());
        }
        let selected = heads.read(db).await.unwrap().unwrap();
        assert!(heads.judge_drop(db, selected.version(), &selected, None, &decided(Some(100)), None).is_ok());
        // A refused Drop leaves the suspension to the caller that began it. One that was judged keeps it, before the end is
        // sealed, so a Resume cannot come between.
        let resumable = |standing: &Standing| {
            use rtdb_cell_registers::standing::{ResumeTarget, Service, SuspensionParty};
            let Standing::Live { service: Service::Suspended { identity, relied_on, .. }, .. } = standing else { panic!("suspended") };
            identity.admit_resume(db, &ResumeTarget {
                writer_epoch: 0, retry_key: b"k".to_vec(), by: SuspensionParty::caller("owner"),
            }, *relied_on, 0, &cut, &Pool::new("pool"), &Cell::new("cell")).is_ok()
        };
        let refused = heads.read(db).await.unwrap().unwrap();
        assert_eq!(refused.version(), parked.version(), "a refused Drop writes nothing");
        assert!(resumable(&refused.standing));
        let (version, standing) = heads.rely_for_drop(db, parked.version(), &decided(Some(100)), unmarked()).await.unwrap();
        assert_eq!(version, parked.version() + 1);
        assert!(!resumable(&standing));
        assert_eq!(heads.read(db).await.unwrap().unwrap().standing, standing);
        assert_eq!(heads.rely_for_drop(db, version, &decided(Some(100)), unmarked()).await.unwrap(), (version, standing), "a repeat writes nothing");
        heads.drop_selected(db, version, decided(Some(100)), unmarked()).await.unwrap();
        assert_eq!(heads.selected_drop(db, version + 1).await.unwrap(), decided(Some(100)));
    }

    /// Node 2 seals over node 1's silent writer, which had committed positions 1 and 2.
    async fn replaced() -> (World, Db, DatabaseLog, SegmentRef, Vec<Vec<u8>>) {
        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        drop(writer);
        Disputed::silence().await;
        let version = log.head().await.unwrap().version;
        let Sealed::Hot { .. } = world.log(2).database(db.0).seal_hot_at(version).await.unwrap() else { panic!() };
        (world, db, log, segment, seals)
    }

    /// A suspended database whose Resume is selected and not seated, with the standing of the selection.
    async fn selected_resume() -> (World, Db, DatabaseLog, Standing) {
        use rtdb_cell_registers::standing::{ExpectedHead, ReceiptKey, ResumeOrder, ResumeSelection, StandingEvent};

        let world = World::new();
        let db = Db(uuid::Uuid::from_u128(21));
        let log = world.log(1).database(db.0);
        let born = log.create(Bytes::new()).await.unwrap();
        let cut = SuspensionCut { head_position: 0, cut_version: rtdb_value::coord::Version(0), head_version: born.version.0, time_micros: None, frame_digest: None };
        let suspended = Standing::default()
            .suspend_at(SuspensionId { database_id: db.0, writer_epoch: 0, retry_key: b"k".to_vec(), began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") }, cut, None).unwrap();
        log.compare_control_annex(born, suspended.encode().unwrap()).await.unwrap();

        let parked = log.observe_head().await.unwrap();
        let version = parked.head.version.0;
        let resuming = suspended.step(StandingEvent::BeginResume {
            expected_head: ExpectedHead { position: 0, version },
            retire_through: 0,
            selected: Box::new(ResumeSelection {
                order: ResumeOrder {
                    key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() },
                    fingerprint: [2; 32], retry_key: vec![3; 16],
                },
                pool: Pool::new("pool"), fence: cut, cut: SuspensionCut { head_version: version, ..cut },
                verified_through: 0, successor_epoch: version + 2, fence_sealed: None, sealed: None,
                due: rtdb_attachment::due::DueSet::empty(),
            }),
        }).unwrap();
        log.begin_resume(&parked, resuming.encode().unwrap()).await.unwrap();
        (world, db, log, resuming)
    }

    /// A Resume that no writer can finish is withdrawn over the head that it selected. The seat that was still under way loses,
    /// and a Drop ends the database at the suspended epoch. After the seat nothing is withdrawn.
    #[tokio::test(start_paused = true)]
    async fn a_resume_is_withdrawn_only_before_its_seat_and_a_drop_then_ends_the_database() {
        use rtdb_cell_registers::standing::StandingEvent;
        use rtdb_log::database_scope::ResumeSeat;

        let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
        for seated in [false, true] {
            let (_world, db, log, resuming) = selected_resume().await;
            let heads = PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.pool(), Arc::new(Local(log.pool())), records.clone());
            let selected = log.observe_head().await.unwrap();
            if seated {
                let ResumeSeat::Installed { .. } = log.resume_seat_at(&selected).await.unwrap() else { panic!() };
            }
            let version = log.head().await.unwrap().version.0;
            let next = resuming.step(StandingEvent::WithdrawResume { next_head_version: version + 1, taken_over_by: None }).unwrap();
            let withdrawn = heads.resume_control(db, version, &next, ResumeWrite::Withdraw).await;
            if seated {
                assert!(matches!(withdrawn, Err(Unsealed::NotWritten(error)) if error.code == rtdb_log::errors::HEAD_MOVED));
                assert_eq!(heads.read(db).await.unwrap().unwrap().standing, resuming);
                continue;
            }
            withdrawn.unwrap();
            assert_eq!(heads.read(db).await.unwrap().unwrap().standing, next);
            assert!(log.resume_seat_at(&selected).await.is_err(), "the late seat loses the compare of the head");
            let mut record = Disputed::drop_record(77);
            record.origin.scope_epoch = Some(0);
            heads.drop_selected(db, version + 1, DropEvidence::Named {
                name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(), record, scope: DropScope::Ordinary,
            }, unmarked()).await.unwrap();
            assert!(matches!(log.head().await.unwrap().value, Head::Ended { .. }));
        }
    }

    /// The writer that a Resume seated equivocates before the Resume completes, and no keeper reported a held batch, so
    /// no Clear can verify one. The mark releases the Resume's selection of the head, and the Drop ends the database.
    #[tokio::test(start_paused = true)]
    async fn a_resume_marked_before_it_completes_is_dropped_without_a_held_batch() {
        use rtdb_cell_registers::standing::Service;
        use rtdb_log::database_scope::ResumeSeat;

        let (world, db, log, _) = selected_resume().await;
        let selected = log.observe_head().await.unwrap();
        let successor = selected.head.version.0 + 1;
        let ResumeSeat::Installed { writer, .. } = log.resume_seat_at(&selected).await.unwrap() else { panic!() };
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        drop(writer);

        let disputed = Disputed::record(world, db, log, segment, seals[0].clone()).await;
        let marked = disputed.heads(1).read(db).await.unwrap().unwrap().standing;
        assert!(matches!(marked, Standing::Live {
            service: Service::Serving { retired_through, resumed: None }, quarantine: Some(_),
            ..
        } if retired_through == successor));

        Disputed::silence().await;
        disputed.heads(1).drop_selected(db, disputed.version, disputed.evidence(Disputed::drop_record(77)), unmarked()).await.unwrap();
        assert!(matches!(disputed.log.head().await.unwrap().value, Head::Ended { .. }));
    }

    /// A mark lands after a roll was decided and before it seals. The register refuses the roll at the marked version, so
    /// the disputed segment keeps its head, and the incident still resolves.
    #[tokio::test(start_paused = true)]
    async fn a_mark_that_lands_during_a_roll_refuses_it_and_stays_resolvable() {
        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        let disputed = Disputed::report(world, db, log, segment, Some(seals[1].clone()), seals[0].clone()).await;
        let marked = disputed.log.head().await.unwrap();

        assert!(writer.reseal(None).await.is_err());
        assert_eq!(disputed.log.head().await.unwrap(), marked);

        Disputed::silence().await;
        disputed.heads(2).drop_selected(db, disputed.version, disputed.evidence(Disputed::drop_record(77)), unmarked()).await.unwrap();
        assert!(matches!(disputed.log.head().await.unwrap().value, Head::Ended { .. }));
    }

    /// The writer's recorder marks the head although the first reply of the head register is lost, and every node reads the
    /// mark. The process that equivocated can die right after.
    #[tokio::test(start_paused = true)]
    async fn the_writers_recorder_marks_the_head_before_the_writer_answers() {
        use rtdb_writer::EquivocationRecorder as _;

        for reply in ["arrives", "is lost after the mark applied", "is lost before a delayed mark applied"] {
            let (world, db, log, writer) = hot().await;
            let segment = writer.segment().clone();
            let seals = commit_two_frames(writer.as_ref()).await;
            let key = Some(logkeeper::head_key(&log.log_ref()));
            match reply {
                "arrives" => {}
                "is lost after the mark applied" => *world.store.lose_after_apply.lock().unwrap() = key,
                _ => *world.store.armed.lock().unwrap() = key,
            }
            let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
            let heads = |node| {
                let log = world.log(node);
                PoolHeads::new(Cell::new("cell"), Pool::new("pool"), log.clone(), Arc::new(Local(log)), records.clone())
            };
            let recorder = crate::lifecycle::equivocation::PoolEquivocations::new(heads(1), rtdb_effects::system::monotonic());
            let report = rtdb_writer::EquivocationReport {
                genesis: segment.genesis.bytes(), held: Some(seals[0].clone()), sent: seals[1].clone(), recorded: false,
            };
            recorder.record(db, &report).await.unwrap();
            drop(writer);

            let standing = heads(2).read(db).await.unwrap().unwrap().standing;
            let evidence = crate::lifecycle::equivocation::evidence(db, &report);
            assert!(matches!(standing, Standing::Live { quarantine: Some(mark), .. } if mark.evidence_digest == evidence.digest()), "the reply {reply}");
            assert_eq!(records.read_quarantine_evidence(&Cell::new("cell"), db, &evidence.digest()).await.unwrap(), evidence);
        }
    }

    /// Node 1 reports its equivocation only after node 2 replaced it. Node 2's history left the segment at a batch node 1
    /// sent, so it holds no other batch there. The evidence is recorded and node 2 is not blocked.
    #[tokio::test(start_paused = true)]
    async fn a_late_report_leaves_a_successor_outside_the_dispute_unmarked() {
        let (world, db, log, segment, seals) = replaced().await;
        let before = log.head().await.unwrap();
        let disputed = Disputed::record(world, db, log, segment, seals[1].clone()).await;
        assert_eq!(disputed.log.head().await.unwrap(), before);
        assert!(!disputed.heads(2).read(db).await.unwrap().unwrap().standing.is_quarantined());
        let kept = disputed.records.read_quarantine_evidence(&Cell::new("cell"), db, &disputed.incident.digest()).await.unwrap();
        assert_eq!(kept, disputed.incident);
    }

    /// Node 2's history continues the held batch, so the late report stops it. The Drop ends node 2's own segment.
    #[tokio::test(start_paused = true)]
    async fn a_successor_that_continues_the_held_batch_is_quarantined_and_can_be_dropped() {
        let (world, db, log, segment, seals) = replaced().await;
        let before = log.head().await.unwrap().version.0;
        let disputed = Disputed::report(world, db, log, segment, Some(seals[1].clone()), seals[0].clone()).await;
        assert_eq!(disputed.version, before + 1);
        let heads = disputed.heads(3);
        assert!(heads.read(db).await.unwrap().unwrap().standing.is_quarantined());
        let evidence = disputed.evidence(Disputed::drop_record(77));
        Disputed::silence().await;
        heads.drop_selected(db, disputed.version, evidence.clone(), unmarked()).await.unwrap();
        let (head, _, batch) = disputed.selected().await;
        assert_eq!((head.value.recorded(), batch), (Lsn(2), None));
        assert_eq!(heads.selected_drop(db, head.version.0).await.unwrap(), evidence);
    }

    /// Two seals after the report's segment nothing on the head decides, so the head is marked. It can still be dropped.
    #[tokio::test(start_paused = true)]
    async fn an_undecided_history_is_quarantined_and_can_be_dropped() {
        let (world, db, log, segment, seals) = replaced().await;
        Disputed::silence().await;
        let version = log.head().await.unwrap().version;
        let Sealed::Hot { .. } = world.log(3).database(db.0).seal_hot_at(version).await.unwrap() else { panic!() };
        let disputed = Disputed::record(world, db, log, segment, seals[1].clone()).await;
        assert_eq!(disputed.version, version.0 + 2);
        Disputed::silence().await;
        disputed.heads(1).drop_selected(db, disputed.version, disputed.evidence(Disputed::drop_record(77)), unmarked()).await.unwrap();
        assert_eq!(disputed.selected().await.0.value.recorded(), Lsn(2));
    }

    /// No quorum holds the reported held batch. The Drop ends at the batch a fenced quorum does hold.
    #[tokio::test(start_paused = true)]
    async fn a_drop_ends_an_incident_whose_held_batch_no_quorum_holds() {
        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        let seals = commit_two_frames(writer.as_ref()).await;
        drop(writer);
        let mut rival = BatchSeal::decode(&seals[1]).unwrap();
        rival.chain = [9; 32];
        let disputed = Disputed::report(world, db, log, segment, Some(seal_bytes(rival)), seals[1].clone()).await;
        Disputed::silence().await;
        disputed.heads(1).drop_selected(db, disputed.version, disputed.evidence(Disputed::drop_record(77)), unmarked()).await.unwrap();
        assert!(disputed.selected().await.2.unwrap().reseals(&BatchSeal::decode(&seals[1]).unwrap()));
    }

    /// Keeper 1 holds the stolen key's batch and keepers 2 and 3 the writer's, over the same two records. While keeper 3
    /// is down no batch has a quorum, so nothing says where the log ends.
    #[tokio::test(start_paused = true)]
    async fn a_disputed_drop_waits_until_one_batch_has_a_fenced_quorum() {
        use logkeeper_contract::KeeperId;

        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        world.keepers.forge_appends(segment.id, world.writer_key(&segment), &[KeeperId(1)]);
        writer.send(Lsn(1), vec![frame(writer.as_ref(), 1), frame(writer.as_ref(), 2)]).unwrap().await.unwrap();
        let honest = writer.committed_seal(Lsn(2)).unwrap();
        drop(writer);
        let disputed = Disputed::record(world, db, log, segment, seal_bytes(honest)).await;
        Disputed::silence().await;
        let heads = disputed.heads(1);
        let evidence = disputed.evidence(Disputed::drop_record(77));

        disputed.world.keepers.stop(KeeperId(3));
        let split = heads.drop_selected(db, disputed.version, evidence.clone(), unmarked()).await.unwrap_err();
        assert_eq!(split.code, rtdb_log::errors::REFUSED_UNAVAILABLE);
        assert_eq!(disputed.head_version().await, disputed.version);

        disputed.world.keepers.restart(KeeperId(3));
        Disputed::silence().await;
        heads.drop_selected(db, disputed.version, evidence, unmarked()).await.unwrap();
        assert!(disputed.selected().await.2.unwrap().reseals(&honest));
    }

    /// Nobody reported an equivocation, and the next node meets a rival batch with other records while it takes the database
    /// over. It refuses with evidence that raises an incident, the head stays unmarked, and the takeover succeeds without the
    /// keeper that holds the rival.
    #[tokio::test(start_paused = true)]
    async fn a_takeover_over_rival_batches_is_an_incident_and_marks_nothing() {
        use logkeeper_contract::{Record, chain_base, chain_step, plain_root};
        use logkeeper_proto::{SegReply, SegRequest};
        use crate::lifecycle::incident::{contradicts, raised::Raised, report_contradicted_fence};

        let (raised, _watch) = Raised::watch();
        let (world, db, log, writer) = hot_in(World::with_keepers(6)).await;
        let segment = writer.segment().clone();
        let [deceived, _, silent] = segment.genesis.members.as_slice() else { panic!("a segment has three members") };
        world.keepers.cut([1; 32], deceived.keeper, true);
        writer.send(Lsn(1), vec![frame(writer.as_ref(), 1), frame(writer.as_ref(), 2)]).unwrap().await.unwrap();
        drop(writer);
        world.keepers.cut([1; 32], deceived.keeper, false);

        // The thief signs two other records with the writer's key, for the one keeper that has none.
        let records: Vec<Record> = [7, 8].map(|byte| Record::new(vec![byte; 64], [byte; 32])).into();
        let base = chain_base(segment.id);
        let chain = records.iter().fold(base, |chain, record| chain_step(&chain, record));
        let root = plain_root(Lsn(1), records.iter().map(|record| record.plain_commit)).unwrap();
        let seal = BatchSeal::sign_batch(&world.writer_key(&segment), segment.id, Lsn(2), Lsn(0), base, chain, root, Lsn(0));
        let forged = SegRequest::Append { max_wall_us: None, segment: segment.id, at: Lsn(1), records, seal };
        let thief = world.port(1);
        let taken = thief.call_member(deceived, forged, &logkeeper::ReplyProgress::default()).await.unwrap();
        assert!(matches!(taken, SegReply::Accepted { accepted: Lsn(2), .. }), "{taken:?}");

        world.keepers.stop(silent.keeper);
        Disputed::silence().await;
        let before = log.head().await.unwrap();
        for _ in 0..2 {
            match world.log(2).database(db.0).seal_hot_at(before.version).await {
                Err(WriteError::Definite(refusal)) => {
                    assert!(contradicts(&refusal), "{refusal:?}");
                    report_contradicted_fence(db, &before.value, &refusal);
                    let lines = raised.take();
                    let [line] = lines.as_slice() else { panic!("one line for each attempt: {lines:?}") };
                    assert_eq!((&line["db"], &line["segment"]), (&db.to_string(), &segment.id.0.to_string()));
                    assert!(line["message"].starts_with("Possible key compromise"), "{line:?}");
                }
                Err(other) => panic!("expected a definite refusal, got {other:?}"),
                Ok(_) => panic!("no batch has a quorum"),
            }
        }
        assert_eq!(log.head().await.unwrap(), before);

        world.keepers.restart(silent.keeper);
        world.keepers.stop(deceived.keeper);
        Disputed::silence().await;
        let Sealed::Hot { head, .. } = world.log(2).database(db.0).seal_hot_at(before.version).await.unwrap() else { panic!() };
        assert_eq!(head.value.recorded(), Lsn(2));
        for passing in [Refusal::Unreachable, Refusal::NotSilent { remaining_ms: 1 }, Refusal::Fenced] {
            report_contradicted_fence(db, &before.value, &passing);
            assert!(raised.take().is_empty(), "{passing:?} is no incident");
        }
    }

    /// The thief signs the writer's own records in two batches. The history is the same, so a takeover that hears only that
    /// keeper and one of the writer's keeps every record.
    #[tokio::test(start_paused = true)]
    async fn a_takeover_over_the_same_records_in_other_batches_keeps_them() {
        let (world, db, log, writer) = hot_in(World::with_keepers(6)).await;
        let segment = writer.segment().clone();
        let [deceived, _, silent] = segment.genesis.members.as_slice() else { panic!("a segment has three members") };
        world.keepers.forge_appends(segment.id, world.writer_key(&segment), &[deceived.keeper]);
        writer.send(Lsn(1), vec![frame(writer.as_ref(), 1), frame(writer.as_ref(), 2)]).unwrap().await.unwrap();
        drop(writer);
        world.keepers.stop(silent.keeper);
        Disputed::silence().await;
        let before = log.head().await.unwrap();
        let Sealed::Hot { head, .. } = world.log(2).database(db.0).seal_hot_at(before.version).await.unwrap() else { panic!() };
        assert_eq!(head.value.recorded(), Lsn(2));
    }

    /// The stolen key's batch reached the quorum. The End names it, and the incident still names the writer's send.
    #[tokio::test(start_paused = true)]
    async fn a_disputed_drop_ends_at_the_quorum_batch_even_when_the_writer_did_not_send_it() {
        use logkeeper_contract::{KeeperId, UnknownCause};

        let (world, db, log, writer) = hot().await;
        let segment = writer.segment().clone();
        world.keepers.forge_appends(segment.id, world.writer_key(&segment), &[KeeperId(1), KeeperId(2)]);
        let refused = writer.send(Lsn(1), vec![frame(writer.as_ref(), 1), frame(writer.as_ref(), 2)]).unwrap().await.unwrap_err();
        let sent = match refused {
            WriteError::Definite(Refusal::Equivocated { sent, .. }) => *sent,
            WriteError::Unknown(unknown) => match unknown.cause {
                UnknownCause::Equivocated { sent, .. } => *sent,
                cause => panic!("expected an equivocation, got {cause:?}"),
            },
            other => panic!("expected an equivocation, got {other:?}"),
        };
        drop(writer);
        let disputed = Disputed::record(world, db, log, segment, seal_bytes(sent)).await;
        disputed.world.keepers.stop(KeeperId(3));
        Disputed::silence().await;
        disputed.heads(1).drop_selected(db, disputed.version, disputed.evidence(Disputed::drop_record(77)), unmarked()).await.unwrap();
        let batch = disputed.selected().await.2.unwrap();
        assert_eq!((batch.previous_last, batch.last), (Lsn(1), Lsn(2)));
        assert!(!batch.reseals(&sent));
    }

    fn act(expected: HeadVersion, name: &str) -> Bytes {
        Bytes::from(serde_json::json!({ "predecessor": expected.0, "act": name }).to_string())
    }

    /// 13 N-M: the End's reply is lost and the head still reads `expected`; the delayed original lands before the
    /// resend, which is refused. The act landed, and is never answered as another seal's win.
    #[tokio::test]
    async fn an_end_whose_delayed_original_beats_its_resend_landed() {
        let (store, db, log, expected, _) = delayed_end().await;
        let head = seal_end(&log, db, expected, LogEnding::Drop { through: Lsn(0) }, Lsn(0), act(expected, "ours"), None).await.unwrap().unwrap();
        assert!(store.held.lock().unwrap().is_none(), "the delayed original was applied");
        assert_eq!(head.version.0, expected.0 + 1);
        assert_eq!(log.observe_head().await.unwrap().head, head);
    }

    /// 13 F13-2 and F13-11: an act's first call ended unknown and its End lands late. The retried act is refused with
    /// no send of its own in doubt, and names another ending under the same envelope, as a declared loss that
    /// recomputed its durable point does. The committed End is the act's.
    #[tokio::test]
    async fn a_retried_act_finds_its_own_late_end() {
        let (_store, db, log, expected, _) = delayed_end().await;
        let envelope = act(expected, "ours");
        let first = log.seal_terminal_at(expected, LogEnding::Drop { through: Lsn(0) }, Lsn(0), envelope.clone()).await;
        assert!(matches!(first, Err(WriteError::Unknown(_))));
        let memo = TerminalMemo { successor: uuid::Uuid::from_u128(8), capture_digest: [6; 32] }.encode();
        let recomputed = LogEnding::Decision { expected_end: Lsn(0), memo };
        let head = seal_end(&log, db, expected, recomputed, Lsn(0), envelope, None).await.unwrap().unwrap();
        assert_eq!(head.version.0, expected.0 + 1);
        assert_eq!(head_end(&head).unwrap(), Some(HeadEnd::Dropped));
    }

    /// The children of a split stand and its order is recorded, but the process stops before the End of the parent is known to be
    /// written. The parent is still parked then, and the repeated order ends it once and names each child.
    #[tokio::test]
    async fn a_split_that_stopped_between_its_children_and_its_parent_is_finished_by_its_repeated_order() {
        use rtdb_cell_registers::records::TerminalSealEvidenceRecord;

        let (_store, db, log, parked, _) = delayed_end().await;
        let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
        let records = rtdb_cell_registers::registers::Registers::in_memory().control_records();
        crate::disposal::bind_pools(&records, &[&pool]).await;
        let heads = PoolHeads::new(cell.clone(), pool, log.pool(), Arc::new(Local(log.pool())), records.clone());
        let children = [(22, [1; 32]), (23, [2; 32])].map(|(child, filter)| (uuid::Uuid::from_u128(child), filter));
        let evidence = TerminalSealEvidenceRecord {
            database: db, successor: uuid::Uuid::nil(), cut_version: rtdb_value::coord::Version(0), cut_time_micros: None,
            capture_digest: [7; 32], sealed_batch: None, split_children: children.map(|(child, filter)| (Db(child), filter)).to_vec(),
            split_source: None, retain_for: 0, retain_until_micros: None,
        };
        let decision = TerminalDecision::Split { children: children.to_vec(), end_position: 0, evidence_digest: evidence.digest() };
        let refused = heads.end_parked(db, parked.0, &decision).await.unwrap_err();
        assert_eq!(refused.code, terminal_unsettled().code, "an order that nobody recorded ends nothing");

        records.terminal_evidence().create(&records.terminal_evidence_key(&cell, db, parked.0).unwrap(), &evidence).await.unwrap();
        let ending = heads.ending_for_decision(db, &decision, Lsn(0)).await.unwrap();
        let envelope = encode_terminal(&PreparedTerminal::Successor { predecessor: parked.0, evidence }).unwrap();
        let stopped = log.seal_terminal_at(parked, ending, Lsn(0), envelope).await;
        assert!(matches!(stopped, Err(WriteError::Unknown(_))));
        let between = log.head().await.unwrap();
        assert!(between.version == parked && matches!(between.value, Head::Sealed { .. }), "the parent stands until its End does");

        let ended = heads.end_parked(db, parked.0, &decision).await.unwrap();
        let head = log.head().await.unwrap();
        assert_eq!(head.version.0, parked.0 + 1);
        let Some(HeadEnd::Split { children: named }) = head_end(&head).unwrap() else { panic!("a split ended the parent") };
        assert_eq!(named.iter().map(|child| (child.successor.db, child.filter)).collect::<Vec<_>>(), children);
        assert_eq!(heads.end_parked(db, parked.0, &decision).await.unwrap(), ended, "a later repeat finds the same end");
        assert_eq!(log.head().await.unwrap(), head);
    }

    /// Control: the late End of another act at the same version, with the same ending, is not this act's.
    #[tokio::test]
    async fn another_acts_identical_late_end_is_a_moved_head() {
        let (_store, db, log, expected, _) = delayed_end().await;
        let ending = LogEnding::Drop { through: Lsn(0) };
        let other = log.seal_terminal_at(expected, ending.clone(), Lsn(0), act(expected, "theirs")).await;
        assert!(matches!(other, Err(WriteError::Unknown(_))));
        let refused = seal_end(&log, db, expected, ending, Lsn(0), act(expected, "ours"), None).await.unwrap();
        assert!(matches!(refused, Err(Refusal::HeadMoved { current }) if current.version.0 == expected.0 + 1));
    }

    /// A log that a closing seal with `memo` ended at 12, over a cut that names no root.
    fn ended(memo: Bytes) -> Head {
        Head::Ended {
            cut: SealedCut { through: Lsn(12), ..SealedCut::empty(logkeeper_contract::NO_ROOT) },
            cause: EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo },
        }
    }

    #[test]
    fn a_quarantine_drop_order_cannot_authorize_a_rootless_hot_end() {
        let db = Db(uuid::Uuid::from_u128(42));
        let mut head = annexed(ended(Bytes::new()), &Standing::default());
        let evidence = crate::lifecycle::acts::DropEvidence::Named {
            name: rtdb_cell_registers::name::DatabaseName::parse("orders").unwrap(),
            record: rtdb_cell_registers::records::DropRecord {
                admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: rtdb_cell_registers::records::DropOrigin::default(),
                basis: rtdb_cell_registers::records::DropBasis::Unbound,
            },
            scope: DropScope::Quarantined { version: 6, evidence_digest: [9; 32] },
        };
        let bytes = encode_terminal(&PreparedTerminal::Drop { predecessor: 6, database: db, cut: 12, over_restore: None, evidence }).unwrap();
        let address = named("cell", "p1").db(db.0);
        assert!(decode_drop_envelope(&address, &head, &bytes).is_err());
        let Head::Ended { cut, .. } = &mut head.value else { unreachable!() };
        cut.opaque_root_digest = [1; 32];
        assert!(decode_drop_envelope(&address, &head, &bytes).is_ok());
    }

    #[test]
    fn a_live_head_answers_the_standing_its_annex_control_section_carries() {
        let standing = suspended();
        for standing in [standing, Standing::default()] {
            let head = annexed(cold(9), &standing);
            let annex = rtdb_log::head_annex::HeadAnnex::decode(&head.annex).unwrap();
            let control = annex.control_body(ControlKind::Standing).unwrap();
            assert_eq!(Standing::decode(&control).unwrap(), standing);
        }
    }

    #[test]
    fn an_end_head_answers_the_decision_its_cause_records_whatever_its_annex_carries() {
        let live = suspended();
        let dropped = annexed(ended(Bytes::new()), &live);
        assert_eq!(terminal_standing(&dropped, None).unwrap(), Standing::Ended(TerminalDecision::Dropped { end_position: 12 }));

        let memo = TerminalMemo { successor: uuid::Uuid::from_u128(8), capture_digest: [6; 32] }.encode().into_bytes();
        let sealed = annexed(ended(memo), &live);
        assert_eq!(terminal_standing(&sealed, None).unwrap_err().code, rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED);
        assert_eq!(
            terminal_standing(&sealed, Some([4; 32])).unwrap(),
            Standing::Ended(TerminalDecision::Sealed {
                successor: uuid::Uuid::from_u128(8),
                capture_digest: [6; 32],
                end_position: 12,
                evidence_digest: [4; 32],
            })
        );
    }

    #[test]
    fn a_parked_end_seals_the_decision_at_its_recorded_through_and_refuses_another_end() {
        let db = Db(uuid::Uuid::from_u128(5));
        assert_eq!(
            ending_for(db, &TerminalDecision::Dropped { end_position: 9 }, Lsn(9)).unwrap(),
            LogEnding::Drop { through: Lsn(9) }
        );
        let LogEnding::Decision { expected_end: Lsn(9), memo } = ending_for(
            db,
            &TerminalDecision::Sealed { successor: uuid::Uuid::from_u128(8), capture_digest: [6; 32], end_position: 9, evidence_digest: [4; 32] },
            Lsn(9),
        )
        .unwrap() else {
            panic!("a decision ends the log in favour of its successor");
        };
        assert_eq!(TerminalMemo::decode(memo.bytes()), Some(TerminalMemo { successor: uuid::Uuid::from_u128(8), capture_digest: [6; 32] }));

        assert_eq!(ending_for(db, &TerminalDecision::Dropped { end_position: 8 }, Lsn(9)).unwrap_err().code.name, HEAD_MOVED);
        assert_eq!(
            ending_for(db, &TerminalDecision::Lost { successor: uuid::Uuid::from_u128(2), end_position: 9 }, Lsn(9)).unwrap_err().code,
            rtdb_cell_registers::errors::LOSS_EVIDENCE_REQUIRED
        );
    }
}
