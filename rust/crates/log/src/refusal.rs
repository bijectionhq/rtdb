//! Logkeeper's refusals, and the outcome of its writes, as the anomalies the control plane reports.
//!
//! Two parties refuse an act on a head. RTDB rules first, over the head it read, and says so with a [`Ruling`]. Logkeeper is
//! called only when RTDB has no objection, and it answers with its [`Cause`]. A [`HeadRefusal`] is either of them, so no ruling
//! of RTDB ever travels through Logkeeper or its register.
//!
//! [`HeadRefusal::told`] reduces both to the five answers of [`Refusal`], for a caller that only needs to know what it can do.
//! Nothing is reduced to damage or to a loss there that was not proven before.

use bijection_object_store::RegisterError;
use {logkeeper_proto::{Cause, EndCause, Head, Unknown, UnknownCause, Versioned, WriteFailure}, logkeeper_contract::{EvidenceVerifier, Lsn, Member, Precondition, Refusal}, bijection_object_store::ObjectOperation};
use rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED;
use rtdb_value::error::{Anomaly, AnomalyCategory, Code, Result};

use crate::DatabaseLog;
use crate::ended::{HeadEnd, head_end};
pub(crate) use word::{Word, may_tell};
use crate::errors::{
    FENCE_CERTIFICATE, LOG_CORRUPTED, LOG_HISTORY_SPLIT, LOG_MALFORMED_REQUEST, LOG_SCOPE, REFUSED_BUSY, REFUSED_CONFLICT,
    REFUSED_FAULT, REFUSED_FORBIDDEN, REFUSED_INCORRECT, REFUSED_NOT_FOUND, REFUSED_UNAVAILABLE,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod word;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_w33_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_w35_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_w43_step;
use refusal_w43_step::{Definite, EvidenceCode, Gone, HeadReport, Observed, RequestCode, SegmentReport, Writer};
use refusal_step::{self as step, WriteReply};
use refusal_w35_step::Ground;

/// What RTDB ruled over a head or its evidence, before Logkeeper was asked for anything.
#[derive(Clone, Debug, PartialEq)]
pub enum Ruling {
    /// The head selects this Move, and only the acts of the Move may write it.
    Moving(uuid::Uuid),
    /// The head selects a Resume, and only the wake that it prepared may seal it.
    Resuming,
    /// The writer of the head equivocated. The head waits for the resolution of that incident.
    Quarantined,
    /// Another decision than the caller's retired this database before its birth.
    OtherRetirement(uuid::Uuid),
    /// The evidence object under this key is gone. It says nothing of what the evidence proved.
    EvidenceMissing(String),
    /// The database already keeps the fences of as many lineages as a head lists.
    LineageStampsFull,
    /// These records are gone and nothing covers them. Only [`crate::HistoryLoss`] proves it.
    HistoryLost(String),
    /// The evidence is sound as far as this node can tell, and it can't judge it: it needs a frame extension or a replication
    /// policy that the node doesn't have.
    Unread(Box<Anomaly>),
}

/// Why an act on a head was refused. Nothing that it was asked to change has changed.
#[derive(Clone, Debug, PartialEq)]
pub enum HeadRefusal {
    Ruled(Ruling),
    Log(Cause),
}

impl From<Ruling> for HeadRefusal {
    fn from(ruling: Ruling) -> Self { Self::Ruled(ruling) }
}

impl From<Cause> for HeadRefusal {
    fn from(cause: Cause) -> Self { Self::Log(cause) }
}

/// The closest thing that Logkeeper says itself, for a caller that knows only its causes. It never says more than the ruling.
impl From<Ruling> for Cause {
    fn from(ruling: Ruling) -> Self {
        match ruling {
            Ruling::Moving(_) | Ruling::Resuming => Self::Busy,
            Ruling::Quarantined => Self::NotWriter,
            Ruling::OtherRetirement(_) => Self::Exists,
            Ruling::EvidenceMissing(_) => Self::NotFound,
            Ruling::LineageStampsFull => Self::TooLarge { max: logkeeper_law::MAX_HEAD_ANNEX },
            // Logkeeper has no cause for a proven loss. A lapsed segment may be covered, so this tells no loss.
            Ruling::HistoryLost(_) => Self::Lapsed,
            Ruling::Unread(_) => Self::FormatUnsupported,
        }
    }
}

impl From<HeadRefusal> for Cause {
    fn from(refusal: HeadRefusal) -> Self {
        match refusal {
            HeadRefusal::Ruled(ruling) => ruling.into(),
            HeadRefusal::Log(cause) => cause,
        }
    }
}

impl From<HeadRefusal> for WriteFailure {
    fn from(refusal: HeadRefusal) -> Self { Self::Definite(refusal.into()) }
}

impl HeadRefusal {
    /// What a caller of a request about position `at` can do now.
    pub fn told(&self, at: Lsn) -> Refusal {
        match self {
            Self::Log(cause) => cause.refusal(at),
            Self::Ruled(ruling) => match ruling {
                Ruling::Moving(_) | Ruling::Resuming => Refusal::Transient,
                Ruling::Quarantined => Precondition::Fenced.into(),
                Ruling::OtherRetirement(_) => Precondition::AlreadyExists.into(),
                Ruling::EvidenceMissing(_) => Precondition::NotFound.into(),
                Ruling::LineageStampsFull => Precondition::TooLarge { max: logkeeper_law::MAX_HEAD_ANNEX }.into(),
                // The five answers have none for a loss. `Retired` would say that a checkpoint covers the records, so this one
                // stays with the caller's own code.
                Ruling::HistoryLost(_) => Refusal::Transient,
                Ruling::Unread(_) => Precondition::Unsupported.into(),
            },
        }
    }
}

/// A write of a head that did not take effect, or that may have.
pub type HeadWriteFailure = step::FailedWrite<HeadRefusal, Unknown>;

impl HeadWriteFailure {
    pub fn unknown(cause: UnknownCause) -> Self {
        head_failure(WriteFailure::unknown(cause))
    }
}

impl From<HeadRefusal> for HeadWriteFailure {
    fn from(refusal: HeadRefusal) -> Self { Self::Definite(refusal) }
}

impl From<Cause> for HeadWriteFailure {
    fn from(cause: Cause) -> Self { Self::Definite(cause.into()) }
}

impl From<WriteFailure> for HeadWriteFailure {
    fn from(error: WriteFailure) -> Self { head_failure(error) }
}

impl From<HeadWriteFailure> for WriteFailure {
    fn from(error: HeadWriteFailure) -> Self { log_failure(error) }
}

/// Either a Logkeeper [`WriteFailure`] or an RTDB [`HeadWriteFailure`].
pub trait IntoHeadWriteFailure {
    fn into_head_write_failure(self) -> HeadWriteFailure;
}

impl IntoHeadWriteFailure for WriteFailure {
    fn into_head_write_failure(self) -> HeadWriteFailure { head_failure(self) }
}

impl IntoHeadWriteFailure for HeadWriteFailure {
    fn into_head_write_failure(self) -> HeadWriteFailure { self }
}

/// The same failure of a write of Logkeeper's own, as RTDB reports it.
pub fn head_failure(error: WriteFailure) -> HeadWriteFailure {
    match error {
        WriteFailure::Definite(cause) => HeadWriteFailure::Definite(cause.into()),
        WriteFailure::Unknown(unknown) => HeadWriteFailure::Unknown(unknown),
    }
}

/// [`head_failure`] back, for a caller that knows only Logkeeper's causes.
pub fn log_failure(error: HeadWriteFailure) -> WriteFailure {
    match error {
        HeadWriteFailure::Definite(refusal) => refusal.into(),
        HeadWriteFailure::Unknown(unknown) => WriteFailure::Unknown(unknown),
    }
}

/// What `refusal` says for good, as Logkeeper describes each of them. No wildcard, so a new one is read here first.
pub(crate) fn proves(refusal: &Cause) -> Word {
    match refusal {
        // `Trimmed` is also told past the end of a segment that holds nothing committed. A reader of a segment takes that case out first.
        Cause::Trimmed { .. } | Cause::Punctured => Word::Retired,
        Cause::Ended { .. } => Word::Ended,
        Cause::Corrupted | Cause::InvalidFence | Cause::InvalidBasis
        | Cause::ChainMismatch { .. } | Cause::Equivocated { .. } | Cause::DamagedHead { .. } => Word::Damaged,
        // Its keepers gave an empty segment up. No checkpoint covers it by that alone, and one above it still may, so it is a
        // loss only for `gone_segment`, which looks there and answers with a refusal of its own.
        Cause::Lapsed
        // Keepers answer it for a segment that they don't hold, too.
        | Cause::NotFound
        // Another build may read it.
        | Cause::FormatUnsupported
        // A node with the policy that wrote it reads it.
        | Cause::OtherReplication { .. }
        | Cause::HeadMoved { .. } | Cause::Exists
        | Cause::Gap { .. } | Cause::NotFenced | Cause::Needed { .. } | Cause::PastEnd { .. } | Cause::NotLost
        | Cause::EndMismatch { .. } | Cause::SegmentKeyConflict | Cause::Busy | Cause::Full
        | Cause::NotInScope | Cause::StorageDenied { .. } | Cause::NotWriter | Cause::NotSilent { .. }
        | Cause::Fenced | Cause::Expired | Cause::UnprovenLoss | Cause::TooLarge { .. } | Cause::MemoTooLarge { .. }
        | Cause::InvalidSegmentKey | Cause::Malformed | Cause::EnvelopeMismatch { .. } | Cause::TailBeyondRoot { .. }
        | Cause::RootBeyondTail { .. } | Cause::Exhausted | Cause::EndUnrecorded | Cause::KeyUnavailable
        | Cause::Unreachable | Cause::Uncommitted { .. } => Word::NotKnown,
    }
}

/// What a caller takes from the code named `name`. A new code that says something for good is added here.
pub(crate) fn said(name: &str) -> Word {
    step::said_by_groups(
        names_one(&[crate::errors::HISTORY_LOST], name),
        names_one(&[crate::errors::HISTORY_WINDOW, crate::errors::CURSOR_EXPIRED], name),
        names_one(&[crate::errors::DATABASE_ENDED, crate::errors::RETIRED_UNBORN], name),
        names_one(&[
            REFUSED_FAULT, FENCE_CERTIFICATE, LOG_CORRUPTED, LOG_HISTORY_SPLIT, crate::errors::CHAIN_MISMATCH,
            crate::errors::WRITER_EQUIVOCATED, crate::errors::HEAD_DAMAGED,
        ], name),
    )
}

/// Whether `name` is that of one of `codes`.
fn names_one(codes: &[Code], name: &str) -> bool {
    codes.iter().any(|code| step::same_name(code.name.as_bytes(), name.as_bytes()))
}

/// `told`, or that nothing is known now if `told` says more than what is proved.
fn weighed(proved: Word, told: Anomaly) -> Anomaly {
    let word = step::carried(told.is_gone(), said(told.code.name));
    if may_tell(proved, word) { return told; }
    Anomaly::from_code(REFUSED_UNAVAILABLE, told.message.unwrap_or_default())
}

/// What the error of an opening says of its record. A stopped task and a damaged key home have the kind of a damaged record,
/// and the record may be whole.
pub(crate) fn unopened(error: &Anomaly) -> Word {
    let passes = matches!(error.category(), AnomalyCategory::Unavailable | AnomalyCategory::Busy | AnomalyCategory::Interrupted
        | AnomalyCategory::Conflict | AnomalyCategory::Forbidden);
    let beside = step::beside_record(
        error.code == rtdb_blob::error::KEY_HOME_DAMAGED, error.code == rtdb_blob::error::INVALID_INVENTORY,
        error.code == rtdb_blob::error::TASK,
    );
    word::unopened(passes, beside)
}

pub fn moving(id: uuid::Uuid) -> Anomaly {
    Anomaly::from_code(crate::errors::MOVING, "The database is moving")
        .with_context("move-id", id.to_string().into())
}

/// Whether the head slot of the database holds the mark of a birth that will never happen. The register shows that mark as
/// what it is to a log: one that ended before its first record ([`crate::unborn::retired_head`]).
pub fn is_retired_unborn(refusal: &Cause) -> bool {
    matches!(refusal, Cause::Ended { current } if is_retired_head(current))
}

/// [`is_retired_unborn`] of the head itself, as Logkeeper's own read of the register returns it.
pub fn is_retired_head(head: &Versioned<Head>) -> bool {
    let Head::Ended { cause: EndCause::Closed { last, held, memo, .. }, .. } = &head.value else { return false };
    step::retired_before_birth(last.is_some(), held.is_some(), memo.as_ref(), crate::unborn::UNBORN_MEMO)
}

/// Return the refusal from reading the end when the head and its annex disagree.
/// Preserve a retirement before birth, which has no terminal annex.
pub(crate) fn read_end(error: Cause) -> Cause {
    match error {
        _ if is_retired_unborn(&error) => error,
        Cause::Ended { ref current } => refusal_w40_step::told_end(head_end(current).err(), error),
        other => other,
    }
}

/// RTDB refused a seal because its predecessor is quarantined. It is final: the head waits for its resolution. A caller that
/// knows only Logkeeper's causes sees [`Cause::NotWriter`] there, and that writer can't go on either.
pub fn refused_by_quarantine<E: Clone + IntoHeadWriteFailure>(error: &E) -> bool {
    let reply = match error.clone().into_head_write_failure() {
        HeadWriteFailure::Definite(refusal) => match refusal {
            HeadRefusal::Ruled(Ruling::Quarantined) => WriteReply::Quarantined,
            HeadRefusal::Log(Cause::NotWriter) => WriteReply::NotWriter,
            HeadRefusal::Ruled(_) | HeadRefusal::Log(_) => WriteReply::OtherRefusal,
        },
        HeadWriteFailure::Unknown(_) => WriteReply::Unknown,
    };
    step::quarantine(reply)
}

/// Whether evidence is sound and only this node can't judge it. A node that has the extension, or the replication policy, reads it.
pub fn read_elsewhere(error: &Anomaly) -> bool {
    error.code.is_one_of(&[FRAME_EXTENSION_UNSUPPORTED, rtdb_frame_evidence::errors::REPLICATION_DIFFERS])
}

/// A failed read of an archived genesis or a destruction record. Absence is
/// reported by the reader as Ok(None). An error must never certify absence.
pub fn evidence_read_error(error: Anomaly) -> Cause {
    match refusal_w35_step::ground(register_denial(&error, ObjectOperation::Get), read_elsewhere(&error)) {
        Ground::Denied(denial) => return crate::scoped_head::read_error(denial),
        Ground::Elsewhere => return unread_evidence(error).into(),
        Ground::Category => {}
    }
    match error.category() {
        AnomalyCategory::Forbidden => Cause::NotInScope,
        AnomalyCategory::Busy | AnomalyCategory::Conflict => Cause::Busy,
        AnomalyCategory::Unsupported => Cause::FormatUnsupported,
        AnomalyCategory::Unavailable | AnomalyCategory::Interrupted | AnomalyCategory::NotFound => Cause::Unreachable,
        AnomalyCategory::Incorrect | AnomalyCategory::Fault => {
            if refusal_w33_step::condemns(unopened(&error)) { Cause::Corrupted } else { Cause::Unreachable }
        }
    }
}

/// The refusal of evidence on a head that did not decode or verify. Sound evidence that this node can't judge is never told
/// as damaged.
pub(crate) fn unread_evidence(error: Anomaly) -> HeadRefusal {
    if step::told_as_damaged(read_elsewhere(&error)) { return Cause::Corrupted.into(); }
    Ruling::Unread(Box::new(error)).into()
}

fn ruling_row(ruling: Ruling) -> Anomaly {
    let (code, message) = match ruling {
        Ruling::Moving(id) => return moving(id),
        Ruling::Unread(why) => return *why,
        Ruling::Resuming => (crate::errors::RESUMING, "The keeper has selected a Resume".to_owned()),
        Ruling::Quarantined =>
            (crate::errors::WRITER_QUARANTINED, "The head is quarantined after a writer equivocation".to_owned()),
        Ruling::OtherRetirement(db) =>
            (crate::errors::FORK_DISPOSITION, format!("Another decision retired database {db} before its birth")),
        Ruling::EvidenceMissing(key) => (crate::errors::EVIDENCE_MISSING, key),
        Ruling::LineageStampsFull => (crate::errors::LINEAGE_STAMPS_FULL, format!(
            "This database already keeps the fences of {} lineages", crate::head_annex::MAX_LINEAGE_STAMPS,
        )),
        Ruling::HistoryLost(detail) => (crate::errors::HISTORY_LOST, detail),
    };
    Anomaly::from_code(code, message)
}

/// The storage provider denied `operation` on `object`: the one typed storage permission refusal, whether Logkeeper's
/// `StorageDenied` or RTDB's own store reported it. It is definite and never retried, and never reads as absence.
pub fn storage_denied(operation: ObjectOperation, object: String) -> Anomaly {
    Anomaly::from_code(rtdb_blob::error::PERMISSION_DENIED, format!("Storage denied {operation} of {object}"))
        .with_context("operation", serde_json::Value::String(operation.to_string()))
        .with_context("object", serde_json::Value::String(object))
}

/// The Logkeeper register denial `error` carries when it is a storage permission refusal, so a port that hands an
/// RTDB anomaly back to Logkeeper keeps it typed instead of folding it into a retried `Failed`. An RTDB store denial
/// names only its key, so `operation` names the request the port was making.
pub fn register_denial(error: &Anomaly, operation: ObjectOperation) -> Option<RegisterError> {
    if error.code != rtdb_blob::error::PERMISSION_DENIED {
        return None;
    }
    let text = |name: &str| error.context.get(name).and_then(serde_json::Value::as_str);
    let operation = refusal_w35_step::denied_operation(text("operation").and_then(named_operation), operation);
    let object = step::denied_object(text("object"), text("key"), text("path"));
    Some(RegisterError::denied(operation, object.unwrap_or_default()))
}

fn named_operation(name: &str) -> Option<ObjectOperation> {
    OBJECT_OPERATIONS.into_iter().find(|known| step::same_name(known.to_string().as_bytes(), name.as_bytes()))
}

const OBJECT_OPERATIONS: [ObjectOperation; 5] =
    [ObjectOperation::Get, ObjectOperation::Put, ObjectOperation::Delete, ObjectOperation::List, ObjectOperation::Versioning];

/// The message of evidence that did not verify. A CA that the deployment no longer names has the same effect as damage,
/// and an operator can undo it, so the message says how to tell and what to do.
pub fn unverified(what: &str) -> String {
    format!(
        "{what}. The data need not be damaged: if the cell's CA was changed, its former CA may be missing here. The log of \
         this process then names that CA as the issuer. Check retiredTrust and the retirement time on every node and keeper. \
         Keep retired CAs out of live trust"
    )
}

pub fn fence_refused() -> Anomaly {
    Anomaly::from_code(
        crate::errors::FENCE_CERTIFICATE, unverified("The evidence of a head does not admit the end and chain that it records"),
    )
}

/// Refuses evidence whose segment has `members` of another replication policy than this node runs. It is sound, so whoever goes
/// on to call it damaged asks this first. Ask it of the newest segment of a chain alone: one log has one policy, so another one
/// further down is damage.
pub fn same_policy(verifier: &dyn EvidenceVerifier, members: &[Member]) -> Result<()> {
    logkeeper_proto::Cause::refuse_other(verifier.now().replication(), members).map_err(log_error)
}

/// The basis of a head was refused as `refusal`. All of it says that the evidence is no evidence, but for evidence of another
/// replication policy.
pub fn basis_refused(refusal: Cause) -> Anomaly {
    match refusal {
        Cause::OtherReplication { .. } => log_error(refusal),
        _ => fence_refused(),
    }
}

/// A definite refusal: the call changed nothing it was asked to change.
/// Logkeeper reduces a keeper's ClockAhead on append or fence as a member fault.
/// Its public refusal is Unreachable when there is no quorum and the outcome is definite.
pub fn log_error<E: Into<HeadRefusal>>(error: E) -> Anomaly {
    match error.into() {
        HeadRefusal::Ruled(ruling) => ruling_row(ruling),
        HeadRefusal::Log(cause) => {
            let cause = read_end(cause);
            weighed(proves(&cause), error_row(cause))
        }
    }
}

pub(crate) fn request_for(access: logkeeper_proto::StorageAccess) -> ObjectOperation {
    match access {
        logkeeper_proto::StorageAccess::Read => ObjectOperation::Get,
        logkeeper_proto::StorageAccess::Write => ObjectOperation::Put,
    }
}

type Observation<'a> = Observed<(ObjectOperation, &'a str)>;

/// Each external variant enters one family. Only a denial needs its original text.
fn observation(error: &Cause) -> Observation<'_> {
    match error {
        Cause::Ended { current } => refusal_w43_step::ended_step(is_retired_head(current)),
        Cause::StorageDenied { access, object } => Observed::Denied((request_for(*access), object)),
        Cause::InvalidFence | Cause::InvalidBasis | Cause::HeadMoved { .. } | Cause::TailBeyondRoot { .. }
        | Cause::RootBeyondTail { .. } | Cause::ChainMismatch { .. } | Cause::EndMismatch { .. }
        | Cause::DamagedHead { .. } => head_observation(error),
        Cause::NotFenced | Cause::Needed { .. } | Cause::Trimmed { .. } | Cause::Punctured
        | Cause::NotFound | Cause::NotLost | Cause::UnprovenLoss => history_observation(error),
        Cause::Malformed | Cause::EnvelopeMismatch { .. } | Cause::Corrupted | Cause::FormatUnsupported
        | Cause::OtherReplication { .. } | Cause::Equivocated { .. } | Cause::TooLarge { .. }
        | Cause::MemoTooLarge { .. } | Cause::InvalidSegmentKey => record_observation(error),
        Cause::Busy | Cause::Full | Cause::Unreachable | Cause::Uncommitted { .. } | Cause::Lapsed
        | Cause::KeyUnavailable | Cause::Exhausted | Cause::EndUnrecorded => availability_observation(error),
        Cause::Exists | Cause::Gap { .. } | Cause::PastEnd { .. }
        | Cause::SegmentKeyConflict | Cause::NotInScope | Cause::NotWriter | Cause::NotSilent { .. }
        | Cause::Fenced | Cause::Expired => authority_observation(error),
    }
}

fn head_observation(error: &Cause) -> Observation<'_> {
    match error {
        Cause::HeadMoved { .. } => Observed::HeadMoved,
        Cause::TailBeyondRoot { .. } => Observed::TailBeyondRoot,
        Cause::RootBeyondTail { .. } => Observed::RootBeyondTail,
        Cause::ChainMismatch { .. } => Observed::ChainMismatch,
        Cause::EndMismatch { .. } => Observed::EndMismatch,
        Cause::DamagedHead { .. } => Observed::DamagedHead,
        _ => Observed::InvalidFence,
    }
}

fn history_observation(error: &Cause) -> Observation<'_> {
    match error {
        Cause::NotFenced | Cause::Needed { .. } => Observed::Needed,
        Cause::Trimmed { .. } => Observed::Trimmed,
        Cause::Punctured => Observed::Punctured,
        Cause::NotLost => Observed::NotLost,
        Cause::UnprovenLoss => Observed::UnprovenLoss,
        // A keeper can lack a segment. Only the head register can say that the database is absent.
        _ => Observed::NotFound,
    }
}

fn record_observation(error: &Cause) -> Observation<'_> {
    match error {
        Cause::Malformed | Cause::EnvelopeMismatch { .. } => Observed::Malformed,
        Cause::Corrupted => Observed::Corrupted,
        Cause::FormatUnsupported => Observed::FormatUnsupported,
        Cause::OtherReplication { .. } => Observed::OtherReplication,
        Cause::Equivocated { .. } => Observed::Equivocated,
        Cause::TooLarge { .. } => Observed::TooLarge,
        _ => Observed::Incorrect,
    }
}

fn availability_observation(error: &Cause) -> Observation<'_> {
    match error {
        Cause::Busy => Observed::Busy,
        Cause::Full => Observed::Full,
        Cause::Unreachable | Cause::Uncommitted { .. } => Observed::Unreachable,
        Cause::Exhausted => Observed::Exhausted,
        Cause::EndUnrecorded => Observed::EndUnrecorded,
        _ => Observed::Unavailable,
    }
}

fn authority_observation(error: &Cause) -> Observation<'_> {
    match error {
        Cause::Exists => Observed::Exists,
        Cause::Gap { .. } => Observed::Gap,
        Cause::NotInScope => Observed::Scope,
        Cause::NotWriter | Cause::NotSilent { .. } | Cause::Fenced | Cause::Expired => Observed::NoWriter,
        _ => Observed::Conflict,
    }
}

fn error_row(error: Cause) -> Anomaly {
    match refusal_w43_step::definite(observation(&error)) {
        Definite::Fence => fence_refused(),
        Definite::Unsettled => Anomaly::from_code(crate::errors::ROOT_UNSETTLED, format!("{error:?}; the park retries")),
        Definite::Denied((operation, object)) => storage_denied(operation, object.to_owned()),
        Definite::Corrupted => Anomaly::from_code(REFUSED_FAULT, unverified("Corrupted: a record of the log or its evidence did not verify")),
        Definite::EndUnrecorded => Anomaly::from_code(
            crate::errors::LOG_END_UNRECORDED,
            "The installed history no longer records the segment end. Resolve the append from its application receipt",
        ).with_prior_use_unknown(),
        Definite::Request(code) => Anomaly::from_code(request_code(code), format!("{error:?}")),
        Definite::Evidence(code) => Anomaly::from_code(evidence_code(code), format!("{error:?}")),
    }
}

fn request_code(code: RequestCode) -> Code {
    match code {
        RequestCode::Conflict => REFUSED_CONFLICT,
        RequestCode::Busy => REFUSED_BUSY,
        RequestCode::Ended => crate::errors::DATABASE_ENDED,
        RequestCode::RetiredUnborn => crate::errors::RETIRED_UNBORN,
        RequestCode::NotFound => REFUSED_NOT_FOUND,
        RequestCode::Scope => LOG_SCOPE,
        RequestCode::Forbidden => REFUSED_FORBIDDEN,
        RequestCode::Incorrect => REFUSED_INCORRECT,
    }
}

fn evidence_code(code: EvidenceCode) -> Code {
    match code {
        EvidenceCode::Malformed => LOG_MALFORMED_REQUEST,
        EvidenceCode::Format => crate::errors::LOG_FORMAT,
        EvidenceCode::DamagedHead => crate::errors::HEAD_DAMAGED,
        EvidenceCode::Replication => rtdb_frame_evidence::errors::REPLICATION_DIFFERS,
        EvidenceCode::Fault => REFUSED_FAULT,
        EvidenceCode::Exhausted => crate::errors::LOG_EXHAUSTED,
        EvidenceCode::Unavailable => REFUSED_UNAVAILABLE,
    }
}

/// A write's failure: a definite refusal as [`log_error`] maps it, or an outcome nobody settled, which the caller resolves
/// by re-reading the head (a seal, create or adopt) or by its writer's reseal (an append) before it acts again.
pub fn write_error(error: impl IntoHeadWriteFailure) -> Anomaly {
    match error.into_head_write_failure() {
        HeadWriteFailure::Definite(refusal) => log_error(refusal),
        HeadWriteFailure::Unknown(unknown) => Anomaly::from_code(crate::errors::LOG_UNKNOWN, format!("The log may or may not have applied the write ({:?})", unknown.cause)),
    }
}

/// Checks a head value read from a register before anything acts on it: following its `successor`, adopting it,
/// answering `Gone` or `Elsewhere` from it, waking, restoring, reading or forking from it, a timer settling on it. The
/// register's compare-and-set cannot inspect values (the TLA+ round-2 reader rule), so every reader checks the
/// evidence that a sealed or an ended head carries rather than trust whoever wrote it: [`DatabaseLog::check_head`], under the cell
/// CA's verifier. Refuses [`crate::errors::FENCE_CERTIFICATE`] when:
/// - the basis does not admit the position and chain the head records: a fence certificate whose replies are not from
///   distinct members of the sealed segment under keeper identities the cell CA issued, a quorum's certificate on a
///   declared loss or a minority's anywhere else, or an empty log off position zero. A head stripped of its evidence has none of these to show.
///
/// Evidence of another replication policy is sound and refused as [`rtdb_frame_evidence::errors::REPLICATION_DIFFERS`].
///
/// An open head must name this database, its exact segment and the writer of that genesis.
/// Checks `head`, a head of `log`'s database, and settles by it every tail of the database this process served before
/// its end was recorded ([`rtdb_served::served::Revocations::settle`]): only a checked head names a loss's frontier.
pub fn checked_head(log: &DatabaseLog, head: &Head) -> Result<()> {
    log.check_head(head).map_err(basis_refused)?;
    log.claims().settle(&log.db, head);
    Ok(())
}

/// The head register was read and holds no head for the database: it does not exist. Only the reader of the register says so.
pub fn no_head() -> Anomaly {
    Anomaly::from_code(crate::errors::UNKNOWN_DATABASE, "The database has no head")
}

pub fn no_writer() -> Anomaly {
    Anomaly::from_code(crate::errors::NO_WRITER, "This node has no active writer epoch")
}

/// A log refusal as the anomaly a caller of the writer's entry points sees.
pub fn log_anomaly<E: Into<HeadRefusal>>(error: E) -> Anomaly {
    match error.into() {
        HeadRefusal::Ruled(ruling) => ruling_row(ruling),
        HeadRefusal::Log(cause) => {
            let cause = read_end(cause);
            weighed(proves(&cause), anomaly_row(cause))
        }
    }
}

fn anomaly_row(error: Cause) -> Anomaly {
    match refusal_w43_step::writer(observation(&error)) {
        Writer::Log => crate::log_error(error),
        Writer::Fence => fence_refused(),
        Writer::Gone(end) => gone_anomaly(end),
        Writer::NoWriter => no_writer(),
        Writer::Busy => Anomaly::from_code(crate::errors::LOG_BUSY, "The log is throttling"),
        Writer::Unavailable => Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, "The log did not answer"),
        Writer::Head(report) => head_anomaly(report),
        Writer::Segment(report) => segment_anomaly(report),
    }
}

fn gone_anomaly(end: Gone) -> Anomaly {
    match end {
        Gone::Ended => Anomaly::gone("The database has ended"),
        Gone::RetiredUnborn => Anomaly::gone("The database reservation was permanently retired before birth"),
    }
}

fn head_anomaly(report: HeadReport) -> Anomaly {
    match report {
        HeadReport::Moved => Anomaly::from_code(crate::errors::HEAD_MOVED, "The head moved since it was read"),
        HeadReport::TailBeyondRoot => Anomaly::from_code(crate::errors::TAIL_BEYOND_ROOT, "The log recovered records past the root"),
        HeadReport::RootBeyondTail => Anomaly::from_code(crate::errors::ROOT_BEYOND_TAIL, "A root claims positions the log does not hold"),
        HeadReport::ChainMismatch => Anomaly::from_code(crate::errors::CHAIN_MISMATCH, "A park names a log chain digest other than the one its fence recovered"),
        HeadReport::EndMismatch => Anomaly::from_code(crate::errors::END_MISMATCH, "The log recovered an end other than the one the terminal seal expected"),
        HeadReport::NotLost => Anomaly::from_code(crate::errors::NOT_LOST, "A quorum of the segment answered its fence: nothing is lost, so seal or fail over instead"),
        HeadReport::UnprovenLoss => Anomaly::from_code(crate::errors::UNPROVEN_LOSS, "A declared loss needs evidence naming a lost quorum"),
        HeadReport::Exists => Anomaly::from_code(crate::errors::DATABASE_EXISTS, "The database already has a head"),
    }
}

fn segment_anomaly(report: SegmentReport) -> Anomaly {
    match report {
        SegmentReport::Equivocated => Anomaly::from_code(crate::errors::WRITER_EQUIVOCATED, "An append's seal equivocates with one the keepers hold under the writer's key"),
        SegmentReport::Exhausted => crate::segment_log::log_exhausted(),
        SegmentReport::Corrupted => Anomaly::from_code(crate::errors::LOG_FORMAT, unverified("The log served a value that this build cannot read or verify")),
        // Logkeeper answers this for a keeper's `QuietTooLong` as well, and gives no reason.
        SegmentReport::FormatUnsupported => Anomaly::from_code(crate::errors::LOG_FORMAT,
            "A build does not support the log's format, or this node's keepers.quietMs is above the keepers' quiet_ms. \
             To raise the window, change the keepers of all zones first, then the nodes"),
        SegmentReport::Needed => Anomaly::from_code(crate::errors::SEGMENT_NEEDED, "The database still needs the segment"),
        SegmentReport::Trimmed => Anomaly::from_code(crate::errors::HISTORY_WINDOW, "The read is below what the log retains; its records are in the root a trim was covered by"),
        // A decided drop, never an outage: its records are in the root that covered the drop.
        SegmentReport::Punctured => Anomaly::from_code(crate::errors::HISTORY_WINDOW, "The segment was dropped; its records are in the root that covered the drop"),
    }
}

/// A log write's failure as the anomaly a caller of the writer's entry points sees: a definite refusal as
/// [`log_anomaly`] maps it, and an outcome nobody settled as [`crate::errors::LOG_UNKNOWN`], which the caller settles by re-reading
/// the head before it acts on the write.
pub fn write_anomaly(error: impl IntoHeadWriteFailure) -> Anomaly {
    match error.into_head_write_failure() {
        HeadWriteFailure::Definite(refusal) => log_anomaly(refusal),
        HeadWriteFailure::Unknown(unknown) => Anomaly::from_code(crate::errors::LOG_UNKNOWN, format!("The log may or may not have applied the write ({:?})", unknown.cause)),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use bytes::Bytes;
    use {logkeeper_contract::{BatchSeal, Lsn, Signature}, logkeeper_proto::UnknownCause};

    use rtdb_frame_evidence::errors::FRAME_HEADER;
    use rtdb_value::error::{FaultKind, Kind, Retry};

    use super::*;
    use crate::segment_log::SegmentLogError;

    #[test]
    fn a_failed_evidence_read_keeps_the_reason_for_refusal() {
        use rtdb_blob::error::{CORRUPT_UNIT, READ_QUEUE_FULL, REMOTE, TASK};

        let denied = Cause::StorageDenied { access: logkeeper_proto::StorageAccess::Read, object: "archive/segment".to_owned() };
        assert_eq!(evidence_read_error(log_error(denied.clone())), denied);
        assert_eq!(evidence_read_error(crate::seal_pack::malformed()), Cause::Corrupted);
        for (code, expected) in [(CORRUPT_UNIT, Cause::Corrupted), (READ_QUEUE_FULL, Cause::Busy),
            (REMOTE, Cause::Unreachable), (TASK, Cause::Unreachable)] {
            assert_eq!(evidence_read_error(Anomaly::from_code(code, "reading evidence")), expected);
        }
        assert_eq!(evidence_read_error(rtdb_frame_evidence::frame_header::extension_unsupported()), Cause::FormatUnsupported);
    }

    #[test]
    fn evidence_that_needs_an_extension_is_not_told_as_damaged() {
        let told = log_error(unread_evidence(rtdb_frame_evidence::frame_header::extension_unsupported()));
        assert_eq!(told.code, FRAME_EXTENSION_UNSUPPORTED);
        assert_eq!(said(told.code.name), Word::NotKnown);
        assert_eq!(unread_evidence(Anomaly::from_code(FRAME_HEADER, "")), Cause::Corrupted.into());
    }

    #[test]
    fn a_damaged_head_is_told_as_damaged_and_one_of_another_policy_never_is() {
        use logkeeper_contract::{LogId, Replication};
        use rtdb_value::error::UnavailableKind;

        let damaged = Cause::DamagedHead { log: LogId(1) };
        assert_eq!(proves(&damaged), Word::Damaged);
        let other = Cause::OtherReplication { written: Replication::LocalSingleKeeper, here: Replication::Standard };
        assert_eq!((proves(&other), said(rtdb_frame_evidence::errors::REPLICATION_DIFFERS.name)), (Word::NotKnown, Word::NotKnown));
        assert_eq!(rtdb_frame_evidence::errors::REPLICATION_DIFFERS.kind, Kind::Unavailable(UnavailableKind::ReplicationDiffers));
        for (refusal, code) in [(damaged, crate::errors::HEAD_DAMAGED), (other, rtdb_frame_evidence::errors::REPLICATION_DIFFERS)] {
            assert_eq!(log_error(refusal.clone()).code, code);
            assert_eq!(log_anomaly(refusal.clone()).code, code);
            assert_eq!(basis_refused(refusal.clone()).code,
                if code == crate::errors::HEAD_DAMAGED { FENCE_CERTIFICATE } else { code.clone() });
            assert_eq!(crate::segment_log::segment_log_error(crate::segment_log::log_error(refusal)).code, code);
        }
        let evidence = log_error(Cause::OtherReplication { written: Replication::Standard, here: Replication::LocalSingleKeeper });
        assert_eq!(log_error(unread_evidence(evidence)).code, rtdb_frame_evidence::errors::REPLICATION_DIFFERS);
    }

    #[test]
    fn a_rebound_seal_envelope_refuses_changed_annex_bytes() {
        use {logkeeper_contract::{ClusterId, HeadVersion, LogId, LogRef}, logkeeper_proto::{Next, SealAnnex, SealEnvelope}};

        let log = LogRef {
            cluster: ClusterId::new("cell").unwrap(),
            owner: logkeeper_testkit::test_group("pool"),
            log: LogId(1),
        };
        let version = HeadVersion(4);
        let next = Next::Open { checkpoint: None, last_allowed: None };
        let prepared = SealEnvelope::new(&log, version, next.clone()).with_annex(bytes::Bytes::from_static(b"selected"));
        let changed = prepared.clone().with_annex(bytes::Bytes::from_static(b"substituted"));
        let refusal = SealEnvelope::bound(log, version, next, SealAnnex::Set(bytes::Bytes::from_static(b"substituted")), None, None, prepared.digest())
            .unwrap_err();
        assert_eq!(refusal, Cause::EnvelopeMismatch { digest: changed.digest() });
        let anomaly = write_anomaly(refusal.into());
        assert_eq!(anomaly.code, LOG_MALFORMED_REQUEST);
        assert!(anomaly.message.unwrap().contains("EnvelopeMismatch"));
    }

    #[test]
    fn every_ruling_keeps_its_own_code_and_says_no_more_to_a_caller_that_knows_only_logkeeper() {
        let other = || Box::new(rtdb_frame_evidence::frame_header::extension_unsupported());
        for (ruling, code, told) in [
            (Ruling::Moving(uuid::Uuid::from_u128(1)), crate::errors::MOVING, Refusal::Transient),
            (Ruling::Resuming, crate::errors::RESUMING, Refusal::Transient),
            (Ruling::Quarantined, crate::errors::WRITER_QUARANTINED, Precondition::Fenced.into()),
            (Ruling::OtherRetirement(uuid::Uuid::from_u128(1)), crate::errors::FORK_DISPOSITION, Precondition::AlreadyExists.into()),
            (Ruling::EvidenceMissing("key".into()), crate::errors::EVIDENCE_MISSING, Precondition::NotFound.into()),
            (Ruling::Unread(other()), FRAME_EXTENSION_UNSUPPORTED, Precondition::Unsupported.into()),
            (Ruling::HistoryLost("records 3 to 5".into()), crate::errors::HISTORY_LOST, Refusal::Transient),
        ] {
            assert_eq!(log_error(ruling.clone()).code, code);
            assert_eq!(log_anomaly(ruling.clone()).code, code);
            assert_eq!(HeadRefusal::from(ruling.clone()).told(Lsn(3)), told);
            let cause = Cause::from(ruling);
            assert_eq!(Refusal::about(&cause, Lsn(3)), told);
            assert_eq!(proves(&cause), Word::NotKnown);
        }
    }

    #[test]
    fn a_reservation_that_was_retired_unborn_has_ended_and_a_drop_is_never_one() {
        let child = crate::memory::named("cell", "pool").db(uuid::Uuid::from_u128(7));
        let unborn = Cause::Ended { current: Box::new(crate::unborn::retired_head(&crate::log_address::log_ref(&child)).into()) };
        assert_eq!((proves(&unborn), log_error(unborn.clone()).code), (Word::Ended, crate::errors::RETIRED_UNBORN));
        assert!(is_retired_unborn(&unborn) && log_anomaly(unborn).is_gone());
        let dropped = Cause::Ended { current: Box::new(crate::ended::fixtures::closed(&[])) };
        assert!(!is_retired_unborn(&dropped));
        assert_eq!(log_error(dropped.clone()).code, crate::errors::DATABASE_ENDED);
        assert!(log_anomaly(dropped).is_gone());
    }

    #[test]
    fn unverified_evidence_directs_operators_to_historical_trust() {
        for refusal in [Cause::Corrupted, Cause::InvalidBasis, Cause::InvalidFence] {
            for error in [log_error(refusal.clone()), log_anomaly(refusal)] {
                assert!(error.message.unwrap().contains("Check retiredTrust"));
            }
        }
    }

    #[test]
    fn a_dropped_segment_is_a_history_window_and_a_lapsed_one_alone_is_no_loss() {
        assert_eq!(log_anomaly(Cause::Punctured).code, crate::errors::HISTORY_WINDOW);
        // A checkpoint above it may cover it. `HistoryLoss::into_refusal` names the loss once nothing does.
        assert_eq!(log_anomaly(Cause::Lapsed).code, REFUSED_UNAVAILABLE);
        assert_eq!(log_error(Cause::Lapsed).code, REFUSED_UNAVAILABLE);
        assert_eq!(crate::segment_log::log_error(Cause::Lapsed), SegmentLogError::Unavailable);
        assert_eq!(log_error(Cause::Punctured).code, REFUSED_NOT_FOUND);
        assert_ne!(log_anomaly(Cause::Punctured).code, crate::errors::LOG_UNAVAILABLE);
    }

    #[test]
    fn an_answer_that_is_not_known_is_never_told_as_damage() {
        assert_eq!(log_error(Cause::FormatUnsupported).code, crate::errors::LOG_FORMAT);
        assert_eq!(crate::segment_log::log_error(Cause::InvalidSegmentKey), SegmentLogError::Malformed);
        assert_eq!(weighed(Word::NotKnown, Anomaly::from_code(REFUSED_FAULT, "a row says too much")).code, REFUSED_UNAVAILABLE);
        for code in [
            rtdb_blob::error::KEY_HOME_BUSY, rtdb_blob::error::KEY_HOME_UNSETTLED, rtdb_blob::error::KEY_HOME_DAMAGED,
            rtdb_blob::error::PERMISSION_DENIED, rtdb_blob::error::UNIT_KEY_MISSING, rtdb_blob::error::TASK,
        ] {
            assert_eq!(unopened(&Anomaly::from_code(code.clone(), "the key was not read")), Word::NotKnown, "{code:?}");
        }
        for code in [LOG_CORRUPTED, rtdb_blob::error::CORRUPT_UNIT, rtdb_blob::error::UNIT_UNREADABLE] {
            assert_eq!(unopened(&Anomaly::from_code(code.clone(), "the record")), Word::Damaged, "{code:?}");
        }
    }

    #[test]
    fn a_refusal_of_a_segment_never_says_that_the_database_does_not_exist() {
        use rtdb_value::error::{Kind, NotFoundKind};
        let absent = [Kind::NotFound(NotFoundKind::Database).code(), public::NO_HEAD.code()];
        for refusal in [Cause::NotFound, Cause::Punctured, Cause::Trimmed { base: logkeeper_contract::Lsn(4) }] {
            let segment = crate::segment_log::segment_log_error(crate::segment_log::log_error(refusal.clone()));
            for error in [log_error(refusal.clone()), log_anomaly(refusal), segment] {
                assert!(!error.is_gone() && !absent.contains(&error.code.public_code()), "{error:?}");
            }
        }
        assert_eq!(no_head().code.detail, Some(public::NO_HEAD));
    }

    #[test]
    fn out_of_scope_is_permission_denied_at_every_log_boundary() {
        let append = crate::segment_log::write_error(WriteFailure::Definite(Cause::NotInScope));
        assert_eq!(append, SegmentLogError::NotInScope);
        for error in [log_error(Cause::NotInScope), log_anomaly(Cause::NotInScope), crate::segment_log::segment_log_error(append)] {
            assert_eq!(error.code, crate::errors::LOG_SCOPE);
            assert_eq!(error.category(), AnomalyCategory::Forbidden);
        }
        let not_writer = crate::segment_log::log_error(Cause::NotWriter);
        assert_eq!(crate::segment_log::segment_log_error(not_writer).code, crate::errors::WRITER_FENCED);
    }

    #[test]
    fn a_storage_denial_is_one_definite_typed_refusal_at_every_log_boundary() {
        let refusal = Cause::StorageDenied { access: logkeeper_proto::StorageAccess::Read, object: "dir/c/d/p/head".to_owned() };
        let segment = crate::segment_log::log_error(refusal.clone());
        for error in [log_error(refusal.clone()), log_anomaly(refusal.clone()), crate::segment_log::segment_log_error(segment)] {
            assert_eq!(error.code, rtdb_blob::error::PERMISSION_DENIED);
            assert_eq!(error.retry(), Retry::Never);
            assert_eq!(error.context["operation"], "get");
            assert_eq!(error.context["object"], "dir/c/d/p/head");
            assert_eq!(register_denial(&error, ObjectOperation::Put), Some(RegisterError::denied(ObjectOperation::Get, "dir/c/d/p/head")));
        }
        assert_eq!(register_denial(&log_error(Cause::NotWriter), ObjectOperation::Get), None);
    }

    #[test]
    fn a_denial_uses_the_first_present_text_even_when_empty() {
        let denied = Anomaly::from_code(rtdb_blob::error::PERMISSION_DENIED, "denied");
        let check = |error: &Anomaly, name: &str| {
            assert_eq!(register_denial(error, ObjectOperation::Get), Some(RegisterError::denied(ObjectOperation::Get, name)));
        };
        check(&denied, "");
        let denied = denied.with_context("path", "dir".into());
        check(&denied, "dir");
        let denied = denied.with_context("key", "dir/head".into());
        check(&denied, "dir/head");
        check(&denied.with_context("object", "".into()), "");
    }

    #[test]
    fn malformed_keeper_requests_are_final_internal_faults_at_every_log_boundary() {
        let segment = crate::segment_log::log_error(Cause::Malformed);
        assert_eq!(segment, SegmentLogError::Malformed);
        for error in [
            log_error(Cause::Malformed),
            log_anomaly(Cause::Malformed),
            crate::segment_log::segment_log_error(segment),
        ] {
            assert_eq!(error.code, crate::errors::LOG_MALFORMED_REQUEST);
            assert!(error.is(&Kind::Fault(FaultKind::Internal)));
            assert_eq!(error.retry(), Retry::Never);
        }
    }

    #[test]
    fn an_oversized_terminal_memo_is_a_definite_size_error() {
        let max = logkeeper_proto::MAX_TERMINAL_MEMO;
        let refusal = Cause::MemoTooLarge { len: max + 1 };
        assert_eq!(
            write_error(WriteFailure::Definite(refusal.clone())).category(),
            AnomalyCategory::Incorrect,
        );
        assert_eq!(
            crate::segment_log::write_error(WriteFailure::Definite(refusal)),
            crate::segment_log::SegmentLogError::TooLarge { max },
        );
    }

    fn seal(last: u64, previous_last: u64) -> BatchSeal {
        BatchSeal {
            plain_root: [0; 32],
            last: Lsn(last),
            previous_last: Lsn(previous_last),
            previous: [1; 32],
            chain: [2; 32],
            commit: Lsn(last),
            signature: Signature([3; 64]),
        }
    }

    #[test]
    fn both_forms_of_an_equivocated_append_carry_both_seals_and_leave_the_outcome_unknown() {
        let (held, sent) = (seal(3, 2), seal(3, 1));
        let definite = WriteFailure::Definite(Cause::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) });
        let unknown = WriteFailure::unknown(UnknownCause::Equivocated { held: None, sent: Box::new(sent) });
        assert_eq!(crate::segment_log::write_error(definite), SegmentLogError::Equivocated { evidence: crate::CommitConflict::new(Some(Box::new(held)), Box::new(sent)) });
        let equivocated = crate::segment_log::write_error(unknown);
        assert_eq!(equivocated, SegmentLogError::Equivocated { evidence: crate::CommitConflict::new(None, Box::new(sent)) }, "not an unavailable log, nor nothing appended");
        let anomaly = crate::segment_log::segment_log_error(equivocated);
        assert_eq!((anomaly.category(), anomaly.code.name), (AnomalyCategory::Interrupted, crate::errors::WRITER_EQUIVOCATED.name));
    }

    #[test]
    fn recovery_preserves_the_conflict_bound_and_both_signed_packets() {
        use crate::seat::{RecoveryError, SettlementFailure};
        let (held, sent) = (seal(8, 6), seal(9, 6));
        let cause = Cause::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) };
        let settlement = SettlementFailure::from(cause.clone());
        assert!(settlement.stops_writer());
        let evidence = settlement.into_anomaly().unwrap_err();
        let mut bytes = Vec::new();
        held.put(&mut bytes);
        assert_eq!(evidence.held_bytes(), Some(bytes));
        let mut bytes = Vec::new();
        sent.put(&mut bytes);
        assert_eq!(evidence.sent_bytes(), bytes);
        assert_eq!(evidence.predecessor_end(), 6);
        let unknown = WriteFailure::unknown(UnknownCause::Equivocated {
            held: Some(Box::new(held)), sent: Box::new(sent),
        });
        assert_eq!(RecoveryError::from(cause), RecoveryError::Equivocated(evidence.clone()));
        assert_eq!(RecoveryError::from(unknown), RecoveryError::Equivocated(evidence));
    }

    #[test]
    fn head_write_failures_preserve_the_refusal_or_the_unknown_cause() {
        let refusal = HeadRefusal::Ruled(Ruling::Quarantined);
        let definite = HeadWriteFailure::from(refusal.clone());
        assert_eq!(definite.definite(), Some(&refusal));
        assert!(!definite.is_unknown());
        assert!(refused_by_quarantine(&definite));

        let unknown = HeadWriteFailure::unknown(UnknownCause::Register);
        assert_eq!(unknown.definite(), None);
        assert!(unknown.is_unknown());
        assert!(!refused_by_quarantine(&unknown));
        assert_eq!(log_failure(unknown), WriteFailure::unknown(UnknownCause::Register));
    }

    #[test]
    fn an_unknown_write_is_never_reported_as_a_definite_refusal() {
        for cause in [UnknownCause::Append, UnknownCause::Register, UnknownCause::Keepers] {
            let anomaly = write_error(WriteFailure::unknown(cause));
            assert_eq!((anomaly.category(), anomaly.code.name), (AnomalyCategory::Unavailable, crate::errors::LOG_UNKNOWN.name));
        }
        assert_eq!(write_error(WriteFailure::Definite(Cause::Fenced)).category(), AnomalyCategory::Forbidden);
        assert_eq!(crate::segment_log::write_error(WriteFailure::Definite(Cause::Corrupted)), crate::segment_log::SegmentLogError::Corrupted);
        assert_eq!(log_error(Cause::Unreachable).category(), AnomalyCategory::Unavailable);
        assert_eq!(log_error(Cause::InvalidFence).code, crate::errors::FENCE_CERTIFICATE);
    }
}
