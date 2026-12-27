//! Logkeeper's refusals, and the outcome of its writes, as the anomalies the control plane reports.

use logkeeper::RegisterError;
use logkeeper_contract::{EvidenceVerifier, Head, Member, ObjectOperation, Refusal, Versioned, WriteError};
use rtdb_frame_evidence::errors::{FRAME_EXTENSION_UNSUPPORTED, FRAME_HEADER, VERSION_UNMAPPED};
use rtdb_value::error::{Anomaly, AnomalyCategory, Code, Result};

use crate::DatabaseLog;
use crate::ended::{HeadEnd, head_end};
pub(crate) use word::{Word, may_tell};
use crate::errors::{
    FENCE_CERTIFICATE, LOG_CORRUPTED, LOG_HISTORY_SPLIT, LOG_MALFORMED_REQUEST, LOG_SCOPE, RECORD_OPENING, REFUSED_BUSY,
    REFUSED_CONFLICT, REFUSED_FAULT, REFUSED_FORBIDDEN, REFUSED_INCORRECT, REFUSED_NOT_FOUND, REFUSED_UNAVAILABLE,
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
use refusal_w43_step::{Cause, Definite, Detail, EvidenceCode, Gone, HeadReport, RequestCode, SegmentReport, Writer};
use refusal_step::{self as step, Judged, Naming};
use refusal_w35_step::Ground;

/// What `refusal` says for good, as Logkeeper describes each of them. No wildcard, so a new one is read here first.
/// A refusal that a register or RTDB made itself says what its code says.
pub(crate) fn proves(refusal: &Refusal) -> Word {
    match refusal {
        // `Trimmed` is also told past the end of a segment that holds nothing committed. A reader of a segment takes that case out first.
        Refusal::Trimmed { .. } | Refusal::Punctured | Refusal::CursorExpired { .. } => Word::Retired,
        Refusal::Ended { .. } => Word::Ended,
        Refusal::Corrupted | Refusal::InvalidFence | Refusal::InvalidBasis
        | Refusal::ChainMismatch { .. } | Refusal::Equivocated { .. } | Refusal::DamagedHead { .. } => Word::Damaged,
        Refusal::JudgeRefused { code, .. } => said(code),
        // Its keepers gave an empty segment up. No checkpoint covers it by that alone, and one above it still may, so it is a
        // loss only for `gone_segment`, which looks there and answers with a refusal of its own.
        Refusal::Lapsed
        // Keepers answer it for a segment that they don't hold, too.
        | Refusal::NotFound
        // Another build may read it.
        | Refusal::FormatUnsupported
        // A node with the policy that wrote it reads it.
        | Refusal::OtherReplication { .. }
        | Refusal::WallAhead { .. } | Refusal::HeadMoved { .. } | Refusal::Exists
        | Refusal::Gap { .. } | Refusal::NotFenced | Refusal::Needed { .. } | Refusal::PastEnd { .. } | Refusal::NotLost
        | Refusal::EndMismatch { .. } | Refusal::SegmentKeyConflict | Refusal::Busy | Refusal::Full
        | Refusal::NotInScope | Refusal::StorageDenied { .. } | Refusal::NotWriter | Refusal::NotSilent { .. }
        | Refusal::Fenced | Refusal::Expired | Refusal::UnprovenLoss | Refusal::TooLarge { .. } | Refusal::MemoTooLarge { .. }
        | Refusal::InvalidSegmentKey | Refusal::Malformed | Refusal::EnvelopeMismatch { .. } | Refusal::TailBeyondRoot { .. }
        | Refusal::RootBeyondTail { .. } | Refusal::Exhausted | Refusal::EndUnrecorded | Refusal::KeyUnavailable
        | Refusal::Unreachable | Refusal::Uncommitted { .. } => Word::NotKnown,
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

/// Codes that represent a definite ruling when the head register certifies a cut.
pub(crate) const CUT_JUDGE_CODES: [Code; 8] = [
    FRAME_EXTENSION_UNSUPPORTED,
    RECORD_OPENING,
    FRAME_HEADER,
    VERSION_UNMAPPED,
    FENCE_CERTIFICATE,
    LOG_CORRUPTED,
    LOG_HISTORY_SPLIT,
    REFUSED_FAULT,
];

pub(crate) fn judge_code(code: &Code) -> &'static str {
    if *code == FRAME_EXTENSION_UNSUPPORTED {
        "FRAME_EXTENSION_UNSUPPORTED"
    } else {
        code.name
    }
}

pub fn moving(id: uuid::Uuid) -> Anomaly {
    Anomaly::from_code(crate::errors::MOVING, "The database is moving")
        .with_context("move-id", id.to_string().into())
}

/// Whether the head slot of the database holds the mark of a birth that will never happen.
pub fn is_retired_unborn(refusal: &Refusal) -> bool {
    matches!(refusal, Refusal::JudgeRefused { code, .. } if names_one(&[crate::errors::RETIRED_UNBORN], code))
}

/// `error`, or why the head that it shows as ended cannot be read. Such a head tells only that it is damaged, because a split
/// in it would otherwise be told as an end without successors.
pub(crate) fn read_end(error: Refusal) -> Refusal {
    match error {
        Refusal::Ended { ref current } => refusal_w40_step::told_end(head_end(current).err(), error),
        other => other,
    }
}

/// Whether a split ended `head`, whose end was read ([`read_end`]).
fn ended_by_split(head: &Versioned<Head>) -> bool { matches!(head_end(head), Ok(Some(HeadEnd::Split { .. }))) }

/// The head register refused a seal because its predecessor is quarantined. It is final: the head waits for its resolution.
pub fn refused_by_quarantine(error: &WriteError) -> bool {
    matches!(error, WriteError::Definite(Refusal::JudgeRefused { code, .. }) if names_one(&[crate::errors::WRITER_QUARANTINED], code))
}

/// Whether evidence is sound and only this node can't judge it. A node that has the extension, or the replication policy, reads it.
pub fn read_elsewhere(error: &Anomaly) -> bool {
    error.code.is_one_of(&[FRAME_EXTENSION_UNSUPPORTED, rtdb_frame_evidence::errors::REPLICATION_DIFFERS])
}

/// A failed read of an archived genesis or a destruction record. Absence is
/// reported by the reader as Ok(None). An error must never certify absence.
pub fn evidence_read_error(error: Anomaly) -> Refusal {
    match refusal_w35_step::ground(register_denial(&error, ObjectOperation::Get), read_elsewhere(&error)) {
        Ground::Denied(denial) => return crate::scoped_head::read_error(denial),
        Ground::Elsewhere => return unread_evidence(error),
        Ground::Category => {}
    }
    match error.category() {
        AnomalyCategory::Forbidden => Refusal::NotInScope,
        AnomalyCategory::Busy | AnomalyCategory::Conflict => Refusal::Busy,
        AnomalyCategory::Unsupported => Refusal::FormatUnsupported,
        AnomalyCategory::Unavailable | AnomalyCategory::Interrupted | AnomalyCategory::NotFound => Refusal::Unreachable,
        AnomalyCategory::Incorrect | AnomalyCategory::Fault => {
            if refusal_w33_step::condemns(unopened(&error)) { Refusal::Corrupted } else { Refusal::Unreachable }
        }
    }
}

/// The refusal of evidence on a head that did not decode or verify. Sound evidence that this node can't judge is never told
/// as damaged.
pub(crate) fn unread_evidence(error: Anomaly) -> Refusal {
    if step::told_as_damaged(read_elsewhere(&error)) { return Refusal::Corrupted; }
    Refusal::JudgeRefused { code: judge_code(&error.code).to_owned(), detail: error.message.unwrap_or_default() }
}

pub(crate) fn judge_anomaly(code: &str, detail: String) -> Anomaly {
    let known = known_judge_code(code);
    match (step::judged(names_one(&[crate::errors::MOVING], code), known.is_some()), known) {
        (Judged::Moving, _) => moving_to(&detail),
        (Judged::Known, Some(known)) => Anomaly::from_code(known, detail),
        // This build doesn't know the code, so it can't tell that something is damaged.
        (Judged::Known | Judged::Unknown, _) => Anomaly::from_code(crate::errors::LOG_FORMAT, format!("{code}: {detail}")),
    }
}

/// The refusal of a database whose move `detail` names.
fn moving_to(detail: &str) -> Anomaly {
    uuid::Uuid::parse_str(detail)
        .map_or_else(|_| Anomaly::from_code(REFUSED_FAULT, "The Move refusal has an invalid identity"), moving)
}

/// The code that a judge named `name`, if this build knows it.
fn known_judge_code(name: &str) -> Option<Code> {
    CUT_JUDGE_CODES.into_iter()
        .chain([
            crate::errors::HEAD_DAMAGED, rtdb_frame_evidence::errors::REPLICATION_DIFFERS, crate::errors::HISTORY_LOST, crate::errors::LOSS_REFUTED, crate::errors::RESUMING, crate::errors::WRITER_QUARANTINED,
            crate::errors::FORK_DISPOSITION, crate::errors::RETIRED_UNBORN, crate::errors::EVIDENCE_MISSING, crate::errors::LINEAGE_STAMPS_FULL, LOG_MALFORMED_REQUEST, LOG_SCOPE, REFUSED_BUSY, REFUSED_CONFLICT, REFUSED_FORBIDDEN, REFUSED_INCORRECT,
            REFUSED_NOT_FOUND, REFUSED_UNAVAILABLE,
        ])
        .find(|known| step::same_name(judge_code(known).as_bytes(), name.as_bytes()))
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
    let object = match step::naming(text("object").is_some(), text("key").is_some()) {
        Naming::Object => text("object"),
        Naming::Key => text("key"),
        Naming::Path => text("path"),
    };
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
    verifier.now().replication().refuse_other(members).map_err(log_error)
}

/// The basis of a head was refused as `refusal`. All of it says that the evidence is no evidence, but for evidence of another
/// replication policy.
pub fn basis_refused(refusal: Refusal) -> Anomaly {
    match refusal {
        Refusal::OtherReplication { .. } => log_error(refusal),
        _ => fence_refused(),
    }
}

/// A definite refusal: the call changed nothing it was asked to change.
/// Logkeeper reduces a keeper's ClockAhead on append or fence as a member fault.
/// Its public refusal is Unreachable when there is no quorum and the outcome is definite.
pub fn log_error(error: Refusal) -> Anomaly {
    let error = read_end(error);
    weighed(proves(&error), error_row(error))
}

type Observation<'a> = Cause<(&'a str, &'a str), (ObjectOperation, &'a str)>;

/// Each external variant enters one family. Only judgements and denials need their original text.
fn observation(error: &Refusal) -> Observation<'_> {
    match error {
        Refusal::Ended { current } => Cause::Ended(ended_by_split(current)),
        Refusal::JudgeRefused { code, detail } => Cause::Judge(is_retired_unborn(error), (code, detail)),
        Refusal::StorageDenied { operation, object } => Cause::Denied((*operation, object)),
        Refusal::InvalidFence | Refusal::InvalidBasis | Refusal::HeadMoved { .. } | Refusal::TailBeyondRoot { .. }
        | Refusal::RootBeyondTail { .. } | Refusal::ChainMismatch { .. } | Refusal::EndMismatch { .. }
        | Refusal::DamagedHead { .. } => head_observation(error),
        Refusal::NotFenced | Refusal::Needed { .. } | Refusal::Trimmed { .. } | Refusal::Punctured
        | Refusal::CursorExpired { .. } | Refusal::NotFound | Refusal::NotLost | Refusal::UnprovenLoss => history_observation(error),
        Refusal::Malformed | Refusal::EnvelopeMismatch { .. } | Refusal::Corrupted | Refusal::FormatUnsupported
        | Refusal::OtherReplication { .. } | Refusal::Equivocated { .. } | Refusal::TooLarge { .. }
        | Refusal::MemoTooLarge { .. } | Refusal::InvalidSegmentKey => record_observation(error),
        Refusal::Busy | Refusal::Full | Refusal::Unreachable | Refusal::Uncommitted { .. } | Refusal::Lapsed
        | Refusal::KeyUnavailable | Refusal::Exhausted | Refusal::EndUnrecorded => availability_observation(error),
        Refusal::WallAhead { .. } | Refusal::Exists | Refusal::Gap { .. } | Refusal::PastEnd { .. }
        | Refusal::SegmentKeyConflict | Refusal::NotInScope | Refusal::NotWriter | Refusal::NotSilent { .. }
        | Refusal::Fenced | Refusal::Expired => authority_observation(error),
    }
}

fn head_observation(error: &Refusal) -> Observation<'_> {
    match error {
        Refusal::HeadMoved { .. } => Cause::HeadMoved,
        Refusal::TailBeyondRoot { .. } => Cause::TailBeyondRoot,
        Refusal::RootBeyondTail { .. } => Cause::RootBeyondTail,
        Refusal::ChainMismatch { .. } => Cause::ChainMismatch,
        Refusal::EndMismatch { .. } => Cause::EndMismatch,
        Refusal::DamagedHead { .. } => Cause::DamagedHead,
        _ => Cause::InvalidFence,
    }
}

fn history_observation(error: &Refusal) -> Observation<'_> {
    match error {
        Refusal::NotFenced | Refusal::Needed { .. } => Cause::Needed,
        Refusal::Trimmed { .. } => Cause::Trimmed,
        Refusal::Punctured => Cause::Punctured,
        Refusal::CursorExpired { .. } => Cause::CursorExpired,
        Refusal::NotLost => Cause::NotLost,
        Refusal::UnprovenLoss => Cause::UnprovenLoss,
        // A keeper can lack a segment. Only the head register can say that the database is absent.
        _ => Cause::NotFound,
    }
}

fn record_observation(error: &Refusal) -> Observation<'_> {
    match error {
        Refusal::Malformed | Refusal::EnvelopeMismatch { .. } => Cause::Malformed,
        Refusal::Corrupted => Cause::Corrupted,
        Refusal::FormatUnsupported => Cause::FormatUnsupported,
        Refusal::OtherReplication { .. } => Cause::OtherReplication,
        Refusal::Equivocated { .. } => Cause::Equivocated,
        Refusal::TooLarge { .. } => Cause::TooLarge,
        _ => Cause::Incorrect,
    }
}

fn availability_observation(error: &Refusal) -> Observation<'_> {
    match error {
        Refusal::Busy => Cause::Busy,
        Refusal::Full => Cause::Full,
        Refusal::Unreachable | Refusal::Uncommitted { .. } => Cause::Unreachable,
        Refusal::Exhausted => Cause::Exhausted,
        Refusal::EndUnrecorded => Cause::EndUnrecorded,
        _ => Cause::Unavailable,
    }
}

fn authority_observation(error: &Refusal) -> Observation<'_> {
    match error {
        Refusal::Exists => Cause::Exists,
        Refusal::Gap { .. } => Cause::Gap,
        Refusal::NotInScope => Cause::Scope,
        Refusal::NotWriter | Refusal::NotSilent { .. } | Refusal::Fenced | Refusal::Expired => Cause::NoWriter,
        _ => Cause::Conflict,
    }
}

fn error_row(error: Refusal) -> Anomaly {
    match refusal_w43_step::definite(observation(&error)) {
        Definite::Detail(detail) => detailed_anomaly(detail),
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
        RequestCode::CursorExpired => crate::errors::CURSOR_EXPIRED,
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

fn detailed_anomaly(detail: Detail<(&str, &str)>) -> Anomaly {
    match detail {
        Detail::Split => Anomaly::ended(),
        Detail::Fence => fence_refused(),
        Detail::Judge((code, message)) => judge_anomaly(code, message.to_owned()),
    }
}

/// A write's failure: a definite refusal as [`log_error`] maps it, or an outcome nobody settled, which the caller resolves
/// by re-reading the head (a seal, create or adopt) or by its writer's reseal (an append) before it acts again.
pub fn write_error(error: WriteError) -> Anomaly {
    match error {
        WriteError::Definite(refusal) => log_error(refusal),
        WriteError::Unknown(unknown) => Anomaly::from_code(crate::errors::LOG_UNKNOWN, format!("The log may or may not have applied the write ({:?})", unknown.cause)),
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
pub fn log_anomaly(error: Refusal) -> Anomaly {
    let error = read_end(error);
    weighed(proves(&error), anomaly_row(error))
}

fn anomaly_row(error: Refusal) -> Anomaly {
    match refusal_w43_step::writer(observation(&error)) {
        Writer::Log => crate::log_error(error),
        Writer::Detail(detail) => detailed_anomaly(detail),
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
        SegmentReport::CursorExpired => Anomaly::from_code(crate::errors::CURSOR_EXPIRED, "The log feed cursor is below the retained floor"),
    }
}

/// A log write's failure as the anomaly a caller of the writer's entry points sees: a definite refusal as
/// [`log_anomaly`] maps it, and an outcome nobody settled as [`crate::errors::LOG_UNKNOWN`], which the caller settles by re-reading
/// the head before it acts on the write.
pub fn write_anomaly(error: WriteError) -> Anomaly {
    match error {
        WriteError::Definite(refusal) => log_anomaly(refusal),
        WriteError::Unknown(unknown) => Anomaly::from_code(crate::errors::LOG_UNKNOWN, format!("The log may or may not have applied the write ({:?})", unknown.cause)),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use bytes::Bytes;
    use logkeeper_contract::{BatchSeal, Lsn, Signature, UnknownCause};

    use rtdb_value::error::{FaultKind, Kind, Retry};

    use super::*;
    use crate::segment_log::SegmentLogError;

    #[test]
    fn a_failed_evidence_read_keeps_the_reason_for_refusal() {
        use rtdb_blob::error::{CORRUPT_UNIT, READ_QUEUE_FULL, REMOTE, TASK};

        let denied = Refusal::StorageDenied { operation: ObjectOperation::Get, object: "archive/segment".to_owned() };
        assert_eq!(evidence_read_error(log_error(denied.clone())), denied);
        assert_eq!(evidence_read_error(crate::seal_pack::malformed()), Refusal::Corrupted);
        for (code, expected) in [(CORRUPT_UNIT, Refusal::Corrupted), (READ_QUEUE_FULL, Refusal::Busy),
            (REMOTE, Refusal::Unreachable), (TASK, Refusal::Unreachable)] {
            assert_eq!(evidence_read_error(Anomaly::from_code(code, "reading evidence")), expected);
        }
        let unsupported = evidence_read_error(rtdb_frame_evidence::frame_header::extension_unsupported());
        assert_eq!(log_error(unsupported).code, FRAME_EXTENSION_UNSUPPORTED);
    }

    #[test]
    fn evidence_that_needs_an_extension_is_not_told_as_damaged() {
        let told = log_error(unread_evidence(rtdb_frame_evidence::frame_header::extension_unsupported()));
        assert_eq!(told.code, FRAME_EXTENSION_UNSUPPORTED);
        assert_eq!(said(told.code.name), Word::NotKnown);
        assert_eq!(unread_evidence(Anomaly::from_code(FRAME_HEADER, "")), Refusal::Corrupted);
    }

    #[test]
    fn an_ended_head_whose_split_cannot_be_read_is_told_as_damaged_and_never_as_an_end() {
        use crate::ended::fixtures::split;

        let ended = |current| Refusal::Ended { current: Box::new(current) };
        assert_eq!(log_error(ended(split(&[2, 3]))), Anomaly::ended());
        assert_eq!(log_anomaly(ended(split(&[2, 3]))), Anomaly::ended());
        assert!(matches!(crate::segment_log::log_error(ended(split(&[2, 3]))), SegmentLogError::Ended { split: true, .. }));
        for annex in [Bytes::new(), Bytes::from_static(b"damaged")] {
            let refusal = || ended(Versioned { annex: annex.clone(), ..split(&[2, 3]) });
            for told in [log_error(refusal()), log_anomaly(refusal())] { assert!(!told.is_gone() && told != Anomaly::ended()); }
            assert!(matches!(crate::segment_log::log_error(refusal()), SegmentLogError::Corrupted));
        }
    }

    #[test]
    fn a_damaged_head_is_told_as_damaged_and_one_of_another_policy_never_is() {
        use logkeeper_contract::{LogId, Replication};
        use rtdb_value::error::UnavailableKind;

        let damaged = Refusal::DamagedHead { log: LogId(1) };
        assert_eq!(proves(&damaged), Word::Damaged);
        let other = Refusal::OtherReplication { written: Replication::LocalSingleKeeper, here: Replication::Standard };
        assert_eq!((proves(&other), said(rtdb_frame_evidence::errors::REPLICATION_DIFFERS.name)), (Word::NotKnown, Word::NotKnown));
        assert_eq!(rtdb_frame_evidence::errors::REPLICATION_DIFFERS.kind, Kind::Unavailable(UnavailableKind::ReplicationDiffers));
        for (refusal, code) in [(damaged, crate::errors::HEAD_DAMAGED), (other, rtdb_frame_evidence::errors::REPLICATION_DIFFERS)] {
            assert_eq!(log_error(refusal.clone()).code, code);
            assert_eq!(log_anomaly(refusal.clone()).code, code);
            assert_eq!(basis_refused(refusal.clone()).code,
                if code == crate::errors::HEAD_DAMAGED { FENCE_CERTIFICATE } else { code.clone() });
            // It stays the same through a writer, and through a register that carries it by its code alone.
            let told = crate::segment_log::log_error(refusal);
            assert!(matches!(&told, SegmentLogError::JudgeRefused { code: named, .. } if *named == code.name));
            assert_eq!(crate::segment_log::segment_log_error(told).code, code);
        }
        let evidence = log_error(Refusal::OtherReplication { written: Replication::Standard, here: Replication::LocalSingleKeeper });
        assert_eq!(log_error(unread_evidence(evidence)).code, rtdb_frame_evidence::errors::REPLICATION_DIFFERS);
    }

    #[test]
    fn a_rebound_seal_envelope_refuses_changed_annex_bytes() {
        use logkeeper_contract::{ClusterId, HeadVersion, LogId, LogRef, Next, SealAnnex, SealEnvelope};

        let log = LogRef {
            cluster: ClusterId::new("cell").unwrap(),
            owner: logkeeper_testkit::test_group("pool"),
            log: LogId(1),
        };
        let version = HeadVersion(4);
        let next = Next::Open { checkpoint: None, last_allowed: None };
        let prepared = SealEnvelope::new(&log, version, next.clone()).with_annex(bytes::Bytes::from_static(b"selected"));
        let changed = prepared.clone().with_annex(bytes::Bytes::from_static(b"substituted"));
        let refusal = SealEnvelope::bound(log, version, next, SealAnnex::Set(bytes::Bytes::from_static(b"substituted")), None, None, None, prepared.digest())
            .unwrap_err();
        assert_eq!(refusal, Refusal::EnvelopeMismatch { digest: changed.digest() });
        let anomaly = write_anomaly(refusal.into());
        assert_eq!(anomaly.code, LOG_MALFORMED_REQUEST);
        assert!(anomaly.message.unwrap().contains("EnvelopeMismatch"));
    }

    #[test]
    fn log_refusal_codes_round_trip_with_distinct_names_and_original_details() {
        for code in [
            crate::errors::HISTORY_LOST, REFUSED_BUSY, REFUSED_CONFLICT, REFUSED_FAULT, REFUSED_FORBIDDEN, REFUSED_INCORRECT,
            REFUSED_NOT_FOUND, REFUSED_UNAVAILABLE,
        ] {
            let name = judge_code(&code);
            assert_eq!(name, code.name);
            assert_eq!(
                judge_anomaly(name, "keeper refused".to_owned()),
                Anomaly::from_code(code, "keeper refused"),
            );
        }
        let loss = crate::HistoryLoss {
            from: logkeeper_contract::Lsn(1),
            to: logkeeper_contract::Lsn(3),
            evidence: crate::HistoryLossEvidence::Lapsed {
                segment: logkeeper_contract::SegmentId(9),
            },
        };
        let refusal = loss.into_refusal();
        assert_eq!(log_error(refusal.clone()).code, crate::errors::HISTORY_LOST);
        assert_eq!(log_anomaly(refusal).code, crate::errors::HISTORY_LOST);
    }

    #[test]
    fn a_reservation_that_was_retired_unborn_has_ended_and_missing_evidence_says_nothing_of_the_database() {
        let refused = |code: &Code| Refusal::JudgeRefused { code: code.name.to_owned(), detail: String::new() };
        let unborn = refused(&crate::errors::RETIRED_UNBORN);
        assert_eq!((proves(&unborn), log_error(unborn.clone()).code), (Word::Ended, crate::errors::DATABASE_ENDED));
        assert!(is_retired_unborn(&unborn) && log_anomaly(unborn).is_gone());
        let missing = refused(&crate::errors::EVIDENCE_MISSING);
        assert_eq!(proves(&missing), Word::NotKnown);
        for error in [log_error(missing.clone()), log_anomaly(missing)] {
            assert_eq!(error.code, crate::errors::EVIDENCE_MISSING);
        }
    }

    #[test]
    fn unverified_evidence_directs_operators_to_historical_trust() {
        for refusal in [Refusal::Corrupted, Refusal::InvalidBasis, Refusal::InvalidFence] {
            for error in [log_error(refusal.clone()), log_anomaly(refusal)] {
                assert!(error.message.unwrap().contains("Check retiredTrust"));
            }
        }
    }

    #[test]
    fn a_dropped_segment_is_a_history_window_and_a_lapsed_one_alone_is_no_loss() {
        assert_eq!(log_anomaly(Refusal::Punctured).code, crate::errors::HISTORY_WINDOW);
        // A checkpoint above it may cover it. `HistoryLoss::into_refusal` names the loss once nothing does.
        assert_eq!(log_anomaly(Refusal::Lapsed).code, REFUSED_UNAVAILABLE);
        assert_eq!(log_error(Refusal::Lapsed).code, REFUSED_UNAVAILABLE);
        assert_eq!(crate::segment_log::log_error(Refusal::Lapsed), SegmentLogError::Unavailable);
        assert_eq!(log_error(Refusal::Punctured).code, REFUSED_NOT_FOUND);
        assert_ne!(log_anomaly(Refusal::Punctured).code, crate::errors::LOG_UNAVAILABLE);
    }

    #[test]
    fn an_answer_that_is_not_known_is_never_told_as_damage() {
        assert_eq!(log_error(Refusal::FormatUnsupported).code, crate::errors::LOG_FORMAT);
        assert_eq!(judge_anomaly("rtdb/of-a-later-build", "refused".to_owned()).code, crate::errors::LOG_FORMAT);
        assert_eq!(crate::segment_log::log_error(Refusal::InvalidSegmentKey), SegmentLogError::Malformed);
        let head = Refusal::JudgeRefused { code: crate::errors::HEAD_DAMAGED.name.to_owned(), detail: "its end".to_owned() };
        assert_eq!((log_error(head.clone()).code, log_anomaly(head).code), (crate::errors::HEAD_DAMAGED, crate::errors::HEAD_DAMAGED));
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
        for refusal in [Refusal::NotFound, Refusal::Punctured, Refusal::Trimmed { base: logkeeper_contract::Lsn(4) }] {
            let segment = crate::segment_log::segment_log_error(crate::segment_log::log_error(refusal.clone()));
            for error in [log_error(refusal.clone()), log_anomaly(refusal), segment] {
                assert!(!error.is_gone() && !absent.contains(&error.code.public_code()), "{error:?}");
            }
        }
        assert_eq!(no_head().code.detail, Some(public::NO_HEAD));
    }

    #[test]
    fn wall_ahead_preserves_the_refusing_clock_and_an_overdue_append_has_its_own_retryable_code() {
        let refusal = || Refusal::WallAhead { wall_us: 500_000 };
        let append = crate::segment_log::write_error(WriteError::Definite(refusal()));
        assert_eq!(append, SegmentLogError::WallAhead { wall_us: 500_000 });
        for error in [log_error(refusal()), log_anomaly(refusal())] {
            assert_eq!(error.code, REFUSED_CONFLICT);
        }
        let overdue = crate::segment_log::segment_log_error(append);
        assert_eq!(overdue.code, crate::errors::APPEND_OVERDUE);
        assert_eq!(overdue.kind, REFUSED_BUSY.kind);
    }

    #[test]
    fn out_of_scope_is_permission_denied_at_every_log_boundary() {
        let append = crate::segment_log::write_error(WriteError::Definite(Refusal::NotInScope));
        assert_eq!(append, SegmentLogError::NotInScope);
        for error in [log_error(Refusal::NotInScope), log_anomaly(Refusal::NotInScope), crate::segment_log::segment_log_error(append)] {
            assert_eq!(error.code, crate::errors::LOG_SCOPE);
            assert_eq!(error.category(), AnomalyCategory::Forbidden);
        }
        let not_writer = crate::segment_log::log_error(Refusal::NotWriter);
        assert_eq!(crate::segment_log::segment_log_error(not_writer).code, crate::errors::WRITER_FENCED);
    }

    #[test]
    fn a_storage_denial_is_one_definite_typed_refusal_at_every_log_boundary() {
        let refusal = Refusal::StorageDenied { operation: ObjectOperation::Get, object: "dir/c/d/p/head".to_owned() };
        let segment = crate::segment_log::log_error(refusal.clone());
        for error in [log_error(refusal.clone()), log_anomaly(refusal.clone()), crate::segment_log::segment_log_error(segment)] {
            assert_eq!(error.code, rtdb_blob::error::PERMISSION_DENIED);
            assert_eq!(error.retry(), Retry::Never);
            assert_eq!(error.context["operation"], "get");
            assert_eq!(error.context["object"], "dir/c/d/p/head");
            assert_eq!(register_denial(&error, ObjectOperation::Put), Some(RegisterError::denied(ObjectOperation::Get, "dir/c/d/p/head")));
        }
        assert_eq!(register_denial(&log_error(Refusal::NotWriter), ObjectOperation::Get), None);
    }

    #[test]
    fn malformed_keeper_requests_are_final_internal_faults_at_every_log_boundary() {
        let segment = crate::segment_log::log_error(Refusal::Malformed);
        assert_eq!(segment, SegmentLogError::Malformed);
        for error in [
            log_error(Refusal::Malformed),
            log_anomaly(Refusal::Malformed),
            crate::segment_log::segment_log_error(segment),
        ] {
            assert_eq!(error.code, crate::errors::LOG_MALFORMED_REQUEST);
            assert!(error.is(&Kind::Fault(FaultKind::Internal)));
            assert_eq!(error.retry(), Retry::Never);
        }
    }

    #[test]
    fn an_oversized_terminal_memo_is_a_definite_size_error() {
        let max = logkeeper_contract::MAX_TERMINAL_MEMO;
        let refusal = Refusal::MemoTooLarge { len: max + 1 };
        assert_eq!(
            write_error(WriteError::Definite(refusal.clone())).category(),
            AnomalyCategory::Incorrect,
        );
        assert_eq!(
            crate::segment_log::write_error(WriteError::Definite(refusal)),
            crate::segment_log::SegmentLogError::TooLarge { max },
        );
    }

    #[test]
    fn a_log_feed_cursor_below_its_floor_is_expired() {
        use logkeeper_contract::{AdvanceStream, ClusterId, FeedKeyRange, GroupRef, KeeperId, OwnerCursor};
        let refusal = Refusal::CursorExpired { floor: OwnerCursor {
            generation: 1, owner: KeeperId(1), seq: 42, stream: AdvanceStream {
                birth: 1,
                range: FeedKeyRange::default(),
                group_ref: GroupRef { cluster: ClusterId::new("cell").unwrap(), owner: logkeeper_testkit::test_group("pool") },
            },
        } };
        let anomaly = log_anomaly(refusal);
        assert_eq!((anomaly.category(), anomaly.code.name), (AnomalyCategory::NotFound, "rtdb/cursor-expired"));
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
        let definite = WriteError::Definite(Refusal::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) });
        let unknown = WriteError::unknown(UnknownCause::Equivocated { held: None, sent: Box::new(sent) });
        assert_eq!(crate::segment_log::write_error(definite), SegmentLogError::Equivocated { held: Some(held), sent });
        let equivocated = crate::segment_log::write_error(unknown);
        assert_eq!(equivocated, SegmentLogError::Equivocated { held: None, sent }, "not an unavailable log, nor nothing appended");
        let anomaly = crate::segment_log::segment_log_error(equivocated);
        assert_eq!((anomaly.category(), anomaly.code.name), (AnomalyCategory::Interrupted, crate::errors::WRITER_EQUIVOCATED.name));
    }

    #[test]
    fn an_unknown_write_is_never_reported_as_a_definite_refusal() {
        for cause in [UnknownCause::Append, UnknownCause::Register, UnknownCause::Keepers] {
            let anomaly = write_error(WriteError::unknown(cause));
            assert_eq!((anomaly.category(), anomaly.code.name), (AnomalyCategory::Unavailable, crate::errors::LOG_UNKNOWN.name));
        }
        assert_eq!(write_error(WriteError::Definite(Refusal::Fenced)).category(), AnomalyCategory::Forbidden);
        assert_eq!(crate::segment_log::write_error(WriteError::Definite(Refusal::Corrupted)), crate::segment_log::SegmentLogError::Corrupted);
        assert_eq!(log_error(Refusal::Unreachable).category(), AnomalyCategory::Unavailable);
        assert_eq!(log_error(Refusal::InvalidFence).code, crate::errors::FENCE_CERTIFICATE);
    }
}
