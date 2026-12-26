//! Pure verified decision steps for `segment_log.rs`.
//!
//! Covers page-read refusal handling, trimmed-page boundaries, frame-extension placement,
//! open-error classification, fresh-head rounds, idle-beacon validation, and refusal/anomaly mapping.
//!
//! `verification/verus/log_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Refusal category returned by `SegmentReads::read` during `SegmentLog::page`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageReadKind {
    Ok,
    Punctured,
    Trimmed,
    Equivocated,
    Other,
}

/// Decision for handling the raw result of `SegmentReads::read`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageReadStep {
    UsePage,
    TrimmedAfterEnd,
    CheckTrimmed,
    CommitmentFault,
    LogError,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UsePage <==> kind is Ok,
        out is TrimmedAfterEnd <==> kind is Punctured && has_sealed_end,
        out is CheckTrimmed <==> kind is Trimmed,
        out is CommitmentFault <==> kind is Equivocated,
        out is LogError <==> kind is Other || (kind is Punctured && !has_sealed_end),
))]
pub fn page_read_step(kind: PageReadKind, has_sealed_end: bool) -> PageReadStep {
    match kind {
        PageReadKind::Ok => PageReadStep::UsePage,
        PageReadKind::Punctured => {
            if has_sealed_end {
                PageReadStep::TrimmedAfterEnd
            } else {
                PageReadStep::LogError
            }
        }
        PageReadKind::Trimmed => PageReadStep::CheckTrimmed,
        PageReadKind::Equivocated => PageReadStep::CommitmentFault,
        PageReadKind::Other => PageReadStep::LogError,
    }
}

/// Decision when `trimmed_read` classifies a `Refusal::Trimmed` during `SegmentLog::page`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TrimmedPageStep {
    BelowFloor,
    ActiveEmpty,
    Corrupted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is BelowFloor <==> below_floor,
        out is ActiveEmpty <==> !below_floor && active && base > 0,
        out is Corrupted <==> !below_floor && (!active || base == 0),
))]
pub fn trimmed_page_step(below_floor: bool, active: bool, base: u64) -> TrimmedPageStep {
    if below_floor {
        TrimmedPageStep::BelowFloor
    } else if active && base > 0 {
        TrimmedPageStep::ActiveEmpty
    } else {
        TrimmedPageStep::Corrupted
    }
}

/// Whether a returned keeper page matches the requested segment and start position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_segment && same_from,
))]
pub fn page_matches_request(same_segment: bool, same_from: bool) -> bool {
    same_segment && same_from
}

/// Placement classification for a verified stored frame header.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExtensionPlace {
    Aligned,
    Uninstalled,
    Told,
    Malformed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Aligned <==> !requires_extension,
        out is Uninstalled <==> requires_extension && (!has_protection || (!coord_ok && is_unsupported)),
        out is Told <==> requires_extension && has_protection && coord_ok,
        out is Malformed <==> requires_extension && has_protection && !coord_ok && !is_unsupported,
))]
pub fn extension_place(
    requires_extension: bool,
    has_protection: bool,
    coord_ok: bool,
    is_unsupported: bool,
) -> ExtensionPlace {
    if !requires_extension {
        ExtensionPlace::Aligned
    } else if !has_protection {
        ExtensionPlace::Uninstalled
    } else if coord_ok {
        ExtensionPlace::Told
    } else if is_unsupported {
        ExtensionPlace::Uninstalled
    } else {
        ExtensionPlace::Malformed
    }
}

/// Classification of an error returned by `RecordProtection::open`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OpenErrorAction {
    CommitmentFault,
    Unavailable,
    OpeningError,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is CommitmentFault <==> is_plain_commitment,
        out is Unavailable <==> !is_plain_commitment && is_unavailable,
        out is OpeningError <==> !is_plain_commitment && !is_unavailable,
))]
pub fn classify_open_error(is_plain_commitment: bool, is_unavailable: bool) -> OpenErrorAction {
    if is_plain_commitment {
        OpenErrorAction::CommitmentFault
    } else if is_unavailable {
        OpenErrorAction::Unavailable
    } else {
        OpenErrorAction::OpeningError
    }
}

/// Whether an idle time sample still matches the active database, segment, and opening.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_database && same_segment && same_opening,
))]
pub fn idle_sample_matches(
    same_database: bool,
    same_segment: bool,
    same_opening: bool,
) -> bool {
    same_database && same_segment && same_opening
}

/// Validation verdict for a derived idle beacon timestamp against overflow and minimum floor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum IdleFloorVerdict {
    Valid,
    Overflow,
    Superseded,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Overflow <==> proven_us >= i64::MAX - 1,
        out is Superseded <==> proven_us < i64::MAX - 1 && (min_floor matches Some(f) && proven_us <= f),
        out is Valid <==> proven_us < i64::MAX - 1 && !(min_floor matches Some(f) && proven_us <= f),
))]
pub fn check_idle_floor(proven_us: i64, min_floor: Option<i64>) -> IdleFloorVerdict {
    if proven_us >= i64::MAX - 1 {
        IdleFloorVerdict::Overflow
    } else if let Some(floor) = min_floor {
        if proven_us <= floor {
            IdleFloorVerdict::Superseded
        } else {
            IdleFloorVerdict::Valid
        }
    } else {
        IdleFloorVerdict::Valid
    }
}

/// Whether a committed seal fetched for an idle stamp matches its accepted position and verifies.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_last && seal_verified,
))]
pub fn idle_seal_valid(same_last: bool, seal_verified: bool) -> bool {
    same_last && seal_verified
}

/// Normalized refusal tag for mapping `logkeeper_contract::Refusal` into `SegmentLogError`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RefusalTag {
    Fenced,
    Expired,
    WallAhead,
    Gap,
    NotWriter,
    NotInScope,
    StorageDenied,
    Ended,
    NotFound,
    RootAbsent,
    Trimmed,
    TooLarge,
    MemoTooLarge,
    Full,
    PastEnd,
    Malformed,
    JudgeRefused,
    Corrupted,
    DamagedHead,
    OtherReplication,
    Equivocated,
    KeyUnavailable,
    Unavailable,
}

/// Target `SegmentLogError` class produced by `map_refusal_tag`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ErrorRowClass {
    Fenced,
    Expired,
    WallAhead,
    Conflict,
    Unauthorized,
    NotInScope,
    StorageDenied,
    Ended,
    NotFound,
    RootAbsent,
    Trimmed,
    TooLarge,
    MemoTooLarge,
    Full,
    PastEnd,
    Malformed,
    JudgeRefused,
    Corrupted,
    DamagedHead,
    OtherReplication,
    Equivocated,
    KeyUnavailable,
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fenced <==> tag is Fenced,
        out is Expired <==> tag is Expired,
        out is WallAhead <==> tag is WallAhead,
        out is Conflict <==> tag is Gap,
        out is Unauthorized <==> tag is NotWriter,
        out is NotInScope <==> tag is NotInScope,
        out is StorageDenied <==> tag is StorageDenied,
        out is Ended <==> tag is Ended,
        out is NotFound <==> tag is NotFound,
        out is RootAbsent <==> tag is RootAbsent,
        out is Trimmed <==> tag is Trimmed,
        out is TooLarge <==> tag is TooLarge,
        out is MemoTooLarge <==> tag is MemoTooLarge,
        out is Full <==> tag is Full,
        out is PastEnd <==> tag is PastEnd,
        out is Malformed <==> tag is Malformed,
        out is JudgeRefused <==> tag is JudgeRefused,
        out is Corrupted <==> tag is Corrupted,
        out is DamagedHead <==> tag is DamagedHead,
        out is OtherReplication <==> tag is OtherReplication,
        out is Equivocated <==> tag is Equivocated,
        out is KeyUnavailable <==> tag is KeyUnavailable,
        out is Unavailable <==> tag is Unavailable,
))]
pub fn map_refusal_tag(tag: RefusalTag) -> ErrorRowClass {
    match tag {
        RefusalTag::Fenced => ErrorRowClass::Fenced,
        RefusalTag::Expired => ErrorRowClass::Expired,
        RefusalTag::WallAhead => ErrorRowClass::WallAhead,
        RefusalTag::Gap => ErrorRowClass::Conflict,
        RefusalTag::NotWriter => ErrorRowClass::Unauthorized,
        RefusalTag::NotInScope => ErrorRowClass::NotInScope,
        RefusalTag::StorageDenied => ErrorRowClass::StorageDenied,
        RefusalTag::Ended => ErrorRowClass::Ended,
        RefusalTag::NotFound => ErrorRowClass::NotFound,
        RefusalTag::RootAbsent => ErrorRowClass::RootAbsent,
        RefusalTag::Trimmed => ErrorRowClass::Trimmed,
        RefusalTag::TooLarge => ErrorRowClass::TooLarge,
        RefusalTag::MemoTooLarge => ErrorRowClass::MemoTooLarge,
        RefusalTag::Full => ErrorRowClass::Full,
        RefusalTag::PastEnd => ErrorRowClass::PastEnd,
        RefusalTag::Malformed => ErrorRowClass::Malformed,
        RefusalTag::JudgeRefused => ErrorRowClass::JudgeRefused,
        RefusalTag::Corrupted => ErrorRowClass::Corrupted,
        RefusalTag::DamagedHead => ErrorRowClass::DamagedHead,
        RefusalTag::OtherReplication => ErrorRowClass::OtherReplication,
        RefusalTag::Equivocated => ErrorRowClass::Equivocated,
        RefusalTag::KeyUnavailable => ErrorRowClass::KeyUnavailable,
        RefusalTag::Unavailable => ErrorRowClass::Unavailable,
    }
}

/// Normalized `SegmentLogError` variant tag for anomaly code selection.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SegmentErrorTag {
    FencedOrUnauthorized,
    NotInScope,
    WallAhead,
    PastEnd,
    Expired,
    Refused,
    KeyUnavailable,
    EndedPlain,
    Conflict,
    Trimmed,
    TooLarge,
    Full,
    NotFoundOrRootAbsent,
    Unavailable,
    Malformed,
    Corrupted,
    SplitHistory,
    Equivocated,
}

/// Target RTDB error-code index for plain `SegmentLogError` variants.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SegmentCodeClass {
    WriterFenced,
    LogScope,
    AppendOverdue,
    RefusedConflict,
    SegmentExpired,
    AppendRefused,
    SegmentKeyUnavailable,
    DatabaseEnded,
    LogConflict,
    HistoryWindow,
    RecordTooLarge,
    LogFull,
    RefusedNotFound,
    LogUnavailable,
    LogMalformed,
    LogCorrupted,
    LogHistorySplit,
    WriterEquivocated,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is WriterFenced <==> tag is FencedOrUnauthorized,
        out is LogScope <==> tag is NotInScope,
        out is AppendOverdue <==> tag is WallAhead,
        out is RefusedConflict <==> tag is PastEnd,
        out is SegmentExpired <==> tag is Expired,
        out is AppendRefused <==> tag is Refused,
        out is SegmentKeyUnavailable <==> tag is KeyUnavailable,
        out is DatabaseEnded <==> tag is EndedPlain,
        out is LogConflict <==> tag is Conflict,
        out is HistoryWindow <==> tag is Trimmed,
        out is RecordTooLarge <==> tag is TooLarge,
        out is LogFull <==> tag is Full,
        out is RefusedNotFound <==> tag is NotFoundOrRootAbsent,
        out is LogUnavailable <==> tag is Unavailable,
        out is LogMalformed <==> tag is Malformed,
        out is LogCorrupted <==> tag is Corrupted,
        out is LogHistorySplit <==> tag is SplitHistory,
        out is WriterEquivocated <==> tag is Equivocated,
))]
pub fn segment_error_code_class(tag: SegmentErrorTag) -> SegmentCodeClass {
    match tag {
        SegmentErrorTag::FencedOrUnauthorized => SegmentCodeClass::WriterFenced,
        SegmentErrorTag::NotInScope => SegmentCodeClass::LogScope,
        SegmentErrorTag::WallAhead => SegmentCodeClass::AppendOverdue,
        SegmentErrorTag::PastEnd => SegmentCodeClass::RefusedConflict,
        SegmentErrorTag::Expired => SegmentCodeClass::SegmentExpired,
        SegmentErrorTag::Refused => SegmentCodeClass::AppendRefused,
        SegmentErrorTag::KeyUnavailable => SegmentCodeClass::SegmentKeyUnavailable,
        SegmentErrorTag::EndedPlain => SegmentCodeClass::DatabaseEnded,
        SegmentErrorTag::Conflict => SegmentCodeClass::LogConflict,
        SegmentErrorTag::Trimmed => SegmentCodeClass::HistoryWindow,
        SegmentErrorTag::TooLarge => SegmentCodeClass::RecordTooLarge,
        SegmentErrorTag::Full => SegmentCodeClass::LogFull,
        SegmentErrorTag::NotFoundOrRootAbsent => SegmentCodeClass::RefusedNotFound,
        SegmentErrorTag::Unavailable => SegmentCodeClass::LogUnavailable,
        SegmentErrorTag::Malformed => SegmentCodeClass::LogMalformed,
        SegmentErrorTag::Corrupted => SegmentCodeClass::LogCorrupted,
        SegmentErrorTag::SplitHistory => SegmentCodeClass::LogHistorySplit,
        SegmentErrorTag::Equivocated => SegmentCodeClass::WriterEquivocated,
    }
}

/// Whether `fresh_head` waits for a settled stand before comparing the returned segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> has_named && named_differs_from_stand,
))]
pub fn fresh_needs_settled_stand(has_named: bool, named_differs_from_stand: bool) -> bool {
    has_named && named_differs_from_stand
}

/// The keeper must allow every byte that the database escrow allows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unpublished <= quota)))]
pub(crate) fn covers_escrow(quota: u64, unpublished: u64) -> bool {
    quota >= unpublished
}

/// The bytes a writer's own segment holds when it comes due to roll: a quarter of the retained byte `quota`, and at least
/// one byte. The keepers release a log one whole segment at a time, and client appends stop at three quarters of the quota
/// (`LogAppend::Client`), so a segment has to end well before that for its bytes to be released while clients write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out > 0,
        out == (if quota < 4 { 1 } else { quota / 4 }),
        quota >= 4 ==> 4 * out <= quota < 4 * (out + 1),
))]
pub const fn roll_bytes(quota: u64) -> u64 { if quota < 4 { 1 } else { quota / 4 } }

/// Cap the silence interval at the last representable microsecond.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if ms * 1_000 <= u64::MAX { ms * 1_000 } else { u64::MAX as int }),
))]
pub(crate) const fn silence_micros(ms: u64) -> u64 {
    ms.saturating_mul(1_000)
}

/// Keeper configuration uses completed milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out * 1_000 <= us < (out + 1) * 1_000,
))]
pub(crate) const fn silence_millis(us: u64) -> u64 {
    us / 1_000
}
