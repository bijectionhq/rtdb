//! Definite refusals and the more specific reports made at writer entry points.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Logkeeper observations with the payloads needed to report a denial or a judgement.
pub(super) enum Cause<J, D> {
    Ended(bool), Judge(bool, J), Denied(D),
    InvalidFence, TailBeyondRoot, RootBeyondTail, HeadMoved, ChainMismatch, EndMismatch,
    NotLost, Exists, Needed, Conflict, Gap, Busy, Full, NoWriter, Scope,
    CursorExpired, Trimmed, Punctured, NotFound, UnprovenLoss, TooLarge, Incorrect,
    Malformed, Corrupted, FormatUnsupported, DamagedHead, OtherReplication,
    Equivocated, Exhausted, EndUnrecorded, Unavailable, Unreachable,
}

pub(super) enum RequestCode {
    Conflict, Busy, Ended, CursorExpired, NotFound, Scope, Forbidden, Incorrect,
}

pub(super) enum EvidenceCode {
    Malformed, Format, DamagedHead, Replication, Fault, Exhausted, Unavailable,
}

pub(super) enum Detail<J> {
    Split, Fence, Judge(J),
}

pub(super) enum Definite<J, D> {
    Detail(Detail<J>), Unsettled, Denied(D), Corrupted, EndUnrecorded,
    Request(RequestCode), Evidence(EvidenceCode),
}

pub(super) enum HeadReport {
    Moved, TailBeyondRoot, RootBeyondTail, ChainMismatch, EndMismatch, NotLost, UnprovenLoss, Exists,
}

pub(super) enum SegmentReport {
    Equivocated, Exhausted, Corrupted, FormatUnsupported, Needed, Trimmed, Punctured, CursorExpired,
}

pub(super) enum Gone {
    Ended, RetiredUnborn,
}

pub(super) enum Writer<J> {
    Log, Detail(Detail<J>), Gone(Gone), NoWriter, Busy, Unavailable,
    Head(HeadReport), Segment(SegmentReport),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn log_report<J, D>(cause: Cause<J, D>) -> Definite<J, D> {
    match cause {
        Cause::Ended(true) => Definite::Detail(Detail::Split),
        Cause::InvalidFence => Definite::Detail(Detail::Fence),
        Cause::TailBeyondRoot | Cause::RootBeyondTail => Definite::Unsettled,
        Cause::Judge(false, judge) => Definite::Detail(Detail::Judge(judge)),
        Cause::Denied(denial) => Definite::Denied(denial),
        Cause::Corrupted => Definite::Corrupted,
        Cause::EndUnrecorded => Definite::EndUnrecorded,
        Cause::Conflict | Cause::HeadMoved | Cause::Exists | Cause::Gap
        | Cause::Needed | Cause::NotLost | Cause::EndMismatch => Definite::Request(RequestCode::Conflict),
        Cause::Busy | Cause::Full => Definite::Request(RequestCode::Busy),
        Cause::Ended(false) | Cause::Judge(true, _) => Definite::Request(RequestCode::Ended),
        Cause::CursorExpired => Definite::Request(RequestCode::CursorExpired),
        Cause::NotFound | Cause::Trimmed | Cause::Punctured => Definite::Request(RequestCode::NotFound),
        Cause::Scope => Definite::Request(RequestCode::Scope),
        Cause::NoWriter => Definite::Request(RequestCode::Forbidden),
        Cause::UnprovenLoss | Cause::TooLarge | Cause::Incorrect => Definite::Request(RequestCode::Incorrect),
        Cause::Malformed => Definite::Evidence(EvidenceCode::Malformed),
        Cause::FormatUnsupported => Definite::Evidence(EvidenceCode::Format),
        Cause::DamagedHead => Definite::Evidence(EvidenceCode::DamagedHead),
        Cause::OtherReplication => Definite::Evidence(EvidenceCode::Replication),
        Cause::ChainMismatch | Cause::Equivocated => Definite::Evidence(EvidenceCode::Fault),
        Cause::Exhausted => Definite::Evidence(EvidenceCode::Exhausted),
        Cause::Unavailable | Cause::Unreachable => Definite::Evidence(EvidenceCode::Unavailable),
    }
}

pub(super) open spec fn writer_report<J, D>(cause: Cause<J, D>) -> Writer<J> {
    match cause {
        Cause::Denied(_) | Cause::Conflict | Cause::DamagedHead | Cause::OtherReplication
        | Cause::Scope | Cause::Malformed | Cause::NotFound | Cause::Incorrect | Cause::EndUnrecorded | Cause::Unavailable =>
            Writer::Log,
        Cause::Gap | Cause::Full | Cause::TooLarge | Cause::Unreachable => Writer::Unavailable,
        Cause::InvalidFence => Writer::Detail(Detail::Fence),
        Cause::Judge(false, judge) => Writer::Detail(Detail::Judge(judge)),
        Cause::Ended(true) => Writer::Detail(Detail::Split),
        Cause::Ended(false) => Writer::Gone(Gone::Ended),
        Cause::Judge(true, _) => Writer::Gone(Gone::RetiredUnborn),
        Cause::NoWriter => Writer::NoWriter,
        Cause::Busy => Writer::Busy,
        Cause::HeadMoved => Writer::Head(HeadReport::Moved),
        Cause::TailBeyondRoot => Writer::Head(HeadReport::TailBeyondRoot),
        Cause::RootBeyondTail => Writer::Head(HeadReport::RootBeyondTail),
        Cause::ChainMismatch => Writer::Head(HeadReport::ChainMismatch),
        Cause::EndMismatch => Writer::Head(HeadReport::EndMismatch),
        Cause::NotLost => Writer::Head(HeadReport::NotLost),
        Cause::UnprovenLoss => Writer::Head(HeadReport::UnprovenLoss),
        Cause::Exists => Writer::Head(HeadReport::Exists),
        Cause::Equivocated => Writer::Segment(SegmentReport::Equivocated),
        Cause::Exhausted => Writer::Segment(SegmentReport::Exhausted),
        Cause::Corrupted => Writer::Segment(SegmentReport::Corrupted),
        Cause::FormatUnsupported => Writer::Segment(SegmentReport::FormatUnsupported),
        Cause::Needed => Writer::Segment(SegmentReport::Needed),
        Cause::Trimmed => Writer::Segment(SegmentReport::Trimmed),
        Cause::Punctured => Writer::Segment(SegmentReport::Punctured),
        Cause::CursorExpired => Writer::Segment(SegmentReport::CursorExpired),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == log_report(cause)))]
pub(super) fn definite<J, D>(cause: Cause<J, D>) -> Definite<J, D> {
    match cause {
        Cause::EndUnrecorded => Definite::EndUnrecorded,
        Cause::Ended(true) => Definite::Detail(Detail::Split),
        Cause::InvalidFence => Definite::Detail(Detail::Fence),
        Cause::TailBeyondRoot | Cause::RootBeyondTail => Definite::Unsettled,
        Cause::Judge(false, judge) => Definite::Detail(Detail::Judge(judge)),
        Cause::Denied(denial) => Definite::Denied(denial),
        Cause::Corrupted => Definite::Corrupted,
        Cause::Conflict | Cause::HeadMoved | Cause::Exists | Cause::Gap
        | Cause::Needed | Cause::NotLost | Cause::EndMismatch => Definite::Request(RequestCode::Conflict),
        Cause::Busy | Cause::Full => Definite::Request(RequestCode::Busy),
        Cause::Ended(false) | Cause::Judge(true, _) => Definite::Request(RequestCode::Ended),
        Cause::CursorExpired => Definite::Request(RequestCode::CursorExpired),
        Cause::NotFound | Cause::Trimmed | Cause::Punctured => Definite::Request(RequestCode::NotFound),
        Cause::Scope => Definite::Request(RequestCode::Scope),
        Cause::NoWriter => Definite::Request(RequestCode::Forbidden),
        Cause::UnprovenLoss | Cause::TooLarge | Cause::Incorrect => Definite::Request(RequestCode::Incorrect),
        Cause::Malformed => Definite::Evidence(EvidenceCode::Malformed),
        Cause::FormatUnsupported => Definite::Evidence(EvidenceCode::Format),
        Cause::DamagedHead => Definite::Evidence(EvidenceCode::DamagedHead),
        Cause::OtherReplication => Definite::Evidence(EvidenceCode::Replication),
        Cause::ChainMismatch | Cause::Equivocated => Definite::Evidence(EvidenceCode::Fault),
        Cause::Exhausted => Definite::Evidence(EvidenceCode::Exhausted),
        Cause::Unavailable | Cause::Unreachable => Definite::Evidence(EvidenceCode::Unavailable),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == writer_report(cause)))]
pub(super) fn writer<J, D>(cause: Cause<J, D>) -> Writer<J> {
    match cause {
        Cause::Punctured => Writer::Segment(SegmentReport::Punctured),
        Cause::Denied(_) | Cause::Conflict | Cause::DamagedHead | Cause::OtherReplication
        | Cause::Scope | Cause::Malformed | Cause::NotFound | Cause::Incorrect | Cause::EndUnrecorded | Cause::Unavailable =>
            Writer::Log,
        Cause::Gap | Cause::Full | Cause::TooLarge | Cause::Unreachable => Writer::Unavailable,
        Cause::InvalidFence => Writer::Detail(Detail::Fence),
        Cause::Judge(false, judge) => Writer::Detail(Detail::Judge(judge)),
        Cause::Ended(true) => Writer::Detail(Detail::Split),
        Cause::Ended(false) => Writer::Gone(Gone::Ended),
        Cause::Judge(true, _) => Writer::Gone(Gone::RetiredUnborn),
        Cause::NoWriter => Writer::NoWriter,
        Cause::Busy => Writer::Busy,
        Cause::HeadMoved => Writer::Head(HeadReport::Moved),
        Cause::TailBeyondRoot => Writer::Head(HeadReport::TailBeyondRoot),
        Cause::RootBeyondTail => Writer::Head(HeadReport::RootBeyondTail),
        Cause::ChainMismatch => Writer::Head(HeadReport::ChainMismatch),
        Cause::EndMismatch => Writer::Head(HeadReport::EndMismatch),
        Cause::NotLost => Writer::Head(HeadReport::NotLost),
        Cause::UnprovenLoss => Writer::Head(HeadReport::UnprovenLoss),
        Cause::Exists => Writer::Head(HeadReport::Exists),
        Cause::Equivocated => Writer::Segment(SegmentReport::Equivocated),
        Cause::Exhausted => Writer::Segment(SegmentReport::Exhausted),
        Cause::Corrupted => Writer::Segment(SegmentReport::Corrupted),
        Cause::FormatUnsupported => Writer::Segment(SegmentReport::FormatUnsupported),
        Cause::Needed => Writer::Segment(SegmentReport::Needed),
        Cause::Trimmed => Writer::Segment(SegmentReport::Trimmed),
        Cause::CursorExpired => Writer::Segment(SegmentReport::CursorExpired),
    }
}
