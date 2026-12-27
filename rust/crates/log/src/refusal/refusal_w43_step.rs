//! Definite refusals and the more specific reports made at writer entry points.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Logkeeper's causes, with the payload needed to report a denial. `Ended` says whether a split ended the database.
pub(super) enum Observed<D> {
    Ended(bool), RetiredUnborn, Denied(D),
    InvalidFence, TailBeyondRoot, RootBeyondTail, HeadMoved, ChainMismatch, EndMismatch,
    NotLost, Exists, Needed, Conflict, Gap, Busy, Full, NoWriter, Scope,
    Trimmed, Punctured, NotFound, UnprovenLoss, TooLarge, Incorrect,
    Malformed, Corrupted, FormatUnsupported, DamagedHead, OtherReplication,
    Equivocated, Exhausted, EndUnrecorded, Unavailable, Unreachable,
}

/// An unborn retirement takes precedence over any reported ending.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if unborn { Observed::<D>::RetiredUnborn } else { Observed::<D>::Ended(split) },
))]
pub(super) fn ended_step<D>(unborn: bool, split: bool) -> Observed<D> {
    if unborn { Observed::RetiredUnborn } else { Observed::Ended(split) }
}

pub(super) enum RequestCode {
    Conflict, Busy, Ended, RetiredUnborn, NotFound, Scope, Forbidden, Incorrect,
}

pub(super) enum EvidenceCode {
    Malformed, Format, DamagedHead, Replication, Fault, Exhausted, Unavailable,
}

pub(super) enum Detail {
    Split, Fence,
}

pub(super) enum Definite<D> {
    Detail(Detail), Unsettled, Denied(D), Corrupted, EndUnrecorded,
    Request(RequestCode), Evidence(EvidenceCode),
}

pub(super) enum HeadReport {
    Moved, TailBeyondRoot, RootBeyondTail, ChainMismatch, EndMismatch, NotLost, UnprovenLoss, Exists,
}

pub(super) enum SegmentReport {
    Equivocated, Exhausted, Corrupted, FormatUnsupported, Needed, Trimmed, Punctured,
}

pub(super) enum Gone {
    Ended, RetiredUnborn,
}

pub(super) enum Writer {
    Log, Detail(Detail), Gone(Gone), NoWriter, Busy, Unavailable,
    Head(HeadReport), Segment(SegmentReport),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn log_report<D>(cause: Observed<D>) -> Definite<D> {
    match cause {
        Observed::Ended(true) => Definite::Detail(Detail::Split),
        Observed::InvalidFence => Definite::Detail(Detail::Fence),
        Observed::TailBeyondRoot | Observed::RootBeyondTail => Definite::Unsettled,
        Observed::Denied(denial) => Definite::Denied(denial),
        Observed::Corrupted => Definite::Corrupted,
        Observed::EndUnrecorded => Definite::EndUnrecorded,
        Observed::Conflict | Observed::HeadMoved | Observed::Exists | Observed::Gap
        | Observed::Needed | Observed::NotLost | Observed::EndMismatch => Definite::Request(RequestCode::Conflict),
        Observed::Busy | Observed::Full => Definite::Request(RequestCode::Busy),
        Observed::Ended(false) => Definite::Request(RequestCode::Ended),
        Observed::RetiredUnborn => Definite::Request(RequestCode::RetiredUnborn),
        Observed::NotFound | Observed::Trimmed | Observed::Punctured => Definite::Request(RequestCode::NotFound),
        Observed::Scope => Definite::Request(RequestCode::Scope),
        Observed::NoWriter => Definite::Request(RequestCode::Forbidden),
        Observed::UnprovenLoss | Observed::TooLarge | Observed::Incorrect => Definite::Request(RequestCode::Incorrect),
        Observed::Malformed => Definite::Evidence(EvidenceCode::Malformed),
        Observed::FormatUnsupported => Definite::Evidence(EvidenceCode::Format),
        Observed::DamagedHead => Definite::Evidence(EvidenceCode::DamagedHead),
        Observed::OtherReplication => Definite::Evidence(EvidenceCode::Replication),
        Observed::ChainMismatch | Observed::Equivocated => Definite::Evidence(EvidenceCode::Fault),
        Observed::Exhausted => Definite::Evidence(EvidenceCode::Exhausted),
        Observed::Unavailable | Observed::Unreachable => Definite::Evidence(EvidenceCode::Unavailable),
    }
}

pub(super) open spec fn writer_report<D>(cause: Observed<D>) -> Writer {
    match cause {
        Observed::Denied(_) | Observed::Conflict | Observed::DamagedHead | Observed::OtherReplication
        | Observed::Scope | Observed::Malformed | Observed::NotFound | Observed::Incorrect | Observed::EndUnrecorded | Observed::Unavailable =>
            Writer::Log,
        Observed::Gap | Observed::Full | Observed::TooLarge | Observed::Unreachable => Writer::Unavailable,
        Observed::InvalidFence => Writer::Detail(Detail::Fence),
        Observed::Ended(true) => Writer::Detail(Detail::Split),
        Observed::Ended(false) => Writer::Gone(Gone::Ended),
        Observed::RetiredUnborn => Writer::Gone(Gone::RetiredUnborn),
        Observed::NoWriter => Writer::NoWriter,
        Observed::Busy => Writer::Busy,
        Observed::HeadMoved => Writer::Head(HeadReport::Moved),
        Observed::TailBeyondRoot => Writer::Head(HeadReport::TailBeyondRoot),
        Observed::RootBeyondTail => Writer::Head(HeadReport::RootBeyondTail),
        Observed::ChainMismatch => Writer::Head(HeadReport::ChainMismatch),
        Observed::EndMismatch => Writer::Head(HeadReport::EndMismatch),
        Observed::NotLost => Writer::Head(HeadReport::NotLost),
        Observed::UnprovenLoss => Writer::Head(HeadReport::UnprovenLoss),
        Observed::Exists => Writer::Head(HeadReport::Exists),
        Observed::Equivocated => Writer::Segment(SegmentReport::Equivocated),
        Observed::Exhausted => Writer::Segment(SegmentReport::Exhausted),
        Observed::Corrupted => Writer::Segment(SegmentReport::Corrupted),
        Observed::FormatUnsupported => Writer::Segment(SegmentReport::FormatUnsupported),
        Observed::Needed => Writer::Segment(SegmentReport::Needed),
        Observed::Trimmed => Writer::Segment(SegmentReport::Trimmed),
        Observed::Punctured => Writer::Segment(SegmentReport::Punctured),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == log_report(cause)))]
pub(super) fn definite<D>(cause: Observed<D>) -> Definite<D> {
    match cause {
        Observed::EndUnrecorded => Definite::EndUnrecorded,
        Observed::Ended(true) => Definite::Detail(Detail::Split),
        Observed::InvalidFence => Definite::Detail(Detail::Fence),
        Observed::TailBeyondRoot | Observed::RootBeyondTail => Definite::Unsettled,
        Observed::Denied(denial) => Definite::Denied(denial),
        Observed::Corrupted => Definite::Corrupted,
        Observed::Conflict | Observed::HeadMoved | Observed::Exists | Observed::Gap
        | Observed::Needed | Observed::NotLost | Observed::EndMismatch => Definite::Request(RequestCode::Conflict),
        Observed::Busy | Observed::Full => Definite::Request(RequestCode::Busy),
        Observed::Ended(false) => Definite::Request(RequestCode::Ended),
        Observed::RetiredUnborn => Definite::Request(RequestCode::RetiredUnborn),
        Observed::NotFound | Observed::Trimmed | Observed::Punctured => Definite::Request(RequestCode::NotFound),
        Observed::Scope => Definite::Request(RequestCode::Scope),
        Observed::NoWriter => Definite::Request(RequestCode::Forbidden),
        Observed::UnprovenLoss | Observed::TooLarge | Observed::Incorrect => Definite::Request(RequestCode::Incorrect),
        Observed::Malformed => Definite::Evidence(EvidenceCode::Malformed),
        Observed::FormatUnsupported => Definite::Evidence(EvidenceCode::Format),
        Observed::DamagedHead => Definite::Evidence(EvidenceCode::DamagedHead),
        Observed::OtherReplication => Definite::Evidence(EvidenceCode::Replication),
        Observed::ChainMismatch | Observed::Equivocated => Definite::Evidence(EvidenceCode::Fault),
        Observed::Exhausted => Definite::Evidence(EvidenceCode::Exhausted),
        Observed::Unavailable | Observed::Unreachable => Definite::Evidence(EvidenceCode::Unavailable),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == writer_report(cause)))]
pub(super) fn writer<D>(cause: Observed<D>) -> Writer {
    match cause {
        Observed::Punctured => Writer::Segment(SegmentReport::Punctured),
        Observed::Denied(_) | Observed::Conflict | Observed::DamagedHead | Observed::OtherReplication
        | Observed::Scope | Observed::Malformed | Observed::NotFound | Observed::Incorrect | Observed::EndUnrecorded | Observed::Unavailable =>
            Writer::Log,
        Observed::Gap | Observed::Full | Observed::TooLarge | Observed::Unreachable => Writer::Unavailable,
        Observed::InvalidFence => Writer::Detail(Detail::Fence),
        Observed::Ended(true) => Writer::Detail(Detail::Split),
        Observed::Ended(false) => Writer::Gone(Gone::Ended),
        Observed::RetiredUnborn => Writer::Gone(Gone::RetiredUnborn),
        Observed::NoWriter => Writer::NoWriter,
        Observed::Busy => Writer::Busy,
        Observed::HeadMoved => Writer::Head(HeadReport::Moved),
        Observed::TailBeyondRoot => Writer::Head(HeadReport::TailBeyondRoot),
        Observed::RootBeyondTail => Writer::Head(HeadReport::RootBeyondTail),
        Observed::ChainMismatch => Writer::Head(HeadReport::ChainMismatch),
        Observed::EndMismatch => Writer::Head(HeadReport::EndMismatch),
        Observed::NotLost => Writer::Head(HeadReport::NotLost),
        Observed::UnprovenLoss => Writer::Head(HeadReport::UnprovenLoss),
        Observed::Exists => Writer::Head(HeadReport::Exists),
        Observed::Equivocated => Writer::Segment(SegmentReport::Equivocated),
        Observed::Exhausted => Writer::Segment(SegmentReport::Exhausted),
        Observed::Corrupted => Writer::Segment(SegmentReport::Corrupted),
        Observed::FormatUnsupported => Writer::Segment(SegmentReport::FormatUnsupported),
        Observed::Needed => Writer::Segment(SegmentReport::Needed),
        Observed::Trimmed => Writer::Segment(SegmentReport::Trimmed),
    }
}
