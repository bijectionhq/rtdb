//! Which refusals belong to a PrimaryRows request and which permit a smaller page.
#![allow(unexpected_cfgs)]

use rtdb_adapter_api::v1::tables::Cause as Tag;
use rtdb_value::error::public;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

use {rtdb_value::error::{IncorrectKind, Kind, LimitKind, NotFoundKind}, rtdb_scalar::lex};
use std::cmp::Ordering;
use super::arrow_w39_step::{self, Told};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const NOT_APPLIED: i32 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PAGE_BYTES: i32 = 4;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MESSAGE_SIZE: i32 = 18;

/// A typed refusal from Data.Read, or a reply that cannot be used as an answer to the request.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadError {
    Protocol(&'static str),
    SelectionUnavailable,
    ErasedSinceBasis,
    Unauthorized(&'static str),
    InvalidPredicate { code: String, detail: String },
    RowPageUnbounded,
    Unsupported(String),
    LimitExceeded { kind: i32, limit: Option<u64> },
    Transient(&'static str),
    Busy(String),
    Other,
}

/// The fields a PrimaryRows reader consumes after checking the refusal envelope.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cause {
    BasisRetired,
    HistoryTruncated,
    IncompleteHistory,
    Gone,
    UnknownTable,
    CutRetired,
    CutUnsealable,
    Undone,
    Unauthorized,
    Forbidden,
    InvalidPredicate(String, String),
    RowPageUnbounded,
    Unsupported(String),
    OrdinaryLimit(i32, Option<u64>),
    DeliveryLimit,
    MalformedLimit,
    Unavailable,
    Overloaded,
    SpanBusy,
    ReadOvertaken,
    Erased,
    Busy(String),
    Other,
}

/// Interpret the exact adapter tag when no payload is needed.
/// Route changes leave the selection retryable, while retired cuts lose it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match tag {
        Tag::BasisRetired => out is BasisRetired,
        Tag::HistoryTruncated => out is HistoryTruncated,
        Tag::IncompleteHistory => out is IncompleteHistory,
        Tag::UnknownTable => out is UnknownTable,
        Tag::CutRetired => out is CutRetired,
        Tag::CutUnsealable => out is CutUnsealable,
        Tag::Undone => out is Undone,
        Tag::Unauthorized => out is Unauthorized,
        Tag::Forbidden => out is Forbidden,
        Tag::RowPageUnbounded => out is RowPageUnbounded,
        Tag::SpanBusy => out is SpanBusy,
        Tag::Overloaded => out is Overloaded,
        Tag::ReadOvertaken => out is ReadOvertaken,
        Tag::Erased => out is Erased,
        Tag::Unavailable => out is Unavailable,
        Tag::Fenced => out is Unavailable,
        Tag::WriterEpochStale => out is Unavailable,
        Tag::NotSeat => out is Unavailable,
        Tag::NotWriter => out is Unavailable,
        Tag::Redirect => out is Unavailable,
        Tag::Moved => out is Unavailable,
        Tag::NotResident => out is Unavailable,
        Tag::SealUnavailable => out is Unavailable,
        Tag::Suspended => out is Unavailable,
        _ => out is Other,
    },
))]
pub(super) fn read_cause_step(tag: Tag) -> Cause {
    match tag {
        Tag::BasisRetired => Cause::BasisRetired,
        Tag::HistoryTruncated => Cause::HistoryTruncated,
        Tag::IncompleteHistory => Cause::IncompleteHistory,
        Tag::UnknownTable => Cause::UnknownTable,
        Tag::CutRetired => Cause::CutRetired,
        Tag::CutUnsealable => Cause::CutUnsealable,
        Tag::Undone => Cause::Undone,
        Tag::Unauthorized => Cause::Unauthorized,
        Tag::Forbidden => Cause::Forbidden,
        Tag::RowPageUnbounded => Cause::RowPageUnbounded,
        Tag::SpanBusy => Cause::SpanBusy,
        Tag::Overloaded => Cause::Overloaded,
        Tag::ReadOvertaken => Cause::ReadOvertaken,
        Tag::Erased => Cause::Erased,
        Tag::Unavailable | Tag::Fenced | Tag::WriterEpochStale | Tag::NotSeat
        | Tag::NotWriter | Tag::Redirect | Tag::Moved | Tag::NotResident
        | Tag::SealUnavailable | Tag::Suspended => Cause::Unavailable,
        _ => Cause::Other,
    }
}

/// A current serving scope makes Gone retryable at that scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if current_scope is Some { Cause::Unavailable } else { Cause::Gone },
))]
pub(super) fn gone_step<S>(current_scope: Option<&S>) -> Cause {
    if current_scope.is_some() { Cause::Unavailable } else { Cause::Gone }
}

/// Only an ordinary admitted limit can supply the reader with a page bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MalformedLimit <==> bound is Err,
        out is DeliveryLimit <==> bound == Ok(None),
        out matches Cause::OrdinaryLimit(kind, limit) ==> bound == Ok(Some((kind, limit))),
        bound matches Ok(Some((kind, limit))) ==> out == Cause::OrdinaryLimit(kind, limit),
))]
pub(super) fn read_limit<E>(bound: Result<Option<(i32, Option<u64>)>, E>) -> Cause {
    match bound {
        Ok(Some((kind, limit))) => Cause::OrdinaryLimit(kind, limit),
        Ok(None) => Cause::DeliveryLimit,
        Err(_) => Cause::MalformedLimit,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct InvalidEnvelope;

/// A lost selection cannot become a transient retry. Only ordinary limits retain a page bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match admitted {
            Err(_) => out == ReadError::Protocol("invalid Data.Read refusal envelope"),
            Ok(None) => out == ReadError::Protocol("missing Data.Read refusal reason"),
            Ok(Some(cause)) => {
                &&& (out is SelectionUnavailable <==> (cause is BasisRetired || cause is HistoryTruncated
                        || cause is IncompleteHistory || cause is Gone || cause is UnknownTable
                        || cause is CutRetired || cause is CutUnsealable || cause is Undone))
                &&& (out is ErasedSinceBasis <==> (cause is ReadOvertaken || cause is Erased
                        || (cause matches Cause::Busy(code) && encode_utf8(code@) == erased@)))
                &&& (out is LimitExceeded <==> cause is OrdinaryLimit)
                &&& (out is RowPageUnbounded <==> cause is RowPageUnbounded)
                &&& (out matches ReadError::LimitExceeded { kind, limit } ==> cause == Cause::OrdinaryLimit(kind, limit))
                &&& (out is Other <==> cause is Other)
                &&& (cause is Unauthorized ==> out == ReadError::Unauthorized("unauthorized"))
                &&& (cause is Forbidden ==> out == ReadError::Unauthorized("forbidden"))
                &&& (cause matches Cause::InvalidPredicate(code, detail) ==> out == (ReadError::InvalidPredicate { code, detail }))
                &&& (cause matches Cause::Unsupported(feature) ==> out == ReadError::Unsupported(feature))
                &&& (cause matches Cause::OrdinaryLimit(kind, limit) ==> out == (ReadError::LimitExceeded { kind, limit }))
                &&& (cause is DeliveryLimit ==> out == ReadError::Protocol("feed item bound on a PrimaryRows read"))
                &&& (cause is MalformedLimit ==> out == ReadError::Protocol("invalid Data.Read limit"))
                &&& (cause is Unavailable ==> out == ReadError::Transient("unavailable"))
                &&& ((cause is Overloaded || cause is SpanBusy) ==> out == ReadError::Transient("overloaded"))
                &&& (cause matches Cause::Busy(code) ==> out == (if encode_utf8(code@) == erased@ {
                        ReadError::ErasedSinceBasis
                    } else {
                        ReadError::Busy(code)
                    }))
            },
        },
))]
pub(super) fn diagnose_step(admitted: Result<Option<Cause>, InvalidEnvelope>, erased: &[u8]) -> ReadError {
    let Ok(reason) = admitted else { return ReadError::Protocol("invalid Data.Read refusal envelope") };
    let Some(cause) = reason else { return ReadError::Protocol("missing Data.Read refusal reason") };
    match cause {
        Cause::BasisRetired | Cause::HistoryTruncated | Cause::IncompleteHistory | Cause::Gone
        | Cause::UnknownTable | Cause::CutRetired | Cause::CutUnsealable | Cause::Undone => ReadError::SelectionUnavailable,
        Cause::Unauthorized => ReadError::Unauthorized("unauthorized"),
        Cause::Forbidden => ReadError::Unauthorized("forbidden"),
        Cause::InvalidPredicate(code, detail) => ReadError::InvalidPredicate { code, detail },
        Cause::RowPageUnbounded => ReadError::RowPageUnbounded,
        Cause::Unsupported(feature) => ReadError::Unsupported(feature),
        Cause::OrdinaryLimit(kind, limit) => ReadError::LimitExceeded { kind, limit },
        Cause::DeliveryLimit => ReadError::Protocol("feed item bound on a PrimaryRows read"),
        Cause::MalformedLimit => ReadError::Protocol("invalid Data.Read limit"),
        Cause::Unavailable => ReadError::Transient("unavailable"),
        Cause::Overloaded | Cause::SpanBusy => ReadError::Transient("overloaded"),
        Cause::ReadOvertaken | Cause::Erased => ReadError::ErasedSinceBasis,
        Cause::Busy(code) => {
            if erased_since_basis(Some(code.as_str().as_bytes()), erased) {
                ReadError::ErasedSinceBasis
            } else {
                ReadError::Busy(code)
            }
        }
        Cause::Other => ReadError::Other,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: wire_evidence = RTDB.Read.WireEvidence.refusedRead
pub open spec fn read_envelope_spec(effect: int, recorded: bool, work: nat) -> bool {
    effect == 1 && !recorded && work == 0
}

// lean-link: wire_evidence = RTDB.Read.WireEvidence.pageBound
pub open spec fn smaller_page_spec(kind: int) -> bool {
    kind == 4 || kind == 18
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == read_envelope_spec(effect as int, recorded, work as nat),
        out <==> (effect == NOT_APPLIED && !recorded && work == 0),
))]
fn read_envelope(effect: i32, recorded: bool, work: usize) -> bool {
    effect == NOT_APPLIED && !recorded && work == 0
}

/// PrimaryRows sends no order and requests no work report.
/// Only a read-only envelope may expose its original reason to the decoder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if read_envelope_spec(effect as int, recorded is Some, work@.len()) {
        Ok::<T, InvalidEnvelope>(refusal)
    } else {
        Err::<T, InvalidEnvelope>(InvalidEnvelope)
    },
))]
pub(super) fn admit_refusal_step<C, W, T>(
    effect: i32, recorded: Option<&C>, work: &[W], refusal: T,
) -> Result<T, InvalidEnvelope> {
    if read_envelope(effect, recorded.is_some(), work.len()) {
        Ok(refusal)
    } else {
        Err(InvalidEnvelope)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == smaller_page_spec(kind as int),
        out <==> (kind == PAGE_BYTES || kind == MESSAGE_SIZE),
))]
fn smaller_page(kind: i32) -> bool {
    kind == MESSAGE_SIZE || kind == PAGE_BYTES
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadError {
    /// The scan may return a smaller-page request only for a diagnosed byte ceiling.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Malformed <==> (*self) is Protocol,
        out is TooLarge <==> (*self matches ReadError::LimitExceeded { kind, limit }
            && smaller_page_spec(kind as int)),
    ))]
    pub(crate) fn page_step(&self) -> Told {
        arrow_w39_step::told(matches!(self, Self::Protocol(_)), self.page_size_exceeded())
    }

    /// Only these bounds can be addressed by making the same page smaller.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> (*self matches ReadError::LimitExceeded { kind, limit }
            && smaller_page_spec(kind as int)),
    ))]
    pub fn page_size_exceeded(&self) -> bool {
        match self {
            Self::LimitExceeded { kind, .. } => smaller_page(*kind),
            _ => false,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: wire_evidence = RTDB.Read.WireEvidence.erasureName
pub(super) open spec fn erased_since_basis_spec(code: Option<Seq<u8>>, erased: Seq<u8>) -> bool {
    code == Some(erased)
}
}

/// Both Data.Read and a proxied status carry the diagnostic as an exact name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == erased_since_basis_spec(match code { Some(name) => Some(name@), None => None }, erased@),
        out <==> match code {
            Some(name) => name@ == erased@,
            None => false,
        },
))]
fn erased_since_basis(code: Option<&[u8]>, erased: &[u8]) -> bool {
    match code {
        Some(name) => matches!(lex::compare(name, erased), Ordering::Equal),
        None => false,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: wire_evidence
pub(super) enum Status {
    RowPageUnbounded,
    MessageSize,
    Unavailable,
    Erased,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: wire_evidence = RTDB.Read.WireEvidence.statusRoute
pub(super) open spec fn status_spec(
    lost: bool, exhausted: bool, large: bool, code: Option<Seq<u8>>, erased: Seq<u8>,
) -> Status {
    if lost { Status::Unavailable }
    else if exhausted { Status::RowPageUnbounded }
    else if large { Status::MessageSize }
    else if erased_since_basis_spec(code, erased) { Status::Erased }
    else { Status::Other }
}

pub open spec fn missing_selection(kind: Kind, detail: Option<public::Detail>) -> bool {
    ||| kind matches Kind::Incorrect(reason) && reason is Invalid && detail == Some(public::Detail::of_wire(11))
    ||| kind matches Kind::NotFound(reason) && (reason is Database || (reason is NotFound && (
        detail is None || detail == Some(public::Detail::of_wire(16)) || detail == Some(public::Detail::of_wire(55))
        || detail == Some(public::Detail::of_wire(56)) || detail == Some(public::Detail::of_wire(57)))))
}

pub open spec fn unbounded(kind: Kind) -> bool {
    kind matches Kind::Incorrect(reason) && reason is RowPageUnbounded
}

pub open spec fn oversized(kind: Kind) -> bool {
    kind matches Kind::Incorrect(IncorrectKind::LimitExceeded(limit)) && limit is MessageSize
}
}

/// The field walk gates decoding. Only a fully decoded detail can supply a logical status.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match detail {
        Err(_) => out == Err::<T, ReadError>(ReadError::Protocol("unread RTDB error detail")),
        Ok(Err(_)) => out == Err::<T, ReadError>(ReadError::Protocol("invalid RTDB error detail")),
        Ok(Ok(value)) => out == Ok::<T, ReadError>(value),
    },
))]
pub(super) fn status_detail_step<T, F, D>(detail: Result<Result<T, D>, F>) -> Result<T, ReadError> {
    match detail {
        Err(_) => Err(ReadError::Protocol("unread RTDB error detail")),
        Ok(Err(_)) => Err(ReadError::Protocol("invalid RTDB error detail")),
        Ok(Ok(value)) => Ok(value),
    }
}

/// A typed selection or work refusal takes precedence over an erasure diagnostic.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == status_spec(missing_selection(*kind, detail), unbounded(*kind), oversized(*kind),
            match code { Some(name) => Some(name@), None => None }, erased@),
        out is Unavailable <==> missing_selection(*kind, detail),
        out is RowPageUnbounded <==> unbounded(*kind),
        out is MessageSize <==> oversized(*kind),
        out is Erased <==> !missing_selection(*kind, detail) && !unbounded(*kind) && !oversized(*kind)
            && (code matches Some(name) && name@ == erased@),
        out is Other <==> !missing_selection(*kind, detail) && !unbounded(*kind) && !oversized(*kind)
            && !(code matches Some(name) && name@ == erased@),
))]
pub(super) fn status(kind: &Kind, detail: Option<public::Detail>, code: Option<&[u8]>, erased: &[u8]) -> Status {
    match kind {
        Kind::Incorrect(IncorrectKind::Invalid) if matches!(detail, Some(public::UNKNOWN_BASIS)) => Status::Unavailable,
        Kind::NotFound(NotFoundKind::Database) => Status::Unavailable,
        Kind::NotFound(NotFoundKind::NotFound) if matches!(detail, None | Some(public::TABLE | public::CUT_RETIRED
            | public::CUT_UNSEALABLE | public::INCOMPLETE_HISTORY)) => Status::Unavailable,
        Kind::Incorrect(IncorrectKind::RowPageUnbounded) => Status::RowPageUnbounded,
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize)) => Status::MessageSize,
        _ => if erased_since_basis(code, erased) { Status::Erased } else { Status::Other },
    }
}

/// Read-specific meaning of RTDB's binary status detail, on either Flight SQL or Data.Read.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadStatus {
    RowPageUnbounded,
    MessageSize,
    SelectionUnavailable,
    ErasedSinceBasis { message: Option<String> },
    Other { message: Option<String>, busy_code: Option<String> },
}

/// Only the diagnostic name can signal erasure. The message is carried verbatim on both diagnostic paths.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match status_spec(missing_selection(*kind, detail), unbounded(*kind), oversized(*kind),
        match code { Some(name) => Some(encode_utf8(name@)), None => None }, erased@) {
        Status::Unavailable => out is SelectionUnavailable,
        Status::RowPageUnbounded => out is RowPageUnbounded,
        Status::MessageSize => out is MessageSize,
        Status::Erased => out == (ReadStatus::ErasedSinceBasis { message }),
        Status::Other => out matches ReadStatus::Other { message: original, busy_code }
            && original == message && match code {
                None => busy_code is None,
                Some(name) => busy_code matches Some(copy) && copy@ == name@,
            },
    },
))]
pub(super) fn read_status_step(
    kind: &Kind, detail: Option<public::Detail>, code: Option<&str>, erased: &[u8], message: Option<String>,
) -> ReadStatus {
    let bytes = match code {
        Some(name) => Some(name.as_bytes()),
        None => None,
    };
    match status(kind, detail, bytes, erased) {
        Status::Unavailable => ReadStatus::SelectionUnavailable,
        Status::RowPageUnbounded => ReadStatus::RowPageUnbounded,
        Status::MessageSize => ReadStatus::MessageSize,
        Status::Erased => ReadStatus::ErasedSinceBasis { message },
        Status::Other => {
            let busy_code = match code {
                Some(name) => Some(name.to_string()),
                None => None,
            };
            ReadStatus::Other { message, busy_code }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_work_precedes_erasure_and_only_other_preserves_the_busy_name() {
        let erased = "erased";
        let decode = |kind, code| read_status_step(&kind, None, code, erased.as_bytes(), Some("message".into()));
        assert_eq!(decode(Kind::Incorrect(IncorrectKind::RowPageUnbounded), Some(erased)), ReadStatus::RowPageUnbounded);
        assert_eq!(decode(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize)), Some(erased)), ReadStatus::MessageSize);
        assert_eq!(decode(Kind::Incorrect(IncorrectKind::Invalid), Some(erased)),
            ReadStatus::ErasedSinceBasis { message: Some("message".into()) });
        assert_eq!(decode(Kind::Incorrect(IncorrectKind::Invalid), Some("other")),
            ReadStatus::Other { message: Some("message".into()), busy_code: Some("other".into()) });
        assert_eq!(decode(Kind::Incorrect(IncorrectKind::Invalid), None),
            ReadStatus::Other { message: Some("message".into()), busy_code: None });
    }

    #[test]
    fn status_detail_keeps_the_first_failed_stage_and_the_decoded_value() {
        let classify = status_detail_step::<u64, (), ()>;
        assert_eq!(classify(Err(())), Err(ReadError::Protocol("unread RTDB error detail")));
        assert_eq!(classify(Ok(Err(()))), Err(ReadError::Protocol("invalid RTDB error detail")));
        assert_eq!(classify(Ok(Ok(17))), Ok(17));
    }
}
