//! Which refusals belong to a PrimaryRows request and which permit a smaller page.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

use rtdb_value::{error::{IncorrectKind, Kind, LimitKind, NotFoundKind}, lex};
use rtdb_domain::erase_observation::{Sent, observed};
use std::cmp::Ordering;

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

/// The fields a PrimaryRows reader consumes after checking the refusal envelope and custody.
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
    NotWriter,
    Redirect,
    SealUnavailable,
    Suspended,
    NotResident,
    Moved,
    SpanBusy,
    ReadOvertaken,
    Busy(String),
    Other,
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

/// A lost selection cannot become a transient retry. Only ordinary limits retain a page bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SelectionUnavailable <==> (cause is BasisRetired || cause is HistoryTruncated
            || cause is IncompleteHistory || cause is Gone || cause is UnknownTable
            || cause is CutRetired || cause is CutUnsealable || cause is Undone),
        out is ErasedSinceBasis <==> (cause is ReadOvertaken
            || (cause matches Cause::Busy(code) && encode_utf8(code@) == erased@)),
        out is LimitExceeded <==> cause is OrdinaryLimit,
        out is RowPageUnbounded <==> cause is RowPageUnbounded,
        out matches ReadError::LimitExceeded { kind, limit } ==> cause == Cause::OrdinaryLimit(kind, limit),
        out is Other <==> cause is Other,
        cause is Unauthorized ==> out == ReadError::Unauthorized("unauthorized"),
        cause is Forbidden ==> out == ReadError::Unauthorized("forbidden"),
        cause matches Cause::InvalidPredicate(code, detail) ==> out == (ReadError::InvalidPredicate { code, detail }),
        cause matches Cause::Unsupported(feature) ==> out == ReadError::Unsupported(feature),
        cause matches Cause::OrdinaryLimit(kind, limit) ==> out == (ReadError::LimitExceeded { kind, limit }),
        cause is DeliveryLimit ==> out == ReadError::Protocol("feed item bound on a PrimaryRows read"),
        cause is MalformedLimit ==> out == ReadError::Protocol("invalid Data.Read limit"),
        cause is Unavailable ==> out == ReadError::Transient("unavailable"),
        cause is Overloaded ==> out == ReadError::Transient("overloaded"),
        cause is NotWriter ==> out == ReadError::Transient("not_writer"),
        cause is Redirect ==> out == ReadError::Transient("redirect"),
        cause is SealUnavailable ==> out == ReadError::Transient("seal_unavailable"),
        cause is Suspended ==> out == ReadError::Transient("suspended"),
        cause is NotResident ==> out == ReadError::Transient("not_resident"),
        cause is Moved ==> out == ReadError::Transient("moved"),
        cause is SpanBusy ==> out == ReadError::Transient("span_busy"),
        cause matches Cause::Busy(code) ==> out == (if encode_utf8(code@) == erased@ {
            ReadError::ErasedSinceBasis
        } else {
            ReadError::Busy(code)
        }),
))]
pub(super) fn diagnose(cause: Cause, erased: &[u8]) -> ReadError {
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
        Cause::Overloaded => ReadError::Transient("overloaded"),
        Cause::NotWriter => ReadError::Transient("not_writer"),
        Cause::Redirect => ReadError::Transient("redirect"),
        Cause::SealUnavailable => ReadError::Transient("seal_unavailable"),
        Cause::Suspended => ReadError::Transient("suspended"),
        Cause::NotResident => ReadError::Transient("not_resident"),
        Cause::Moved => ReadError::Transient("moved"),
        Cause::SpanBusy => ReadError::Transient("span_busy"),
        Cause::ReadOvertaken => ReadError::ErasedSinceBasis,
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

// lean-link: wire_evidence = RTDB.Read.WireEvidence.refusalEvidence
pub open spec fn read_dependency_spec(missing: bool, version: Option<u64>, through: Option<u64>) -> bool {
    if missing { version is None && through is None }
    else if version is Some { through is None }
    else { through is Some }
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
pub(super) fn read_envelope(effect: i32, recorded: bool, work: usize) -> bool {
    effect == NOT_APPLIED && !recorded && work == 0
}

/// A refusal can precede the read. An observation present on it must still open at the empty cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (sent is Nothing || sent is Version || sent is NoneThrough),
        out == read_dependency_spec(sent is Nothing,
            match sent { Sent::Version(v) => Some(v), _ => None },
            match sent { Sent::NoneThrough(n) => Some(n), _ => None }),
))]
pub(super) fn read_dependency(sent: Sent) -> bool {
    matches!(sent, Sent::Nothing) || observed(sent, 0).is_ok()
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

pub open spec fn missing_selection(kind: Kind) -> bool {
    (kind matches Kind::Incorrect(reason) && reason is UnknownBasis)
        || (kind matches Kind::NotFound(reason) && (reason is NotFound || reason is Database
            || reason is Table || reason is CutRetired || reason is CutUnsealable || reason is IncompleteHistory))
}

pub open spec fn unbounded(kind: Kind) -> bool {
    kind matches Kind::Incorrect(reason) && reason is RowPageUnbounded
}

pub open spec fn oversized(kind: Kind) -> bool {
    kind matches Kind::Incorrect(IncorrectKind::LimitExceeded(limit)) && limit is MessageSize
}
}

/// A typed selection or work refusal takes precedence over an erasure diagnostic.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == status_spec(missing_selection(*kind), unbounded(*kind), oversized(*kind),
            match code { Some(name) => Some(name@), None => None }, erased@),
        out is Unavailable <==> missing_selection(*kind),
        out is RowPageUnbounded <==> unbounded(*kind),
        out is MessageSize <==> oversized(*kind),
        out is Erased <==> !missing_selection(*kind) && !unbounded(*kind) && !oversized(*kind)
            && (code matches Some(name) && name@ == erased@),
        out is Other <==> !missing_selection(*kind) && !unbounded(*kind) && !oversized(*kind)
            && !(code matches Some(name) && name@ == erased@),
))]
pub(super) fn status(kind: &Kind, code: Option<&[u8]>, erased: &[u8]) -> Status {
    match kind {
        Kind::Incorrect(IncorrectKind::UnknownBasis)
        | Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::Database | NotFoundKind::Table
            | NotFoundKind::CutRetired | NotFoundKind::CutUnsealable | NotFoundKind::IncompleteHistory) => Status::Unavailable,
        Kind::Incorrect(IncorrectKind::RowPageUnbounded) => Status::RowPageUnbounded,
        Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize)) => Status::MessageSize,
        _ => if erased_since_basis(code, erased) { Status::Erased } else { Status::Other },
    }
}
