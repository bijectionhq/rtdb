//! Which refusals belong to a PrimaryRows request and which permit a smaller page.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::{error::{IncorrectKind, Kind, NotFoundKind}, lex};
use rtdb_value::custody_observation::{Sent, observed};
use std::cmp::Ordering;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const NOT_APPLIED: i32 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PAGE_BYTES: i32 = 4;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MESSAGE_SIZE: i32 = 18;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (effect == NOT_APPLIED && !recorded && work == 0),
))]
pub(super) fn read_envelope(effect: i32, recorded: bool, work: usize) -> bool {
    effect == NOT_APPLIED && !recorded && work == 0
}

/// A refusal can precede the read. An observation present on it must still open at the empty cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sent is Nothing || sent is Version || sent is NoneThrough),
))]
pub(super) fn read_dependency(sent: Sent) -> bool {
    matches!(sent, Sent::Nothing) || observed(sent, 0).is_ok()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named && !placed),
))]
pub(super) fn single_log_owner(named: bool, placed: bool) -> bool {
    named && !placed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind == PAGE_BYTES || kind == MESSAGE_SIZE),
))]
pub(super) fn smaller_page(kind: i32) -> bool {
    kind == MESSAGE_SIZE || kind == PAGE_BYTES
}

/// Both Data.Read and a proxied status carry the diagnostic as an exact name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match code {
        Some(name) => name@ == erased@,
        None => false,
    },
))]
pub(super) fn erased_since_basis(code: Option<&[u8]>, erased: &[u8]) -> bool {
    match code {
        Some(name) => matches!(lex::compare(name, erased), Ordering::Equal),
        None => false,
    }
}

#[derive(Clone, Copy)]
pub(super) enum Status {
    Unavailable,
    Erased,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn missing_selection(kind: Kind) -> bool {
    (kind matches Kind::Incorrect(reason) && reason is UnknownBasis)
        || (kind matches Kind::NotFound(reason) && (reason is NotFound || reason is Database
            || reason is Table || reason is CutRetired || reason is CutUnsealable || reason is IncompleteHistory))
}
}

/// Only a missing selection takes precedence over an exact erasure diagnostic.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unavailable <==> missing_selection(*kind),
        out is Erased <==> !missing_selection(*kind) && (code matches Some(name) && name@ == erased@),
        out is Other <==> !missing_selection(*kind) && !(code matches Some(name) && name@ == erased@),
))]
pub(super) fn status(kind: &Kind, code: Option<&[u8]>, erased: &[u8]) -> Status {
    match kind {
        Kind::Incorrect(IncorrectKind::UnknownBasis)
        | Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::Database | NotFoundKind::Table
            | NotFoundKind::CutRetired | NotFoundKind::CutUnsealable | NotFoundKind::IncompleteHistory) => Status::Unavailable,
        _ => if erased_since_basis(code, erased) { Status::Erased } else { Status::Other },
    }
}
