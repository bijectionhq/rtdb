//! Identities, release statements and the wire tags of a loss decision.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The loop bounds follow from the checked field width.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (requested@ == serving@)))]
pub(super) fn same_cell(requested: &str, serving: &str) -> bool {
    requested == serving
}

/// A lost database or its successor has a full UUID and is never the nil UUID.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> bytes@.len() != 16 || (forall|i: int| 0 <= i < bytes@.len() ==> bytes@[i] == 0),
))]
pub(super) fn names_database(bytes: &[u8]) -> bool {
    if bytes.len() != 16 {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16,
            bytes@.len() == 16,
            forall|i: int| 0 <= i < at ==> bytes@[i] == 0,
        decreases 16 - at,
    ))]
    while at < 16 {
        if bytes[at] != 0 {
            return true;
        }
        at += 1;
    }
    false
}

/// A release carries all 32 bytes of the statement digest. Zero bytes are significant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(digest) => bytes@.len() == 32 && digest@ == bytes@,
        None => bytes@.len() != 32,
    },
))]
pub(super) fn is_statement_digest(bytes: &[u8]) -> Option<[u8; 32]> {
    if bytes.len() != 32 {
        return None;
    }
    let mut digest = [0u8; 32];
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            bytes@.len() == 32,
            forall|i: int| 0 <= i < at ==> digest@[i] == bytes@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        digest[at] = bytes[at];
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digest@ =~= bytes@); }
    Some(digest)
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Basis {
    ReadToEnd,
    ConfirmedByCustody,
}

/// Omitted and unknown tags never establish that no hold stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(Basis::ReadToEnd) <==> tag == 1,
    out == Some(Basis::ConfirmedByCustody) <==> tag == 2,
    out is None <==> tag != 1 && tag != 2,
))]
pub(super) fn basis_read(tag: i32) -> Option<Basis> {
    match tag {
        1 => Some(Basis::ReadToEnd),
        2 => Some(Basis::ConfirmedByCustody),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    basis is ReadToEnd <==> out == 1,
    basis is ConfirmedByCustody <==> out == 2,
))]
pub(super) fn basis_number(basis: Basis) -> i32 {
    match basis {
        Basis::ReadToEnd => 1,
        Basis::ConfirmedByCustody => 2,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AboveEnd {
    NothingAcknowledged,
    Unknown,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    above is NothingAcknowledged <==> out == 1,
    above is Unknown <==> out == 2,
))]
pub(super) fn above_end_number(above: AboveEnd) -> i32 {
    match above {
        AboveEnd::NothingAcknowledged => 1,
        AboveEnd::Unknown => 2,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal<T> {
    OtherLoss,
    UnreadAboveEnd,
    ReadTooEarly,
    AlreadyDecided(T),
}

/// Only an already decided loss carries a standing decision, including its original time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match reason {
        Refusal::OtherLoss => out == (1i32, None),
        Refusal::UnreadAboveEnd => out == (2i32, None),
        Refusal::ReadTooEarly => out == (3i32, None),
        Refusal::AlreadyDecided(standing) => out == (4i32, Some(standing)),
    },
))]
pub(super) fn refusal_number<T>(reason: Refusal<T>) -> (i32, Option<T>) {
    match reason {
        Refusal::OtherLoss => (1, None),
        Refusal::UnreadAboveEnd => (2, None),
        Refusal::ReadTooEarly => (3, None),
        Refusal::AlreadyDecided(standing) => (4, Some(standing)),
    }
}
