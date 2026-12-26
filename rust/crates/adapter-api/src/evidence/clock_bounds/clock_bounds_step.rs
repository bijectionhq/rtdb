//! The shape of a clock bounds statement, and why its evidence is refused.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the evidence of clock bounds is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal {
    /// The bounds that came in are not valid.
    Carried,
    /// The bounds to send without a seal are not valid.
    Encoded,
    /// The bounds to seal are not valid.
    Sealed,
    /// The seal is of another pool, cut or bounds.
    Unbound,
    /// There is a seal where none is allowed.
    Unexpected,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The number of fields that a statement signs.
pub(super) open spec fn signed_fields() -> int { 9 }

}

/// The fields in the head of a statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == signed_fields(),
))]
pub(super) fn field_count() -> u64 {
    9
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fields == signed_fields(),
))]
pub(super) fn is_statement(fields: u64) -> bool {
    fields == field_count()
}

/// The identity of the database, none for any other width.
#[allow(clippy::indexing_slicing, reason = "There are sixteen bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() == 16,
        out matches Some(database) ==> database@ == bytes@,
))]
pub(super) fn database_id(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() != 16 { return None; }
    let b = bytes;
    let database = [
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(database@ =~= bytes@); }
    Some(database)
}

/// A statement counts only when nothing follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        finished ==> out == Some(statement),
        !finished ==> out is None,
))]
pub(super) fn whole<T>(finished: bool, statement: T) -> Option<T> {
    if finished { Some(statement) } else { None }
}

/// The bounds that came in, if they are valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match bounds {
        Some(bounds) => out == Ok::<T, Refusal>(bounds),
        None => out == Err::<T, Refusal>(Refusal::Carried),
    },
))]
pub(super) fn carried<T>(bounds: Option<T>) -> Result<T, Refusal> {
    match bounds {
        Some(bounds) => Ok(bounds),
        None => Err(Refusal::Carried),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> valid,
        out matches Err(refusal) ==> refusal is Encoded,
))]
pub(super) fn encodes(valid: bool) -> Result<(), Refusal> {
    if valid { Ok(()) } else { Err(Refusal::Encoded) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> valid,
        out matches Err(refusal) ==> refusal is Sealed,
))]
pub(super) fn seals(valid: bool) -> Result<(), Refusal> {
    if valid { Ok(()) } else { Err(Refusal::Sealed) }
}

/// Refuses a statement of another signer or place, and one of another cut or other bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> in_scope && bound,
        out matches Err(refusal) ==> refusal is Unbound,
))]
pub(super) fn binds(in_scope: bool, bound: bool) -> Result<(), Refusal> {
    if in_scope && bound { Ok(()) } else { Err(Refusal::Unbound) }
}

/// Refuses a seal on a route that has no pool signer: nothing there can check it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> seal_bytes == 0,
        out matches Err(refusal) ==> refusal is Unexpected,
))]
pub(super) fn unsealed(seal_bytes: usize) -> Result<(), Refusal> {
    if seal_bytes == 0 { Ok(()) } else { Err(Refusal::Unexpected) }
}
