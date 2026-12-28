//! What a change selection admits, which fields it needs, and what a registry window may say of the cuts that it compared.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Whether a filter lets a row pass, where `taken` is what it says of the row. Without a filter each row passes.
pub open spec fn passes(taken: Option<bool>) -> bool {
    taken != Some(false)
}

/// What the evidence and the rows of an interest take together.
pub open spec fn residency(evidence: int, rows: Option<u64>) -> int {
    match rows { Some(rows) => evidence + rows, None => evidence }
}
}

/// The columns that a change selection delivers.
#[derive(Clone, Copy)]
pub(super) enum Delivers {
    All,
    Envelope,
    Named,
}

/// What a selection adds to the fields that a read keeps.
#[derive(Clone, Copy)]
pub(super) enum Adds {
    /// Nothing, since the read keeps every field already.
    Nothing,
    /// Every field.
    Everything,
    /// The columns that it names and the fields of its filter.
    Own,
}

/// Whether the opening snapshot stands at the position that was asked for, on the way to `through`. `same` says whether it has
/// the digest that the caller expects, where the caller expects one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at == after && after <= through && passes(same)),
))]
pub fn opening_stands(at: u64, after: u64, through: u64, same: Option<bool>) -> bool {
    at == after && after <= through && match same {
        Some(same) => same,
        None => true,
    }
}

/// Clamp the comparison base to the window and carry the opening cut only across a skipped prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (after <= proposed && after <= through),
        out matches Some(pair) ==> pair.0 == (if proposed < through { proposed } else { through })
            && pair.1 == (if pair.0 > after { Some(opening) } else { None }),
))]
pub fn comparison_step<T>(after: u64, through: u64, proposed: u64, opening: T) -> Option<(u64, Option<T>)> {
    let base = if proposed < through { proposed } else { through };
    if base < after { return None; }
    Some((base, if base > after { Some(opening) } else { None }))
}

/// Whether a later snapshot stands at the position that was asked for, in the database of the opening one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && at == asked),
))]
pub fn is_next(same_database: bool, at: u64, asked: u64) -> bool {
    same_database && at == asked
}

/// Whether a frame tells that the registry changed. Only the one at the end of the window does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at_end && changed),
))]
pub fn tells_change(at_end: bool, changed: bool) -> bool {
    at_end && changed
}

/// Whether a selection asks a series of instants for what it cannot give: some of its rows, or some of its columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (series && (filtered || delivers is Named)),
))]
pub(super) fn narrows_series(series: bool, filtered: bool, delivers: Delivers) -> bool {
    series && (filtered || matches!(delivers, Delivers::Named))
}

/// What a selection adds to the fields of a read that does not keep them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> keeps_all,
        out is Everything <==> (!keeps_all && delivers is All),
        out is Own <==> (!keeps_all && !(delivers is All)),
))]
pub(super) fn adds(keeps_all: bool, delivers: Delivers) -> Adds {
    if keeps_all { return Adds::Nothing; }
    match delivers {
        Delivers::All => Adds::Everything,
        Delivers::Envelope | Delivers::Named => Adds::Own,
    }
}

/// Whether a row is selected: its place is, and its filter, where there is one, takes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (placed && passes(taken)),
))]
pub(super) fn selects(placed: bool, taken: Option<bool>) -> bool {
    placed && match taken {
        Some(taken) => taken,
        None => true,
    }
}

/// Whether `length` bytes that are their own family (`whole`) can name one. A key gives the length of a family 16 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length <= 0xffff && whole),
))]
pub fn names_family(length: usize, whole: bool) -> bool {
    length <= 0xffff && whole
}

/// The bytes that an interest is charged: its evidence and, where it delivers rows, their selection. They stop at the memory
/// that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        residency(evidence as int, rows) <= usize::MAX ==> out == residency(evidence as int, rows),
        residency(evidence as int, rows) > usize::MAX ==> out == usize::MAX,
))]
pub fn captured_bytes(evidence: u64, rows: Option<u64>) -> usize {
    let rows = match rows { Some(rows) => rows, None => 0 };
    let most = usize::MAX as u64;
    if evidence > most || rows > most - evidence { usize::MAX } else { (evidence + rows) as usize }
}
