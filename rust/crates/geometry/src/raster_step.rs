//! Which bands a raster may declare: how many, under which names and with which units.
//!
//! `verification/verus/w28_c11_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is wrong with a band.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BandFault {
    /// It is no identifier, or an earlier band has it.
    Name,
    Unit,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn letter(c: u8) -> bool {
    b'a' <= c <= b'z' || b'A' <= c <= b'Z'
}

pub open spec fn digit(c: u8) -> bool {
    b'0' <= c <= b'9'
}

/// The byte `c` may stand at `index` of a name.
pub open spec fn stands(index: int, c: u8) -> bool {
    letter(c) || c == b'_' || (index > 0 && digit(c))
}

pub open spec fn identifier(name: Seq<u8>) -> bool {
    1 <= name.len() <= 64 && forall|i: int| 0 <= i < name.len() ==> stands(i, #[trigger] name[i])
}

/// The first thing that is wrong with a band. The name is judged before the unit.
pub(crate) open spec fn fault_of(named: bool, distinct: bool, measured: bool) -> Option<BandFault> {
    if !(named && distinct) { Some(BandFault::Name) } else if !measured { Some(BandFault::Unit) } else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> letter(c),
))]
fn is_letter(c: u8) -> bool {
    (c >= b'a' && c <= b'z') || (c >= b'A' && c <= b'Z')
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> digit(c),
))]
fn is_digit(c: u8) -> bool {
    c >= b'0' && c <= b'9'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stands(index as int, c),
))]
fn may_stand(index: usize, c: u8) -> bool {
    is_letter(c) || c == b'_' || (index > 0 && is_digit(c))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 1 <= length <= 64,
))]
fn is_name_length(length: usize) -> bool {
    length > 0 && length <= 64
}

/// Whether a band may have this name.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds each index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> identifier(name@),
))]
pub(crate) fn is_identifier(name: &[u8]) -> bool {
    if !is_name_length(name.len()) { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= name@.len(),
            1 <= name@.len() <= 64,
            forall|i: int| 0 <= i < at ==> stands(i, #[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !may_stand(at, name[at]) { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bands > 0,
))]
pub(crate) fn declares_bands(bands: usize) -> bool {
    bands > 0
}

/// Whether the label of a unit has a length that is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 1 <= length <= 128,
))]
pub(crate) fn is_unit_length(length: usize) -> bool {
    length > 0 && length <= 128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fault_of(named, distinct, measured),
))]
pub(crate) fn band_fault(named: bool, distinct: bool, measured: bool) -> Option<BandFault> {
    if !named || !distinct {
        Some(BandFault::Name)
    } else if !measured {
        Some(BandFault::Unit)
    } else {
        None
    }
}
