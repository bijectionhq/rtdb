//! Claim bytes and memory charges that the SQL index plugins share.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a claim states an operand.
pub(crate) enum FixedForm {
    Literal,
    Parameter,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn tag_of(form: FixedForm) -> u8 {
    match form {
        FixedForm::Literal => 0u8,
        FixedForm::Parameter => 1u8,
    }
}

pub(crate) open spec fn form_of(tag: u8) -> Option<FixedForm> {
    if tag == 0 {
        Some(FixedForm::Literal)
    } else if tag == 1 {
        Some(FixedForm::Parameter)
    } else {
        None
    }
}

pub open spec fn capped(bytes: int) -> int {
    if bytes <= u64::MAX { bytes } else { u64::MAX as int }
}

pub open spec fn grown(key: int, prior: int) -> int {
    if key > prior { key - prior } else { 0 }
}
}

/// A plugin plans over the declarations of its own kind on the table of the query.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_kind && same_table),
))]
pub(super) fn declares(same_kind: bool, same_table: bool) -> bool {
    same_kind && same_table
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag_of(form)))]
pub(super) fn fixed_tag(form: FixedForm) -> u8 {
    match form {
        FixedForm::Literal => 0,
        FixedForm::Parameter => 1,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == form_of(tag)))]
pub(super) fn fixed_form(tag: u8) -> Option<FixedForm> {
    match tag {
        0 => Some(FixedForm::Literal),
        1 => Some(FixedForm::Parameter),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == index as int))]
pub(super) fn parameter_word(index: usize) -> u64 {
    index as u64
}

/// The parameter that a claim names, where this machine can count so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(index) ==> index as int == word as int,
        out is None <==> word > usize::MAX,
))]
pub(super) fn parameter_index(word: u64) -> Option<usize> {
    if word <= usize::MAX as u64 { Some(word as usize) } else { None }
}

/// The length before a run of bytes. A claim holds no run that needs more than four bytes for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures len <= u32::MAX ==> out as int == len as int,
))]
pub(super) fn length_word(len: usize) -> u32 {
    len as u32
}

/// The length that a claim states, where so many bytes are left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(len) ==> len as int == word as int && len <= left,
        out is None <==> word > left,
))]
pub(super) fn run_length(word: u32, left: usize) -> Option<usize> {
    if word as usize <= left { Some(word as usize) } else { None }
}

/// The memory of one ordered row beside its key: the entry in the map, in the sort and in the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(4 * entry as int),
))]
pub(super) fn row_bytes(entry: usize) -> u64 {
    if entry as u64 <= u64::MAX / 4 { 4 * entry as u64 } else { u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(row as int + key as int),
))]
pub(super) fn nomination_bytes(row: u64, key: u64) -> u64 {
    if key <= u64::MAX - row { row + key } else { u64::MAX }
}

/// What a key needs beyond the one that it replaces.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == grown(key as int, prior as int),
))]
pub(super) fn growth(key: u64, prior: u64) -> u64 {
    if key > prior { key - prior } else { 0 }
}
