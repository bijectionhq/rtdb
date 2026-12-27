//! The wire numbers of a series reduction's input and reading method.
//!
//! `verification/verus/w39_c05_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Source { Fields, Frames }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reading { Previous, Next, Linear }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn source_number_spec(source: Source) -> i32 {
    match source { Source::Fields => 1, Source::Frames => 2 }
}

pub(super) open spec fn reading_number_spec(reading: Reading) -> i32 {
    match reading { Reading::Previous => 1, Reading::Next => 2, Reading::Linear => 3 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == source_number_spec(source)))]
pub(super) fn source_number(source: Source) -> i32 {
    match source { Source::Fields => 1, Source::Frames => 2 }
}

/// None for a number that names no input, zero included.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(source) ==> source_number_spec(source) == number,
    out is None ==> number < 1 || 2 < number,
))]
pub(super) fn source_of(number: i32) -> Option<Source> {
    match number { 1 => Some(Source::Fields), 2 => Some(Source::Frames), _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reading_number_spec(reading)))]
pub(super) fn reading_number(reading: Reading) -> i32 {
    match reading { Reading::Previous => 1, Reading::Next => 2, Reading::Linear => 3 }
}

/// None for a number that names no method, zero included.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(reading) ==> reading_number_spec(reading) == number,
    out is None ==> number < 1 || 3 < number,
))]
pub(super) fn reading_of(number: i32) -> Option<Reading> {
    match number { 1 => Some(Reading::Previous), 2 => Some(Reading::Next), 3 => Some(Reading::Linear), _ => None }
}
