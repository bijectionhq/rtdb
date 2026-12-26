//! What a register answers, by the version it holds and the version a caller names.
//!
//! The contract suite takes each expected answer from here. A version is its place among those that the suite wrote.
//!
//! `verification/verus/w28_c09_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a conditional read finds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Found {
    Missing,
    Unchanged,
    Changed(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn holds_after(held: Option<usize>, named: Option<usize>, written: usize) -> Option<usize> {
    if held == named { Some(written) } else { held }
}

pub(crate) open spec fn found_since(held: Option<usize>, seen: Option<usize>) -> Found {
    match held {
        None => Found::Missing,
        Some(version) => if seen == Some(version) { Found::Unchanged } else { Found::Changed(version) },
    }
}

} // verus!

/// Whether a put takes effect. It names the version that it replaces, or none if it only creates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == named)))]
pub(crate) fn lands(held: Option<usize>, named: Option<usize>) -> bool {
    match (held, named) {
        (None, None) => true,
        (Some(held), Some(named)) => held == named,
        (None, Some(_)) | (Some(_), None) => false,
    }
}

/// The version held after a put of `written`. A put that does not take effect leaves the one before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds_after(held, named, written)))]
pub(crate) fn held_after(held: Option<usize>, named: Option<usize>, written: usize) -> Option<usize> {
    if lands(held, named) { Some(written) } else { held }
}

/// The answer to a caller that has seen the version `seen`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == found_since(held, seen)))]
pub(crate) fn read_since(held: Option<usize>, seen: Option<usize>) -> Found {
    match held {
        None => Found::Missing,
        Some(version) => if lands(held, seen) { Found::Unchanged } else { Found::Changed(version) },
    }
}
