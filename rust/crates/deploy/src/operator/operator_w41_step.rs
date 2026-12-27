//! The word that a look at a birth answers with.
//!
//! `verification/verus/w41_c02_steps` mounts this file and `rust/crates/deploy` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a look at a birth found.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    Signed,
    Unsigned,
    NeverBorn,
    Unreadable,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn told_word(told: Told) -> Seq<char> {
    match told {
        Told::Signed => "signed"@,
        Told::Unsigned => "unsigned"@,
        Told::NeverBorn => "never_born"@,
        Told::Unreadable => "unreadable"@,
    }
}

}

/// The `answer` of a report.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == told_word(told)))]
pub(super) fn word_of(told: Told) -> &'static str {
    match told {
        Told::Signed => "signed",
        Told::Unsigned => "unsigned",
        Told::NeverBorn => "never_born",
        Told::Unreadable => "unreadable",
    }
}
