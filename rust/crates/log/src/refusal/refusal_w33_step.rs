//! When a failed read of evidence says that the evidence is damaged.
//!
//! `verification/verus/w33_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::word::Word;

/// Whether the error of an opening condemns the record. One that says nothing for good leaves it to a later read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> word is NotKnown))]
pub(super) fn condemns(word: Word) -> bool {
    match word {
        Word::NotKnown => false,
        Word::Retired | Word::Lost | Word::Damaged | Word::Ended => true,
    }
}
