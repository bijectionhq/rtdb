//! What a refusal says for good of the thing that was asked for, and what a caller may be told of it.
//!
//! Every table that turns an answer of Logkeeper into another error asks [`may_tell`] on its way out. So a row that would
//! say "retired" or "damaged" where the answer says neither tells its caller that nothing is known now.
//!
//! `verification/verus/told_word` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Word {
    /// Nothing for good. A later read may say something else.
    NotKnown,
    /// It was given up under a checkpoint or a trim that covers it.
    Retired,
    /// It is gone, and nothing covers it.
    Lost,
    /// It is there, and it, its evidence, or what this process checks it with does not agree.
    Damaged,
    /// The database is over.
    Ended,
}

/// Whether a caller may be told `told` where the answer proves `proved`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (told is NotKnown || told == proved)))]
pub(crate) fn may_tell(proved: Word, told: Word) -> bool {
    match (proved, told) {
        (_, Word::NotKnown)
        | (Word::Retired, Word::Retired)
        | (Word::Lost, Word::Lost)
        | (Word::Damaged, Word::Damaged)
        | (Word::Ended, Word::Ended) => true,
        _ => false,
    }
}

/// What an error says of a record that didn't open. `passes` says that the key or the store was busy, silent or refused, and
/// `beside` that something else than the record has to be repaired first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NotKnown <==> passes || beside,
        out is Damaged <==> !passes && !beside,
))]
pub(crate) fn unopened(passes: bool, beside: bool) -> Word {
    if passes || beside { Word::NotKnown } else { Word::Damaged }
}
