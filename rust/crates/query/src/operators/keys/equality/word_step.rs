//! The hash input of an order word, including the signed parts of intervals.

use super::equality_step;
use rtdb_storage_encoding::order::{TimePlace, Word};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HashInput<'a> {
    Fixed(u32), Number(u64), Bytes(&'a [u8]), Uri(&'a str), Time(TimePlace),
    One(i128), Two(i64, i64), Three(i64, i64, i64),
}

/// The member walk owns collections. Interval parts sign-extend before folding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match word {
        Word::Absent | Word::Members => HashInput::Fixed(0),
        Word::Truth(truth) => HashInput::Fixed(if truth { 17u32 } else { 19u32 }),
        Word::Number(bits) => HashInput::Number(bits),
        Word::Bytes(bytes) => HashInput::Bytes(bytes),
        Word::Uri(text) => HashInput::Uri(text),
        Word::Time(place) => HashInput::Time(place),
        Word::One(count) => HashInput::One(count),
        Word::Two(a, b) => HashInput::Two(a, b),
        Word::Three(a, b, c) => HashInput::Three(a as i64, b as i64, c),
    },
))]
pub(super) fn hash_input_step<'a>(word: Word<'a>) -> HashInput<'a> {
    match word {
        Word::Absent | Word::Members => HashInput::Fixed(0),
        Word::Truth(truth) => HashInput::Fixed(equality_step::truth_hash(truth)),
        Word::Number(bits) => HashInput::Number(bits),
        Word::Bytes(bytes) => HashInput::Bytes(bytes),
        Word::Uri(text) => HashInput::Uri(text),
        Word::Time(place) => HashInput::Time(place),
        Word::One(count) => HashInput::One(count),
        Word::Two(first, second) => HashInput::Two(first, second),
        Word::Three(first, second, third) => HashInput::Three(first as i64, second as i64, third),
    }
}
