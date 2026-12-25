//! What a caller is told after one table or more.

use crate::word::*;
use vstd::prelude::*;

verus! {

/// Two tables one after the other. Each lets a word pass only if its own input proves it, and the second takes for proved what
/// the first told. What comes out for good was proved by the first answer.
pub fn a_chain_of_tables_adds_nothing(proved: Word, first: Word, second: Word) -> (told: Word)
    ensures told is NotKnown || told == proved,
{
    let between = if may_tell(proved, first) { first } else { Word::NotKnown };
    if may_tell(between, second) { second } else { Word::NotKnown }
}

/// A key home that somebody has to repair never makes a record a damaged one.
pub fn a_record_behind_a_damaged_key_home_is_not_told_as_damaged(passes: bool, told: Word) -> (damaged: bool)
    requires told is Damaged,
    ensures !damaged,
{
    may_tell(unopened(passes, true), told)
}

}
