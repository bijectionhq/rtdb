//! Composition laws for a reader's segment keys, the pages of a served log and the effect of a refusal.

use crate::{journal_step, read_keys_step, storage_step};
use vstd::prelude::*;

verus! {

/// No act is both a write and a read, so a refused change is never told as a refused read.
proof fn a_write_is_never_told_as_a_read(act: read_keys_step::Act)
    ensures read_keys_step::writes(act) <==> !(act is Get || act is List),
{
}

/// A replay that still owes records asks for at least one, so it comes to its end.
proof fn a_replay_goes_on(most: usize, left: usize)
    requires most > 0, left > 0,
    ensures 0 < journal_step::page_of(most, left) <= left,
{
}

/// The fold takes every record of a page that is no longer than the replay asked for.
proof fn an_answer_within_its_page_is_folded_whole(most: usize, left: usize, answered: usize)
    requires answered <= journal_step::page_of(most, left),
    ensures journal_step::page_of(answered, left) == answered,
{
}

/// A masked record is refused whatever its bytes are.
proof fn a_masked_record_is_never_folded(committed: bool)
    ensures !journal_step::intact(true, committed),
{
}

/// Of two different effects, at most one says that nothing was applied.
proof fn one_effect_alone_leaves_nothing_behind(one: i32, other: i32, not_applied: i32)
    requires one != other,
    ensures !(storage_step::unapplied(one, not_applied) && storage_step::unapplied(other, not_applied)),
{
}

}
