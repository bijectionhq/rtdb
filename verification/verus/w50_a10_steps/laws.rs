//! Consequences of the decisions used by the lifecycle and error adapters.

use crate::class_w50_step::chosen;
use crate::desk_w50_step::{Tag, encoded};
use crate::node_heads_w50_step::{check_before_mark, check_after_park};
use crate::roll_w50_step::{Opening, reopened};
use crate::terminal_w50_step::{frontier, same_cut};
use crate::wake_w50_step::pinned;
use vstd::prelude::*;

verus! {

proof fn handoff_overrides_the_located_version(located: u64, handed: u64)
    ensures pinned(located, Some(handed)) == handed, pinned(located, None) == located,
{
}

proof fn a_strayed_writer_keeps_the_prior_epoch(prior: u64, writer: Option<u64>, continues: bool)
    requires !continues || writer.is_none(),
    ensures reopened(prior, writer, continues) == Opening::Strayed(prior),
{
}

proof fn counter_checks_follow_the_last_delivery_opportunity(waits: bool, relied_on: bool, serving: bool)
    ensures
        check_before_mark(waits, relied_on) && check_after_park(waits, serving)
            <==> waits && !relied_on && serving,
        !check_before_mark(waits, relied_on) && !check_after_park(waits, serving)
            <==> !waits || (relied_on && !serving),
{
}

proof fn an_inherited_birth_cannot_substitute_for_a_published_root(
    root: u64, birth: u64, basis: u64, time: Option<i64>,
)
    requires root != birth,
    ensures !same_cut(frontier(Some(root), Some(birth), true, 0, basis), time, birth, time),
{
}

proof fn a_published_root_supersedes_an_inherited_birth(root: u64, birth: u64, basis: u64)
    ensures frontier(Some(root), Some(birth), true, 0, basis) == root,
            frontier(None, Some(birth), true, 0, basis) == birth,
{
}

proof fn receipt_tags_are_injective(a: Tag, b: Tag, byte: u8)
    requires encoded(a, byte), encoded(b, byte),
    ensures a == b,
{
}

proof fn the_public_detail_is_independent_of_kind<T>(detail: T, left: T, right: T)
    ensures chosen(Some(detail), left) == chosen(Some(detail), right),
{
}

}
