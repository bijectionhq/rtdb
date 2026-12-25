// What a join relies on when it reads the partners of its rows reply by reply.

use std::cmp::Ordering;

use crate::{join_frontier::*, join_runs::{compared, slot_of, slots_chain, slots_mirror}};
use vstd::{laws_cmp::obeys_cmp, prelude::*};

verus! {

/// JOIN-FRONTIER-1: a reply settles a row that was open, or leaves it open, and never both. So over all replies each row is
/// joined once.
fn a_row_is_settled_once<K: Ord>(frontier: &Frontier<K>, bound: K, slot: Option<&K>) -> (out: (bool, bool))
    requires obeys_cmp::<K>(), open_to(*frontier, Some(bound)),
    ensures !(out.0 && out.1), open_to(*frontier, slot_of(slot)) == (out.0 || out.1),
{
    let now = frontier.settles(Some(&bound), slot);
    let later = frontier.behind(Some(bound)).admits(slot);
    (now, later)
}

/// JOIN-FRONTIER-2: once the run of the least open key is read, every other key that was open is open still.
proof fn a_run_settles_its_key_alone<K: Ord>(frontier: Frontier<K>, least: K, key: K)
    requires
        obeys_cmp::<K>(), open_to(frontier, Some(least)), open_to(frontier, Some(key)),
        compared(Some(least), Some(key)) != Ordering::Greater,
    ensures same(least, key) != open_to(Frontier::After(least), Some(key)),
{
    slots_mirror(Some(least), Some(key));
}

/// JOIN-FRONTIER-3: a run of any number of pages asks each of its rows once: `asked` rows before a page and `looked` rows of
/// it are behind the place at which the run goes on.
fn a_run_asks_each_row_once(mode: crate::join_mode::Mode, matched: bool, looked: usize, page: usize, more: bool, Ghost(asked): Ghost<nat>)
    requires looked <= page,
{
    let after = after_page(mode, matched, false, looked, page, more);
    proof {
        let goes_on: nat = match after {
            After::Again { skip } => asked + skip as nat,
            _ => asked + page as nat,
        };
        assert(goes_on == asked + looked);
    }
}

}
