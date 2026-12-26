// What a pass may conclude from the remembered names of a catalog.
use crate::{Walked, number_set::{NumberSet, answer, cache_walk}};
use vstd::prelude::*;

verus! {

/// The numbers among the first `count` of `named`.
spec fn among(named: Seq<u32>, count: int, n: int) -> bool { exists|i: int| 0 <= i < count && #[trigger] named[i] == n }

/// NAMED-NUMBERS-1: after a walk, the set answers yes for exactly the numbers of the names that it met.
fn a_walk_is_remembered_as_it_was(named: &[u32], asked: u32) -> (out: bool)
    ensures out == among(named@, named@.len() as int, asked as int),
{
    let mut set = NumberSet::empty();
    let mut at = 0;
    while at < named.len()
        invariant at <= named@.len(), forall|n: int| #[trigger] set.has(n) <==> among(named@, at as int, n),
        decreases named@.len() - at,
    {
        let ghost before = set;
        set.add(named[at]);
        proof {
            assert forall|n: int| #[trigger] set.has(n) <==> among(named@, at + 1, n) by {
                assert(before.has(n) <==> among(named@, at as int, n));
                if n == named@[at as int] { assert(named@[at as int] == n); }
                if among(named@, at + 1, n) {
                    let i = choose|i: int| 0 <= i < at + 1 && #[trigger] named@[i] == n;
                    if i < at { assert(among(named@, at as int, n)); }
                }
            }
        }
        at += 1;
    }
    set.holds(asked)
}

/// NAMED-NUMBERS-2: a name that is added later takes no other away.
fn a_later_name_takes_none_away(set: &mut NumberSet, held: u32, later: u32)
    requires old(set).has(held as int),
    ensures final(set).has(held as int), final(set).has(later as int),
{
    set.add(later);
}

/// NAMED-NUMBERS-3: no lookup of a gapped walk can supply negative evidence for deletion.
fn a_cached_gap_still_protects_the_object(set: NumberSet, asked: Option<u32>) -> (keep: bool)
    ensures keep,
{
    match cache_walk(Walked::Gapped(Some(set), ())) {
        Some(walk) => answer(&walk, asked).may_hold(),
        None => false,
    }
}

}
