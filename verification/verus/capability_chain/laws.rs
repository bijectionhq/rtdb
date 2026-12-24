//! A chain gives no more than its narrowest link.

use vstd::prelude::*;

use crate::{
    chain_step::{Grant, all_named, labels_within, named, names_within, waits_for_birth, within},
    narrowing::{access_kept, narrowed}, narrowing_laws::{a_covered_extent_reaches_no_more, covering_chains},
    rights::{Right, RightSet}, versions::RootVersions,
};

verus! {

/// One thing that a caller wants: `right` on the rows with `label` of the database `id`, born at `birth_key`, in `pool`.
pub struct Ask {
    pub pool: Seq<u8>,
    pub id: Seq<u8>,
    pub birth_key: Seq<u8>,
    pub label: Seq<u8>,
    pub right: Right,
}

spec fn listed(names: Option<&[&[u8]]>, name: Seq<u8>) -> bool {
    match names { Some(held) => named(held@, name), None => true }
}

/// Whether the one link `grant` gives `ask` at `now`, for a read of the label and, with `writes`, for a write of it.
spec fn gives(grant: Grant<'_>, now: int, ask: Ask, writes: bool) -> bool {
    &&& listed(grant.pools, ask.pool)
    &&& grant.extent.reaches_database(ask.id, ask.birth_key)
    &&& match grant.labels {
        Some(labels) => named(if writes { labels.write@ } else { labels.read@ }, ask.label),
        None => true,
    }
    &&& grant.passed.rights.holds(ask.right)
    &&& now < grant.passed.expires_at
}

proof fn naming_chains(outer: Seq<&[u8]>, middle: Seq<&[u8]>, inner: Seq<&[u8]>)
    requires all_named(outer, middle), all_named(middle, inner),
    ensures all_named(outer, inner),
{
    assert forall|n: int| 0 <= n < inner.len() implies named(outer, (#[trigger] inner[n])@) by {
        assert(named(middle, inner[n]@));
        let j = choose|j: int| 0 <= j < middle.len() && (#[trigger] middle[j])@ == inner[n]@;
        assert(named(outer, middle[j]@));
    }
}

/// CHAIN-1: what lies within a link lies within the link above it.
proof fn within_chains<'a>(assigned: bool, above: Grant<'a>, link: Grant<'a>, below: Grant<'a>)
    requires within(assigned, above, link), within(assigned, link, below),
    ensures within(assigned, above, below),
{
    covering_chains(above.extent, link.extent, below.extent);
    if let (Some(outer), Some(middle), Some(inner)) = (above.pools, link.pools, below.pools) {
        naming_chains(outer@, middle@, inner@);
    }
    if let (Some(outer), Some(middle), Some(inner)) = (above.labels, link.labels, below.labels) {
        naming_chains(outer.read@, middle.read@, inner.read@);
        naming_chains(outer.write@, middle.write@, inner.write@);
    }
    assert(names_within(above.pools, below.pools) && labels_within(above.labels, below.labels));
    assert forall|right: Right| #[trigger] below.passed.rights.holds(right) implies above.passed.rights.holds(right) by {
        assert(link.passed.rights.holds(right));
    }
    assert(access_kept(assigned, above.passed.access, below.passed.access)) by {
        if let (Some(p), Some(l), Some(c)) = (above.passed.access, link.passed.access, below.passed.access) {
            assert(p & c == c) by (bit_vector) requires p & l == l, l & c == c;
        }
    }
    assert(narrowed(assigned, above.passed, below.passed));
}

proof fn a_link_gives_what_the_one_above_gives(assigned: bool, above: Grant<'_>, link: Grant<'_>, now: int, ask: Ask, writes: bool)
    requires within(assigned, above, link), gives(link, now, ask, writes),
    ensures gives(above, now, ask, writes),
{
    a_covered_extent_reaches_no_more(above.extent, link.extent, ask.id, ask.birth_key);
    if let (Some(outer), Some(inner)) = (above.pools, link.pools) {
        let n = choose|n: int| 0 <= n < inner@.len() && (#[trigger] inner@[n])@ == ask.pool;
        assert(named(outer@, inner@[n]@));
    }
    if let (Some(outer), Some(inner)) = (above.labels, link.labels) {
        let (held, asked) = if writes { (outer.write@, inner.write@) } else { (outer.read@, inner.read@) };
        let n = choose|n: int| 0 <= n < asked.len() && (#[trigger] asked[n])@ == ask.label;
        assert(named(held, asked[n]@));
    }
    assert(above.passed.rights.holds(ask.right));
}

/// CHAIN-2: what the leaf of a chain gives, the root and each link give, at the same instant. So no chain gives more than
/// its narrowest link, however many links it has.
proof fn a_chain_gives_no_more_than_any_link<'a>(
    assigned: bool, chain: Seq<Grant<'a>>, at: int, now: int, ask: Ask, writes: bool,
)
    requires
        forall|i: int| 0 <= i < chain.len() - 1 ==> within(assigned, #[trigger] chain[i], chain[i + 1]),
        0 <= at < chain.len(),
        gives(chain.last(), now, ask, writes),
    ensures gives(chain[at], now, ask, writes),
    decreases chain.len() - at,
{
    if at < chain.len() - 1 {
        a_chain_gives_no_more_than_any_link(assigned, chain, at + 1, now, ask, writes);
        a_link_gives_what_the_one_above_gives(assigned, chain[at], chain[at + 1], now, ask, writes);
    }
}

/// CHAIN-3: a right of the leaf that waits for no birth is a right of the root's own ceiling. The assignment root passes
/// Erase and Export on beyond its ceiling, and both then wait.
fn a_right_that_waits_for_no_birth_is_in_the_ceiling(
    assigned: bool, ceiling: RightSet, root: Ghost<Grant<'_>>, leaf: Ghost<Grant<'_>>, held: RightSet, right: Right,
) -> (waits: bool)
    requires
        within(assigned, root@, leaf@),
        held == leaf@.passed.rights,
        held.holds(right),
        forall|other: Right| #[trigger] root@.passed.rights.holds(other)
            <==> ceiling.holds(other) || (assigned && (other is Erase || other is Export)),
    ensures
        !waits ==> ceiling.holds(right),
        waits ==> assigned && (right is Erase || right is Export),
{
    let waits = waits_for_birth(assigned, Some(ceiling), held, right);
    proof { assert(root@.passed.rights.holds(right)); }
    waits
}

/// CHAIN-4: a pool that has reached the join of two demands has reached both, so it can judge a chain of either.
fn a_joined_demand_is_both(seen: RootVersions, one: RootVersions, other: RootVersions) -> (out: bool)
    ensures out == (seen.reaches(one) && seen.reaches(other)),
{
    seen.reach(one.join(other))
}

}
