use vstd::{pervasive::obeys_clone_eq, prelude::*, std_specs::btree::*};

use crate::{
    watch_step::{
        Address, Counts, Edge, Names, Places, Wake, count, counted, filed, follow, idle, kept, mirrors, named, plain, translated, wakes,
    },
    stretch::Stretch,
    watched::{Gaps, Look, WatchChange},
};

verus! {

/// A change of a watched name leaves exactly the watched names filed, each under its address.
pub(crate) fn the_translation_follows<K: Ord + Clone, H: Ord, A: Address<K, H>>(
    counts: Counts<K>, names: Names<H, K>, by: &A, name: K, change: WatchChange,
) -> (out: (Counts<K>, Names<H, K>))
    requires plain::<K>(), plain::<H>(), obeys_clone_eq::<K>(), counted(counts), kept(names), mirrors(names, counts, *by),
    ensures
        counted(out.0), kept(out.1), mirrors(out.1, out.0, *by),
        forall|other: K| other != name && #[trigger] counts@.contains_key(other) ==> out.0@.contains_key(other),
{
    let mut counts = counts;
    let mut names = names;
    let ghost before = counts;
    let edge = count(&mut counts, name.clone(), change);
    proof {
        assert forall|other: K| other != name implies #[trigger] counts@.contains_key(other) == before@.contains_key(other) by {
            assert(crate::watch_step::count_of(counts, other) == crate::watch_step::count_of(before, other));
        }
    }
    if let Some(edge) = edge { follow(&mut names, by, name, edge); }
    (counts, names)
}

/// A touch at a watched name wakes the feed, whatever else is watched and whichever other name ended meanwhile.
pub(crate) fn a_watched_name_wakes<K: Ord + Clone, H: Ord, A: Address<K, H>>(
    watched: Vec<K>, p: Places<K, H>, by: &A, own: K, other: K, at: H,
) -> (out: bool)
    requires
        plain::<K>(), plain::<H>(), obeys_clone_eq::<K>(), counted(p.names), btree_map_inv(&p.digests),
        forall|n: K| #[trigger] watched@.contains(n) == p.names@.contains_key(n),
        p.names@.contains_key(own), own != other, at == by.address_of(own),
    ensures out,
{
    let first = match wakes(&p, Some(&at)) { Wake::Yes => true, Wake::AskNames => false };
    let names = translated(&watched, by);
    let (_counts, names) = the_translation_follows(p.names, names, by, other, WatchChange::Withdraw);
    assert(filed(names, at, own));
    let second = named(&names, &at);
    first || second
}

/// The entry of a table goes only when nothing in it wakes the feed.
pub(crate) fn no_watched_table_goes<K: Ord, H: Ord>(p: Places<K, H>, place: H, name: K)
    requires plain::<H>(), btree_map_inv(&p.digests), idle_wakes(p, place, name),
{
    let gone = idle(&p);
    assert(!gone);
}

pub(crate) open spec fn idle_wakes<K, H>(p: Places<K, H>, place: H, name: K) -> bool {
    p.whole > 0 || p.digests@.contains_key(place) || p.names@.contains_key(name)
}

/// Where the touches decide, their window holds the version that was applied last and none that the feed has seen.
pub(crate) fn the_newest_version_is_looked_at(gaps: Gaps, after: u64, through: u64) {
    let look = gaps.look(after, through);
    let window = Stretch::past(after, through);
    let ends = window.ends();
    if let Look::Addresses = look {
        assert(window.holds(through as int) && !window.holds(after as int));
        assert(ends is Some);
        let ghost (first, last) = ends->Some_0;
        assert(first <= through <= last);
        assert(!(first <= after <= last));
    }
}

}
