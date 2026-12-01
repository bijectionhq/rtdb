#![allow(unexpected_cfgs)]

use super::positions::{LaterPositions, Positions, singleton};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::iter::IteratorSpec;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) trait KeyPositions<S: LaterPositions> {
        spec fn entries(&self) -> Map<Seq<u8>, Positions<S>>;

        fn positions_mut<'a>(&'a mut self, key: &[u8]) -> (out: Option<&'a mut Positions<S>>)
            ensures match out {
                Some(positions) => {
                    &&& old(self).entries().contains_key(key@)
                    &&& old(self).entries()[key@] == *positions
                    &&& final(self).entries() == old(self).entries().insert(key@, *final(positions))
                }
                None => {
                    &&& !old(self).entries().contains_key(key@)
                    &&& final(self).entries() == old(self).entries()
                }
            };

        fn insert_key(&mut self, key: &[u8], positions: Positions<S>)
            ensures final(self).entries() == old(self).entries().insert(key@, positions);

        fn remove_key(&mut self, key: &[u8])
            ensures final(self).entries() == old(self).entries().remove(key@);
    }

    pub open spec fn ordered<S: LaterPositions>(entries: Map<Seq<u8>, Positions<S>>) -> bool {
        forall|key: Seq<u8>| #[trigger] entries.contains_key(key) ==> entries[key].ordered()
    }

    pub open spec fn positions_at<S: LaterPositions>(
        entries: Map<Seq<u8>, Positions<S>>, key: Seq<u8>,
    ) -> Set<u64> {
        if entries.contains_key(key) { entries[key].contents() } else { Set::empty() }
    }

    pub open spec fn unchanged_except<S: LaterPositions>(
        before: Map<Seq<u8>, Positions<S>>, after: Map<Seq<u8>, Positions<S>>, key: Seq<u8>,
    ) -> bool {
        forall|other: Seq<u8>| other != key ==> {
            &&& before.contains_key(other) == #[trigger] after.contains_key(other)
            &&& before.contains_key(other) ==> before[other] == after[other]
        }
    }

    pub open spec fn key_set(keys: Seq<&[u8]>) -> Set<Seq<u8>> {
        keys.map_values(|key: &[u8]| key@).to_set()
    }

    pub open spec fn group_update<S: LaterPositions>(
        before: Map<Seq<u8>, Positions<S>>, after: Map<Seq<u8>, Positions<S>>,
        keys: Set<Seq<u8>>, position: u64, adding: bool,
    ) -> bool {
        forall|key: Seq<u8>| #[trigger] positions_at(after, key) == {
            let prior = positions_at(before, key);
            if keys.contains(key) {
                if adding { prior.insert(position) } else { prior.remove(position) }
            } else {
                prior
            }
        }
    }

    proof fn key_set_push(keys: Seq<&[u8]>, appended: &[u8])
        ensures key_set(keys.push(appended)) == key_set(keys).insert(appended@),
    {
        let bytes = |key: &[u8]| key@;
        keys.lemma_push_map_commute(bytes, appended);
        keys.map_values(bytes).lemma_push_to_set_commute(appended@);
    }

    proof fn extend_group<S: LaterPositions>(
        original: Map<Seq<u8>, Positions<S>>,
        before: Map<Seq<u8>, Positions<S>>,
        after: Map<Seq<u8>, Positions<S>>,
        seen: Set<Seq<u8>>, key: Seq<u8>, position: u64, adding: bool,
    )
        requires
            group_update(original, before, seen, position, adding),
            unchanged_except(before, after, key),
            positions_at(after, key) == if adding {
                positions_at(before, key).insert(position)
            } else {
                positions_at(before, key).remove(position)
            },
        ensures group_update(original, after, seen.insert(key), position, adding),
    {
        assert forall|candidate: Seq<u8>| #[trigger] positions_at(after, candidate) == {
            let prior = positions_at(original, candidate);
            if seen.insert(key).contains(candidate) {
                if adding { prior.insert(position) } else { prior.remove(position) }
            } else {
                prior
            }
        } by {
            let previous = positions_at(before, candidate);
            let prior = positions_at(original, candidate);
            if candidate != key {
                assert(positions_at(after, candidate) == previous);
            } else if seen.contains(candidate) {
                if adding {
                    assert(previous.insert(position) =~= prior.insert(position));
                } else {
                    assert(previous.remove(position) =~= prior.remove(position));
                }
            }
        }
    }
}

#[cfg(not(verus_keep_ghost))]
pub(super) trait KeyPositions<S: LaterPositions> {
    fn positions_mut<'a>(&'a mut self, key: &[u8]) -> Option<&'a mut Positions<S>>;
    fn insert_key(&mut self, key: &[u8], positions: Positions<S>);
    fn remove_key(&mut self, key: &[u8]);
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires ordered(old(map).entries()),
    ensures
        ordered(final(map).entries()),
        unchanged_except(old(map).entries(), final(map).entries(), key@),
        positions_at(final(map).entries(), key@) == positions_at(old(map).entries(), key@).insert(position),
))]
pub(super) fn record<S: LaterPositions>(map: &mut impl KeyPositions<S>, key: &[u8], position: u64) {
    if let Some(positions) = map.positions_mut(key) {
        positions.record(position);
    } else {
        map.insert_key(key, singleton(position));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires ordered(old(map).entries()),
    ensures
        ordered(final(map).entries()),
        unchanged_except(old(map).entries(), final(map).entries(), key@),
        positions_at(final(map).entries(), key@) == positions_at(old(map).entries(), key@).remove(position),
        final(map).entries().contains_key(key@) == !positions_at(final(map).entries(), key@).is_empty(),
))]
pub(super) fn forget<S: LaterPositions>(map: &mut impl KeyPositions<S>, key: &[u8], position: u64) {
    if let Some(positions) = map.positions_mut(key) {
        if !positions.forget(position) {
            map.remove_key(key);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        ordered(old(map).entries()),
        keys.obeys_prophetic_iter_laws(), keys.decrease() is Some,
    ensures
        ordered(final(map).entries()),
        group_update(old(map).entries(), final(map).entries(), key_set(keys.remaining()), position, adding),
))]
pub(super) fn apply_group<'a, S: LaterPositions>(
    map: &mut impl KeyPositions<S>,
    keys: impl Iterator<Item = &'a [u8]>,
    position: u64,
    adding: bool,
) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost initial = map.entries();
        let ghost all = keys.remaining();
    }
    let mut remaining = keys;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        initial == old(map).entries(), all == keys.remaining(),
        remaining.obeys_prophetic_iter_laws(), remaining.decrease() is Some,
        remaining.remaining().len() <= all.len(),
        remaining.remaining() == all.skip(all.len() - remaining.remaining().len()),
        ordered(map.entries()),
        group_update(initial, map.entries(), key_set(all.take(all.len() - remaining.remaining().len())), position, adding),
        decreases remaining.decrease()->0,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost seen = all.len() - remaining.remaining().len();
            let ghost before = map.entries();
        }
        let Some(key) = remaining.next() else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(all.take(seen) =~= all); };
            return;
        };
        if adding {
            record(map, key, position);
        } else {
            forget(map, key, position);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let prefix = all.take(seen);
            assert(key == all[seen]);
            assert(all.take(seen + 1) =~= prefix.push(key));
            key_set_push(prefix, key);
            extend_group(initial, before, map.entries(), key_set(prefix), key@, position, adding);
        };
    }
}
