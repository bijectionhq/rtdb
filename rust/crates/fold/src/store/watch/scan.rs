#![allow(unexpected_cfgs)]

use super::decision::{StoreTouch, range_minimum};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::iter::IteratorSpec;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn minimum_of(positions: Seq<u64>, result: Option<u64>) -> bool {
        match result {
            None => positions.len() == 0,
            Some(first) => positions.contains(first)
                && (forall|i: int| 0 <= i < positions.len() ==> first <= #[trigger] positions[i]),
        }
    }

    pub open spec fn exact_touch<E>(ranges: Seq<Result<Option<u64>, E>>, touch: Option<StoreTouch>) -> bool {
        &&& forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).is_ok()
        &&& match touch {
            None => forall|i: int| 0 <= i < ranges.len() ==> #[trigger] ranges[i] == Ok(None),
            Some(found) => {
                let ordinals = found.matched_ranges@;
                &&& ordinals.len() > 0
                &&& forall|i: int| 0 <= i < ranges.len() ==>
                    ((#[trigger] ranges[i]) matches Ok(Some(p)) ==> found.position <= p)
                &&& forall|i: int| 0 <= i < ordinals.len() ==>
                    (#[trigger] ordinals[i]) < ranges.len()
                    && ranges[ordinals[i] as int] == Ok(Some(found.position))
                &&& forall|i: int| 0 <= i < ranges.len() && #[trigger] ranges[i] == Ok(Some(found.position))
                    ==> ordinals.contains(i as usize)
                &&& forall|i: int, j: int| 0 <= i < j < ordinals.len()
                    ==> #[trigger] ordinals[i] < #[trigger] ordinals[j]
            }
        }
    }

    pub open spec fn exact_reply<E>(ranges: Seq<Result<Option<u64>, E>>, reply: Result<Option<StoreTouch>, E>) -> bool {
        match reply {
            Ok(touch) => exact_touch(ranges, touch),
            Err(error) => exists|i: int| 0 <= i < ranges.len() && #[trigger] ranges[i] == Err(error)
                && forall|j: int| 0 <= j < i ==> (#[trigger] ranges[j]).is_ok(),
        }
    }

    spec fn accumulated(prev: Option<StoreTouch>, pos: Option<u64>, ordinal: usize, next: Option<StoreTouch>) -> bool {
        match pos {
            None => next == prev,
            Some(position) => {
                &&& next.is_some()
                &&& match prev {
                    Some(before) if before.position < position => {
                        &&& next.unwrap().position == before.position
                        &&& next.unwrap().matched_ranges@ == before.matched_ranges@
                    }
                    Some(before) if before.position == position => {
                        &&& next.unwrap().position == position
                        &&& next.unwrap().matched_ranges@ == before.matched_ranges@.push(ordinal)
                    }
                    _ => {
                        &&& next.unwrap().position == position
                        &&& next.unwrap().matched_ranges@ == seq![ordinal]
                    }
                }
            }
        }
    }

    proof fn extend_touch<E>(
        ranges: Seq<Result<Option<u64>, E>>,
        position: Option<u64>,
        ordinal: usize,
        before: Option<StoreTouch>,
        after: Option<StoreTouch>,
    )
        requires
            ordinal == ranges.len(),
            exact_touch(ranges, before),
            accumulated(before, position, ordinal, after),
        ensures exact_touch(ranges.push(Ok(position)), after),
    {
        let extended = ranges.push(Ok(position));
        if let Some(found) = after {
            let ordinals = found.matched_ranges@;
            assert forall|i: int| 0 <= i < extended.len() && #[trigger] extended[i] == Ok(Some(found.position))
                implies ordinals.contains(i as usize) by {
                if i < ranges.len() {
                    assert(ranges[i] == extended[i]);
                    if let Some(prior) = before {
                        assert(prior.position <= found.position);
                        assert(found.position <= prior.position);
                        assert(prior.matched_ranges@.contains(i as usize));
                        let at = choose|at: int| 0 <= at < prior.matched_ranges@.len()
                            && prior.matched_ranges@[at] == i as usize;
                        assert(ordinals[at] == i as usize);
                    }
                } else {
                    assert(position == Some(found.position));
                    assert(ordinals.len() > 0 && ordinals[ordinals.len() - 1] == ordinal);
                    assert(ordinals.contains(ordinal));
                }
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        candidates.obeys_prophetic_iter_laws(), candidates.decrease() is Some,
        forall|i: int| 0 <= i < candidates.remaining().len() ==> #[trigger] candidates.remaining()[i] > after,
    ensures minimum_of(candidates.remaining(), out),
))]
pub(super) fn first_in_range(candidates: impl Iterator<Item = u64>, after: u64) -> Option<u64> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = candidates.remaining(); }
    let mut remaining = candidates;
    let mut first = None;

    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        all == candidates.remaining(),
        remaining.obeys_prophetic_iter_laws(), remaining.decrease() is Some,
        remaining.remaining().len() <= all.len(),
        remaining.remaining() == all.skip(all.len() - remaining.remaining().len()),
        forall|i: int| 0 <= i < all.len() ==> #[trigger] all[i] > after,
        minimum_of(all.take(all.len() - remaining.remaining().len()), first),
        decreases remaining.decrease()->0,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost seen = all.len() - remaining.remaining().len(); }
        let Some(position) = remaining.next() else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(all.take(seen) =~= all); };
            return first;
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(position == all[seen]); };
        let (minimum, stop) = range_minimum(first.unwrap_or(position), position, after);
        #[cfg(verus_keep_ghost)]
        proof! {
            let prefix = all.take(seen);
            let extended = all.take(seen + 1);
            assert(extended =~= prefix.push(position));
            assert forall|i: int| 0 <= i < extended.len() implies minimum <= #[trigger] extended[i] by {
                if i < seen {
                    assert(extended[i] == prefix[i]);
                }
            }
            if minimum == position {
                assert(extended[seen] == minimum);
            } else {
                let i = choose|i: int| 0 <= i < prefix.len() && prefix[i] == minimum;
                assert(extended[i] == minimum);
            }
            assert(minimum_of(extended, Some(minimum)));
        };
        first = Some(minimum);
        if stop {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(minimum_of(all, first));
            };
            return first;
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        candidates.obeys_prophetic_iter_laws(), candidates.decrease() is Some,
        candidates.remaining().len() <= usize::MAX,
    ensures exact_reply(candidates.remaining(), out),
))]
pub(super) fn first_across_ranges<E>(
    candidates: impl Iterator<Item = Result<Option<u64>, E>>,
) -> Result<Option<StoreTouch>, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = candidates.remaining(); }
    let mut remaining = candidates;
    let mut first: Option<StoreTouch> = None;
    let mut ordinal = 0usize;

    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        all == candidates.remaining(), ordinal <= all.len() <= usize::MAX,
        remaining.obeys_prophetic_iter_laws(), remaining.decrease() is Some,
        remaining.remaining() == all.skip(ordinal as int),
        exact_touch(all.take(ordinal as int), first),
        decreases remaining.decrease()->0,
    ))]
    loop {
        let Some(next) = remaining.next() else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(all.take(ordinal as int) =~= all); };
            return Ok(first);
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(next == all[ordinal as int]); };
        let position = match next {
            Ok(position) => position,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|j: int| 0 <= j < ordinal implies (#[trigger] all[j]).is_ok() by {
                        assert(all[j] == all.take(ordinal as int)[j]);
                    }
                };
                return Err(error);
            }
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost prior = first; }
        if let Some(position) = position {
            match first {
                Some(mut touch) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(prior == Some(touch)); };
                    touch.record_ordinal(position, ordinal);
                    first = Some(touch);
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(accumulated(prior, Some(position), ordinal, first)); };
                }
                None => {
                    first = Some(StoreTouch { position, matched_ranges: vec![ordinal] });
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(prior.is_none());
                        assert(first.unwrap().matched_ranges@ =~= seq![ordinal]);
                        assert(accumulated(prior, Some(position), ordinal, first));
                    };
                }
            }
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(accumulated(prior, position, ordinal, first)); };
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let prefix = all.take(ordinal as int);
            assert(all.take(ordinal as int + 1) =~= prefix.push(Ok(position)));
            extend_touch(prefix, position, ordinal, prior, first);
        };
        ordinal += 1;
    }
}
