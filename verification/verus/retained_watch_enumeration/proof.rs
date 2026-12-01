#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/branches/store/watch/decision.rs"]
mod decision;
#[path = "../../../rust/crates/index/src/branches/store/watch/scan.rs"]
mod scan;

use decision::StoreTouch;
use scan::{exact_touch, first_across_ranges, first_in_range, minimum_of};
use vstd::prelude::*;

verus! {

proof fn per_key_minima_preserve_the_range_minimum(
    eligible: Seq<u64>, per_key: Seq<u64>, first: Option<u64>,
)
    requires
        minimum_of(per_key, first),
        forall|j: int| 0 <= j < per_key.len() ==> eligible.contains(#[trigger] per_key[j]),
        forall|i: int| 0 <= i < eligible.len() ==> exists|j: int| 0 <= j < per_key.len()
            && #[trigger] per_key[j] <= #[trigger] eligible[i],
    ensures minimum_of(eligible, first),
{
    match first {
        None => {
            if eligible.len() > 0 {
                let position = eligible[0];
                assert(exists|j: int| 0 <= j < per_key.len() && #[trigger] per_key[j] <= position);
            }
        }
        Some(first) => {
            let j = choose|j: int| 0 <= j < per_key.len() && #[trigger] per_key[j] == first;
            assert(eligible.contains(per_key[j]));
            assert forall|i: int| 0 <= i < eligible.len() implies first <= #[trigger] eligible[i] by {
                let j = choose|j: int| 0 <= j < per_key.len() && #[trigger] per_key[j] <= eligible[i];
                assert(first <= per_key[j]);
            }
        }
    }
}

proof fn range_minima_preserve_every_match_at_the_global_minimum<E>(
    eligible: Seq<Seq<u64>>, minima: Seq<Result<Option<u64>, E>>, touch: Option<StoreTouch>,
)
    requires
        minima.len() == eligible.len() <= usize::MAX,
        exact_touch(minima, touch),
        forall|i: int| 0 <= i < eligible.len() ==> minimum_of(#[trigger] eligible[i], minima[i]->Ok_0),
    ensures
        match touch {
            None => forall|i: int| 0 <= i < eligible.len() ==> (#[trigger] eligible[i]).len() == 0,
            Some(found) => {
                &&& forall|i: int, j: int| 0 <= i < eligible.len() && 0 <= j < eligible[i].len()
                    ==> found.position <= #[trigger] eligible[i][j]
                &&& forall|i: int| 0 <= i < eligible.len() ==>
                    (#[trigger] eligible[i]).contains(found.position) == found.matched_ranges@.contains(i as usize)
            }
        },
{
    if let Some(found) = touch {
        assert forall|i: int| 0 <= i < eligible.len()
            implies (#[trigger] eligible[i]).contains(found.position) == found.matched_ranges@.contains(i as usize) by {
            let positions = eligible[i];
            let ordinals = found.matched_ranges@;
            if positions.contains(found.position) {
                let j = choose|j: int| 0 <= j < positions.len() && #[trigger] positions[j] == found.position;
                let minimum = (minima[i]->Ok_0).unwrap();
                assert(minimum <= positions[j]);
                assert(found.position <= minimum);
            }
            if ordinals.contains(i as usize) {
                let j = choose|j: int| 0 <= j < ordinals.len() && #[trigger] ordinals[j] == i as usize;
                assert(minima[ordinals[j] as int] == Ok(Some(found.position)));
                assert(minima[i] == Ok(Some(found.position)));
                assert(minimum_of(positions, minima[i]->Ok_0));
                assert(positions.contains(found.position));
            }
        }
    }
}

fn a_later_key_can_touch_earlier() {
    let positions = vec![9u64, 8, 7];
    let first = first_in_range(positions.into_iter(), 5);
    assert(first == Some(7));
}

fn overlapping_ranges_preserve_original_ordinals_through_empty_ranges() {
    let ranges: Vec<Result<Option<u64>, u8>> =
        vec![Ok(None), Ok(Some(10)), Ok(Some(7)), Ok(None), Ok(Some(7)), Ok(Some(8))];
    let ghost inputs = ranges@;
    let reply = first_across_ranges(ranges.into_iter());
    proof {
        assert(reply.is_ok() && reply.unwrap().is_some());
        let touch = reply.unwrap().unwrap();
        let ordinals = touch.matched_ranges@;
        assert(touch.position <= 7);
        assert(inputs[ordinals[0] as int] == Ok(Some(touch.position)));
        assert(touch.position == 7);
        assert(ordinals.contains(2usize) && ordinals.contains(4usize));
        assert forall|i: int| 0 <= i < ordinals.len() implies #[trigger] ordinals[i] == 2 || ordinals[i] == 4 by {
            assert(inputs[ordinals[i] as int] == Ok(Some(7u64)));
        }
        let first = choose|i: int| 0 <= i < ordinals.len() && ordinals[i] == 2;
        let second = choose|i: int| 0 <= i < ordinals.len() && ordinals[i] == 4;
        assert(first != second && ordinals.len() >= 2);
        if ordinals.len() > 2 {
            assert(ordinals[0] < ordinals[1] < ordinals[2]);
            assert(false);
        }
        assert(ordinals =~= seq![2usize, 4usize]);
    }
}

fn invalid_range_is_reported_even_after_the_earliest_touch() {
    let ranges: Vec<Result<Option<u64>, u8>> = vec![Ok(Some(7)), Err(42), Err(85)];
    let reply = first_across_ranges(ranges.into_iter());
    assert(reply == Err(42u8));
}

}
