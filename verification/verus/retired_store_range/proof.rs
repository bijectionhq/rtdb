#![allow(unexpected_cfgs)]
#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/store/page.rs"]
mod page;
#[path = "../../../rust/crates/types/src/store/read/range.rs"]
mod range;
#[path = "../../../rust/crates/tx/src/transact/store_writer/close_cut.rs"]
mod close_cut;
#[path = "../../../rust/crates/fold-persisted/src/meta/visibility/winner.rs"]
mod winner;

use range::{LowerBound, UpperBound};
use vstd::prelude::*;

verus! {

spec fn in_bounds(key: int, lower: LowerBound<u64>, upper: UpperBound<u64>) -> bool {
    let lo = match lower {
        LowerBound::Included(s) => key >= s as int,
        LowerBound::Excluded(s) => key > s as int,
    };
    let hi = match upper {
        UpperBound::Excluded(e) => key < e as int,
        UpperBound::Unbounded => true,
    };
    lo && hi
}

spec fn in_half_open(key: int, start: u64, end: Option<u64>) -> bool {
    key >= start as int && match end {
        Some(e) => key < e as int,
        None => true,
    }
}

proof fn continued_and_terminal_pages_cover_the_range<T, E>(
    visible: Seq<Result<T, E>>, first: Vec<T>, rest: Vec<T>, first_limit: nat, next_limit: nat,
)
    requires
        page::exact_page(visible, first_limit, Ok((first, true))),
        page::exact_page(visible.skip(first@.len() as int), next_limit, Ok((rest, false))),
    ensures
        visible.len() == first@.len() + rest@.len(),
        forall|i: int| 0 <= i < visible.len() ==> #[trigger] visible[i] == Ok((first@ + rest@)[i]),
{
    assert forall|i: int| 0 <= i < visible.len() implies #[trigger] visible[i] == Ok((first@ + rest@)[i]) by {
        if i >= first@.len() {
            let offset = i - first@.len() as int;
            assert(visible.skip(first@.len() as int)[offset] == visible[i]);
        }
    }
}

fn ascending_continuation_partitions_range(
    start: u64, end: Option<u64>, resume: u64,
) -> (bounds: (LowerBound<u64>, UpperBound<u64>))
    requires
        in_half_open(resume as int, start, end),
    ensures
        forall|k: int| in_bounds(k, bounds.0, bounds.1) <==> (in_half_open(k, start, end) && k > resume as int),
{
    let contained = range::key_in_range(resume >= start, match end { Some(e) => resume < e, None => true });
    range::continuation_bounds(start, end, Some(resume), contained, false)
}

fn descending_continuation_partitions_range(
    start: u64, end: Option<u64>, resume: u64,
) -> (bounds: (LowerBound<u64>, UpperBound<u64>))
    requires
        in_half_open(resume as int, start, end),
    ensures
        forall|k: int| in_bounds(k, bounds.0, bounds.1) <==> (in_half_open(k, start, end) && k < resume as int),
{
    let contained = range::key_in_range(resume >= start, match end { Some(e) => resume < e, None => true });
    range::continuation_bounds(start, end, Some(resume), contained, true)
}

fn empty_range_is_refused(start: u64, end: Option<u64>) -> (valid: bool)
    ensures valid == match end { Some(e) => start < e, None => true },
{
    let end_le_start = match end { Some(e) => e <= start, None => false };
    range::range_nonempty(end_le_start)
}

fn admits_only_the_exact_predecessor(
    final_position: u64, final_time: i64, close_position: u64, close_time: i64,
    predecessor: Option<(u64, i64)>,
) -> (admitted: bool)
    ensures admitted == (final_position < close_position && final_time < close_time
        && predecessor == Some((final_position, final_time))),
{
    close_cut::retains_ordered_predecessor(final_position, final_time, close_position, close_time, predecessor)
}

}
