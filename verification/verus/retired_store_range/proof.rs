#![allow(unexpected_cfgs)]
#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/branches/store/page.rs"]
mod page;
#[path = "../../../rust/crates/tx/src/transact/store_writer/close_cut.rs"]
mod close_cut;
#[path = "../../../rust/crates/index/src/branches/winner.rs"]
mod winner;

use vstd::prelude::*;

verus! {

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
