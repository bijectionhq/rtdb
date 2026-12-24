//! What a caller hears of the positions it gave.

use crate::asked::{covers, split_asked, Asked};
use vstd::prelude::*;

verus! {

/// Every position given is asked for or reported as left out, and never both.
fn nothing_is_left_unsaid(asked: Asked, ranges: &[(u64, u64)], last_from: Option<u64>) {
    let (needed, left_out) = split_asked(asked, ranges, last_from);
    assert forall|p: int| #[trigger] covers(ranges@, p) implies covers(needed@, p) != covers(left_out@, p) by {}
    assert(asked is Every ==> forall|p: int| !#[trigger] covers(left_out@, p));
}

}
