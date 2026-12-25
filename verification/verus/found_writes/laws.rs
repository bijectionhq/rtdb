//! A write that came to nothing on a basis that nobody confirmed is resolved again.

use crate::basis::{Found, JudgedAt, judged_at};
use crate::found_step::{Came, found};
use vstd::prelude::*;

verus! {

/// FOUND-WRITES-1. On an unsettled basis only a resolution with writes, which the writer checks, or one that was stopped is kept.
fn nothing_found_on_an_unsettled_basis_is_kept(empty: bool) -> (at: JudgedAt)
    ensures at is Fresh == empty,
{
    judged_at(false, found(Came::Resolved { empty }, false))
}

}
