//! A caller that is told `Gone` retires what it keeps, so nothing that can still serve is told as gone.

use super::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use vstd::prelude::*;

verus! {

/// GONE-1: a live head is never told as gone.
fn a_live_head_is_never_gone(elsewhere: bool, birth_stands: bool) {
    let told = gone_answer(HeadSeen::Live, elsewhere, birth_stands);
    assert(!(told is Gone));
}

/// GONE-2: while the birth record stands, only an End is told as gone.
fn a_standing_birth_is_gone_only_by_its_end(head: HeadSeen, elsewhere: bool)
    requires !(head is Ended),
{
    let told = gone_answer(head, elsewhere, true);
    assert(!(told is Gone));
}

/// GONE-3: a database with an End is told as gone, whatever its records still say, so nobody asks again for ever.
fn an_ended_head_is_gone(elsewhere: bool, birth_stands: bool) {
    let told = gone_answer(HeadSeen::Ended, elsewhere, birth_stands);
    assert(told is Gone);
}

}
