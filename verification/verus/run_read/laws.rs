use crate::run_read::{chosen, finished, lies, rising, Spelled};
use crate::lex;
use vstd::prelude::*;

verus! {

// LAW RUN-READ-1. Each entry that was read and lies in the range is given back.
pub(crate) proof fn an_entry_of_the_range_is_given_back(read: Seq<Spelled>, i: int, lo: Seq<u8>, hi: Seq<u8>)
    requires 0 <= i < read.len(), lies(read[i].key, lo, hi),
    ensures exists|j: int| 0 <= j < chosen(read, lo, hi).len() && #[trigger] chosen(read, lo, hi)[j] == read[i].key,
    decreases read.len(),
{
    reveal(chosen);
    let front = read.drop_last();
    let earlier = chosen(front, lo, hi);
    let all = chosen(read, lo, hi);
    if i == read.len() - 1 {
        assert(all[all.len() - 1] == read[i].key);
    } else {
        assert(front[i] == read[i]);
        an_entry_of_the_range_is_given_back(front, i, lo, hi);
        let j = choose|j: int| 0 <= j < earlier.len() && #[trigger] earlier[j] == front[i].key;
        assert(all[j] == read[i].key);
    }
}

// LAW RUN-READ-2. Where the reading stopped before the end of the run, no later entry lies in the range: its key is not below
// the last one that was read.
pub(crate) proof fn a_later_entry_lies_past_the_range(read: Seq<Spelled>, left: Seq<u8>, first: int, count: int, later: Seq<u8>, lo: Seq<u8>, hi: Seq<u8>)
    requires
        finished(read, left, first, count, hi), rising(read), left.len() > 0,
        !lex::before(later, read.last().key),
    ensures !lies(later, lo, hi),
{
    if hi.len() > 0 && lex::before(later, hi) { lex::trails(read.last().key, later, hi); }
}

}
