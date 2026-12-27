//! A possible end suffices for index rebuilding, but only a known end witnesses an expiry.
use crate::expiry_names_w46_step::{evidence, unread};
use crate::row_ends::{ShownEnd, may_end};
use vstd::prelude::*;

verus! {

proof fn matching_evidence_identifies_the_version_end(end: ShownEnd, at: i64)
    requires evidence(end) == Some(at),
    ensures end == ShownEnd::At(at), !unread(end),
{
}

proof fn only_an_unread_end_can_be_possible_without_evidence(end: ShownEnd, at: i64)
    requires evidence(end) != Some(at),
    ensures may_end(seq![end], at) <==> unread(end),
{
    let shown = seq![end];
    assert(shown[0] == end);
    if may_end(shown, at) {
        let i = choose|i: int| 0 <= i < shown.len()
            && (#[trigger] shown[i] == ShownEnd::At(at) || shown[i] is Unread);
        assert(i == 0);
    }
    if unread(end) {
        assert(shown[0] is Unread);
        assert(may_end(shown, at));
    }
}

}
