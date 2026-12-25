use crate::key_run::{around, fenced, Fence};
use crate::{lex, span::ends_above};
use vstd::prelude::*;

verus! {

/// The keys of the entries of a section, which do not fall, and the entry at which each fence stands. The first fence is
/// the first entry.
pub(crate) open spec fn stand(fences: Seq<Fence>, keys: Seq<Seq<u8>>, at: Seq<int>) -> bool {
    &&& forall|i: int, j: int| 0 <= i <= j < keys.len() ==> !lex::before(#[trigger] keys[j], #[trigger] keys[i])
    &&& at.len() == fences.len()
    &&& at.len() > 0 ==> at[0] == 0
    &&& forall|i: int| 0 <= i < at.len() ==> 0 <= #[trigger] at[i] < keys.len() && keys[at[i]] == fences[i].key@
}

// LAW SECTION-FENCES-1. What a reader reads for a range holds every entry of it: none stands before the fence at which the
// part starts, and none at or after the fence at which it ends.
pub(crate) fn a_part_holds_its_range(
    fences: &[Fence], lo: &[u8], hi: &[u8], Ghost(keys): Ghost<Seq<Seq<u8>>>, Ghost(at): Ghost<Seq<int>>,
) -> (out: (usize, usize))
    requires fenced(fences@), fences@.len() > 0, stand(fences@, keys, at),
    ensures
        out.0 < out.1 <= fences@.len(),
        forall|e: int| 0 <= e < keys.len() && !lex::before(#[trigger] keys[e], lo@) && ends_above(hi@, keys[e])
            ==> at[out.0 as int] <= e && (out.1 < fences@.len() ==> e < at[out.1 as int]),
{
    let out = around(fences, lo, hi);
    proof {
        assert forall|e: int| 0 <= e < keys.len() && !lex::before(#[trigger] keys[e], lo@) && ends_above(hi@, keys[e])
            implies at[out.0 as int] <= e && (out.1 < fences@.len() ==> e < at[out.1 as int]) by {
            let first = at[out.0 as int];
            if e < first { lex::trails(keys[e], keys[first], lo@); }
            if out.1 < fences@.len() {
                let past = at[out.1 as int];
                if past <= e && hi@.len() > 0 { lex::trails(keys[past], keys[e], hi@); }
            }
        }
    }
    out
}

}
