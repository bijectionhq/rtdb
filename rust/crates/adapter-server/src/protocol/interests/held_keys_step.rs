//! When two lists of column names say the same, so that one heading of the interest index stands for both.
//!
//! `verification/verus/w23_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The same texts in the same order.
pub open spec fn texts_agree(one: Seq<String>, two: Seq<String>) -> bool {
    one.len() == two.len() && forall|i: int| 0 <= i < one.len() ==> (#[trigger] one[i])@ == two[i]@
}

}

/// Whether two lists hold the same texts in the same order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == texts_agree(one@, two@)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
pub(crate) fn same_texts(one: &[String], two: &[String]) -> bool {
    if one.len() != two.len() { return false; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= one@.len(), one@.len() == two@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] one@[i])@ == two@[i]@,
        decreases one@.len() - at,
    ))]
    while at < one.len() {
        if one[at] == two[at] {
            at += 1;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(one@[at as int]@ != two@[at as int]@); }
            return false;
        }
    }
    true
}
