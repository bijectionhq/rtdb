//! Which page of a new root is too large to be read whole. A root with such a page never opens again.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn readable(pages: Seq<usize>, limit: int) -> bool {
    forall|i: int| 0 <= i < pages.len() ==> #[trigger] pages[i] <= limit
}

}

/// The largest page, where it is over `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    None => readable(pages@, limit as int),
    Some(largest) => largest > limit && pages@.contains(largest)
        && forall|i: int| 0 <= i < pages@.len() ==> #[trigger] pages@[i] <= largest,
}))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the sum in range and the index in bounds.")]
pub(super) fn beyond(pages: &[usize], limit: usize) -> Option<usize> {
    let mut found: Option<usize> = None;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= pages@.len(),
            match found {
                None => forall|i: int| 0 <= i < at ==> #[trigger] pages@[i] <= limit,
                Some(largest) => largest > limit && pages@.contains(largest)
                    && forall|i: int| 0 <= i < at ==> #[trigger] pages@[i] <= largest,
            },
        decreases pages@.len() - at,
    ))]
    while at < pages.len() {
        let page = pages[at];
        #[cfg(verus_keep_ghost)]
        proof! { assert(pages@.contains(page)) by { assert(pages@[at as int] == page); } }
        let bar = match found { Some(largest) => largest, None => limit };
        if page > bar { found = Some(page); }
        at += 1;
    }
    found
}
