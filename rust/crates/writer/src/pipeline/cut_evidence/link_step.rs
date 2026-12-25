//! How many later seals of a segment show that a position committed.
//!
//! Each seal states how far its writer saw the segment committed, and links onto the seal before it.
//! `verification/verus/link_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A later seal of the segment.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Link {
    /// It links onto the seal before it.
    pub(super) follows: bool,
    pub(super) commit: u64,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shown {
    /// The first so many links show it, and no fewer do.
    By(usize),
    /// Every link follows and none reaches the position.
    Short,
    /// A link that is needed does not follow the one before it.
    Broken,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first `count` links follow each other and reach no commit at `at`.
pub(super) open spec fn short_of(links: Seq<Link>, count: int, at: u64) -> bool {
    forall|i: int| 0 <= i < count ==> (#[trigger] links[i]).follows && links[i].commit < at
}

} // verus!

/// How `links` show the commit of `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Shown::By(count) => 0 < count <= links@.len() && short_of(links@, count - 1, at)
            && links@[count - 1].follows && links@[count - 1].commit >= at,
        Shown::Short => short_of(links@, links@.len() as int, at),
        Shown::Broken => exists|i: int| 0 <= i < links@.len() && short_of(links@, i, at) && !(#[trigger] links@[i]).follows,
    },
))]
pub(super) fn shown_by(links: &[Link], at: u64) -> Shown {
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= links@.len(),
            short_of(links@, index as int, at),
        decreases links@.len() - index,
    ))]
    while index < links.len() {
        let link = links[index];
        if !link.follows { return Shown::Broken; }
        index += 1;
        if link.commit >= at { return Shown::By(index); }
    }
    Shown::Short
}
