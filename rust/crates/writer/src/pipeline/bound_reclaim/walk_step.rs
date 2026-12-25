//! How the writer's walks over the ended bounds and the unfinished seeds go on after a page that held no work.
//!
//! A walk is not durable and starts anywhere, so only one that read every key from the first may say that there is no work.
//! `verification/verus/bound_walk` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a walk goes after a page without work.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Walked {
    /// Behind the last key of the page.
    On,
    /// To the first key. It began past it, so work may stand before its beginning.
    Again,
    /// Nowhere. It read every key and found no work, and the commit that makes some arms it.
    Over,
}

/// `full` says that the page held as many keys as it may, `first` that it began at the first key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is On <==> full,
    out is Over <==> !full && first,
))]
pub(crate) fn walked(full: bool, first: bool) -> Walked {
    match (full, first) {
        (true, _) => Walked::On,
        (false, true) => Walked::Over,
        (false, false) => Walked::Again,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_walk_from_the_first_key_to_the_last_is_over() {
        assert_eq!((walked(false, true), walked(false, false)), (Walked::Over, Walked::Again));
        assert_eq!((walked(true, true), walked(true, false)), (Walked::On, Walked::On));
    }
}
