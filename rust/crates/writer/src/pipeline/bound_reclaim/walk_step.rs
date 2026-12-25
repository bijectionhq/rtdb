//! How the writer's walks over the ended bounds and the unfinished seeds go on after a page that held no work.
//!
//! A walk is not durable and starts anywhere, so only one that read every key from the first may say that there is no work.
//! `verification/verus/bound_walk` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a walk goes after a page without work.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Walked {
    /// Behind the last key of the page.
    On,
    /// To the first key. It found work or began past it, so work may stand before the page.
    Again,
    /// Nowhere. It read every key and found no work, and the commit that makes some arms it.
    Over,
}

/// Whether the walk, with the page it reads now, has read every key from the first one without work. `start` says that the page
/// begins at the first key, `clean` that the walk had so before the page and that no commit has made work since.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> start || clean))]
pub(crate) fn reads_on(start: bool, clean: bool) -> bool { start || clean }

/// `full` says that the page held as many keys as it may, `first` is the answer of [`reads_on`] for it.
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
    fn a_walk_of_several_pages_without_work_is_over() {
        let first = reads_on(true, false);
        assert_eq!(walked(true, first), Walked::On);
        assert_eq!(walked(false, reads_on(false, first)), Walked::Over);
        assert_eq!(walked(false, reads_on(false, false)), Walked::Again);
    }

    #[test]
    fn only_a_walk_from_the_first_key_to_the_last_is_over() {
        assert_eq!((walked(false, true), walked(false, false)), (Walked::Over, Walked::Again));
        assert_eq!((walked(true, true), walked(true, false)), (Walked::On, Walked::On));
    }
}
