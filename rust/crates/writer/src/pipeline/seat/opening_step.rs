//! What a writer that opens still has to read, from the root it opens at and the log it won.
//!
//! `verification/verus/opening_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The root and the log of an opening.
#[derive(Clone, Copy)]
pub(super) struct Reached {
    /// [`clean_wake`] of the won head.
    pub clean: bool,
    /// The last position the opened root holds.
    pub opened: u64,
    /// The last position of the won log.
    pub through: u64,
    /// The erase ledgers were read while the root was, as those of a database without ancestors.
    pub preloaded: bool,
    /// The database has no ancestor and succeeds no loss.
    pub founder: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Work {
    /// The segments below the writer's own can hold records above the root.
    pub archive: bool,
    /// The log holds records above the root, or can.
    pub replay: bool,
    /// The ledgers read with the root are the ones the prefix needs.
    pub masks_stand: bool,
}

/// Whether the won segment starts at the opened root itself: no older segment is kept, the head recorded no position past
/// the root, and the segment continues no other segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (empty_tail && opened == recorded && !continues_segment),
))]
pub(super) fn clean_wake(empty_tail: bool, opened: u64, recorded: u64, continues_segment: bool) -> bool {
    empty_tail && opened == recorded && !continues_segment
}

/// A record above the root can name an erase that the ledgers read with the root do not cover.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.archive == !reached.clean,
    out.replay == (!reached.clean || reached.through != reached.opened),
    out.masks_stand == (reached.preloaded && reached.founder && reached.through == reached.opened),
))]
pub(super) fn work(reached: Reached) -> Work {
    let above = reached.through != reached.opened;
    Work {
        archive: !reached.clean,
        replay: !reached.clean || above,
        masks_stand: reached.preloaded && reached.founder && !above,
    }
}

/// Whether the walk passed over a root at `root` when it opened at `opened`. It does so only where the object of the newer
/// root does not open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (root matches Some(at) && opened < at),
))]
pub(super) fn passed_over(opened: u64, root: Option<u64>) -> bool {
    match root {
        Some(at) => opened < at,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wake_is_clean_only_at_the_end_its_head_recorded() {
        assert!(clean_wake(true, 7, 7, false));
        assert!(!clean_wake(false, 7, 7, false));
        assert!(!clean_wake(true, 7, 8, false));
        assert!(!clean_wake(true, 7, 7, true));
    }

    #[test]
    fn an_opening_reads_every_record_above_its_root() {
        let at = |clean, through, founder| work(Reached { clean, opened: 7, through, preloaded: true, founder });
        assert_eq!(at(true, 7, true), Work { archive: false, replay: false, masks_stand: true });
        assert_eq!(at(true, 8, true), Work { archive: false, replay: true, masks_stand: false });
        assert_eq!(at(false, 7, true), Work { archive: true, replay: true, masks_stand: true });
        assert!(!at(true, 7, false).masks_stand);
    }

    #[test]
    fn only_a_newer_root_was_passed_over() {
        assert!(passed_over(7, Some(8)));
        assert!(!passed_over(7, Some(7)));
        assert!(!passed_over(7, None));
    }
}

/// A pre-seal look can stand without a branch check only on a clean wake at the same masking frontier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (clean && looked == selected)))]
pub(super) fn warm_candidate(clean: bool, looked: u64, selected: u64) -> bool {
    clean && looked == selected
}

/// Only a database without ancestors or a loss predecessor may rely on its own preloaded ledgers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (no_ancestors && !succeeds_loss)))]
pub(super) fn founder(no_ancestors: bool, succeeds_loss: bool) -> bool {
    no_ancestors && !succeeds_loss
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (replayed <= tenure)))]
pub(super) fn epoch_admitted(replayed: u64, tenure: u64) -> bool {
    replayed <= tenure
}
