//! What a writer that opens still has to read, from the root it opens at and the log it won.
//!
//! `verification/verus/opening_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The root and the log of an opening.
#[derive(Clone, Copy)]
pub(super) struct Reached {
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
    /// The log holds records above the root.
    pub replay: bool,
    /// The ledgers read with the root are the ones the prefix needs.
    pub masks_stand: bool,
}

/// A record above the root can name an erase that the ledgers read with the root do not cover.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.replay == (reached.through != reached.opened),
    out.masks_stand == (reached.preloaded && reached.founder && reached.through == reached.opened),
))]
pub(super) fn work(reached: Reached) -> Work {
    let above = reached.through != reached.opened;
    Work {
        replay: above,
        masks_stand: reached.preloaded && reached.founder && !above,
    }
}

/// Whether the log publishes a root at `root` above the installed one at `opened`.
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
    fn an_opening_reads_every_record_above_its_root() {
        let at = |through, founder| work(Reached { opened: 7, through, preloaded: true, founder });
        assert_eq!(at(7, true), Work { replay: false, masks_stand: true });
        assert_eq!(at(8, true), Work { replay: true, masks_stand: false });
        assert!(!at(7, false).masks_stand);
    }

    #[test]
    fn only_a_newer_root_was_passed_over() {
        assert!(passed_over(7, Some(8)));
        assert!(!passed_over(7, Some(7)));
        assert!(!passed_over(7, None));
    }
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

/// Opening a reader may install a later root than the tip the reader originally sampled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(through <= head)))]
pub(super) fn needs_suffix(head: u64, through: u64) -> bool { head < through }

/// Even one record beyond the root can introduce a new erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> root == tip))]
pub(super) fn preload_at_root(tip: u64, root: u64) -> bool { tip == root }

#[cfg(test)]
mod suffix_tests {
    use super::*;

    #[test]
    fn a_later_root_needs_no_rewind_and_a_later_record_blocks_preload() {
        assert!(!needs_suffix(5, 4));
        assert!(!needs_suffix(4, 4));
        assert!(needs_suffix(4, 5));
        assert!(preload_at_root(4, 4));
        assert!(!preload_at_root(5, 4));
        assert!(!preload_at_root(4, 5));
    }
}
