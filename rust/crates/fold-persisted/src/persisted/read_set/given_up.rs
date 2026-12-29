//! What a read of the oldest versions of a row says of the newer ones that it does not hold.
//!
//! An erase by unit names the versions that the read gives, and it ends where the read gave up none. A version that goes
//! missing without a word keeps its content.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct GivenUp {
    /// How many versions the read let go.
    pub(super) count: usize,
    /// One of them lists no unit.
    pub(super) emptied: bool,
    /// An erase of the row came after one was let go. What it hides should not have taken room, so one that counts may be
    /// missing, and the row has to be read again.
    pub(super) short: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for GivenUp {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.count == 0, !out.emptied, !out.short))]
    fn default() -> Self {
        Self { count: 0, emptied: false, short: false }
    }
}

/// Whether a read that holds `held` versions lets the newest go. It gives at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> held > most && held >= 2,
    !out ==> held <= most || held <= 1,
))]
pub(super) fn is_over(held: usize, most: usize) -> bool { held > most && held > 1 }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl GivenUp {
    /// One version is let go. From now on the answer says that it is not the whole row.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).count == if old(self).count < usize::MAX { old(self).count + 1 } else { usize::MAX as int },
        final(self).count > 0,
        final(self).count >= old(self).count,
        final(self).emptied == (old(self).emptied || lists_none),
        final(self).short == old(self).short,
    ))]
    pub(super) fn one(&mut self, lists_none: bool) {
        if self.count < usize::MAX { self.count += 1; }
        if lists_none { self.emptied = true; }
    }

    /// An erase of the row arrives. An answer that is not short never let a version go before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).short == (old(self).short || old(self).count != 0),
        old(self).count == 0 ==> final(self).short == old(self).short,
        final(self).count == old(self).count,
        final(self).emptied == old(self).emptied,
    ))]
    pub(super) fn erased(&mut self) {
        if self.count != 0 { self.short = true; }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_erase_after_a_version_was_let_go_leaves_the_answer_short() {
        let mut given = GivenUp::default();
        given.erased();
        assert_eq!(given, GivenUp { count: 0, emptied: false, short: false });
        given.one(true);
        given.one(false);
        assert_eq!(given, GivenUp { count: 2, emptied: true, short: false });
        given.erased();
        assert!(given.short);
    }

    #[test]
    fn a_read_holds_as_many_as_it_was_asked_for_and_at_least_one() {
        assert_eq!([(1, 0), (2, 0), (2, 1), (2, 2), (3, 2)].map(|(held, most)| is_over(held, most)), [false, true, true, false, true]);
    }
}
