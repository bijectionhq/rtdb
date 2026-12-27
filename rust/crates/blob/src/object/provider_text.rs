//! Coverage of a page of direct children.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a page of children leaves unsaid.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct Unsaid {
    pub(crate) unreadable: u64,
    pub(crate) missing: bool,
}

/// One entry of a provider's page.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Entry {
    /// The page gave the same name before.
    Twice,
    /// It has no name, or one that is no child of the directory.
    Unreadable,
    Named,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unsaid {
    /// Takes an object that the page gives, `beyond` the asked number of entries or not. Whether its name is told.
    #[cfg_attr(verus_keep_ghost, verus_spec(told => ensures
        told == (entry is Named),
        told || final(self).missing || final(self).unreadable > old(self).unreadable,
        old(self).missing || beyond ==> final(self).missing,
        final(self).unreadable >= old(self).unreadable,
        final(self).missing ==> old(self).missing || beyond || entry is Twice || old(self).unreadable == u64::MAX,
    ))]
    pub(crate) fn object(&mut self, entry: Entry, beyond: bool) -> bool {
        self.missing = self.missing || beyond;
        match entry {
            Entry::Named => return true,
            Entry::Twice => self.missing = true,
            Entry::Unreadable => if self.unreadable == u64::MAX { self.missing = true } else { self.unreadable += 1 },
        }
        false
    }

    /// The same for a directory. One without a name may stand for any number of names, so it isn't counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(told => ensures
        told == (entry is Named),
        final(self).missing == (old(self).missing || beyond || !told),
        final(self).unreadable == old(self).unreadable,
    ))]
    pub(crate) fn directory(&mut self, entry: Entry, beyond: bool) -> bool {
        let told = matches!(entry, Entry::Named);
        self.missing = self.missing || beyond || !told;
        told
    }
}
