//! The publication order of one acknowledged group. The sending seat owns the group, its prefix installs, the writer that
//! admitted it is still the writer, its due pack evidence is kept, the seat still owns it, and only then is the group
//! acknowledged. Each stage is a token only this module constructs, and each transition consumes the token before it, so
//! the type checker carries the order through the asynchronous publish path and Verus checks every transition.

#![allow(unexpected_cfgs)]

use super::Discharged;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The sending seat owned the group ending at `through` under writer epoch `epoch` when this was taken.
pub(crate) struct Owned { through: u64, epoch: u64 }

/// The group's prefix was installed while its sending seat owned it.
pub(crate) struct Installed { through: u64, epoch: u64 }

/// The installed group's writer epoch is still this database's writer.
pub(crate) struct Authorized { through: u64, epoch: u64 }

/// The authorized group's due pack evidence is kept, or held by the work that keeps it.
pub(crate) struct Kept { through: u64, epoch: u64 }

/// The kept group's sending seat owns it again: only this stage may be acknowledged.
pub(crate) struct Confirmed { through: u64, epoch: u64 }

#[cfg(verus_keep_ghost)]
verus! {
    impl Owned {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Installed {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Authorized {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Kept {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Confirmed {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }
}

/// The sending seat owns the group exactly when it is the writer that sent it and still holds its packets settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (same_writer && settled),
        out matches Some(owned) ==> owned.group() == (through, epoch),
))]
pub(crate) fn owned(through: u64, epoch: u64, same_writer: bool, settled: bool) -> Option<Owned> {
    if same_writer && settled { Some(Owned { through, epoch }) } else { None }
}

impl Owned {
    /// The only way to the installed stage: called once the owned group's prefix is installed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.group() == self.group(),
    ))]
    pub(crate) fn installed(self) -> Installed {
        Installed { through: self.through, epoch: self.epoch }
    }
}

impl Installed {
    /// Admits the installed group only while `current`, the database's writer epoch, is the group's own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (current == Some(self.group().1)),
            out matches Some(authorized) ==> authorized.group() == self.group(),
    ))]
    pub(crate) fn authorized(self, current: Option<u64>) -> Option<Authorized> {
        match current {
            Some(epoch) if epoch == self.epoch => Some(Authorized { through: self.through, epoch: self.epoch }),
            _ => None,
        }
    }
}

impl Authorized {
    /// The end of the authorized group, which decides which packs are due.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.group().0,
    ))]
    pub(crate) fn through(&self) -> u64 { self.through }

    /// Keeps the group only when every due pack obligation was discharged: the rolled segments' when `rolled_due`, the
    /// seat's own full packs when `full_due`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == ((rolled_due ==> rolled is Some) && (full_due ==> full is Some)),
            out matches Some(kept) ==> kept.group() == self.group(),
    ))]
    pub(crate) fn kept(
        self, rolled_due: bool, rolled: Option<Discharged>, full_due: bool, full: Option<Discharged>,
    ) -> Option<Kept> {
        if (rolled_due && rolled.is_none()) || (full_due && full.is_none()) {
            return None;
        }
        Some(Kept { through: self.through, epoch: self.epoch })
    }
}

impl Kept {
    /// Confirms the kept group with a fresh ownership token of the same group, taken after its evidence was kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (owned.group() == self.group()),
            out matches Some(confirmed) ==> confirmed.group() == self.group(),
    ))]
    pub(crate) fn confirmed(self, owned: Owned) -> Option<Confirmed> {
        if owned.through == self.through && owned.epoch == self.epoch {
            Some(Confirmed { through: self.through, epoch: self.epoch })
        } else {
            None
        }
    }
}

impl Confirmed {
    /// The end of the confirmed group.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.group().0,
    ))]
    pub(crate) fn through(&self) -> u64 { self.through }

    /// The writer epoch the confirmed group was sent under.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.group().1,
    ))]
    pub(crate) fn epoch(&self) -> u64 { self.epoch }
}
