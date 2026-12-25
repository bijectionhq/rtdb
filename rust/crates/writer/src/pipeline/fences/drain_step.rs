//! What a rebuild of a cell's fence register does to a home that serves: it closes the lineage to fence writes, and no approval
//! that was read before counts after it.
//!
//! `verification/verus/fence_drain` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The drains of one lineage under this writer. A rebuild is named by the number of its id.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct FenceDrain {
    /// How many rebuilds began. An approval counts only while this is what it was at its read.
    pub(super) count: u64,
    /// The rebuild that runs.
    pub(super) rebuild: Option<u128>,
    /// The last rebuild that ended.
    pub(super) completed: Option<u128>,
}

/// What a rebuild that begins or ends does to the drains.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Turned {
    /// Another rebuild runs, or none that could end.
    Refused,
    /// It was done before.
    Stands,
    To(FenceDrain),
}

/// Whether `held` is `rebuild`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == Some(rebuild))))]
fn names(held: Option<u128>, rebuild: u128) -> bool {
    match held {
        Some(held) => held == rebuild,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FenceDrain {
    /// The count under which an approval may be read, and `None` while a rebuild runs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (if self.rebuild is None { Some(self.count) } else { None::<u64> }),
    ))]
    pub(super) fn read(self) -> Option<u64> {
        match self.rebuild {
            None => Some(self.count),
            Some(_) => None,
        }
    }

    /// `rebuild` closes the lineage. A repeat of the one that runs, or of the last one that ended, changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Stands <==> self.rebuild == Some(rebuild) || (self.rebuild is None && self.completed == Some(rebuild)),
        out matches Turned::To(next) ==> self.rebuild is None && next.count == self.count + 1
            && next.rebuild == Some(rebuild) && next.completed == self.completed,
    ))]
    pub(super) fn begun(self, rebuild: u128) -> Turned {
        if self.rebuild.is_some() {
            return if names(self.rebuild, rebuild) { Turned::Stands } else { Turned::Refused };
        }
        if names(self.completed, rebuild) { return Turned::Stands; }
        if self.count == u64::MAX { return Turned::Refused; }
        Turned::To(Self { count: self.count + 1, rebuild: Some(rebuild), completed: self.completed })
    }

    /// `rebuild` opens the lineage again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Stands <==> self.completed == Some(rebuild),
        out matches Turned::To(next) ==> self.rebuild == Some(rebuild) && next.count == self.count
            && next.rebuild is None && next.completed == Some(rebuild),
        self.rebuild == Some(rebuild) ==> !(out is Refused),
    ))]
    pub(super) fn ended(self, rebuild: u128) -> Turned {
        if names(self.completed, rebuild) { return Turned::Stands; }
        if !names(self.rebuild, rebuild) { return Turned::Refused; }
        Turned::To(Self { count: self.count, rebuild: None, completed: Some(rebuild) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rebuild_closes_the_lineage_once_and_only_it_opens_it() {
        let open = FenceDrain::default();
        assert_eq!(open.read(), Some(0));
        let Turned::To(closed) = open.begun(1) else { panic!("it begins") };
        assert_eq!(closed.read(), None);
        assert_eq!((closed.begun(1), closed.begun(2), closed.ended(2)), (Turned::Stands, Turned::Refused, Turned::Refused));
        let Turned::To(again) = closed.ended(1) else { panic!("it ends") };
        assert_eq!(again.read(), Some(1), "what was read before the rebuild does not count");
        assert_eq!((again.ended(1), again.begun(1)), (Turned::Stands, Turned::Stands));
        assert!(matches!(again.begun(2), Turned::To(next) if next.count == 2));
        assert_eq!(FenceDrain { count: u64::MAX, ..open }.begun(1), Turned::Refused);
    }
}
