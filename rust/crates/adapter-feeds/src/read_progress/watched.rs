//! What a feed that waits is woken by.
//!
//! A posting stands as long as one registration of it does, and the feed goes back to its page at every version whose
//! signed addresses may leave a change out. Verus area `feed_wait`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A registration contributes each of its postings once. Only its owner
/// removes it, including when a witness detaches before its rows drain.
#[derive(Clone, Copy)]
pub enum WatchChange { Register, Withdraw }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WatchChange {
    /// The registrations of a posting after this change. None if it withdraws what nobody registered, or if the count is full.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        WatchChange::Register => out == (if count < usize::MAX { Some((count + 1) as usize) } else { None }),
        WatchChange::Withdraw => out == (if count > 0 { Some((count - 1) as usize) } else { None }),
    }))]
    pub fn counted(self, count: usize) -> Option<usize> {
        match self {
            WatchChange::Register => if count < usize::MAX { Some(count + 1) } else { None },
            WatchChange::Withdraw => if count > 0 { Some(count - 1) } else { None },
        }
    }
}

/// Why the signed addresses above a cursor can miss a change to a row.
#[derive(Clone, Copy)]
pub struct Gaps {
    /// An erase lies above the cursor.
    pub erased: bool,
    /// A restore ended above the cursor.
    pub restored: bool,
    /// The head keeps no history below this version.
    pub floor: u64,
    /// Every change above the cursor signed its address.
    pub signed: bool,
}

/// What a feed does about the versions above its cursor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Look {
    /// There are none.
    Nothing,
    /// The page has to judge them from the rows.
    Judge,
    /// Their signed addresses name every change.
    Addresses,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Gaps {
    pub open spec fn may_miss(self, after: u64) -> bool {
        self.erased || self.restored || after < self.floor || !self.signed
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Gaps {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.may_miss(after)))]
    pub fn uncertain(self, after: u64) -> bool {
        self.erased || self.restored || after < self.floor || !self.signed
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Nothing <==> through <= after,
        out is Judge <==> after < through && self.may_miss(after),
    ))]
    pub fn look(self, after: u64, through: u64) -> Look {
        if through <= after { return Look::Nothing; }
        if self.uncertain(after) { Look::Judge } else { Look::Addresses }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_posting_is_counted_once_for_each_registration() {
        assert_eq!(WatchChange::Register.counted(0), Some(1));
        assert_eq!(WatchChange::Withdraw.counted(2), Some(1));
        assert_eq!(WatchChange::Withdraw.counted(0), None);
        assert_eq!(WatchChange::Register.counted(usize::MAX), None);
    }

    #[test]
    fn each_gap_sends_new_versions_to_the_page() {
        let whole = Gaps { erased: false, restored: false, floor: 5, signed: true };
        assert_eq!(whole.look(5, 6), Look::Addresses);
        for gap in [Gaps { erased: true, ..whole }, Gaps { restored: true, ..whole }, Gaps { floor: 6, ..whole }, Gaps { signed: false, ..whole }] {
            assert_eq!(gap.look(5, 6), Look::Judge);
            assert_eq!(gap.look(5, 5), Look::Nothing);
        }
    }
}
