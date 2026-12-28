//! Which readers go on after a restore without a rebuild.
//!
//! A restore undoes the batches of `(cap, at)`, but an erase among them stays applied: the row does not come back. A reader
//! whose cursor is the cap may hold such a row. It resumes after `at`, so no later page tells it of the erase. The marker
//! of the restore is therefore given only as a [`PastRestore`], which [`PastRestore::new`] makes after it has judged the
//! erases of the interval. Where it makes none, the feed ends as an expired one does and the reader rebuilds.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use rtdb_typed_model::changes::erase_notice::may_hold;
use rtdb_typed_model::changes::{erase_notice::erase_notice, EraseNotice, ErasedRow};

/// A restore that the reader may pass: from the cap without a rebuild, and from inside the interval after a rebuild from
/// the cap.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PastRestore {
    cap: u64,
    at: u64,
}

/// An erase of a row that the reader follows, at its version on this history.
#[derive(Clone, Copy)]
pub struct IntervalErase {
    pub at: u64,
    /// As in [`ErasedRow`].
    pub reads: bool,
    pub may_read: bool,
}

/// Every erase of `(cap, at]` that removed a row the reader follows. Whoever lists the interval states with
/// [`IntervalErases::whole`] that it left none out: the listing of a part ends in an error and never in this value.
pub struct IntervalErases {
    cap: u64,
    at: u64,
    erases: Vec<IntervalErase>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl PastRestore {
    pub closed spec fn span(self) -> (u64, u64) { (self.cap, self.at) }
}

impl IntervalErases {
    pub closed spec fn ends(self) -> (u64, u64) { (self.cap, self.at) }
    pub closed spec fn list(self) -> Seq<IntervalErase> { self.erases@ }
}

/// A reader who resumes after `at` never hears of the erase and may hold the row. An erase of another database can be first
/// reflected at the restore's own record, which the resumed feed does not read either.
pub open spec fn goes_untold(erase: IntervalErase, cap: u64, at: u64, starts_empty: bool) -> bool {
    cap < erase.at <= at && may_hold(erase.reads, erase.may_read, starts_empty)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl IntervalErases {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.ends() == (cap, at), out.list() == erases@))]
    pub fn whole(cap: u64, at: u64, erases: Vec<IntervalErase>) -> Self {
        Self { cap, at, erases }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PastRestore {
    /// The restore for a cursor inside `(cap, at)`: it rebuilds from the cap, so no erase of the interval escapes it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> after > cap,
            out matches Some(past) ==> past.span() == (cap, at),
    ))]
    pub fn inside(after: u64, cap: u64, at: u64) -> Option<Self> {
        if after > cap { Some(Self { cap, at }) } else { None }
    }

    /// The restore for a cursor at the cap. `starts_empty` says that the reader follows from before the first commit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> exists|i: int| 0 <= i < whole.list().len()
                && goes_untold(#[trigger] whole.list()[i], whole.ends().0, whole.ends().1, starts_empty),
            out matches Some(past) ==> past.span() == whole.ends(),
    ))]
    pub fn new(starts_empty: bool, whole: &IntervalErases) -> Option<Self> {
        let (cap, at) = (whole.cap, whole.at);
        let erases = &whole.erases;
        let mut index: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                index <= erases@.len(),
                erases@ == whole.list(),
                whole.ends() == (cap, at),
                forall|i: int| 0 <= i < index ==> !goes_untold(#[trigger] erases@[i], cap, at, starts_empty),
            decreases erases@.len() - index,
        ))]
        while index < erases.len() {
            let erase = erases[index];
            if cap < erase.at && erase.at <= at {
                let row = ErasedRow { reads: erase.reads, may_read: erase.may_read, starts_empty, named: false };
                match erase_notice(row) {
                    EraseNotice::End => {
                        #[cfg(verus_keep_ghost)]
                        proof! { assert(goes_untold(whole.list()[index as int], cap, at, starts_empty)); }
                        return None;
                    }
                    _ => {}
                }
            }
            index += 1;
        }
        Some(Self { cap, at })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.span().0))]
    pub fn cap(self) -> u64 { self.cap }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.span().1))]
    pub fn at(self) -> u64 { self.at }
}
