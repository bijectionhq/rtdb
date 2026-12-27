//! Which standing may follow which, by what act.
//!
//! [`super::Standing::step`] builds the next standing and asks [`may_follow`] before it answers, and an edit of the head annex
//! asks [`annex_keeps`]. So a suspended database serves again only by a Resume or a Restore, a quarantine ends only by its
//! clearance, a published birth never goes back to an unpublished one, and nothing follows an end, whatever the code that
//! builds the next standing does.
//!
//! The Verus area `standing_step` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a standing says of the service of its database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Place {
    Serving,
    Suspending,
    Suspended,
    Resuming,
    Ended,
}

/// The part of a standing that decides whether its database is active.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stand {
    pub place: Place,
    pub quarantined: bool,
    /// The highest writer epoch that may write no more.
    pub retired: u64,
    /// The database was born, and its birth was not published yet.
    pub unbound: bool,
}

/// The events of [`super::StandingEvent`], without what they carry.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Act {
    BeginSuspend,
    CompleteSuspend,
    Erase,
    /// A floor raise or a pool move.
    Move,
    BeginResume,
    CompleteResume,
    RecordQuarantine,
    QuarantineUnseatedResume,
    WithdrawResume,
    VerifyQuarantine,
    ClearQuarantine,
    /// A move is refused under a quarantine.
    RetireMove,
    /// A move is refused over its own fence, and the database is served again.
    TakeBack,
    Restore,
    End,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Stand {
    /// The database takes the calls of its writer.
    pub open spec fn active(self) -> bool { self.place is Serving && !self.quarantined }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a == b)))]
const fn same(a: Place, b: Place) -> bool {
    matches!(
        (a, b),
        (Place::Serving, Place::Serving) | (Place::Suspending, Place::Suspending) | (Place::Suspended, Place::Suspended)
            | (Place::Resuming, Place::Resuming) | (Place::Ended, Place::Ended)
    )
}

/// Whether the move `named` may be refused for good on the head that carries this standing. `fenced` is the move whose fence
/// the head selects, before its destination adopted it. Elsewhere only a quarantined database refuses a move, since without
/// a fence the move can still be made.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match fenced { Some(held) => held == named && !quarantined, None => quarantined },
))]
pub const fn retires(quarantined: bool, named: u128, fenced: Option<u128>) -> bool {
    match fenced {
        Some(held) => held == named && !quarantined,
        None => quarantined,
    }
}

/// Whether `act` may turn `from` into `to`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> {
        &&& !(from.place is Ended)
        &&& to.place is Ended <==> act is End
        &&& from.place is Suspended && !(to.place is Suspended) ==> act is BeginResume || act is Restore || act is End
        &&& from.place is Resuming && to.place is Serving ==> act is CompleteResume || act is RecordQuarantine
        &&& act is WithdrawResume ==> from.place is Resuming && to.place is Suspended
        &&& from.quarantined && !to.quarantined ==> act is ClearQuarantine || act is End
        &&& to.active() && !from.active() ==> act is CompleteResume || act is Restore || act is ClearQuarantine
        &&& to.retired >= from.retired || act is End
        &&& to.unbound == from.unbound || act is End
    },
    // A suspended database is not locked: its Restore passes, and its Resume unless it is quarantined.
    from.place is Suspended && act is Restore && to == (Stand { place: Place::Serving, ..from }) ==> out,
    from.place is Suspended && !from.quarantined && act is BeginResume && to == (Stand { place: Place::Resuming, ..from }) ==> out,
))]
pub fn may_follow(from: Stand, act: Act, to: Stand) -> bool {
    if same(from.place, Place::Ended) { return false; }
    if matches!(act, Act::End) { return !same(from.place, Place::Resuming) && same(to.place, Place::Ended); }
    if to.retired < from.retired || to.unbound != from.unbound { return false; }
    let marked = match act {
        Act::RecordQuarantine | Act::QuarantineUnseatedResume => to.quarantined,
        Act::ClearQuarantine => !to.quarantined,
        Act::BeginResume | Act::CompleteResume => !from.quarantined && !to.quarantined,
        Act::VerifyQuarantine | Act::RetireMove => from.quarantined && to.quarantined,
        Act::TakeBack => !from.quarantined && !to.quarantined,
        _ => from.quarantined == to.quarantined,
    };
    marked && match act {
        Act::BeginSuspend => matches!(from.place, Place::Serving | Place::Suspending) && same(to.place, Place::Suspending),
        Act::CompleteSuspend => matches!(from.place, Place::Suspending | Place::Suspended) && same(to.place, Place::Suspended),
        Act::Erase => same(from.place, Place::Suspended) && same(to.place, Place::Suspended),
        Act::BeginResume => same(from.place, Place::Suspended) && same(to.place, Place::Resuming),
        Act::CompleteResume => same(from.place, Place::Resuming) && same(to.place, Place::Serving),
        Act::QuarantineUnseatedResume | Act::WithdrawResume => same(from.place, Place::Resuming) && same(to.place, Place::Suspended),
        Act::Restore => matches!(from.place, Place::Serving | Place::Suspended) && same(to.place, Place::Serving),
        Act::RecordQuarantine => if same(from.place, Place::Resuming) { same(to.place, Place::Serving) } else { same(to.place, from.place) },
        _ => !same(from.place, Place::Resuming) && same(to.place, from.place),
    }
}

/// Whether an edit of the head annex, which seals nothing, may write `to` over `from`. `one_suspension` says whether both name
/// the same suspension, with its fence and the seal kept of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> {
        &&& from.place == to.place
        &&& from.place is Serving || from.place is Suspended && one_suspension
        &&& to.retired >= from.retired
        &&& to.unbound ==> from.unbound
    },
    from.place is Suspended && one_suspension && to.place is Suspended && to.retired == from.retired
        && (to.unbound ==> from.unbound) ==> out,
    // A birth is published while its database serves.
    from.place is Serving && to == (Stand { unbound: false, ..from }) ==> out,
))]
pub fn annex_keeps(from: Stand, to: Stand, one_suspension: bool) -> bool {
    to.retired >= from.retired && (from.unbound || !to.unbound) && match from.place {
        Place::Serving => same(to.place, Place::Serving),
        Place::Suspended => one_suspension && same(to.place, Place::Suspended),
        _ => false,
    }
}
