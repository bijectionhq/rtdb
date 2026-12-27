//! When the one plan of a cell's authority cut is written, and when its closure is. Verus area `authority_cut`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The recorded cut, compared with the plan and the closure of the caller.
pub(super) enum HeldCut {
    Closing { same_plan: bool },
    Active { same_plan: bool, same_closure: bool },
}

/// Begins the cut where the cell has none. The plan that stands is never replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Write(_) => held is None,
    Ruling::Keep => held matches Some(cut) && match cut {
        HeldCut::Closing { same_plan } => same_plan,
        HeldCut::Active { same_plan, .. } => same_plan,
    },
    Ruling::Refuse(_) => held matches Some(cut) && match cut {
        HeldCut::Closing { same_plan } => !same_plan,
        HeldCut::Active { same_plan, .. } => !same_plan,
    },
}))]
pub(super) fn beginning<R>(held: Option<HeldCut>, refusal: R) -> Ruling<(), R> {
    match held {
        None => Ruling::Write(()),
        Some(HeldCut::Closing { same_plan: true } | HeldCut::Active { same_plan: true, .. }) => Ruling::Keep,
        Some(HeldCut::Closing { same_plan: false } | HeldCut::Active { same_plan: false, .. }) => Ruling::Refuse(refusal),
    }
}

/// Activates the cut that the same plan began. The closure that stands is never replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> held == Some(HeldCut::Closing { same_plan: true }),
    out is Keep <==> held == Some(HeldCut::Active { same_plan: true, same_closure: true }),
))]
pub(super) fn activating<R>(held: Option<HeldCut>, refusal: R) -> Ruling<(), R> {
    match held {
        Some(HeldCut::Closing { same_plan: true }) => Ruling::Write(()),
        Some(HeldCut::Active { same_plan: true, same_closure: true }) => Ruling::Keep,
        None | Some(HeldCut::Closing { .. } | HeldCut::Active { .. }) => Ruling::Refuse(refusal),
    }
}
