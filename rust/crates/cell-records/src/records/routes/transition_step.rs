//! Journal actions for births, placement changes and move outcomes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::phase_step::Act;
#[cfg(verus_keep_ghost)]
use super::phase_step::{self, Phase};

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn birth(keep: bool) -> Act {
    if !keep { Act::ReserveBirth } else { Act::KeepBirth }
}

pub(crate) open spec fn withdrawn(admitted: bool) -> Act {
    if admitted { Act::AbortAdmitted } else { Act::Cancel }
}

pub(crate) open spec fn finished(directory: bool) -> Act {
    if directory { Act::Finish { settled: true } } else { Act::Finish { settled: false } }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Claim, phase_step::after(Phase::Vacant, out) == Some(Phase::Routed),
))]
pub(crate) fn claim() -> Act {
    Act::Claim
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == birth(keep), phase_step::enters(out) == !keep,
))]
pub(crate) fn reserve_birth(keep: bool) -> Act {
    if keep { Act::KeepBirth } else { Act::ReserveBirth }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is PublishBirth, phase_step::after(Phase::BirthReserved, out) == Some(Phase::Routed),
))]
pub(crate) fn publish_birth() -> Act {
    Act::PublishBirth
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if replacing { Act::Replace } else { Act::Vacate },
        phase_step::enters(out) == replacing,
))]
pub(crate) fn leave_route(replacing: bool) -> Act {
    if replacing { Act::Replace } else { Act::Vacate }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Reserve, phase_step::after(Phase::Routed, out) == Some(Phase::MoveAsked),
))]
pub(crate) fn reserve_move() -> Act {
    Act::Reserve
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Admit, phase_step::after(Phase::MoveAsked, out) == Some(Phase::MoveAdmitted),
))]
pub(crate) fn admit_move() -> Act {
    Act::Admit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == withdrawn(admitted),
        phase_step::after(if admitted { Phase::MoveAdmitted } else { Phase::MoveAsked }, out) == Some(Phase::Routed),
))]
pub(crate) fn withdraw(admitted: bool) -> Act {
    if !admitted { Act::Cancel } else { Act::AbortAdmitted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == finished(directory),
        phase_step::after(Phase::MoveAdmitted, out) == Some(if directory { Phase::Routed } else { Phase::MovePublished }),
))]
pub(crate) fn finish_move(directory: bool) -> Act {
    Act::Finish { settled: directory }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn withdrawal_returns_both_move_phases_to_the_source() {
    use super::phase_step::{Phase, phase_after};
    assert_eq!(phase_after(Phase::MoveAsked, withdraw(false)), Some(Phase::Routed));
    assert_eq!(phase_after(Phase::MoveAdmitted, withdraw(true)), Some(Phase::Routed));
    assert_eq!(phase_after(Phase::MoveAdmitted, finish_move(false)), Some(Phase::MovePublished));
}
