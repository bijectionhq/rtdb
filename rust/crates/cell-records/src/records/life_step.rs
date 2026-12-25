//! What the records of a fork, a drop, a loss, a suspension and a member say, and how long they stand.
//! Verus area `record_life`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::fork_step::Phase;

/// Whether a disposition goes on with the claim that stands. `same` says that both name one binding, or one order and target.
/// `first_look` says that the end was not seen before and is now, which starts the time for which it is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> same,
    out && next is Attaching ==> held is Claimed,
    out && next is Attached ==> held is Attaching,
    out && next is Discarded ==> held is Discarding,
    out && next is Ended ==> held is Claimed || held is Attaching || held is Attached || (held is Ended && first_look),
    out ==> !(next is Claimed) && !(next is Expired) && !(next is Discarding),
    same && held is Claimed && next is Attaching ==> out,
    same && held is Attaching && next is Attached ==> out,
    same && held is Discarding && next is Discarded ==> out,
    same && (held is Claimed || held is Attaching || held is Attached) && next is Ended ==> out,
    same && held is Ended && next is Ended && first_look ==> out,
))]
pub(crate) fn goes_on(held: Phase, next: Phase, same: bool, first_look: bool) -> bool {
    same && match (held, next) {
        (Phase::Claimed, Phase::Attaching) => true,
        (Phase::Attaching, Phase::Attached) => true,
        (Phase::Claimed | Phase::Attaching | Phase::Attached, Phase::Ended) => true,
        (Phase::Ended, Phase::Ended) => first_look,
        (Phase::Discarding, Phase::Discarded) => true,
        _ => false,
    }
}

/// Whether a record that was first seen ended at `seen` was kept for `kept` milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> now - seen >= kept))]
pub(crate) fn kept_long_enough(seen: i64, now: i64, kept: i64) -> bool {
    now as i128 - seen as i128 >= kept as i128
}

/// The time by which a drop has to be done, from the keepers' lower bound of its admission. It never lies before the bound is
/// over, except where no such time can be stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if admitted + bound <= i64::MAX { admitted + bound } else { i64::MAX as int },
))]
pub(crate) fn drop_deadline(admitted: i64, bound: u128) -> i64 {
    let room = (i64::MAX as i128 - admitted as i128) as u128;
    if bound <= room { (admitted as i128 + bound as i128) as i64 } else { i64::MAX }
}

/// Whether a drop says which writer stopped before its holds were read. A drop that nobody ordered decided about no holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (ordered ==> (scope_epoch matches Some(epoch) && epoch > 0)),
))]
pub(crate) fn names_its_writer(ordered: bool, scope_epoch: Option<u64>) -> bool {
    match scope_epoch {
        Some(epoch) => !ordered || epoch > 0,
        None => !ordered,
    }
}

/// The numbers of an admitted Resume.
#[derive(Clone, Copy)]
pub(crate) struct ResumeNumbers {
    pub(crate) fence_version: u64,
    pub(crate) fence_position: u64,
    pub(crate) cut_version: u64,
    pub(crate) cut_position: u64,
    pub(crate) verified_through: u64,
    pub(crate) successor_epoch: u64,
}

/// Whether the parts of a stored Resume belong together: the head only went on under the fence, all of it was verified, and the
/// successor has the epoch after the seating, above every epoch that was retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> resume.fence_version <= resume.cut_version && resume.fence_position <= resume.cut_position
        && resume.cut_position <= resume.verified_through && resume.cut_version + 2 == resume.successor_epoch
        && resume.successor_epoch < u64::MAX && frozen_epoch <= retired_through && retired_through < resume.successor_epoch,
))]
pub(crate) fn resume_holds_together(resume: ResumeNumbers, frozen_epoch: u64, retired_through: u64) -> bool {
    resume.fence_version <= resume.cut_version && resume.fence_position <= resume.cut_position
        && resume.cut_position <= resume.verified_through
        && resume.successor_epoch >= 2 && resume.successor_epoch - 2 == resume.cut_version
        && resume.successor_epoch < u64::MAX && frozen_epoch <= retired_through && retired_through < resume.successor_epoch
}

/// When a suspension began, by the time of the last commit under its fence and by the time in its retry key. A time in the
/// key counts only if it is after 1970 and not ahead of `now`, as its caller chose it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> fenced is None && !(keyed matches Some(at) && 1 <= at <= now),
    out matches Some(began) ==> (fenced == Some(began) || (keyed == Some(began) && 1 <= began <= now)),
    out matches Some(began) ==> (fenced matches Some(at) ==> at <= began),
    out matches Some(began) ==> (keyed matches Some(at) ==> (1 <= at <= now ==> at <= began)),
))]
pub(crate) fn suspension_began(fenced: Option<i64>, keyed: Option<i64>, now: i64) -> Option<i64> {
    let keyed = match keyed {
        Some(at) => if 1 <= at && at <= now { Some(at) } else { None },
        None => None,
    };
    match (fenced, keyed) {
        (Some(fenced), Some(keyed)) => Some(if fenced < keyed { keyed } else { fenced }),
        (Some(at), None) | (None, Some(at)) => Some(at),
        (None, None) => None,
    }
}

/// Whether a member may be given work. Its lease ends at `expires`, and that moment is no longer in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !draining && expires > now && reads_schemas))]
pub(crate) fn takes_work(draining: bool, expires: i64, now: i64, reads_schemas: bool) -> bool {
    !draining && expires > now && reads_schemas
}

/// Whether the loss that was recorded first answers a later call. A call that cannot tell the cut any more leaves the
/// recorded one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same || (same_successor && !tells_cut)))]
pub(crate) fn loss_confirms(same: bool, same_successor: bool, tells_cut: bool) -> bool {
    same || (same_successor && !tells_cut)
}

/// The time of a surviving cut. An empty prefix has no batch and so no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if position == 0 { None } else { time })))]
pub(crate) fn surviving_time(position: u64, time: Option<i64>) -> Option<i64> {
    if position == 0 { None } else { time }
}
