//! What a pin at a time concludes from the range, the held pin and the witnesses that it reads.
//!
//! `verification/verus/w22_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The history that a read can open holds this time. A feed hold is taken at a cursor, so the head's time does not bound it.
pub open spec fn restorable(time: int, from: int, through: int, feed: bool) -> bool {
    from <= time && (feed || time <= through)
}

/// The witness `newest` says no more than `judged`. No witness says nothing.
pub open spec fn says_no_more(newest: Option<i64>, judged: Option<i64>) -> bool {
    match (newest, judged) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(newest), Some(judged)) => newest <= judged,
    }
}

pub open spec fn later(one: u64, other: u64) -> u64 { if one >= other { one } else { other } }

}

/// Whether a pin at `time` would hold history that no read can open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !restorable(time as int, from as int, through as int, feed)))]
pub(crate) fn is_outside(time: i64, from: i64, through: i64, feed: bool) -> bool {
    time < from || (!feed && time > through)
}

/// Whether a pin asks for the hold that its name has already, so that it renews that record. Each of the two holds is told by
/// its time and its cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == asked && same_class))]
pub(crate) fn renews(held: (i64, Option<u64>), asked: (i64, Option<u64>), same_class: bool) -> bool {
    let same_cursor = match (held.1, asked.1) {
        (Some(held), Some(asked)) => held == asked,
        (None, None) => true,
        _ => false,
    };
    held.0 == asked.0 && same_cursor && same_class
}

/// Whether a refused append stays refused. The witness has not moved since the pin was judged, so judging it again would end
/// the same way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> says_no_more(newest, judged)))]
pub(crate) fn is_judged_again_in_vain(newest: Option<i64>, judged: Option<i64>) -> bool {
    match (newest, judged) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(newest), Some(judged)) => newest <= judged,
    }
}

/// Whether the bound that an append came too late for is the expiry of its pin, and not an earlier fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before == expires))]
pub(crate) fn is_expiry(before: i64, expires: i64) -> bool { before == expires }

/// Whether the refusal of a request is definite for its pins. `refused` says whether the head shows it, and is `None` where the
/// request placed no pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> refused != Some(false)))]
pub(crate) fn is_definite(refused: Option<bool>) -> bool {
    match refused {
        Some(refused) => refused,
        None => true,
    }
}

/// The last position of a head, whichever of the two reaches further.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(ordered, cut)))]
pub(crate) fn last_position(ordered: u64, cut: u64) -> u64 { if ordered >= cut { ordered } else { cut } }

/// Whether a basis names a batch of this database: it is of the same database, and not past the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && position <= newest))]
pub(crate) fn names_batch(same_database: bool, position: u64, newest: u64) -> bool {
    same_database && position <= newest
}
