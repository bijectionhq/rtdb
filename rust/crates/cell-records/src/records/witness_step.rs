//! What a record or a head annex proves about the database that asks. Verus area `record_witness`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a caller owns a reserved birth. A birth whose id the caller chose is held for a time, and every key of the same
/// principal owns it then.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_key || (held && same_principal)))]
pub(crate) fn owns_birth(same_key: bool, held: bool, same_principal: bool) -> bool {
    same_key || (held && same_principal)
}

/// The time in microseconds until which a birth asked at `now` milliseconds is held, or the nearest that can be stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    i64::MIN <= now * 1000 + kept <= i64::MAX ==> out == now * 1000 + kept,
    now * 1000 + kept > i64::MAX ==> out == i64::MAX,
    now * 1000 + kept < i64::MIN ==> out == i64::MIN,
))]
pub(crate) fn held_until(now: i64, kept: i64) -> i64 {
    let until = now as i128 * 1000 + kept as i128;
    if until > i64::MAX as i128 { i64::MAX } else if until < i64::MIN as i128 { i64::MIN } else { until as i64 }
}

/// When a birth was asked that is held until `until`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if until - kept < i64::MIN { i64::MIN as int } else if until - kept > i64::MAX { i64::MAX as int } else { until - kept }),
))]
pub(crate) fn asked_at(until: i64, kept: i64) -> i64 {
    let asked = until as i128 - kept as i128;
    if asked > i64::MAX as i128 { i64::MAX } else if asked < i64::MIN as i128 { i64::MIN } else { asked as i64 }
}

/// Whether a listing of the members proves that one it does not name is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exhaustive && unreadable_names == 0 && unread_members == 0))]
pub(crate) fn proves_absence(exhaustive: bool, unreadable_names: u64, unread_members: usize) -> bool {
    exhaustive && unreadable_names == 0 && unread_members == 0
}

/// How a cut of the authority disposed of one record of the authority before it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Disposed { Fenced, Retired, CarriedOn }

/// Whether the disposal fits the record. Who holds the authority is fenced, and only that. A revocation is never retired,
/// as the principal would be admitted again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> proved && match how {
        Disposed::Fenced => holder,
        Disposed::Retired => !holder && !revocation,
        Disposed::CarriedOn => !holder,
    },
))]
pub(crate) fn disposes(how: Disposed, holder: bool, revocation: bool, proved: bool) -> bool {
    proved && match how {
        Disposed::Fenced => holder,
        Disposed::Retired => !holder && !revocation,
        Disposed::CarriedOn => !holder,
    }
}

/// The place of a head: its version and its recorded end.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct HeadPlace {
    pub(crate) version: u64,
    pub(crate) position: u64,
}

/// Whether the fence of a suspension covers the head that states it. `own` says that it names the database of the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> own && fence.version <= head.version && fence.position <= head.position,
))]
pub(crate) fn fence_covers(own: bool, fence: HeadPlace, head: HeadPlace) -> bool {
    own && fence.version <= head.version && fence.position <= head.position
}

/// Whether a pending Resume is that of the head: the head did not commit since the cut, and stated the Resume after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> own && cut.position == head.position && cut.version < head.version,
))]
pub(crate) fn resume_covers(own: bool, cut: HeadPlace, head: HeadPlace) -> bool {
    own && cut.position == head.position && cut.version < head.version
}

/// Whether a suspension holds a reader's place: it is not before the fence and not beyond what was verified.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> own && fence.version <= at.version && fence.position <= at.position <= verified_through,
))]
pub(crate) fn suspension_holds(own: bool, fence: HeadPlace, verified_through: u64, at: HeadPlace) -> bool {
    own && fence.version <= at.version && fence.position <= at.position && at.position <= verified_through
}
