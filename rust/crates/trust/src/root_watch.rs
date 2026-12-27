//! What a node may still take for the roots of its pool, and at what time it judges a proof.
//!
//! A read of the registers replaces what is held only where it reaches every version that the node was told of. The time of
//! a judgment never runs back, although the host's wall clock may. The Verus area `root_watch` proves both.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::capability::RootVersions;

/// The last set that was held, against the one that was just read.
#[derive(Clone, Copy)]
pub(crate) struct Last {
    pub(crate) versions: RootVersions,
    /// The cell, the pool and the register stream are the same.
    pub(crate) same_place: bool,
    pub(crate) same_content: bool,
}

/// What a read of the registers is to the holder.
#[derive(Clone, Copy)]
pub(crate) enum Offered {
    /// It is behind what the holder was told of, or it is of another place. Nothing changes.
    Ignored,
    /// It has the versions of the set that is held and another content. Neither is believed.
    Contradicts,
    /// It is what the registers hold now.
    Taken,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn behind(required: RootVersions, read: RootVersions, last: Option<Last>) -> bool {
    !read.reaches(required) || (last matches Some(last) && !last.same_place)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ignored <==> behind(required, read, last),
        out is Contradicts <==> !behind(required, read, last)
            && (last matches Some(held) && held.versions == read && !held.same_content),
))]
pub(crate) fn offered(required: RootVersions, read: RootVersions, last: Option<Last>) -> Offered {
    if !read.reach(required) {
        return Offered::Ignored;
    }
    match last {
        None => Offered::Taken,
        Some(held) => {
            if !held.same_place {
                Offered::Ignored
            } else if held.versions.cell == read.cell && held.versions.signer == read.signer && !held.same_content {
                Offered::Contradicts
            } else {
                Offered::Taken
            }
        }
    }
}

/// What a holder needs once it was told that the registers hold `told`, where that is more than it needed before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> required.reaches(told),
        out matches Some(next) ==> next.reaches(told) && next.reaches(required),
))]
pub(crate) fn told_of(required: RootVersions, told: RootVersions) -> Option<RootVersions> {
    if required.reach(told) {
        return None;
    }
    let next = required.join(told);
    #[cfg(verus_keep_ghost)]
    proof! { assert(next.reaches(next)); }
    Some(next)
}

/// The wall clock as it was read once, and the time that the monotonic clock counted since, in microseconds rounded up.
#[derive(Clone, Copy)]
pub(crate) struct Sampled {
    pub(crate) wall: i64,
    pub(crate) since: u64,
}

/// The time at which a proof is judged, and whether this reading of the wall clock is the one to go on from.
#[derive(Clone, Copy)]
pub(crate) struct Judged {
    pub(crate) at: i64,
    pub(crate) renews: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Where the earlier reading has got to by now. A sum past the greatest time is that time, at which every proof has ended.
pub(crate) open spec fn carried(before: Sampled) -> int {
    if before.wall + before.since > i64::MAX { i64::MAX as int } else { before.wall + before.since }
}

} // verus!

/// The later of what the wall clock says and what the earlier reading has got to.
///
/// A wall clock that once jumped ahead is believed until the process starts again: from then on proofs that end within the
/// jump are refused, and none lasts longer. The caller raises `wall` to the keepers' witnessed
/// time first, and that is a lower bound, so it cannot show that the wall is ahead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.at >= wall,
        before matches Some(before) ==> out.at >= carried(before),
        out.at == wall || (before matches Some(before) && out.at == carried(before)),
        out.renews ==> out.at == wall,
        before is None ==> out.renews,
))]
pub(crate) fn judged(wall: i64, before: Option<Sampled>) -> Judged {
    match before {
        None => Judged { at: wall, renews: true },
        Some(before) => {
            let sum = before.wall as i128 + before.since as i128;
            let reached = if sum > i64::MAX as i128 { i64::MAX } else { sum as i64 };
            if wall <= reached { Judged { at: reached, renews: false } } else { Judged { at: wall, renews: true } }
        }
    }
}

/// How long a proof that ends at `expires` lasts from `at` on, in microseconds. One that has ended lasts no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> at < expires,
        out matches Some(micros) ==> micros > 0 && at + micros == expires,
))]
pub(crate) fn left(expires: i64, at: i64) -> Option<u64> {
    if at < expires { Some((expires as i128 - at as i128) as u64) } else { None }
}

/// Whether an opened pool signer may be installed into the current root observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_fresh && within_refresh && slot_matches),
))]
pub(crate) fn signer_install_allowed(is_fresh: bool, within_refresh: bool, slot_matches: bool) -> bool {
    is_fresh && within_refresh && slot_matches
}

/// Whether two 16-byte database identifiers are equal byte-for-byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
pub(crate) fn same_id16(left: &[u8; 16], right: &[u8; 16]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            forall|k: int| 0 <= k < i ==> #[trigger] left@[k] == right@[k],
        decreases 16 - i,
    ))]
    while i < 16 {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether a capability's coverage may cover `asked_id`: always when covering the cell or key ranges (`None`),
/// or only when its covered database id matches `asked_id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match covered_id { Some(id) => id@ == asked_id@, None => true },
))]
pub(crate) fn may_cover_database(covered_id: Option<&[u8; 16]>, asked_id: &[u8; 16]) -> bool {
    match covered_id {
        Some(id) => same_id16(id, asked_id),
        None => true,
    }
}

pub(crate) enum RefreshEvent {
    Cancelled,
    ReadFailed,
    ReadTimeout,
    Requested,
    SignerOpened,
    SignerFailed,
    SignerTimeout,
}

pub(crate) enum Backstop<D> {
    FromStart(D),
    FromNow(D),
    Immediate,
}

/// A failed register read needs a retry. Once roots are installed, custody cannot delay a new request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match event {
        RefreshEvent::ReadFailed | RefreshEvent::ReadTimeout => Backstop::FromNow(retry),
        RefreshEvent::Requested => Backstop::Immediate,
        RefreshEvent::Cancelled | RefreshEvent::SignerOpened | RefreshEvent::SignerFailed | RefreshEvent::SignerTimeout =>
            Backstop::FromStart(period),
    }),
))]
pub(crate) fn backstop<D>(event: RefreshEvent, period: D, retry: D) -> Backstop<D> {
    match event {
        RefreshEvent::Requested => Backstop::Immediate,
        RefreshEvent::ReadFailed | RefreshEvent::ReadTimeout => Backstop::FromNow(retry),
        RefreshEvent::Cancelled | RefreshEvent::SignerOpened | RefreshEvent::SignerFailed | RefreshEvent::SignerTimeout =>
            Backstop::FromStart(period),
    }
}
