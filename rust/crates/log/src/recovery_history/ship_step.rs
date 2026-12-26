//! What stands under a name of the recovery history, and which exported chunk may be copied there.
//!
//! A name takes one object for good. Its retirement leaves an empty one, so a copy that was still on its way when the name
//! was retired never lands.
//!
//! `verification/verus/shipped_copy` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::stretch::Stretch;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const CHUNK_RECORDS: u64 = 16;

/// Shipping and retirement name exactly the same range, including the empty segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 0 < base <= end + 1 && end + 1 <= base + limit,
        out matches Some(all) ==> all.wf() && all.edges() == (base - 1, end as int),
))]
pub(super) fn extent(base: u64, end: u64, limit: u64) -> Option<Stretch> {
    let all = Stretch::new(base, end)?;
    if all.len() > limit { None } else { Some(all) }
}

/// The returned range and the remainder partition the unconsumed suffix without a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(rest).wf(),
    ensures
        final(rest).wf(),
        final(rest).edges().1 == old(rest).edges().1,
        out is None <==> old(rest).edges().0 == old(rest).edges().1,
        out is None ==> final(rest).edges() == old(rest).edges(),
        out matches Some((first, last)) ==> {
            &&& first == old(rest).edges().0 + 1
            &&& first <= last <= old(rest).edges().1
            &&& last == final(rest).edges().0
            &&& last - first < 16
            &&& last < old(rest).edges().1 ==> last - first == 15
        },
))]
pub(super) fn take_chunk(rest: &mut Stretch) -> Option<(u64, u64)> {
    let (chunk, after) = rest.cut(CHUNK_RECORDS);
    *rest = after;
    chunk.ends()
}

/// Even a well-formed successor must name the same segment within the same database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_database && id == named && base == named_base && same_members),
))]
pub(super) fn predecessor(
    same_database: bool, id: u128, named: u128, base: u64, named_base: u64, same_members: bool,
) -> bool {
    same_database && id == named && base == named_base && same_members
}

pub(super) enum Stands {
    Nothing,
    Retired,
    /// The copy that was looked for.
    Shipped,
    /// Another object.
    Other,
}

/// `object` holds whether the stored object is empty and whether it is equal to the copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> object is None,
        out is Retired <==> (object matches Some((empty, _)) && empty),
        out is Shipped <==> object == Some((false, true)),
))]
pub(super) fn stands(object: Option<(bool, bool)>) -> Stands {
    match object {
        None => Stands::Nothing,
        Some((true, _)) => Stands::Retired,
        Some((false, true)) => Stands::Shipped,
        Some((false, false)) => Stands::Other,
    }
}

/// Whether the dense export starts at this object's name, stays within the
/// requested count and finishes at the end used by its retirement journal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (linked && 0 < records <= asked && in_order)))]
pub(super) fn continues(linked: bool, records: usize, asked: usize, in_order: bool) -> bool {
    linked && records > 0 && records <= asked && in_order
}

/// A keeper export is dense. Its endpoints must agree with the chunk and its count must fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        0 < first <= last && last - first < 16 && start == Some(first) && finish == Some(last)
            && 0 < records <= last - first + 1
    ),
))]
pub(super) fn exported(first: u64, last: u64, start: Option<u64>, finish: Option<u64>, records: usize) -> bool {
    if first == 0 || last < first || last - first >= CHUNK_RECORDS { return false; }
    let linked = matches!(start, Some(at) if at == first);
    let in_order = matches!(finish, Some(at) if at == last);
    continues(linked, records, (last - first + 1) as usize, in_order)
}

/// Whether the installed successor speaks for a segment and its fence for its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (sound && linked && same_end)))]
pub(super) fn may_ship(sound: bool, linked: bool, same_end: bool) -> bool { sound && linked && same_end }
