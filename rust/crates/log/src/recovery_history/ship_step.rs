//! What stands under a name of the recovery history, and which exported chunk may be copied there.
//!
//! A name takes one object for good. Its retirement leaves an empty one, so a copy that was still on its way when the name
//! was retired never lands.
//!
//! `verification/verus/shipped_copy` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::stretch::Stretch;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const CHUNK_RECORDS: u64 = 16;

/// Bound both the slots and the number of simultaneous provider calls per segment.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const RETIRE_CHUNKS: u64 = 64;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const RETIRE_RECORDS: u64 = RETIRE_CHUNKS * CHUNK_RECORDS;

/// Both genesis and record lengths occupy one unsigned word in the stored object.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes <= u32::MAX,
    out matches Some(length) ==> length == bytes,
))]
pub(super) fn wire_length(bytes: usize) -> Option<u32> {
    if bytes > u32::MAX as usize { None } else { Some(bytes as u32) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Supply<S, T> {
    Chunk(S, T),
    Complete,
    Missing,
    Extra,
}

/// The manifest may be published only at simultaneous exhaustion of the two streams.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Complete <==> slot is None && exported is None,
    out is Extra <==> slot is None && exported is Some,
    out is Missing <==> slot is Some && exported is None,
    out is Chunk <==> slot is Some && exported is Some,
    out matches Supply::Chunk(range, records) ==> slot == Some(range) && exported == Some(records),
))]
pub(super) fn supply<S, T>(slot: Option<S>, exported: Option<T>) -> Supply<S, T> {
    match (slot, exported) {
        (Some(range), Some(records)) => Supply::Chunk(range, records),
        (None, None) => Supply::Complete,
        (Some(_), None) => Supply::Missing,
        (None, Some(_)) => Supply::Extra,
    }
}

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

/// Only a retirement may claim a name with zero bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes > 0)))]
pub(super) fn payload(bytes: usize) -> bool { bytes != 0 }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retirement<T> {
    Already,
    Create,
    Replace(T),
}

/// An absent name still needs a tombstone. A replacement must target the exact object read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Create <==> object is None,
    out is Already <==> (object matches Some((length, _)) && length == 0),
    out is Replace <==> (object matches Some((length, _)) && length > 0),
    object matches Some((length, tag)) ==> (length > 0 ==> out == Retirement::Replace(tag)),
))]
pub(super) fn retirement<T>(object: Option<(usize, T)>) -> Retirement<T> {
    match object {
        None => Retirement::Create,
        Some((length, tag)) => {
            if payload(length) { Retirement::Replace(tag) } else { Retirement::Already }
        }
    }
}

pub(super) enum RetirementReply {
    Retired,
    Lost,
    Ambiguous,
}

/// Only a confirmed tombstone ends the loop.
/// Losing a comparison cannot settle an earlier unanswered write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> reply is Retired,
    out matches Some(next) ==> next == (uncertain || reply is Ambiguous),
))]
pub(super) fn retirement_reply_step(uncertain: bool, reply: RetirementReply) -> Option<bool> {
    match reply {
        RetirementReply::Retired => None,
        RetirementReply::Lost => Some(uncertain),
        RetirementReply::Ambiguous => Some(true),
    }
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
        out is Other <==> object == Some((false, false)),
))]
pub(super) fn stands(object: Option<(bool, bool)>) -> Stands {
    match object {
        None => Stands::Nothing,
        Some((true, _)) => Stands::Retired,
        Some((false, true)) => Stands::Shipped,
        Some((false, false)) => Stands::Other,
    }
}

/// Each recovery object has exactly the extent used by its retirement journal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (linked && 0 < records && records == asked && in_order),
))]
// lean-link: frame_address = RTDB.Log.FrameAddress.completeExport
pub(super) fn continues(linked: bool, records: usize, asked: usize, in_order: bool) -> bool {
    linked && records > 0 && records == asked && in_order
}

/// Positions are implicit on disk. Check every slot before dropping its position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < first && first + offset == point),
))]
// lean-link: frame_address = RTDB.Log.FrameAddress.exportSlot
pub(super) fn export_slot(first: u64, offset: usize, point: u64) -> bool {
    first > 0 && point >= first && point - first == offset as u64
}

/// Both endpoints and the exact count must agree, including for a short final chunk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        0 < first <= last && last - first < 16 && start == Some(first) && finish == Some(last)
            && records == last - first + 1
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn both_sources_must_end_together() {
        assert!(matches!(supply(Some(7), Some(8)), Supply::Chunk(7, 8)));
        assert!(matches!(supply::<_, u64>(Some(7), None), Supply::Missing));
        assert!(matches!(supply::<u64, _>(None, Some(8)), Supply::Extra));
        assert!(matches!(supply::<u64, u64>(None, None), Supply::Complete));
    }

    #[test]
    fn record_lengths_never_wrap() {
        assert_eq!(wire_length(0), Some(0));
        assert_eq!(wire_length(u32::MAX as usize), Some(u32::MAX));
        if let Some(longer) = (u32::MAX as usize).checked_add(1) {
            assert_eq!(wire_length(longer), None);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (uncertain || ambiguous),
))]
pub(super) fn prior_unknown(uncertain: bool, ambiguous: bool) -> bool {
    uncertain || ambiguous
}

/// The inclusive last position of the named full window, widened before arithmetic.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out + 1 == base + (window + 1) * 1024,
))]
pub(super) fn retired_through(base: u64, window: u64) -> u128 {
    base as u128 + (window as u128 + 1) * RETIRE_RECORDS as u128 - 1
}
