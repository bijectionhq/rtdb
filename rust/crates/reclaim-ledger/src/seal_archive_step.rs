//! Physical archive range, retention and backwards evidence search rules.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only a missing pack denotes a gap. Preserve every other read failure unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match read {
    Ok(page) => out == Ok(Some(page)),
    Err((missing, error)) => out == if missing { Ok(None) } else { Err(error) },
}))]
pub(super) fn archive_page_step<P, E>(read: Result<P, (bool, E)>) -> Result<Option<P>, E> {
    match read {
        Ok(page) => Ok(Some(page)),
        Err((true, _)) => Ok(None),
        Err((false, error)) => Err(error),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn starts_by(first: u64, through: u64) -> bool {
    through >= first
}

pub open spec fn clipped(last: u64, through: u64) -> u64 {
    if last < through { last } else { through }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (canonical && first > 0 && first <= last),
))]
pub(crate) fn valid_pack_name(canonical: bool, first: u64, last: u64) -> bool {
    canonical && first > 0 && first <= last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if sum + bytes > u64::MAX { u64::MAX } else { (sum + bytes) as u64 },
))]
pub(crate) fn accumulate_bytes(sum: u64, bytes: u64) -> u64 {
    sum.saturating_add(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == a && last == b),
))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.SamePack
pub(crate) fn same_pack(first: u64, last: u64, a: u64, b: u64) -> bool {
    first == a && last == b
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (starts_by(first, at)),
))]
pub(crate) fn search_in_pack(at: u64, first: u64) -> bool {
    at >= first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if before < at { Some(before) } else { None }),
))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.predecessor
pub(crate) fn previous_position(at: u64, before: u64) -> Option<u64> {
    if before < at { Some(before) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (starts_by(first, through)),
))]
pub(crate) fn include_pack(first: u64, through: u64) -> bool {
    first <= through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clipped(last, through),
))]
pub(crate) fn search_end(last: u64, through: u64) -> u64 {
    if last <= through { last } else { through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if prefix_matches && total > prefix_len { Some(prefix_len) } else { None }),
))]
pub(crate) fn manifest_start(prefix_matches: bool, prefix_len: usize, total: usize) -> Option<usize> {
    if prefix_matches && total > prefix_len { Some(prefix_len) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (name@ == canonical@),
))]
pub(crate) fn canonical_spelling(name: &[u8], canonical: &[u8]) -> bool {
    if name.len() != canonical.len() {
        return false;
    }
    let mut left = name.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= name@.len(),
            name@.len() == canonical@.len(),
            forall|i: int| left <= i < name@.len() ==> #[trigger] name@[i] == canonical@[i],
        decreases left,
    ))]
    while left > 0 {
        left -= 1;
        if name[left] != canonical[left] {
            return false;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(name@ =~= canonical@); }
    true
}

/// The cursor is exclusive. No successor lookup is needed at or beyond the requested end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after < through && limit > 0),
))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.NeedsPage
pub(crate) fn needs_page(after: u64, through: u64, limit: usize) -> bool {
    after < through && limit != 0
}

/// Adjacent packs share one page allowance. A hole ends the answer before the later pack.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first <= next && used < limit { Some((limit - used) as usize) } else { None },
))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.packBudget
pub(crate) fn pack_budget(first: u64, next: u64, used: usize, limit: usize) -> Option<usize> {
    if first > next || used >= limit { return None; }
    Some(limit - used)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && next == Some(first)),
))]
pub(super) fn pack_member(next: Option<u64>, first: u64, same_database: bool) -> bool {
    match next { Some(at) => at == first && same_database, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == 33 + 16 * (count as int),
))]
pub(super) fn index_end(count: u32) -> u64 {
    33 + (count as u64) * 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named && count > 0 && first + (count as int) <= last + 1
        && 33 + 16 * (count as int) <= length),
))]
pub(super) fn valid_header(named: bool, first: u64, last: u64, count: u32, length: u64) -> bool {
    named && count != 0 && first <= last && (count as u64) - 1 <= last - first && index_end(count) <= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (trailing == 0 && slots as int == count as int),
))]
pub(super) fn whole_index(slots: usize, trailing: usize, count: u32) -> bool {
    trailing == 0 && slots as u64 == count as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at <= last && match previous { None => at == first, Some(p) => p < at }),
))]
pub(super) fn slot_position(previous: Option<u64>, first: u64, last: u64, at: u64) -> bool {
    if at > last { return false; }
    match previous { None => at == first, Some(p) => at > p }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (from < start + offset <= u64::MAX),
        out matches Some(end) ==> end as int == start + offset,
))]
pub(super) fn slot_end(start: u64, offset: u64, from: u64) -> Option<u64> {
    if offset > u64::MAX - start { return None; }
    let end = start + offset;
    if end > from { Some(end) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == Some(expected)),
))]
pub(super) fn ends_at(actual: Option<u64>, expected: u64) -> bool {
    match actual { Some(end) => end == expected, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (next == Some(first) && first == slot),
))]
pub(super) fn indexed_packet(next: Option<u64>, slot: u64, first: u64) -> bool {
    match next { Some(at) => at == first && first == slot, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length >= end),
))]
pub(super) fn packet_fits(end: usize, length: usize) -> bool {
    end <= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (last <= bound && first == slot && (next is None || next == Some(Some(first)))),
))]
pub(super) fn page_packet(next: Option<Option<u64>>, slot: u64, first: u64, last: u64, bound: u64) -> bool {
    if last > bound { return false; }
    match next { None => first == slot, Some(at) => indexed_packet(at, slot, first) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if past == 0 { 0int } else { past - 1 },
))]
pub(super) fn page_start(past: usize) -> usize {
    if past == 0 { 0 } else { past - 1 }
}

/// Exclusive slot limit, with an empty page when the requested end precedes the starting slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        from <= out,
        out as int == if past <= from { from as int }
            else if past <= from + max { past as int } else { from + max },
))]
pub(super) fn page_end(from: usize, past: usize, max: usize) -> usize {
    if past <= from { return from; }
    if max < past - from { from + max } else { past }
}

/// Translate a nonempty object interval only after checking it against the returned page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if base <= start && start < end && end - base <= length {
            Some(((start - base) as usize, (end - base) as usize))
        } else { None },
        match out {
            Some((lo, hi)) => lo < hi && hi <= length && base + lo == start && base + hi == end,
            None => true,
        },
))]
pub(super) fn page_slice(base: u64, start: u64, end: u64, length: usize) -> Option<(usize, usize)> {
    if start < base || end <= start || end - base > length as u64 { return None; }
    Some(((start - base) as usize, (end - base) as usize))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (through <= last),
))]
pub(super) fn page_complete(last: u64, through: u64) -> bool {
    last >= through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (made == requested), out.1 == (at == first),
))]
pub(super) fn home_candidate(made: u64, requested: u64, at: u64, first: u64) -> (bool, bool) {
    (made == requested, at == first)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low <= high,
    ensures low <= out <= high, 2 * out <= low + high < 2 * out + 2,
))]
pub(super) fn midpoint(low: u64, high: u64) -> u64 {
    low + (high - low) / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) <==> middle == u64::MAX,
        out matches Some(at) ==> at as int == middle + 1,
))]
pub(super) fn search_right(middle: u64) -> Option<u64> {
    if middle == u64::MAX { None } else { Some(middle + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> low < middle,
        out matches Some(at) ==> at + 1 == middle && low <= at,
))]
pub(super) fn search_left(low: u64, middle: u64) -> Option<u64> {
    if middle > low { Some(middle - 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database == owner),
))]
pub(super) fn packet_owner(owner: u128, database: u128) -> bool {
    owner == database
}

/// Only a lost comparison calls for another manifest read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (write == Some(false)),
))]
pub(super) fn retry_manifest(write: Option<bool>) -> bool {
    matches!(write, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if genesis == Some(true) { Some(packet) } else { None },
))]
pub(super) fn birth_packet<T>(genesis: Option<bool>, packet: T) -> Option<T> {
    if matches!(genesis, Some(true)) { Some(packet) } else { None }
}

/// Keep the old candidate on a miss and replace it on a hit.
/// The next interval excludes the midpoint even at either integer boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low <= middle <= high,
    ensures
        out.1 == if below { prior } else { Some(packet) },
        out.0 is Some <==> if below { middle < high } else { low < middle },
        out.0 matches Some((a, b)) ==> (low <= a <= b <= high &&
            if below { a == middle + 1 && b == high } else { a == low && b + 1 == middle }),
))]
pub(super) fn narrow<T>(
    low: u64, middle: u64, high: u64, below: bool, packet: T, prior: Option<T>,
) -> (Option<(u64, u64)>, Option<T>) {
    if below {
        let bounds = match search_right(middle) {
            Some(next) if next <= high => Some((next, high)),
            _ => None,
        };
        (bounds, prior)
    } else {
        let bounds = match search_left(low, middle) {
            Some(end) => Some((low, end)),
            None => None,
        };
        (bounds, Some(packet))
    }
}
