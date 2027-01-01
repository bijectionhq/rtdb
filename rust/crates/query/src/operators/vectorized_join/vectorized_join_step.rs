//! Flat join eligibility, shared index sizing and build-row chains.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Link { Start(u32), Extend(usize) }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn allocation(size: int) -> Option<usize> {
    if 0 <= size <= usize::MAX { Some(size as usize) } else { None }
}

pub open spec fn buildable(boolean: bool, uniform: bool, rows: usize) -> bool {
    !boolean && uniform && rows <= 2147483647
}

pub open spec fn link(first: Option<usize>, row: usize) -> Link {
    match first {
        None => Link::Start(0),
        Some(head) => if row == head { Link::Start(1) } else { Link::Extend(head) },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows > 0,
))]
pub(crate) fn nonempty(rows: usize) -> bool {
    rows != 0
}

/// Both join indexes number only a signed count of build rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows <= i32::MAX,
    out matches Some(count) ==> count == rows,
))]
pub(crate) fn indexed_rows(rows: usize) -> Option<u32> {
    if rows > i32::MAX as usize { None } else { Some(rows as u32) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if buildable(boolean, uniform, rows) { Some(rows as u32) } else { None },
))]
pub(crate) fn build_rows(boolean: bool, uniform: bool, rows: usize) -> Option<u32> {
    if boolean || !uniform { None } else { indexed_rows(rows) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes { hashed } else { word },
))]
pub(crate) fn slot_width(bytes: bool, hashed: usize, word: usize) -> usize {
    if bytes { hashed } else { word }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(count * width),
))]
pub(crate) fn array_bytes(count: usize, width: usize) -> Option<usize> {
    count.checked_mul(width)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(rows + slots + 256),
))]
fn index_bytes(rows: usize, slots: usize) -> Option<usize> {
    match rows.checked_add(slots) {
        Some(total) => total.checked_add(256),
        None => None,
    }
}

/// The retained index holds the full slot table, even when many rows share a chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(rows * row_width + slots * slot_width + 256),
))]
pub(crate) fn index_storage(rows: usize, row_width: usize, slots: usize, slot_width: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rows * row_width >= 0) by (nonlinear_arith) requires rows >= 0, row_width >= 0;
        assert(slots * slot_width >= 0) by (nonlinear_arith) requires slots >= 0, slot_width >= 0;
    }
    let records = match array_bytes(rows, row_width) { Some(n) => n, None => return None };
    let table = match array_bytes(slots, slot_width) { Some(n) => n, None => return None };
    index_bytes(records, table)
}

/// A slot collision alone never identifies the candidate chain.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == wanted))]
pub(crate) fn hash_matches(held: u32, wanted: u32) -> bool {
    held == wanted
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HashChain<V> {
    Start { vacancy: V, hash: u32, first: usize },
    Extend(usize),
}

/// A repeated hash keeps the first row as the chain head.
/// A new hash belongs in the vacancy returned by this search, with the unmixed hash for later probes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match found {
        Ok(head) => HashChain::Extend(head),
        Err(slot) => HashChain::Start { vacancy: slot, hash: key, first: row },
    },
))]
pub(crate) fn hash_chain<V>(found: Result<usize, V>, key: u32, row: usize) -> HashChain<V> {
    match found {
        Ok(head) => HashChain::Extend(head),
        Err(vacancy) => HashChain::Start { vacancy, hash: key, first: row },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == link(first, row),
))]
pub(crate) fn row_link(first: Option<usize>, row: usize) -> Link {
    match first {
        None => Link::Start(0),
        Some(head) => if head == row { Link::Start(1) } else { Link::Extend(head) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count < u32::MAX,
    ensures out == count + 1,
))]
pub(crate) fn next_count(count: u32) -> u32 {
    count + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if value { 1u64 } else { 0u64 },
))]
pub(crate) fn boolean_word(value: bool) -> u64 {
    if value { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same != Some(false),
))]
pub(crate) fn probe_kind(same: Option<bool>) -> bool {
    match same { None => true, Some(equal) => equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> stored != probe,
))]
pub(crate) fn word_matches(stored: u64, probe: u64) -> bool {
    stored == probe
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_new_hash_keeps_its_vacancy_and_duplicates_keep_its_first_row() {
        assert_eq!(
            hash_chain(Err("wrapped"), u32::MAX, 7),
            HashChain::Start { vacancy: "wrapped", hash: u32::MAX, first: 7 },
        );
        assert_eq!(hash_chain::<&str>(Ok(7), u32::MAX, 20), HashChain::Extend(7));
    }

    #[test]
    fn a_join_index_admits_the_last_signed_row_and_the_last_byte() {
        let last = i32::MAX as usize;
        assert_eq!(indexed_rows(last), Some(i32::MAX as u32));
        assert_eq!(indexed_rows(last + 1), None);
        assert_eq!(build_rows(false, true, last + 1), None);
        assert_eq!(index_storage(3, 5, 1, usize::MAX - 271), Some(usize::MAX));
        assert_eq!(index_storage(3, 5, 1, usize::MAX - 270), None);
        assert_eq!(index_storage(2, usize::MAX, 0, 0), None);
        assert_eq!(index_storage(0, 0, 2, usize::MAX), None);
        assert!(hash_matches(u32::MAX, u32::MAX));
        assert!(!hash_matches(u32::MAX, 0x7fff_ffff));
    }
}

/// Check the endpoints before scanning the interior pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (first == 0 && power_of_two && tail <= width),
))]
pub(super) fn block_candidate(first: usize, power_of_two: bool, tail: usize, width: usize) -> bool {
    first == 0 && power_of_two && tail <= width
}

/// Only a full interior permits addressing rows by a mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (uniform && width > 0),
    out matches Some(mask) ==> mask + 1 == width,
))]
pub(super) fn block_mask(width: usize, uniform: bool) -> Option<usize> {
    if uniform { width.checked_sub(1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if explicit { pair_bytes } else { 0 },
))]
pub(super) fn position_width(explicit: bool, pair_bytes: usize) -> usize {
    if explicit { pair_bytes } else { 0 }
}

/// Only offsets representable by both the signed subtraction and the native index are usable.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (0 <= value - base <= i64::MAX && value - base <= usize::MAX),
    out matches Some(index) ==> index == value - base,
))]
pub(super) fn direct_offset(value: i64, base: i64) -> Option<usize> {
    match value.checked_sub(base) {
        Some(delta) if delta >= 0 && delta as u64 <= usize::MAX as u64 => Some(delta as usize),
        Some(_) | None => None,
    }
}

/// A reversed interval marks the empty prefix. Once broken, consecutiveness cannot be restored.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if value < low { value } else { low },
    out.1 == if value > high { value } else { high },
    out.2 <==> (consecutive && (low > high || value == high + 1)),
))]
pub(super) fn extend_span(low: i64, high: i64, consecutive: bool, value: i64) -> (i64, i64, bool) {
    let ordered = consecutive && (low > high || high.checked_add(1) == Some(value));
    (if value < low { value } else { low }, if value > high { value } else { high }, ordered)
}

/// An all-null build needs no slots. A wider span than the hash table uses hashing.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    low > high ==> out == Some(0usize),
    low <= high ==> ((out is Some) <==> high - low < size),
    out matches Some(len) ==> (low <= high ==> len == high - low + 1),
))]
pub(super) fn span_slots(low: i64, high: i64, size: usize) -> Option<usize> {
    if low > high { return Some(0); }
    let distance = high as i128 - low as i128;
    if distance >= size as i128 { None } else { Some(distance as usize + 1) }
}
