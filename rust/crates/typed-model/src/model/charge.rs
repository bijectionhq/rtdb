//! What a submit's envelope charges for a row. The row itself and the Arrow columns that it comes in are charged here, so one row
//! costs the same in both forms. A sum that passes `usize` stays at its greatest value.
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use crate::seen::Seen;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::index_key::ordered_spec;
#[cfg(verus_keep_ghost)]
use rtdb_value::{byte_order_keys::{byte_strings_are_ordered, byte_strings_compare_lexicographically, two_byte_strings}, comparison::same};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The payloads of fixed width.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const BOOL: usize = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const WORD: usize = 8;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const POINT: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DECIMAL: usize = 17;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn capped(sum: int) -> usize { if sum <= usize::MAX { sum as usize } else { usize::MAX } }

/// The row charge adds the two terminator bytes separately.
// lean-link: change_posting = RTDB.Core.ChangePosting.prefixBytes
pub open spec fn prefix_spec(bytes: Seq<u8>) -> int { ordered_spec(bytes).len() as int - 2 }

/// An earlier unit has the bytes of the one at `at`.
pub(crate) open spec fn repeated(units: Seq<&[u8]>, at: int) -> bool { exists|j: int| 0 <= j < at && (#[trigger] units[j])@ == units[at]@ }

/// The bytes of the first `n` units, each unit once. Those of a set of them.
pub(crate) open spec fn distinct_len(units: Seq<&[u8]>, n: int) -> nat
    decreases n,
{
    if n <= 0 { 0 } else { distinct_len(units, n - 1) + if repeated(units, n - 1) { 0 } else { units[n - 1]@.len() } }
}
}

/// `sum` and one more part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == capped(sum + part),
    forall|whole: int| whole >= 0 && sum == #[trigger] capped(whole) ==> out == capped(whole + part),
))]
pub(crate) fn plus(sum: usize, part: usize) -> usize {
    match sum.checked_add(part) {
        Some(sum) => sum,
        None => usize::MAX,
    }
}

/// Encoded bytes before the tuple terminator.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(prefix_spec(bytes@))))]
pub(crate) fn prefix(bytes: &[u8]) -> usize {
    let mut next = 0usize;
    let mut escapes = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.subrange(0, bytes@.len() as int) =~= bytes@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            escapes <= next <= bytes@.len(),
            next + escapes + ordered_spec(bytes@.subrange(next as int, bytes@.len() as int)).len()
                == ordered_spec(bytes@).len(),
        decreases bytes@.len() - next,
    ))]
    while next < bytes.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            let rest = bytes@.subrange(next as int, bytes@.len() as int);
            assert(rest[0] == bytes@[next as int]);
            assert(rest.drop_first() =~= bytes@.subrange(next + 1, bytes@.len() as int));
            reveal_with_fuel(ordered_spec, 2);
        }
        if bytes[next] == 0 { escapes += 1; }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.subrange(next as int, bytes@.len() as int) =~= Seq::<u8>::empty());
        reveal_with_fuel(ordered_spec, 2);
        assert(prefix_spec(bytes@) == bytes@.len() + escapes);
    }
    plus(bytes.len(), escapes)
}

/// A row with a key of `place` and `id`, units and columns of these bytes, and its two times or three.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == capped(place + id + 2 + units + 16 + (if expires { 8int } else { 0int }) + columns),
))]
pub(crate) fn row(place: usize, id: usize, units: usize, expires: bool, columns: usize) -> usize {
    let key = plus(plus(place, id), 2);
    let times = if expires { 24 } else { 16 };
    plus(plus(plus(key, units), times), columns)
}

/// `sum` and a column that is no null, with its name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(sum + name + value)))]
pub(crate) fn named(sum: usize, name: usize, value: usize) -> usize { plus(plus(sum, name), value) }

/// A vector of `dims` floats.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(4 * dims)))]
pub(crate) fn vector(dims: usize) -> usize {
    match dims.checked_mul(4) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

/// How many units are compared one by one. A greater set is ordered first.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const FEW: usize = 8;

/// The units of a row as a list that may repeat one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(distinct_len(units@, units@.len() as int) as int)))]
pub(crate) fn distinct(units: &[&[u8]]) -> usize {
    if units.len() <= FEW { compared(units) } else { ordered(units) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
fn same_bytes(a: &[u8], b: &[u8]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { byte_strings_compare_lexicographically::<0>(); two_byte_strings(a@, b@); }
    matches!(a.cmp(b), Ordering::Equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(distinct_len(units@, units@.len() as int) as int)))]
fn compared(units: &[&[u8]]) -> usize {
    let mut total: usize = 0;
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= units@.len(), total == capped(distinct_len(units@, next as int) as int),
        decreases units@.len() - next,
    ))]
    while next < units.len() {
        let mut found = false;
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant next < units@.len(), at <= next, found == exists|j: int| 0 <= j < at && (#[trigger] units@[j])@ == units@[next as int]@,
            decreases next - at,
        ))]
        while at < next {
            if same_bytes(units[at], units[next]) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(units@[at as int]@ == units@[next as int]@); }
                found = true;
            }
            at += 1;
        }
        if !found { total = plus(total, units[next].len()); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(found == repeated(units@, next as int)); }
        next += 1;
    }
    total
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(distinct_len(units@, units@.len() as int) as int)))]
fn ordered(units: &[&[u8]]) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! { byte_strings_are_ordered(); }
    let mut seen: Seen<&[u8]> = Seen::new();
    let mut total: usize = 0;
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= units@.len(),
            seen.stands(),
            vstd::laws_cmp::obeys_cmp::<&[u8]>(),
            forall|a: &[u8], b: &[u8]| #[trigger] same(a, b) <==> a@ == b@,
            forall|unit: &[u8]| #[trigger] seen.has(unit) == exists|j: int| 0 <= j < next && (#[trigger] units@[j])@ == unit@,
            total == capped(distinct_len(units@, next as int) as int),
        decreases units@.len() - next,
    ))]
    while next < units.len() {
        let unit = units[next];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = seen; }
        if !seen.holds(&unit) {
            seen.enter(unit);
            total = plus(total, unit.len());
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before.has(unit) == repeated(units@, next as int));
            assert forall|other: &[u8]| #[trigger] seen.has(other) == exists|j: int| 0 <= j < next + 1 && (#[trigger] units@[j])@ == other@ by {
                assert(before.has(other) == exists|j: int| 0 <= j < next && (#[trigger] units@[j])@ == other@);
                if unit@ == other@ { assert(units@[next as int]@ == other@); }
                if exists|j: int| 0 <= j < next + 1 && (#[trigger] units@[j])@ == other@ {
                    let j = choose|j: int| 0 <= j < next + 1 && (#[trigger] units@[j])@ == other@;
                    if j < next { assert(before.has(other)); }
                }
            }
        }
        next += 1;
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_charges_each_escape_and_leaves_the_terminator_to_row() {
        for place in [b"".as_slice(), b"plain", b"\0", b"\0a\0\0\xff\0"] {
            let id = b"\0id";
            let key = rtdb_storage_encoding::row_key::row_key(place, id);
            assert_eq!(prefix(place) + 2 + id.len(), key.len());
            assert_eq!(row(prefix(place), id.len(), 0, false, 0), key.len() + 16);
        }
    }

    /// Unrun.
    #[test]
    fn a_unit_is_charged_once_in_a_small_list_and_in_a_long_one() {
        let bytes: Vec<Vec<u8>> = (0..12u8).map(|unit| vec![unit % 5; usize::from(unit % 5) + 1]).collect();
        let units: Vec<&[u8]> = bytes.iter().map(Vec::as_slice).collect();
        assert_eq!((distinct(&units), distinct(&units[..7]), distinct(&units[..2]), distinct(&[])), (15, 15, 3, 0));
        assert_eq!(compared(&units), ordered(&units));
    }

    /// Unrun.
    #[test]
    fn a_row_is_charged_for_its_key_its_times_and_its_columns() {
        assert_eq!((row(1, 2, 4, false, 8), row(1, 2, 4, true, 8), row(1, 2, 4, true, usize::MAX)), (33, 41, usize::MAX));
        assert_eq!((named(1, 2, 3), vector(3), vector(usize::MAX)), (6, 12, usize::MAX));
    }
}
