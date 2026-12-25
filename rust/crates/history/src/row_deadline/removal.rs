//! When the deadlines of a row end with it: the one rule of a live erase, of a restore and of a birth.
//!
//! An erase ends every slot of a row where it takes the version that the row shows. A record that removes a row or drops
//! its table leaves a marker in the folded table, and an arm stands unless a marker is later than it. So what a restore or a
//! birth reads back from the folded table is what the live index holds. `verification/verus/deadline_rebuild` mounts this
//! file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::PartialEqSpec};

use rtdb_value::time::EventOp;

/// The commit that wrote an entry of the folded table: its time, then its version.
pub type Written = (i64, Option<i64>);

/// What a row shows at an instant, and what the erases left of it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ShownRow {
    /// No version: none holds then, or the newest one that does is a delete.
    Nothing,
    /// A version that no erase takes.
    Standing,
    /// A version that an erase takes.
    Erased,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use vstd::laws_eq::group_laws_eq;

/// `one` was committed after `other`.
pub open spec fn after(one: Written, other: Written) -> bool {
    one.0 > other.0 || (one.0 == other.0 && match (one.1, other.1) {
        (Some(a), Some(b)) => a > b,
        (Some(_), None) => true,
        (None, _) => false,
    })
}

/// The arm at `armed` stands beside the marker `removed`.
pub open spec fn beside(armed: Written, removed: Option<Written>) -> bool {
    match removed { Some(removed) => !after(removed, armed), None => true }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ShownRow {
    /// The row by its newest version at the instant: `taken` says whether an erase takes it, and is `None` without one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Nothing <==> taken is None,
        out is Erased <==> taken == Some(true),
    ))]
    pub fn of_version(taken: Option<bool>) -> ShownRow {
        match taken {
            None => ShownRow::Nothing,
            Some(true) => ShownRow::Erased,
            Some(false) => ShownRow::Standing,
        }
    }

    /// The row as a read under the erase masks finds it: `op` is what the masks left of its version at the instant.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Standing <==> op == Some(EventOp::Put),
        out is Erased <==> op == Some(EventOp::Redacted),
    ))]
    pub fn of_masked(op: Option<EventOp>) -> ShownRow {
        match op {
            Some(EventOp::Put) => ShownRow::Standing,
            Some(EventOp::Redacted) => ShownRow::Erased,
            Some(EventOp::Delete) | Some(EventOp::Erase) | None => ShownRow::Nothing,
        }
    }

    /// Whether the row keeps its deadlines. A row whose valid time ended keeps them until a record removes it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(self is Erased)))]
    pub fn keeps_deadlines(self) -> bool {
        match self {
            ShownRow::Erased => false,
            ShownRow::Nothing | ShownRow::Standing => true,
        }
    }
}

/// Whether a row still has a version, each entry of `taken` saying whether an erase takes that one. A record or a mask that
/// leaves none ends every slot of the row, so no slot of the index keeps the key of a row that an erase took whole. The
/// receipt of a purge rests on that: the review of the deadline copies takes the committed slots as they are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exists|v: int| 0 <= v < taken@.len() && !#[trigger] taken@[v]))]
pub fn names_row(taken: &[bool]) -> bool {
    let mut v = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant v <= taken@.len(), forall|w: int| 0 <= w < v ==> #[trigger] taken@[w],
        decreases taken@.len() - v,
    ))]
    while v < taken.len() {
        if !taken[v] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!taken@[v as int]); }
            return true;
        }
        v += 1;
    }
    false
}

/// Whether the slot armed at `armed` stands beside the newest removal of its row and the newest drop of its table. Within
/// one commit the removals come first, so its own arms stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> beside(armed, row) && beside(armed, table)))]
pub fn stands(armed: Written, row: Option<Written>, table: Option<Written>) -> bool {
    !removed_after(armed, row) && !removed_after(armed, table)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !beside(armed, removed)))]
fn removed_after(armed: Written, removed: Option<Written>) -> bool {
    match removed {
        None => false,
        Some((time, version)) => time > armed.0 || (time == armed.0 && match (version, armed.1) {
            (Some(removed), Some(armed)) => removed > armed,
            (Some(_), None) => true,
            (None, _) => false,
        }),
    }
}

/// Whether a deadline timestamp in microseconds is valid (non-negative).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at_micros >= 0)))]
pub fn valid_time(at_micros: i64) -> bool {
    at_micros >= 0
}

/// Whether an arming recorded at `written` was written strictly above `floor` (or has no recorded write version).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match written { Some(at) => at > floor, None => true },
))]
pub fn written_above(written: Option<u64>, floor: u64) -> bool {
    match written {
        Some(at) => at > floor,
        None => true,
    }
}

/// The exclusive end byte of a namespace tag, or `None` for the maximum tag `u8::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if tag < u8::MAX { Some((tag + 1) as u8) } else { None },
))]
pub fn next_namespace_byte(tag: u8) -> Option<u8> {
    if tag < u8::MAX { Some(tag + 1) } else { None }
}

#[cfg(verus_keep_ghost)]
verus! {
/// All-zero 16-byte event id.
pub open spec fn zero_id() -> Seq<u8> { Seq::new(16, |_i: int| 0u8) }
}

/// Ensures a derived replacement event id is neither all-zero nor equal to `previous`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ != zero_id(),
    out@ != previous@,
    (id@ != zero_id() && id@ != previous@) ==> out@ == id@,
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves index 0 is in bounds of [u8; 16].")]
pub fn fallback_id_nonzero(mut id: [u8; 16], previous: [u8; 16]) -> [u8; 16] {
    let zero = [0u8; 16];
    #[cfg(verus_keep_ghost)]
    proof! { assert(zero@ =~= zero_id()); }
    let b0 = id[0];
    let b1 = b0 ^ 1;
    let b2 = b1 ^ 2;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(b1 == (b0 ^ 1u8) && b2 == ((b0 ^ 1u8) ^ 2u8) && b1 != b0 && b2 != b0 && b2 != b1) by (bit_vector)
            requires b1 == (b0 ^ 1u8), b2 == (b1 ^ 2u8);
    }
    let bad = id == zero || id == previous;
    #[cfg(verus_keep_ghost)]
    proof! {
        if id.eq_spec(&zero) { assert(id@ =~= zero@); }
        if id.eq_spec(&previous) { assert(id@ =~= previous@); }
    }
    if bad {
        id[0] = b1;
        if id == zero || id == previous {
            id[0] = b2;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if id@ == zero@ { assert(id == zero); }
        if id@ == previous@ { assert(id == previous); }
    }
    id
}

#[cfg(verus_keep_ghost)]
verus! {

/// Escapes `bytes` by doubling each `0x00` byte as `0x00 0xFF`.
#[verifier::opaque]
pub open spec fn escaped(bytes: Seq<u8>) -> Seq<u8>
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        Seq::empty()
    } else {
        let last = bytes.last();
        escaped(bytes.drop_last()) + if last == 0u8 { seq![0u8, 0xFFu8] } else { seq![last] }
    }
}

}

/// Appends the zero-escaped encoding of `bytes` (`0x00` -> `0x00 0xFF`) onto `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(key)@ == old(key)@ + escaped(bytes@),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub fn escape_into(key: &mut Vec<u8>, bytes: &[u8]) {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(escaped); }
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes@.len(),
            key@ == old(key)@ + escaped(bytes@.take(i as int)),
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        let byte = bytes[i];
        key.push(byte);
        if byte == 0 {
            key.push(0xFF);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(escaped);
            let next = bytes@.take((i + 1) as int);
            assert(next.drop_last() =~= bytes@.take(i as int));
            assert(next.last() == byte);
            assert(key@ =~= old(key)@ + escaped(next));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(bytes@.len() as int) =~= bytes@); }
}

/// Whether a row matches a `RowRange`'s table filter and half-open `[start, end)` key bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_table && ge_start && lt_end)))]
pub fn slot_key_in_range(same_table: bool, ge_start: bool, lt_end: bool) -> bool {
    same_table && ge_start && lt_end
}

/// Computes the exclusive end index `[first, first + n)` of a non-empty Merkle range proof within `size`, or `None`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> n > 0 && end as int == first as int + n as int && end <= size,
    out is None ==> n == 0 || first as int + n as int > size as int,
))]
pub fn range_proof_end(first: u64, n: u64, size: u64) -> Option<u64> {
    if n == 0 {
        return None;
    }
    match first.checked_add(n) {
        Some(end) if end <= size => Some(end),
        _ => None,
    }
}

/// Whether a decoded Merkle `TreeRoot` respects `max_leaves` and uses the canonical empty root when empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (size <= max_leaves && (size != 0 || root_is_empty)),
))]
pub fn tree_root_valid(size: u64, max_leaves: u64, root_is_empty: bool) -> bool {
    size <= max_leaves && (size != 0 || root_is_empty)
}

/// The exclusive end index `first + n` of a range proof over `n` leaves, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> end as int == first as int + n as int,
    out is None ==> first as int + n as int > u64::MAX as int,
))]
pub fn merkle_run_end(first: u64, n: usize) -> Option<u64> {
    first.checked_add(n as u64)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_erase_ends_the_deadlines_of_the_version_that_the_row_shows() {
        assert!(!ShownRow::of_version(Some(true)).keeps_deadlines());
        assert!(ShownRow::of_version(Some(false)).keeps_deadlines());
        assert!(ShownRow::of_version(None).keeps_deadlines(), "an erase of an older version ends nothing");
        assert!(!ShownRow::of_masked(Some(EventOp::Redacted)).keeps_deadlines());
        assert!(ShownRow::of_masked(Some(EventOp::Put)).keeps_deadlines());
        assert!(ShownRow::of_masked(None).keeps_deadlines(), "a row whose valid time ended was not removed");
    }

    #[test]
    fn a_row_has_its_name_as_long_as_one_version_stands() {
        assert!(names_row(&[true, false, true]));
        assert!(!names_row(&[true, true]));
        assert!(!names_row(&[]));
    }

    #[test]
    fn a_later_removal_ends_an_arm_and_one_of_the_same_commit_does_not() {
        let at = |time, version| (time, Some(version));
        assert!(stands(at(10, 2), Some(at(10, 2)), None));
        assert!(!stands(at(10, 1), Some(at(10, 2)), None));
        assert!(!stands(at(10, 1), None, Some(at(11, 2))));
        assert!(stands(at(10, 3), Some(at(10, 2)), Some(at(9, 1))));
        assert!(!stands((10, None), Some(at(10, 0)), None));
    }
}
