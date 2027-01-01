//! How many bytes the read of an Arrow cell is funded with, and which layouts it takes.
//!
//! A sum that exceeds addressable memory is none, and the caller refuses it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The layout of a run-end encoded column, by its field and its two children.
#[derive(Clone, Copy)]
pub(super) struct Runs {
    pub(super) nullable: bool,
    pub(super) ends_nullable: bool,
    /// The two children have the names that Arrow gives them.
    pub(super) ends_named: bool,
    pub(super) values_named: bool,
    /// The ends are integers of 16, 32 or 64 bits.
    pub(super) ends_count: bool,
    /// The values are encoded again, or of the type that has none.
    pub(super) values_nested: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// This number of bytes, or none where memory has no such address.
pub open spec fn funded(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

/// The bytes of a list, a name or a schema node: a fixed part, and `width` for each of `count` entries.
pub open spec fn listed(count: int, width: int) -> int {
    256 + count * width
}

/// A column of the bottom type that is not nullable has nothing to read, though a copy may skip it.
// lean-link: column_cell = RTDB.Read.ValueColumns.bottomRead
pub open spec fn reads_nothing_spec(empty_type: bool, nullable: bool, copied: bool) -> bool {
    empty_type && !nullable && !copied
}

pub(super) open spec fn plain_runs(runs: Runs) -> bool {
    &&& !runs.nullable && !runs.ends_nullable
    &&& runs.ends_named && runs.values_named
    &&& runs.ends_count && !runs.values_nested
}

}

/// The bytes of `count` entries of `width` bytes beside the fixed part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == funded(listed(count as int, width as int))))]
pub(super) fn listed_bytes(count: usize, width: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 <= count as int * width as int) by (nonlinear_arith) requires count >= 0, width >= 0; }
    match count.checked_mul(width) {
        Some(bytes) => bytes.checked_add(256),
        None => None,
    }
}

/// The bytes that a schema of this size and depth takes while it is built: four times itself on each level.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == funded(schema * depth * 4)))]
pub(super) fn schema_total(schema: usize, depth: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 <= schema as int * depth as int) by (nonlinear_arith) requires schema >= 0, depth >= 0; }
    match schema.checked_mul(depth) {
        Some(bytes) => bytes.checked_mul(4),
        None => None,
    }
}

/// The bytes of a field in the map of a struct: its node, and its name twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == funded(node + 2 * name)))]
pub(super) fn field_bytes(node: usize, name: usize) -> Option<usize> {
    match name.checked_mul(2) {
        Some(names) => node.checked_add(names),
        None => None,
    }
}

/// The bytes of a text or of plain bytes, which may be copied once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == funded(2 * length)))]
pub(super) fn copied_bytes(length: usize) -> Option<usize> {
    if length > usize::MAX / 2 { None } else { Some(length * 2) }
}

/// The number that a fixed width or a fixed length states, or none where it is below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> stated < 0, out matches Some(count) ==> count == stated,
))]
pub(super) fn count_of(stated: i32) -> Option<usize> {
    if stated >= 0 { Some(stated as usize) } else { None }
}

/// How many entries lie from `start` to `end`, or none where these do not lie in order among the `held` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (start <= end && end <= held),
        out matches Some(length) ==> length == end - start,
))]
pub(super) fn span_length(start: usize, end: usize, held: usize) -> Option<usize> {
    if start <= end && end <= held { Some(end - start) } else { None }
}

/// The depth of a schema that has a child of depth `nested`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> nested == usize::MAX,
        out matches Some(deep) ==> deep >= depth && deep > nested && (deep == depth || deep == nested + 1),
))]
pub(super) fn deeper(depth: usize, nested: usize) -> Option<usize> {
    if nested == usize::MAX {
        None
    } else if nested < depth {
        Some(depth)
    } else {
        Some(nested + 1)
    }
}

/// Whether a column has no value that a read could give.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reads_nothing_spec(empty_type, nullable, copied)))]
pub(super) fn reads_nothing(empty_type: bool, nullable: bool, copied: bool) -> bool {
    empty_type && !(nullable || copied)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellAdmission { Outside, Mismatch, Bottom, Inspect }

/// Establish addressability and the field layout before interpreting the cell, even on a copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Outside <==> row >= rows,
    out is Mismatch <==> row < rows && !same,
    out is Bottom <==> row < rows && same && nothing,
    out is Inspect <==> row < rows && same && !nothing,
))]
pub(super) fn admit_cell(row: usize, rows: usize, same: bool, nothing: bool) -> CellAdmission {
    if row >= rows { return CellAdmission::Outside; }
    if !same { return CellAdmission::Mismatch; }
    if nothing { CellAdmission::Bottom } else { CellAdmission::Inspect }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellCharge<P> { Payload, Null, Pad(P) }

/// A copied null needs its child placeholders in the caller's padding mode.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Payload <==> !null,
    out is Null <==> null && copy is None,
    match out { CellCharge::Pad(mode) => null && copy == Some(mode), _ => !null || copy is None },
))]
pub(super) fn cell_charge<P>(null: bool, copy: Option<P>) -> CellCharge<P> {
    if !null { return CellCharge::Payload; }
    match copy {
        Some(mode) => CellCharge::Pad(mode),
        None => CellCharge::Null,
    }
}

/// Check only earlier fields so a field never collides with itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < index ==> #[trigger] call_requires(same_name, (i,)),
    ensures
        out ==> forall|i: usize| i < index ==> #[trigger] call_ensures(same_name, (i,), false),
        !out ==> exists|i: usize| i < index && #[trigger] call_ensures(same_name, (i,), true),
))]
pub(super) fn fresh_field<F: Fn(usize) -> bool>(index: usize, same_name: F) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= index,
            forall|i: usize| i < index ==> #[trigger] call_requires(same_name, (i,)),
            forall|i: usize| i < at ==> #[trigger] call_ensures(same_name, (i,), false),
        decreases index - at,
    ))]
    while at < index {
        if same_name(at) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(at < index && call_ensures(same_name, (at,), true)); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the entries of a map have a key and a value by these names, and neither an entry nor a key can be null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (nullable || key_nullable || !key_named || !value_named),
))]
pub(super) fn entries_stand(nullable: bool, key_nullable: bool, key_named: bool, value_named: bool) -> bool {
    !nullable && !key_nullable && key_named && value_named
}

/// Whether a run-end encoded column has plain ends and plain values under the names of Arrow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> plain_runs(runs)))]
pub(super) fn runs_stand(runs: Runs) -> bool {
    if runs.nullable || runs.ends_nullable {
        return false;
    }
    runs.ends_named && runs.values_named && runs.ends_count && !runs.values_nested
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_copy_skips_bottom_but_never_skips_address_or_layout_checks() {
        assert!(matches!(admit_cell(1, 1, false, true), CellAdmission::Outside));
        assert!(matches!(admit_cell(0, 1, false, true), CellAdmission::Mismatch));
        assert!(matches!(admit_cell(0, 1, true, reads_nothing(true, false, false)), CellAdmission::Bottom));
        assert!(matches!(admit_cell(0, 1, true, reads_nothing(true, false, true)), CellAdmission::Inspect));
        assert!(matches!(cell_charge(true, Some(7)), CellCharge::Pad(7)));
        assert!(matches!(cell_charge(true, None::<u8>), CellCharge::Null));
        assert!(matches!(cell_charge(false, Some(7)), CellCharge::Payload));
    }

    #[test]
    fn collisions_at_either_end_of_the_prefix_are_refused() {
        assert!(fresh_field(0, |_| true));
        assert!(fresh_field(3, |at| at == 3));
        assert!(!fresh_field(3, |at| at == 0));
        assert!(!fresh_field(3, |at| at == 2));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (copy && !view),
))]
pub(crate) fn single_payload(copy: bool, view: bool) -> bool {
    copy && !view
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (primitive || boolean),
))]
pub(crate) fn fixed_range(primitive: bool, boolean: bool) -> bool {
    primitive || boolean
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (empty || scalar),
))]
pub(crate) fn flat_admitted(empty: bool, scalar: bool) -> bool {
    empty || scalar
}

#[test]
fn only_copies_of_non_views_charge_one_payload() {
    assert!(single_payload(true, false));
    assert!(!single_payload(false, false));
    assert!(!single_payload(true, true));
}
