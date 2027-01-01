//! Pure verified decision steps and state machines for `query::operators::group_table`.
//!
//! Covers flat-text offset overflow bounds, hashed-key matching, boolean group slot
//! indexing, slot-table insertion/growth transitions, key-store support and layout
//! selection, batch position/kind binding, and retained-byte accounting.
//!
//! `verification/verus/w10_qqt_steps` mounts this file and `rust/crates/query` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `flat_keys::KeyKind`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlatKeyTag {
    I64,
    Instant,
    Bool,
    Utf8,
    Binary,
}

/// Group storage layout chosen for a `GroupTable`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupLayoutKind {
    Integers,
    Bools,
    Texts,
    Rows,
}

/// Outcome of storing a new group into a `SlotTable` vacancy.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotStoreOutcome {
    Conflict,
    Stored,
    StoredAndGrow,
}

/// Computes the next `i32` Arrow offset `current_len + addition_len`, or `None` on overflow past `i32::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(end) ==> (end >= 0i32 && end as int == current_len as int + addition_len as int),
        out is None ==> current_len as int + addition_len as int > i32::MAX as int,
))]
pub fn text_offset_end(current_len: usize, addition_len: usize) -> Option<i32> {
    let end = match current_len.checked_add(addition_len) {
        Some(v) => v,
        None => return None,
    };
    if end <= i32::MAX as usize {
        Some(end as i32)
    } else {
        None
    }
}

/// Checks whether a hashed key slot matches the probed hash and key bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cell_hash == key_hash && bytes_equal),
))]
pub fn hashed_key_matches(cell_hash: u32, key_hash: u32, bytes_equal: bool) -> bool {
    cell_hash == key_hash && bytes_equal
}

/// Maps an optional boolean group key to its fixed 3-slot table index (`false -> 0`, `true -> 1`, `None -> 2`).
#[cfg_attr(verus_keep_ghost, verus_spec(slot =>
    ensures
        slot < 3usize,
        (key == Some(false)) ==> slot == 0usize,
        (key == Some(true)) ==> slot == 1usize,
        (key is None) ==> slot == 2usize,
))]
pub fn bool_group_slot(key: Option<bool>) -> usize {
    match key {
        Some(false) => 0,
        Some(true) => 1,
        None => 2,
    }
}

/// Classifies the result of storing a new group into a vacancy and checking slot crowding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !stored ==> (out is Conflict),
        (stored && crowded) ==> (out is StoredAndGrow),
        (stored && !crowded) ==> (out is Stored),
))]
pub fn slot_store_outcome(stored: bool, crowded: bool) -> SlotStoreOutcome {
    if !stored {
        SlotStoreOutcome::Conflict
    } else if crowded {
        SlotStoreOutcome::StoredAndGrow
    } else {
        SlotStoreOutcome::Stored
    }
}

/// Computes the saturating reservation bytes `current_slots * (2 * cell_option_size)` for doubling a slot table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (current_slots as int * (2 * cell_option_size as int) <= usize::MAX as int)
            ==> out as int == current_slots as int * (2 * cell_option_size as int),
        (current_slots as int * (2 * cell_option_size as int) > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn doubled_slots_bytes(current_slots: usize, cell_option_size: usize) -> usize {
    let doubled_cell = match cell_option_size.checked_mul(2) {
        Some(v) => v,
        None => {
            if current_slots == 0 {
                return 0;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(current_slots as int * (2 * cell_option_size as int) > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        current_slots >= 1,
                        2 * (cell_option_size as int) > usize::MAX as int;
            }
            return usize::MAX;
        }
    };
    match current_slots.checked_mul(doubled_cell) {
        Some(v) => v,
        None => usize::MAX,
    }
}

/// Whether `KeyStore` supports multi-column grouping for `tag` (`Binary` is excluded).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(tag is Binary),
))]
pub fn key_store_supported(tag: FlatKeyTag) -> bool {
    match tag {
        FlatKeyTag::I64 | FlatKeyTag::Instant | FlatKeyTag::Bool | FlatKeyTag::Utf8 => true,
        FlatKeyTag::Binary => false,
    }
}

/// Chooses the specialized `KeyGroups` layout from key column count and first column kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (width == 1usize && ((first is I64) || (first is Instant))) ==> (out is Integers),
        (width == 1usize && (first is Bool)) ==> (out is Bools),
        (width == 1usize && (first is Utf8)) ==> (out is Texts),
        (width != 1usize || (first is Binary)) ==> (out is Rows),
))]
pub fn choose_group_layout(width: usize, first: FlatKeyTag) -> GroupLayoutKind {
    if width != 1 {
        return GroupLayoutKind::Rows;
    }
    match first {
        FlatKeyTag::I64 | FlatKeyTag::Instant => GroupLayoutKind::Integers,
        FlatKeyTag::Bool => GroupLayoutKind::Bools,
        FlatKeyTag::Utf8 => GroupLayoutKind::Texts,
        FlatKeyTag::Binary => GroupLayoutKind::Rows,
    }
}

/// Whether the batch key-position slice matches the table's key width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> positions_len == kinds_len,
))]
pub fn batch_positions_match(positions_len: usize, kinds_len: usize) -> bool {
    positions_len == kinds_len
}

/// Whether a bound column's optional kind is compatible with the table's expected kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_declared || kinds_equal),
))]
pub fn column_kind_compatible(has_declared: bool, kinds_equal: bool) -> bool {
    !has_declared || kinds_equal
}

/// Whether a null buffer contains at least one null cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> null_count > 0usize,
))]
pub fn has_any_nulls(null_count: usize) -> bool {
    null_count > 0
}

/// Adds the fixed 256-byte `KeyGroups` header overhead without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (inner <= usize::MAX - 256usize) ==> out == inner + 256usize,
        (inner > usize::MAX - 256usize) ==> out == usize::MAX,
))]
pub fn retained_with_overhead(inner: usize) -> usize {
    if inner <= usize::MAX - 256 {
        inner + 256
    } else {
        usize::MAX
    }
}

/// Computes the saturating header reservation `col_count * col_size + 256` for emitted group keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (col_count as int * col_size as int + 256 <= usize::MAX as int)
            ==> out as int == col_count as int * col_size as int + 256,
        (col_count as int * col_size as int + 256 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn group_keys_header_bytes(col_count: usize, col_size: usize) -> usize {
    let cols = match col_count.checked_mul(col_size) {
        Some(v) => v,
        None => return usize::MAX,
    };
    if cols <= usize::MAX - 256 {
        cols + 256
    } else {
        usize::MAX
    }
}

/// Numbers::sound places the single NULL inside the group vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires null matches Some(group) ==> group < len,
    ensures
        null is None ==> out is None,
        null matches Some(group) ==> (out matches Some(runs)
            && runs.0 == group && runs.0 + 1 + runs.1 == len),
))]
pub(crate) fn non_null_runs(len: usize, null: Option<usize>) -> Option<(usize, usize)> {
    match null {
        None => None,
        Some(group) => Some((group, len - group - 1)),
    }
}

#[test]
fn non_null_runs_exclude_exactly_the_null_group() {
    assert_eq!(non_null_runs(0, None), None);
    assert_eq!(non_null_runs(4, None), None);
    assert_eq!(non_null_runs(4, Some(0)), Some((0, 3)));
    assert_eq!(non_null_runs(4, Some(2)), Some((2, 1)));
    assert_eq!(non_null_runs(4, Some(3)), Some((3, 0)));
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum Admission { Complete, Transfer, General }

/// Only a failed flat binding needs to replay earlier keys into general storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Complete <==> flat == Some(true),
        out is Transfer <==> flat == Some(false),
        out is General <==> flat is None,
))]
pub fn admission(flat: Option<bool>) -> Admission {
    match flat {
        Some(true) => Admission::Complete,
        Some(false) => Admission::Transfer,
        None => Admission::General,
    }
}

#[test]
fn only_an_unbound_flat_batch_transfers_prior_keys() {
    assert!(matches!(admission(Some(true)), Admission::Complete));
    assert!(matches!(admission(Some(false)), Admission::Transfer));
    assert!(matches!(admission(None), Admission::General));
}
