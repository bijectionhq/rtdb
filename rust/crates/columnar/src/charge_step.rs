//! What a column's buffers are charged for, and whose charge a buffer is under. `verification/verus/column_charge` mounts this
//! file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of a block that the budget allocates for a buffer. Its alignment is as large.
pub const BLOCK: usize = 64;

/// Whether a block is aligned as `align` asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (align == 1 || align == 2 || align == 4 || align == 8 || align == 16 || align == 32 || align == 64),
))]
pub fn aligned(align: usize) -> bool { matches!(align, 1 | 2 | 4 | 8 | 16 | 32 | 64) }

/// The blocks that hold `bytes` bytes, and no block more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    bytes <= 64 * out,
    64 * out < bytes + 64,
))]
pub fn blocks_for(bytes: usize) -> usize {
    if bytes % BLOCK == 0 { bytes / BLOCK } else { bytes / BLOCK + 1 }
}

/// Whose charge a decoded buffer is under.
pub enum Keeper {
    /// The allocation that was made for it.
    Own,
    /// The body of the message, of which it is a part.
    Body,
    /// The dictionary that the message refers to.
    Dictionary,
    Nobody,
}

/// Finds a buffer's keeper from who is known at its address.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Own <==> own,
    out is Body <==> !own && body,
    out is Dictionary <==> !own && !body && dictionary,
    out is Nobody <==> !own && !body && !dictionary,
))]
pub fn keeper(own: bool, body: bool, dictionary: bool) -> Keeper {
    if own { Keeper::Own } else if body { Keeper::Body } else if dictionary { Keeper::Dictionary } else { Keeper::Nobody }
}

/// Whether the `view_len` bytes at `view_at` of an allocation lie in the `held_len` bytes at `held_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held_at <= view_at && view_at + view_len <= held_at + held_len),
))]
// lean-link: column_charge = RTDB.Read.ColumnCharge.within
pub fn covers(held_at: usize, held_len: usize, view_at: usize, view_len: usize) -> bool {
    if view_at < held_at { return false; }
    let skipped = view_at - held_at;
    skipped <= held_len && view_len <= held_len - skipped
}

/// The reservation must cover the whole built array.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes <= reserved)))]
// lean-link: column_charge = RTDB.Read.ColumnCharge.funded
pub fn reservation_fits(bytes: usize, reserved: usize) -> bool {
    covers(0, reserved, 0, bytes)
}

/// A source already pays for its backing even when the new column borrows only part of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < capacity && !lent)))]
// lean-link: column_charge = RTDB.Read.ColumnCharge.owes
pub fn new_backing(capacity: usize, lent: bool) -> bool {
    capacity != 0 && !lent
}

/// Compact only when retaining the backing exceeds twice the visible bytes plus a page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (2 * visible + 4096 < backing)))]
// lean-link: column_charge = RTDB.Read.ColumnCharge.excessBacking
pub fn compact_backing(visible: usize, backing: usize) -> bool {
    if backing <= 4096 { return false; }
    let remaining = backing - 4096;
    visible < remaining && visible < remaining - visible
}

/// Whether `owner` is not yet among those `seen`, so that its charge still counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !seen@.contains(owner)))]
pub fn is_new(seen: &[usize], owner: usize) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= seen@.len(), forall|i: int| 0 <= i < at ==> #[trigger] seen@[i] != owner,
        decreases seen@.len() - at,
    ))]
    while at < seen.len() {
        if seen[at] == owner { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerCharge {
    Counted,
    Inline,
    Spilled,
}

/// The first spill takes the entire inline prefix, so every later lookup uses the spill alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Counted <==> (if spill@.len() == 0 { inline@.contains(owner) } else { spill@.contains(owner) }),
    out is Inline <==> (spill@.len() == 0 && !inline@.contains(owner)),
    out is Spilled <==> (spill@.len() > 0 && !spill@.contains(owner)),
))]
pub fn retained_owner_step(inline: &[usize], spill: &[usize], owner: usize) -> OwnerCharge {
    if spill.is_empty() {
        if is_new(inline, owner) { OwnerCharge::Inline } else { OwnerCharge::Counted }
    } else if is_new(spill, owner) {
        OwnerCharge::Spilled
    } else {
        OwnerCharge::Counted
    }
}

/// The bytes that a built column is charged in the end: its descriptors, its new allocations, 128 for each of its buffers and
/// 256 for itself. `None` where no `usize` holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> descriptors + allocated + 128 * buffers + 256 <= usize::MAX,
    out matches Some(bytes) ==> bytes == descriptors + allocated + 128 * buffers + 256,
))]
pub fn settled(descriptors: usize, allocated: usize, buffers: usize) -> Option<usize> {
    if buffers > usize::MAX / 128 { return None; }
    let each = 128 * buffers;
    if descriptors > usize::MAX - each { return None; }
    let sum = descriptors + each;
    if allocated > usize::MAX - sum { return None; }
    let sum = sum + allocated;
    if sum > usize::MAX - 256 { return None; }
    Some(sum + 256)
}

/// A contiguous span carries its own source and selection descriptors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> logical + 512 <= usize::MAX,
    out matches Some(total) ==> total == logical + 512,
))]
pub fn single_span_charge(logical: usize) -> Option<usize> {
    logical.checked_add(512)
}

/// An owned array and its field remain charged together after construction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> array + field <= usize::MAX,
    out matches Some(total) ==> total == array + field,
))]
pub fn retained_column(array: usize, field: usize) -> Option<usize> {
    array.checked_add(field)
}

/// During construction the field can occur in four descriptors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes + 4 * field <= usize::MAX,
    out matches Some(total) ==> total == bytes + 4 * field,
))]
pub fn add_field_copies(bytes: usize, field: usize) -> Option<usize> {
    let Some(copies) = field.checked_mul(4) else { return None };
    bytes.checked_add(copies)
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_charge = RTDB.Read.ColumnCharge.packedFloats
pub open spec fn packed_floats_spec(count: nat, rows: nat, field: nat, dense: bool) -> nat {
    (if dense { 21 * count } else { 16 * count }) + 8 * rows + 4 * field + 8192
}
}

/// The reservation and the capacity for list offsets, including the final boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> packed_floats_spec(count as nat, rows as nat, field as nat, dense) <= usize::MAX,
    out matches Some((total, offsets)) ==> {
        &&& total == packed_floats_spec(count as nat, rows as nat, field as nat, dense)
        &&& offsets == rows + 1
        &&& 4 * offsets <= total
    },
))]
pub fn packed_floats(count: usize, rows: usize, field: usize, dense: bool) -> Option<(usize, usize)> {
    let components = if dense { count.checked_mul(21) } else { count.checked_mul(16) };
    let Some(components) = components else { return None };
    let Some(row_bytes) = rows.checked_mul(8) else { return None };
    let Some(data) = components.checked_add(row_bytes) else { return None };
    let Some(bytes) = add_field_copies(data, field) else { return None };
    let Some(total) = bytes.checked_add(8192) else { return None };
    Some((total, rows + 1))
}

/// Both the sizing and writing passes allocate a slot at each source and the first null of a run.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(after_null && is_null)))]
// lean-link: column_charge = RTDB.Read.ColumnCharge.needsSlot
pub fn starts_span_run(after_null: bool, is_null: bool) -> bool {
    !is_null || !after_null
}

/// Each span run needs a source slot, even a null run.
/// Only actual vectors clone their logical type.
/// Return the part split off for runs and the total reservation before that split.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((runs, total)) ==>
        runs == count * run_size + 256 &&
        total == runs + count * slot_size + vectors * logical + 256,
    out is None ==> count * run_size + count * slot_size + vectors * logical + 512 > usize::MAX,
))]
pub fn span_charges(count: usize, vectors: usize, run_size: usize, slot_size: usize, logical: usize) -> Option<(usize, usize)> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(count as int * run_size as int >= 0) by(nonlinear_arith)
            requires count >= 0, run_size >= 0;
        assert(count as int * slot_size as int >= 0) by(nonlinear_arith)
            requires count >= 0, slot_size >= 0;
        assert(vectors as int * logical as int >= 0) by(nonlinear_arith)
            requires vectors >= 0, logical >= 0;
    }
    let runs = match count.checked_mul(run_size) {
        Some(n) => n,
        None => return None,
    };
    let runs = match runs.checked_add(256) {
        Some(n) => n,
        None => return None,
    };
    let slots = match count.checked_mul(slot_size) {
        Some(n) => n,
        None => return None,
    };
    let types = match vectors.checked_mul(logical) {
        Some(n) => n,
        None => return None,
    };
    let sources = match slots.checked_add(types) {
        Some(n) => n,
        None => return None,
    };
    let sources = match sources.checked_add(256) {
        Some(n) => n,
        None => return None,
    };
    match runs.checked_add(sources) {
        Some(total) => Some((runs, total)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn dense_floats_pay_for_tags_and_offsets_even_at_the_reservation_limit() {
        assert_eq!(packed_floats(0, 0, 0, false), Some((8192, 1)));
        assert_eq!(packed_floats(3, 2, 5, false), Some((8276, 3)));
        assert_eq!(packed_floats(3, 2, 5, true), Some((8291, 3)));
        let last = (usize::MAX - 8192) / 21;
        assert!(packed_floats(last, 0, 0, true).is_some());
        assert_eq!(packed_floats(last + 1, 0, 0, true), None);
        assert_eq!(packed_floats(0, usize::MAX, 0, false), None);
        assert_eq!(packed_floats(0, 0, usize::MAX, false), None);
        assert_eq!(add_field_copies(usize::MAX - 4, 1), Some(usize::MAX));
        assert_eq!(add_field_copies(usize::MAX - 3, 1), None);
        assert_eq!(retained_column(usize::MAX - 1, 1), Some(usize::MAX));
        assert_eq!(retained_column(usize::MAX, 1), None);
    }

    #[test]
    fn compact_only_beyond_the_exact_allowance() {
        assert!(!compact_backing(0, 4096));
        assert!(compact_backing(0, 4097));
        assert!(!compact_backing(17, 4130));
        assert!(compact_backing(17, 4131));
        assert!(!compact_backing(usize::MAX, usize::MAX));
        assert!(compact_backing((usize::MAX - 4097) / 2, usize::MAX));
    }

    #[test]
    fn exact_reservations_cover_the_whole_column_and_lent_capacity_is_excluded() {
        assert!(reservation_fits(0, 0));
        assert!(reservation_fits(usize::MAX, usize::MAX));
        assert!(!reservation_fits(usize::MAX, usize::MAX - 1));
        assert!(new_backing(1, false));
        assert!(!new_backing(0, false));
        assert!(!new_backing(usize::MAX, true));
    }

    #[test]
    fn consecutive_nulls_share_a_slot_and_consecutive_sources_do_not() {
        let nulls = [true, true, false, false, true, false];
        let mut after_null = false;
        let slots = nulls.map(|is_null| {
            let starts = starts_span_run(after_null, is_null);
            after_null = is_null;
            starts
        });
        assert_eq!(slots, [true, false, true, true, true, true]);
        assert_eq!(single_span_charge(usize::MAX - 512), Some(usize::MAX));
        assert_eq!(single_span_charge(usize::MAX - 511), None);
    }

    #[test]
    fn span_slots_include_null_runs_and_the_combined_charge_must_fit() {
        assert_eq!(span_charges(3, 2, 8, 16, 5), Some((280, 594)));
        assert_eq!(span_charges(1, 0, 0, usize::MAX - 512, usize::MAX), Some((256, usize::MAX)));
        assert_eq!(span_charges(1, 1, 0, usize::MAX - 512, 1), None);
        assert_eq!(span_charges(2, 2, 0, 0, usize::MAX), None);
        assert_eq!(span_charges(2, 0, usize::MAX, 0, 0), None);
    }

    #[test]
    fn a_buffer_has_its_blocks_its_keeper_and_its_charge() {
        assert_eq!([0, 1, 64, 65, usize::MAX].map(blocks_for), [0, 1, 1, 2, usize::MAX / 64 + 1]);
        for align in 0..200 { assert_eq!(aligned(align), align.is_power_of_two() && align <= 64, "{align}"); }
        assert!(matches!(keeper(true, true, true), Keeper::Own) && matches!(keeper(false, false, false), Keeper::Nobody));
        assert!(covers(4, 8, 6, 6) && !covers(4, 8, 6, 7) && !covers(4, 8, 3, 1) && covers(4, 8, 12, 0) && !covers(0, 9, 1, usize::MAX));
        assert!(is_new(&[], 3) && is_new(&[1, 2], 3) && !is_new(&[1, 3], 3));
        assert_eq!([settled(1, 2, 3), settled(usize::MAX - 256, 0, 0), settled(usize::MAX - 255, 0, 0), settled(0, 0, usize::MAX)],
            [Some(643), Some(usize::MAX), None, None]);
    }
}
