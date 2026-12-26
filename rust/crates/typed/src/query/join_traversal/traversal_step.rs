//! What a join traversal admits and asks for next: which relations a step may read, how long a run it wants, when a slice is
//! full, and when a page or a run is done.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bit of a relation is set.
pub open spec fn has(mask: u8, relation: int) -> bool {
    0 <= relation < 8 && (mask & (1u8 << (relation as u8))) != 0
}

/// The pairs that a run may still give, or how many of its rows decide a left row that is given alone.
pub open spec fn wanted(shown: bool, partial: bool, paired: int, limit: int) -> int {
    if shown { limit - paired } else if partial { limit } else { 1 }
}

}

/// Whether a plan names a predicate for the base and one behind each step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stages == steps + 1))]
pub(super) fn stages_fit(steps: usize, stages: usize) -> bool {
    stages > 0 && stages - 1 == steps
}

/// Whether a step names a declared relationship.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (step < steps && step < most)))]
pub(super) fn step_in_range(step: usize, steps: usize, most: usize) -> bool {
    step < steps && step < most
}

/// Whether the mask has the relation. No mask has one past its eight bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> has(mask, relation as int)))]
pub(super) fn has_relation(mask: u8, relation: usize) -> bool {
    relation < 8 && (mask & (1u8 << (relation as u8))) != 0
}

/// The mask with one more relation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    relation < 8 ==> out == mask | (1u8 << (relation as u8)),
    relation >= 8 ==> out == mask,
))]
pub(super) fn with_relation(mask: u8, relation: usize) -> u8 {
    if relation < 8 { mask | (1u8 << (relation as u8)) } else { mask }
}

/// Whether an ON may read a relation: the one that its step joins, or one that was given before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (relation == own || has(given, relation as int))))]
pub(super) fn on_may_read(relation: usize, own: usize, given: u8) -> bool {
    relation == own || has_relation(given, relation)
}

/// Whether a join names between one key and the most it may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= keys <= most))]
pub(super) fn keys_fit(keys: usize, most: usize) -> bool {
    keys > 0 && keys <= most
}

/// Whether an index backs the first `indexed` keys of a join, and all of them where it is said to be `full`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (1 <= keys <= most && 1 <= indexed <= keys && (full ==> indexed == keys)),
))]
pub(super) fn index_fits(keys: usize, indexed: usize, full: bool, most: usize) -> bool {
    keys_fit(keys, most) && indexed > 0 && indexed <= keys && (!full || indexed == keys)
}

/// Whether both sides of a batch reply have the same length, within the bound of a side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (keys == rows && rows <= most)))]
pub(super) fn reply_fits(keys: usize, rows: usize, most: usize) -> bool {
    keys == rows && rows <= most
}

/// Whether a run and its left rows are within the bound of a side, with one mark for each left row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (left <= most && partners <= most && marks == left)))]
pub(super) fn run_fits(left: usize, partners: usize, marks: usize, most: usize) -> bool {
    left <= most && partners <= most && marks == left
}

/// Whether the reader needs no row of the right side but only whether there is one. An ON reads the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (shown || filtered)))]
pub(super) fn existence_only(shown: bool, filtered: bool) -> bool {
    !shown && !filtered
}

/// How many rows the next page of a run is asked for, and whether the reader may choose more. `skip` rows of the page were used
/// before. `partial` says that the index does not decide the key alone, so that a row it gives may not be a partner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires paired <= limit,
    ensures
        skip > 0 ==> !out.1 && out.0 == if partial || skip > limit { limit } else { skip },
        skip == 0 && filtered ==> out.1 && out.0 == limit,
        skip == 0 && !filtered ==> out.0 == wanted(shown, partial, paired as int, limit as int) && out.1 == (out.0 > 1),
))]
pub(super) fn run_want(skip: usize, filtered: bool, shown: bool, partial: bool, paired: usize, limit: usize) -> (usize, bool) {
    if skip > 0 {
        return (if partial || skip > limit { limit } else { skip }, false);
    }
    if filtered {
        return (limit, true);
    }
    let want = if shown {
        limit - paired
    } else if partial {
        limit
    } else {
        1
    };
    (want, want > 1)
}

/// How many rows a terminal run asks for: one row decides where only its existence counts and the index decides the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    existence && !partial ==> out == 1,
    !existence || partial ==> out == limit,
))]
pub(super) fn terminal_want(existence: bool, partial: bool, limit: usize) -> usize {
    if existence && !partial { 1 } else { limit }
}

/// Whether a slice is given to the next level: it is full, or no left row is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (paired < limit && ordinal < slots)))]
pub(super) fn slice_ends(paired: usize, limit: usize, ordinal: usize, slots: usize) -> bool {
    paired >= limit || ordinal >= slots
}

/// Whether a match that shows its right row filled the slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (shown && limit <= paired)))]
pub(super) fn slice_full(shown: bool, paired: usize, limit: usize) -> bool {
    shown && paired >= limit
}

/// Whether the run of the left row was begun: it has a next page, or rows of a page to pass over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!continues && skip == 0)))]
pub(super) fn run_begun(continues: bool, skip: usize) -> bool {
    continues || skip > 0
}

/// Whether all rows of a page were used before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (skip > 0 && page <= skip)))]
pub(super) fn page_used(skip: usize, page: usize) -> bool {
    skip > 0 && page <= skip
}

/// Whether rows are still to be passed over where the run has none left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!more && rest > 0)))]
pub(super) fn stale_skip(more: bool, rest: usize) -> bool {
    !more && rest > 0
}

/// Whether a full slice cuts the run of a left row: some candidates were not looked at.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (full && looked < candidates)))]
pub(super) fn cuts_run(full: bool, looked: usize, candidates: usize) -> bool {
    full && looked < candidates
}

/// Whether a left row is given alone at the end of its run. `alone` says that its join gives a row without a match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!matched && alone)))]
pub(super) fn ends_alone(matched: bool, alone: bool) -> bool {
    !matched && alone
}

/// The end of the next chunk of a run of `len` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= len,
    offset <= len ==> offset <= out && out - offset <= limit && (out == len || out == offset + limit),
))]
pub(super) fn chunk_end(offset: usize, len: usize, limit: usize) -> usize {
    if offset <= len && len - offset > limit { offset + limit } else { len }
}

/// Whether the rows found decide a join that asks only whether there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!shown && found > 0)))]
pub(super) fn found_decides(shown: bool, found: usize) -> bool {
    !shown && found > 0
}

/// Whether a batch reply went on: behind its first key where it settled one, and else to that key itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    settled ==> out == behind,
    !settled ==> out == there,
))]
pub(super) fn goes_on(settled: bool, behind: bool, there: bool) -> bool {
    if settled { behind } else { there }
}

/// Whether a step did something that its caller records.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (work == 0 && reads == 0 && slots == 0 && replayed == 0 && receipts == 0),
))]
pub(super) fn is_told(work: usize, reads: usize, slots: usize, replayed: usize, receipts: usize) -> bool {
    work > 0 || reads > 0 || slots > 0 || replayed > 0 || receipts > 0
}
