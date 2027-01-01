//! Sizes, layouts and stage decisions of the vectorized filter.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bit(set: bool) -> int { if set { 1 } else { 0 } }

pub open spec fn needs_known(left: bool, right: bool) -> bool { left && !right }
}

/// Only a filter with a stage and a batch that is large enough runs over morsels.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stages > 0 && large),
))]
pub(super) fn parallel_stages(stages: usize, large: bool) -> bool {
    stages > 0 && large
}

/// A known constant is one bitmap. An unknown one also says that no row is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == 2 - bit(known),
))]
pub(super) fn constant_bitmaps(known: bool) -> usize {
    if known { 1 } else { 2 }
}

/// The rows of one column take a bitmap, and its nulls a second one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == 1 + bit(nulls),
))]
pub(super) fn column_bitmaps(nulls: bool) -> usize {
    if nulls { 2 } else { 1 }
}

/// Two columns take the bitmap of the answer, one for the nulls of each side and one for the booleans of the right side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == 1 + bit(left_nulls) + bit(right_nulls) + bit(right_bools),
))]
pub(super) fn pair_bitmaps(left_nulls: bool, right_nulls: bool, right_bools: bool) -> usize {
    let nulls: usize = if left_nulls && right_nulls { 3 } else if left_nulls || right_nulls { 2 } else { 1 };
    if right_bools { nulls + 1 } else { nulls }
}

/// An IN list leaves a row unknown where the list or the column has a null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == 1 + bit(null_member || nulls),
))]
pub(super) fn member_bitmaps(null_member: bool, nulls: bool) -> usize {
    if null_member || nulls { 2 } else { 1 }
}

/// A join gains a bitmap of known rows where only the other side has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_known(left_definite, right_definite),
))]
pub(super) fn gains_known(left_definite: bool, right_definite: bool) -> bool {
    left_definite && !right_definite
}

/// A kernel reads a column with a cell for each row, in the type of its field, and without field metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (whole && same_type && metadata == 0),
))]
pub(super) fn flat_layout(whole: bool, same_type: bool, metadata: usize) -> bool {
    whole && same_type && metadata == 0
}

/// A column of no type at all has no kernel, whether the plan or the page says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!declared_nothing && !stored_nothing),
))]
pub(super) fn typed_column(declared_nothing: bool, stored_nothing: bool) -> bool {
    !declared_nothing && !stored_nothing
}

/// Two columns compare unless both have a kind and the kinds differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((left && right) ==> same),
))]
pub(super) fn kinds_compare(left: bool, right: bool, same: bool) -> bool {
    !left || !right || same
}

/// A null buffer without a null says nothing of any row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls > 0),
))]
pub(super) fn has_nulls(nulls: usize) -> bool {
    nulls > 0
}

/// A comparison with a null, or of an absent column, leaves every row unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null_literal || absent),
))]
pub(super) fn answer_unknown(null_literal: bool, absent: bool) -> bool {
    null_literal || absent
}

/// A short IN list is walked and not sorted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (members <= 8),
))]
pub(super) fn few_members(members: usize) -> bool {
    members <= 8
}

/// A stage drops rows when it keeps fewer than the batch holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kept < rows),
))]
pub(super) fn selection_drops(kept: usize, rows: usize) -> bool {
    kept < rows
}

/// No later stage reads a morsel that has no row left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kept == 0),
))]
pub(super) fn morsel_ends(kept: usize) -> bool {
    kept == 0
}

/// The boolean sides that an IN list names once it holds `value` too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 <==> (on_true || value),
        out.1 <==> (on_false || !value),
))]
pub(super) fn member_sides(on_true: bool, on_false: bool, value: bool) -> (bool, bool) {
    (on_true || value, on_false || !value)
}

/// Only exhaustion while funding the final bitmap permits a retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if exhausted { Ok::<Option<T>, E>(None) } else { Err::<Option<T>, E>(error) },
))]
pub(super) fn selection_failure<T, E>(exhausted: bool, error: E) -> Result<Option<T>, E> {
    if exhausted { Ok(None) } else { Err(error) }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum TextTest { Exact, Prefix, Suffix, Contains }

/// Only unescaped, case-sensitive runs with wildcards confined to the edges use byte tests.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (folded || escaped || interior),
    out matches Some(test) ==> (
        (test is Exact <==> (!leading && !trailing))
        && (test is Prefix <==> (!leading && trailing))
        && (test is Suffix <==> (leading && !trailing))
        && (test is Contains <==> (leading && trailing))
    ),
))]
pub(super) fn text_test(
    folded: bool, escaped: bool, interior: bool, leading: bool, trailing: bool,
) -> Option<TextTest> {
    if folded || escaped || interior { return None; }
    Some(match (leading, trailing) {
        (false, false) => TextTest::Exact,
        (false, true) => TextTest::Prefix,
        (true, false) => TextTest::Suffix,
        (true, true) => TextTest::Contains,
    })
}

/// Null cells have no matcher result and never set a passing bit.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> result == Some(true)))]
pub(super) fn text_passes(result: Option<bool>) -> bool {
    match result {
        Some(hit) => hit,
        None => false,
    }
}
