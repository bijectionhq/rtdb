//! Which columns and outer scopes a name or a wildcard of a query sees.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a column is left out of what a query sees.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HiddenColumn {
    /// Only its name finds it, and no wildcard does.
    ExplicitOnly,
    Internal,
}

/// What the input that a scope groups says about a name that the scope itself does not have.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GroupedInput {
    /// There is none, or it does not have the name either.
    Lacks,
    Ambiguous,
    /// One column has it, hidden or not.
    Has(Option<HiddenColumn>),
}

/// What such a name is to the scope.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BehindGroup { Missing, Ambiguous, Ungrouped }

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn named(hidden: Option<HiddenColumn>) -> bool { !(hidden matches Some(HiddenColumn::Internal)) }

pub open spec fn starred(hidden: bool, excluded: bool, qualified: Option<bool>) -> bool {
    !hidden && !excluded && qualified != Some(false)
}

/// The innermost of the scopes below `before` that shows, where a later scope lies further in.
pub open spec fn innermost(shown: Seq<bool>, before: int, at: int) -> bool {
    &&& 0 <= at < before && at < shown.len() && shown[at]
    &&& forall|i: int| at < i < before && i < shown.len() ==> !#[trigger] shown[i]
}

}

/// Whether a name can find the column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named(hidden)))]
pub(crate) fn is_named(hidden: Option<HiddenColumn>) -> bool {
    match hidden {
        Some(HiddenColumn::Internal) => false,
        Some(HiddenColumn::ExplicitOnly) | None => true,
    }
}

/// Whether a wildcard takes the column. `qualified` is none where the wildcard names no relation, and else says that the
/// column is one of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> starred(hidden, excluded, qualified)))]
pub(crate) fn is_starred(hidden: bool, excluded: bool, qualified: Option<bool>) -> bool {
    let of_relation = match qualified { Some(of_relation) => of_relation, None => true };
    !hidden && !excluded && of_relation
}

/// An internal column of the grouped input stays unknown, so its name is missing and not ungrouped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ambiguous <==> input is Ambiguous,
        out is Ungrouped <==> (input matches GroupedInput::Has(hidden) && named(hidden)),
))]
pub(crate) fn behind_group(input: GroupedInput) -> BehindGroup {
    match input {
        GroupedInput::Lacks => BehindGroup::Missing,
        GroupedInput::Ambiguous => BehindGroup::Ambiguous,
        GroupedInput::Has(hidden) => if is_named(hidden) { BehindGroup::Ungrouped } else { BehindGroup::Missing },
    }
}

/// Whether the scope at `index` shows where only those from `start` on do.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> start <= index))]
pub(crate) fn shows_from(index: usize, start: usize) -> bool {
    start <= index
}

/// The next scope outward from `before` that shows, or none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> innermost(shown@, before as int, at as int),
        out is None ==> forall|i: int| 0 <= i < before && i < shown@.len() ==> !#[trigger] shown@[i],
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn next_outward(shown: &[bool], before: usize) -> Option<usize> {
    let mut left = if before < shown.len() { before } else { shown.len() };
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= shown@.len(), left <= before,
            forall|i: int| left <= i < before && i < shown@.len() ==> !#[trigger] shown@[i],
        decreases left,
    ))]
    while left > 0 {
        left -= 1;
        if shown[left] {
            return Some(left);
        }
    }
    None
}

/// Whether a scope with so many columns for a wildcard is the one that it takes. One with none passes it outward.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> columns > 0))]
pub(crate) fn settles_wildcard(columns: usize) -> bool {
    columns > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match decision {
        BehindGroup::Missing => missing,
        BehindGroup::Ambiguous => ambiguous,
        BehindGroup::Ungrouped => ungrouped,
    },
))]
pub(crate) fn group_result<T>(decision: BehindGroup, missing: T, ambiguous: T, ungrouped: T) -> T {
    match decision {
        BehindGroup::Missing => missing,
        BehindGroup::Ambiguous => ambiguous,
        BehindGroup::Ungrouped => ungrouped,
    }
}
