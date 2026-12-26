//! When a batch cannot name the labels that it takes away, and what one stored version tells of its row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn unnamed(ends_unnamed: bool, has_history: bool) -> bool { ends_unnamed && has_history }

pub open spec fn unknown(resolves: bool, redeclares: bool) -> bool { resolves || redeclares }
}

/// Whether effects that end rows without naming them can take a label: only a history of labels has one to take.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unnamed(ends_unnamed, has_history)))]
pub(super) fn ends_unnamed_labels(ends_unnamed: bool, has_history: bool) -> bool {
    ends_unnamed && has_history
}

/// Whether the batch concerns every label scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unknown(resolves, redeclares)))]
pub(super) fn is_unknown(resolves: bool, redeclares: bool) -> bool {
    resolves || redeclares
}

/// Whether a version is a put, and whether that put is of an earlier table. `earlier` is `None` for any other operation,
/// which has no table of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> earlier is Some,
    out.1 <==> earlier == Some(true),
))]
pub(super) fn put_facts(earlier: Option<bool>) -> (bool, bool) {
    match earlier {
        Some(earlier) => (true, earlier),
        None => (false, false),
    }
}

/// Whether the walk from the newest version goes on past this one: nothing below an erase of the row stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !is_erase))]
pub(super) fn is_standing(is_erase: bool) -> bool {
    !is_erase
}
