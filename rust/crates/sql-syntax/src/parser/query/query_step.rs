//! Clause and alias admission of the SQL query grammar.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn binds(precedence: u8, minimum: u8) -> bool { precedence >= minimum }

pub open spec fn plain_axis(all: bool, portion: bool, system: bool) -> bool { !all && !portion && !system }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SetWord {
    Union,
    Except,
    Intersect,
}

/// The set operator that the next keyword names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures union_word ==> (out matches Some(word) && word is Union),
        !union_word && except_word ==> (out matches Some(word) && word is Except),
        !union_word && !except_word && intersect_word ==> (out matches Some(word) && word is Intersect),
        out is None <==> (!union_word && !except_word && !intersect_word),
))]
pub(super) fn set_word(union_word: bool, except_word: bool, intersect_word: bool) -> Option<SetWord> {
    if union_word {
        Some(SetWord::Union)
    } else if except_word {
        Some(SetWord::Except)
    } else if intersect_word {
        Some(SetWord::Intersect)
    } else {
        None
    }
}

/// INTERSECT binds tighter than UNION and EXCEPT.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if word is Intersect { 2u8 } else { 1u8 },
))]
pub(super) fn set_precedence(word: SetWord) -> u8 {
    match word {
        SetWord::Union | SetWord::Except => 1,
        SetWord::Intersect => 2,
    }
}

/// A set operator continues the chain while it binds as tight as the chain asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> binds(precedence, minimum),
))]
pub(super) fn set_continues(precedence: u8, minimum: u8) -> bool {
    precedence >= minimum
}

/// DISTINCT ON is a form this grammar refuses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct && on),
))]
pub(super) fn distinct_on(distinct: bool, on: bool) -> bool {
    distinct && on
}

/// A word, or an open bracket, is read together with the bracket behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (head && bracket),
))]
pub(super) fn bracket_follows(head: bool, bracket: bool) -> bool {
    head && bracket
}

/// ROLLUP and CUBE are refused as groupings and stay usable as names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((rollup || cube) && bracket),
))]
pub(super) fn grouping_refused(rollup: bool, cube: bool, bracket: bool) -> bool {
    (rollup || cube) && bracket
}

/// A pipeline item ends at a comma or where the projection does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (projection_end || comma),
))]
pub(super) fn item_ends(projection_end: bool, comma: bool) -> bool {
    projection_end || comma
}

/// A bare wildcard behind another item ends the projection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!first && wildcard && comma),
))]
pub(super) fn late_wildcard(first: bool, wildcard: bool, comma: bool) -> bool {
    !first && wildcard && comma
}

/// A qualified wildcard renames a column by its bare name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (qualified && parts != 1),
))]
pub(super) fn rename_source_refused(qualified: bool, parts: usize) -> bool {
    qualified && parts != 1
}

/// A keyword stands for an alias where its class allows it and it begins no clause.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (admitted && !clause),
))]
pub(super) fn alias_word(admitted: bool, clause: bool) -> bool {
    admitted && !clause
}

/// A cross join and a natural join state no condition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cross || natural),
))]
pub(super) fn join_unconstrained(cross: bool, natural: bool) -> bool {
    cross || natural
}

/// A lone name or scalar in brackets is an expression when an alias or an operator follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (joins == 0 && (name || scalar) && (alias || continues)),
))]
pub(super) fn scalar_table(joins: usize, name: bool, scalar: bool, alias: bool, continues: bool) -> bool {
    joins == 0 && (name || scalar) && (alias || continues)
}

/// ONLY belongs to a plain range of valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (clamp && !plain_axis(all, portion, system)),
))]
pub(super) fn clamp_refused(clamp: bool, all: bool, portion: bool, system: bool) -> bool {
    clamp && (all || portion || system)
}

/// A clause that needs a range is refused without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (needed && !range),
))]
pub(super) fn range_refused(needed: bool, range: bool) -> bool {
    needed && !range
}

/// GLOBAL before a join is no alias.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_as && global && join),
))]
pub(super) fn global_join_refused(has_as: bool, global: bool, join: bool) -> bool {
    !has_as && global && join
}

/// Without AS an alias is there only where a word can start one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_as && !starts),
))]
pub(super) fn alias_absent(has_as: bool, starts: bool) -> bool {
    !has_as && !starts
}
