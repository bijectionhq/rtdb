//! When a selection on one side of a join moves below it: the side must never be extended with NULL.
//!
//! A join that keeps a side whole extends the other side's columns with NULL for the rows nothing matched. A selection
//! that reads only the columns of a side that is never NULL-extended selects the same rows below the join as above it.
//! On a NULL-extended side it does not: `IS NULL` above the join can keep a row it would remove below.
//!
//! A conjunct of the join's own condition is the opposite case. A side kept whole emits its rows whether or not they
//! satisfy the condition, so a conjunct that reads only that side cannot filter it. It can filter the other side.
//! So a conjunct moves into a side exactly when a selection may move below the join onto the opposite side.
//!
//! `selection_moves` and `condition_moves` decide both moves for a join kind, and are all the optimizer asks.
//!
//! A join key filter leaves out rows that cannot meet an equality of a join. The filter a join builds for its own probe
//! follows from the join's condition, so `condition_moves` decides it. A filter from a join above follows from an
//! equality over this join's output, which no NULL meets, so `filter_passes` allows it on sides that a selection may not
//! reach (`Semantics.filter_on_left`, `filter_on_right`).
//!
//! Lean `RTDB.Query.OuterJoin` states the decisions (`nullExtends`, `pushesInto`, `conditionPushesInto`,
//! `JoinKind.selectionMoves`, `JoinKind.conditionMoves`), and `RTDB.Query.Semantics` proves for the rows of each kind
//! that a move they allow keeps the answer (`selection_on_left`, `selection_on_right`, `condition_on_left`,
//! `condition_on_right`). `OuterJoin` proves that a join emitting, for each row of a side, pairs carrying that row
//! commutes with a selection on it (`select_pushes_into_carried`; inner joins:
//! `Relational.select_pushes_into_join`; left joins: `preserved_side_where_filters_before_left_join`), and refutes the
//! move on a NULL-extended side (`moving_nullable_side_where_can_create_a_row`). Verus area `join_push` checks the code
//! against its specs, and link area `join_push` proves the code equal to the Lean definitions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The sides a join keeps whole, whether or not a row of the other side matches.
/// Semi, anti and single-row joins emit at most one row per left row and never extend the left side.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Preserved {
    Neither,
    Left,
    Right,
    Both,
}

/// Which rows a join emits.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
    Cross,
    Single,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: join_push
pub open spec fn null_extended(preserved: Preserved, left: bool) -> bool {
    match preserved {
        Preserved::Neither => false,
        Preserved::Left => !left,
        Preserved::Right => left,
        Preserved::Both => true,
    }
}

// lean-link: join_push
pub open spec fn preserved_of(kind: JoinKind) -> Preserved {
    match kind {
        JoinKind::Inner => Preserved::Neither,
        JoinKind::Left => Preserved::Left,
        JoinKind::Right => Preserved::Right,
        JoinKind::Full => Preserved::Both,
        JoinKind::Semi => Preserved::Neither,
        JoinKind::Anti => Preserved::Neither,
        JoinKind::Cross => Preserved::Neither,
        JoinKind::Single => Preserved::Left,
    }
}

// lean-link: join_push
pub open spec fn condition_kept_of(kind: JoinKind) -> Preserved {
    match kind {
        JoinKind::Anti => Preserved::Left,
        _ => preserved_of(kind),
    }
}

}

/// Whether the join extends the left side (`left`) or the right side with NULL: the other side is kept whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == null_extended(preserved, left),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.nullExtends
pub fn null_extends(preserved: Preserved, left: bool) -> bool {
    match preserved {
        Preserved::Neither => false,
        Preserved::Left => !left,
        Preserved::Right => left,
        Preserved::Both => true,
    }
}

/// Whether a selection that reads only the left side's columns (`left`) or only the right side's moves below the join.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !null_extended(preserved, left),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.pushesInto
pub fn pushes_into(preserved: Preserved, left: bool) -> bool {
    !null_extends(preserved, left)
}

/// Whether a conjunct of the join's condition that reads only the left side's columns (`left`) or only the right side's
/// moves into that side: the join must not keep the side whole, so it never extends the opposite side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !null_extended(preserved, !left),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.conditionPushesInto
pub fn condition_pushes_into(preserved: Preserved, left: bool) -> bool {
    pushes_into(preserved, !left)
}

/// The sides a join keeps whole. Semi, anti and single-row joins emit left rows, or left rows with one right row,
/// and never extend the left side with NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == preserved_of(kind),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.JoinKind.preserved
pub fn preserved(kind: JoinKind) -> Preserved {
    match kind {
        JoinKind::Inner => Preserved::Neither,
        JoinKind::Left => Preserved::Left,
        JoinKind::Right => Preserved::Right,
        JoinKind::Full => Preserved::Both,
        JoinKind::Semi => Preserved::Neither,
        JoinKind::Anti => Preserved::Neither,
        JoinKind::Cross => Preserved::Neither,
        JoinKind::Single => Preserved::Left,
    }
}

/// The sides whose rows the join emits even where its condition fails. An anti join emits exactly such left rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == condition_kept_of(kind),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.JoinKind.conditionKeeps
pub fn condition_keeps(kind: JoinKind) -> Preserved {
    match kind {
        JoinKind::Anti => Preserved::Left,
        _ => preserved(kind),
    }
}

/// Whether a join of this kind extends the left side (`left`) or the right side with NULL. A hash join built from the
/// left keeps its unmatched probe rows exactly when `extends_side(kind, true)`, and its unmatched build rows when
/// `extends_side(kind, false)`; built from the right, the other way round (Lean `Semantics.hash_join_is_kept`). The
/// output columns of an extended side are nullable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == null_extended(preserved_of(kind), left),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.JoinKind.extendsSide
pub fn extends_side(kind: JoinKind, left: bool) -> bool {
    null_extends(preserved(kind), left)
}

/// Whether a selection that reads only the left side's columns (`left`) or only the right side's moves below a join of
/// this kind. A semi or anti join emits no right column, so no selection above it reads one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !null_extended(preserved_of(kind), left),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.JoinKind.selectionMoves
pub fn selection_moves(kind: JoinKind, left: bool) -> bool {
    pushes_into(preserved(kind), left)
}

/// Whether a conjunct of the condition that reads only the left side's columns (`left`) or only the right side's moves
/// into that side of a join of this kind. A single-row join stops at its second match, and a predicate in the build
/// would be evaluated on rows beyond that decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(kind is Single) && !null_extended(condition_kept_of(kind), !left)),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.JoinKind.conditionMoves
pub fn condition_moves(kind: JoinKind, left: bool) -> bool {
    match kind {
        JoinKind::Single => false,
        _ => condition_pushes_into(condition_keeps(kind), left),
    }
}

/// The join of a selection on a mark, or on the negation of one. The mark's condition is the join's.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if negated { JoinKind::Anti } else { JoinKind::Semi }),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.JoinKind.ofMark
pub fn of_mark(negated: bool) -> JoinKind {
    if negated { JoinKind::Anti } else { JoinKind::Semi }
}

/// Whether a selection on a mark is that join. `certain` says that the condition is never unknown for a row that the
/// mark reads. `NOT IN` leaves a row out for an unknown comparison, where an anti join would keep it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!negated || certain),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.markJoins
pub fn mark_joins(negated: bool, certain: bool) -> bool {
    !negated || certain
}

/// Whether a key filter from a join above, on this join's output columns, passes to the left side (`left`) or to the
/// right side. A row left out on either side of an outer join leaves at most a NULL-extended row, which the equality
/// above refuses. A semi or anti join emits no right column. A single-row join refuses a second match, so its right side
/// must hold every match there is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left || !(kind is Semi || kind is Anti || kind is Single)),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.JoinKind.filterPasses
pub fn filter_passes(kind: JoinKind, left: bool) -> bool {
    match kind {
        JoinKind::Semi | JoinKind::Anti | JoinKind::Single => left,
        JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Cross => true,
    }
}

/// Each output has both input rows and satisfies the join condition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (kind is Inner || kind is Cross),
))]
// lean-link: join_push = RTDB.Query.OuterJoin.JoinKind.inheritsEqualities
pub(crate) fn inherits_equalities(kind: JoinKind) -> bool {
    matches!(kind, JoinKind::Inner | JoinKind::Cross)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match kind {
        JoinKind::Inner => "inner-join"@,
        JoinKind::Cross => "cross-join"@,
        JoinKind::Left | JoinKind::Right => "left-join"@,
        JoinKind::Full => "full-join"@,
        JoinKind::Semi => "semi-join"@,
        JoinKind::Anti => "anti-join"@,
        JoinKind::Single => "single-join"@,
    },
))]
pub(crate) fn join_name_step(kind: JoinKind) -> &'static str {
    match kind {
        JoinKind::Inner => "inner-join",
        JoinKind::Cross => "cross-join",
        JoinKind::Left | JoinKind::Right => "left-join",
        JoinKind::Full => "full-join",
        JoinKind::Semi => "semi-join",
        JoinKind::Anti => "anti-join",
        JoinKind::Single => "single-join",
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_inherited_equality_needs_a_matched_pair() {
        use JoinKind::{Anti, Cross, Full, Inner, Left, Right, Semi, Single};
        for kind in [Inner, Cross] {
            assert!(inherits_equalities(kind));
        }
        for kind in [Left, Right, Full, Anti, Semi, Single] {
            assert!(!inherits_equalities(kind));
        }
    }

    #[test]
    fn a_selection_moves_below_a_join_onto_a_side_never_extended_with_null() {
        assert!(pushes_into(Preserved::Neither, true) && pushes_into(Preserved::Neither, false));
        assert!(pushes_into(Preserved::Left, true) && !pushes_into(Preserved::Left, false));
        assert!(!pushes_into(Preserved::Right, true) && pushes_into(Preserved::Right, false));
        assert!(!pushes_into(Preserved::Both, true) && !pushes_into(Preserved::Both, false));
    }

    #[test]
    fn a_condition_conjunct_filters_only_a_side_the_join_does_not_keep_whole() {
        assert!(condition_pushes_into(Preserved::Neither, true) && condition_pushes_into(Preserved::Neither, false));
        assert!(!condition_pushes_into(Preserved::Left, true) && condition_pushes_into(Preserved::Left, false));
        assert!(condition_pushes_into(Preserved::Right, true) && !condition_pushes_into(Preserved::Right, false));
        assert!(!condition_pushes_into(Preserved::Both, true) && !condition_pushes_into(Preserved::Both, false));
    }

    #[test]
    fn each_join_kind_extends_the_side_opposite_one_it_keeps() {
        use JoinKind::{Anti, Cross, Full, Inner, Left, Right, Semi, Single};
        for (kind, extended) in [
            (Inner, (false, false)), (Cross, (false, false)), (Semi, (false, false)), (Anti, (false, false)),
            (Left, (false, true)), (Single, (false, true)), (Right, (true, false)), (Full, (true, true)),
        ] {
            assert_eq!((extends_side(kind, true), extends_side(kind, false)), extended, "{kind:?}");
        }
    }

    #[test]
    fn each_join_kind_admits_its_own_moves() {
        use JoinKind::{Anti, Cross, Full, Inner, Left, Right, Semi, Single};
        for (kind, selection, condition) in [
            (Inner, (true, true), (true, true)),
            (Cross, (true, true), (true, true)),
            (Semi, (true, true), (true, true)),
            (Anti, (true, true), (false, true)),
            (Left, (true, false), (false, true)),
            (Right, (false, true), (true, false)),
            (Full, (false, false), (false, false)),
            (Single, (true, false), (false, false)),
        ] {
            assert_eq!((selection_moves(kind, true), selection_moves(kind, false)), selection, "{kind:?}");
            assert_eq!((condition_moves(kind, true), condition_moves(kind, false)), condition, "{kind:?}");
        }
    }

    #[test]
    fn a_negated_mark_joins_only_where_no_comparison_is_unknown() {
        assert_eq!((of_mark(false), of_mark(true)), (JoinKind::Semi, JoinKind::Anti));
        assert!(mark_joins(false, false) && mark_joins(false, true) && mark_joins(true, true));
        assert!(!mark_joins(true, false));
    }

    #[test]
    fn a_filter_from_above_passes_unless_it_could_hide_a_match_that_the_join_must_see() {
        use JoinKind::{Anti, Cross, Full, Inner, Left, Right, Semi, Single};
        for kind in [Inner, Left, Right, Full, Cross] {
            assert!(filter_passes(kind, true) && filter_passes(kind, false), "{kind:?}");
        }
        for kind in [Semi, Anti, Single] {
            assert!(filter_passes(kind, true) && !filter_passes(kind, false), "{kind:?}");
        }
    }
}
