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
//! Lean `RTDB.Query.OuterJoin` states the decisions (`nullExtends`, `pushesInto`, `conditionPushesInto`), proves that a join emitting, for each
//! row of a side, pairs carrying that row commutes with a selection on it (`select_pushes_into_carried`; inner joins:
//! `Relational.select_pushes_into_join`; left joins: `preserved_side_where_filters_before_left_join`), and refutes the
//! move on a NULL-extended side (`moving_nullable_side_where_can_create_a_row`). Verus area `join_push` checks the code
//! against its specs, and link area `join_push` proves the code equal to the Lean definitions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The sides a join keeps whole, whether or not a row of the other side matches.
/// Semi, anti and single-row joins emit at most one row per left row and never extend the left side.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
pub enum Preserved {
    Neither,
    Left,
    Right,
    Both,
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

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
}
