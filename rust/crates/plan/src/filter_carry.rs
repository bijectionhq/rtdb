//! Which key filters of a join above an operator hands down to an input, and to which column of it.
//!
//! Such a filter leaves out rows that cannot meet an equality of the join. It passes beneath an operator that a selection on
//! the same columns crosses (Lean `Semantics.filter_beneath` and its instances). [`carry`] decides that for each operator and
//! says how a column of the output is found in the input. [`hands_down`] then decides one column. A set operation reads its
//! inputs by place and not by column id, so one of its filters passes only where both ids stand at one place. Verus area
//! `filter_carry` checks the code. `pushdown` reads the operator and the schemas.

#![allow(unexpected_cfgs)]

use crate::binary_op::BinaryOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A conjunction contributes both subtrees. An equality supplies at most one key from two orientations.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum JoinTerm<T> {
    Both(T, T),
    Equality([(T, T); 2]),
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Both <==> op is And,
    out is Equality <==> op is Eq,
    out matches JoinTerm::Both(a, b) ==> a == left && b == right,
    out matches JoinTerm::Equality(pairs) ==> pairs@[0] == (left, right) && pairs@[1] == (right, left),
))]
pub(crate) fn join_term<T: Copy>(op: BinaryOp, left: T, right: T) -> JoinTerm<T> {
    match op {
        BinaryOp::And => JoinTerm::Both(left, right),
        BinaryOp::Eq => JoinTerm::Equality([(left, right), (right, left)]),
        _ => JoinTerm::Other,
    }
}

/// An operator over the input that a filter would reach.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Operator {
    Filter,
    /// `bounded` says that it keeps some of the sorted rows and no other.
    Sort { bounded: bool },
    Distinct,
    /// UNION, INTERSECT or EXCEPT, with or without ALL.
    Set,
    Unnest,
    /// `copies` says that each new column copies one of the input.
    Extend { copies: bool },
    /// A projection or a rename. `copies` says that no output of it can fail for a row that the filter leaves out.
    Project { copies: bool },
    Aggregate,
    /// `passes` is `join_push::filter_passes` for this side of the join.
    Join { passes: bool },
    /// Any other. A row bound, a window, a row number and a mark read rows for the sake of other rows.
    Other,
}

/// How a filter on an output column reaches an input.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Carry {
    /// It does not.
    Nothing,
    /// On the input's column of the same id, which holds the same values.
    SameColumn,
    /// On the input's column of the same id, if that column stands at the same place.
    SamePlace,
    /// On the input's column that the output copies.
    Copied,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A selection on the output's columns gives the same rows when the input's rows are selected first.
pub open spec fn crosses(over: Operator) -> bool {
    match over {
        Operator::Filter | Operator::Distinct | Operator::Set | Operator::Unnest | Operator::Aggregate => true,
        Operator::Sort { bounded } => !bounded,
        Operator::Extend { copies } | Operator::Project { copies } => copies,
        Operator::Join { passes } => passes,
        Operator::Other => false,
    }
}

}

/// How the filters above `over` reach its input.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Nothing) == !crosses(over),
        crosses(over) ==> (out is SamePlace) == (over is Set),
        crosses(over) ==> (out is Copied) == (over is Project || over is Aggregate),
))]
pub fn carry(over: Operator) -> Carry {
    match over {
        Operator::Set => Carry::SamePlace,
        Operator::Aggregate => Carry::Copied,
        Operator::Project { copies } => if copies { Carry::Copied } else { Carry::Nothing },
        Operator::Filter | Operator::Distinct | Operator::Unnest => Carry::SameColumn,
        Operator::Sort { bounded } => if bounded { Carry::Nothing } else { Carry::SameColumn },
        Operator::Extend { copies: passes } | Operator::Join { passes } => if passes { Carry::SameColumn } else { Carry::Nothing },
        Operator::Other => Carry::Nothing,
    }
}

/// Whether a filter reaches the input's column at `input`. The filter is on the column at `output` of the operator. None is
/// a column that is not there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(carry is Nothing) && input is Some && (carry is SamePlace ==> output == input)),
))]
pub fn hands_down(carry: Carry, output: Option<usize>, input: Option<usize>) -> bool {
    let Some(input) = input else { return false; };
    match carry {
        Carry::Nothing => false,
        Carry::SamePlace => match output {
            Some(output) => output == input,
            None => false,
        },
        Carry::SameColumn | Carry::Copied => true,
    }
}

/// A computed column can carry a filter only through its actual source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    carry is Nothing ==> out is None,
    carry is Copied ==> out == copied,
    (carry is SameColumn || carry is SamePlace) ==> out == Some(id),
))]
pub(crate) fn source_column<T>(carry: Carry, id: T, copied: Option<T>) -> Option<T> {
    match carry {
        Carry::Nothing => None,
        Carry::Copied => copied,
        Carry::SameColumn | Carry::SamePlace => Some(id),
    }
}

/// One equality can supply at most one key, even when both directions are tried.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    conjuncts is None ==> out == 1,
    conjuncts matches Some(pair) ==> out ==
        (if pair.0 + pair.1 <= usize::MAX { pair.0 + pair.1 } else { usize::MAX as int }),
))]
pub(crate) fn key_slots(conjuncts: Option<(usize, usize)>) -> usize {
    match conjuncts {
        Some((left, right)) => left.saturating_add(right),
        None => 1,
    }
}

/// The operand opposite the probe column must read a build column and no other input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (references > 0 && all_in_build),
))]
pub(crate) fn build_operand(references: usize, all_in_build: bool) -> bool {
    references != 0 && all_in_build
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn computed_outputs_need_a_copy_and_each_conjunct_reserves_its_keys() {
        assert_eq!(source_column(Carry::Copied, 7, None), None);
        assert_eq!(source_column(Carry::Copied, 7, Some(2)), Some(2));
        assert_eq!(source_column(Carry::SamePlace, 7, Some(2)), Some(7));
        assert_eq!(source_column(Carry::Nothing, 7, Some(2)), None);
        assert_eq!(key_slots(None), 1);
        assert_eq!(key_slots(Some((2, 3))), 5);
        assert_eq!(key_slots(Some((usize::MAX, 1))), usize::MAX);
    }

    #[test]
    fn a_set_operation_hands_a_filter_down_by_place() {
        let set = carry(Operator::Set);
        assert!(hands_down(set, Some(1), Some(1)));
        assert!(!hands_down(set, Some(0), Some(1)) && !hands_down(set, None, Some(1)) && !hands_down(set, Some(1), None));
        assert!(hands_down(carry(Operator::Aggregate), Some(0), Some(1)), "a group key is a copy");
    }

    #[test]
    fn a_bound_and_a_computed_output_hand_nothing_down() {
        for over in [Operator::Sort { bounded: true }, Operator::Extend { copies: false }, Operator::Project { copies: false },
            Operator::Join { passes: false }, Operator::Other] {
            assert!(!hands_down(carry(over), Some(0), Some(0)));
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if mode is Copied { computed } else { empty },
))]
pub(crate) fn computed_step<T>(mode: Carry, computed: T, empty: T) -> T {
    match mode {
        Carry::Copied => computed,
        Carry::Nothing | Carry::SameColumn | Carry::SamePlace => empty,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_copied_filters_use_computed_columns() {
    assert_eq!(computed_step(Carry::Copied, 1, 0), 1);
    for mode in [Carry::SameColumn, Carry::SamePlace, Carry::Nothing] {
        assert_eq!(computed_step(mode, 1, 0), 0);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match accepted {
        Some(Ok(found)) => Ok(!found),
        Some(Err(error)) => Err(error),
        None => Ok(true),
    },
))]
pub(crate) fn try_other_side<E>(accepted: Option<Result<bool, E>>) -> Result<bool, E> {
    match accepted {
        Some(Ok(found)) => Ok(!found),
        Some(Err(error)) => Err(error),
        None => Ok(true),
    }
}
