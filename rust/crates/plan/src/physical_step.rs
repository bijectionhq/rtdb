//! Physical window keys, replayable scans and the distinction between mark and apply-mark joins.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only an extension carries its input columns without looking through its expressions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (extends && carried),
))]
pub(crate) fn resolve_projection(extends: bool, carried: bool) -> bool {
    !extends || !carried
}

/// Planned numeric column specification for a top-k `ROW_NUMBER()` window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WindowNumericOrderColumn {
    pub position: usize,
    pub float: bool,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Storage { Integer, Float, Other }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (storage is Integer || storage is Float),
    out matches Some(key) ==> key.position == position && key.float == (storage is Float)
        && key.descending == descending && key.nulls_first == nulls_first,
))]
pub(crate) fn numeric_kind(
    storage: Storage, position: usize, descending: bool, nulls_first: bool,
) -> Option<WindowNumericOrderColumn> {
    let float = match storage {
        Storage::Integer => false,
        Storage::Float => true,
        Storage::Other => return None,
    };
    Some(WindowNumericOrderColumn { position, float, descending, nulls_first })
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Operand { Column(u32), Bound(i64), Other }

/// Keep the operand order so that a lower bound cannot be mistaken for an upper bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> ((left is Column && right is Bound) || (left is Bound && right is Column)),
    out matches Some(parts) ==> (if parts.0 {
        left == Operand::Column(parts.1) && right == Operand::Bound(parts.2)
    } else {
        right == Operand::Column(parts.1) && left == Operand::Bound(parts.2)
    }),
))]
pub(crate) fn row_number_key(left: Operand, right: Operand) -> Option<(bool, u32, i64)> {
    match (left, right) {
        (Operand::Column(id), Operand::Bound(n)) => Some((true, id, n)),
        (Operand::Bound(n), Operand::Column(id)) => Some((false, id, n)),
        _ => None,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn can_reopen(stored: bool, plain: bool, predicates: usize) -> bool {
    stored && plain && predicates == 0
}

pub open spec fn repeatable(valid_literal: bool, system_literal: bool) -> bool {
    valid_literal && system_literal
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == can_reopen(stored, plain, predicates),
))]
pub(crate) fn scan_candidate(stored: bool, plain: bool, predicates: usize) -> bool {
    stored && plain && predicates == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == repeatable(valid_literal, system_literal),
))]
pub(crate) fn scan_replay(valid_literal: bool, system_literal: bool) -> bool {
    valid_literal && system_literal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> arguments > 0,
))]
pub(crate) fn correlated_mark(arguments: usize) -> bool {
    arguments != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_column_and_literal_form_a_number_test() {
        use Operand::{Bound, Column, Other};
        assert_eq!(row_number_key(Bound(-1), Column(7)), Some((false, 7, -1)));
        assert_eq!(row_number_key(Column(7), Bound(5)), Some((true, 7, 5)));
        assert_eq!(row_number_key(Column(7), Column(1)), None);
        assert_eq!(row_number_key(Bound(1), Other), None);
    }

    #[test]
    fn a_reopened_scan_never_recomputes_bounds_or_predicates() {
        assert!(scan_candidate(true, true, 0));
        assert!(!scan_candidate(false, true, 0));
        assert!(!scan_candidate(true, false, 0));
        assert!(!scan_candidate(true, true, 1));
        assert!(scan_replay(true, true));
        assert!(!scan_replay(true, false));
        assert!(!scan_replay(false, true));
    }

    #[test]
    fn binding_preserves_numeric_order_and_rejects_other_storage() {
        assert_eq!(numeric_kind(Storage::Other, 1, true, false), None);
        assert_eq!(numeric_kind(Storage::Float, 1, true, false), Some(WindowNumericOrderColumn {
            position: 1, float: true, descending: true, nulls_first: false,
        }));
        assert!(resolve_projection(false, true));
        assert!(resolve_projection(true, false));
        assert!(!resolve_projection(true, true));
    }
}
