//! EVERY and ANY: the step every boolean aggregate takes for one more boolean input.
//!
//! An accumulator holds the reduction of the booleans it read, or nothing before the first one. EVERY (`every`) keeps
//! the conjunction and ANY the disjunction (`joins`). NULL inputs never reach the step: the accumulators skip them, and
//! an accumulator that read no boolean answers NULL, so the reduction is three-valued over the present inputs. A
//! non-boolean, non-null input never reaches the step either: binding refuses an argument whose type admits one
//! (`rtdb_lang::aggregate::require_boolean_input`), and an executor that meets one refuses it, so no value is ever
//! counted as true or false by default.
//!
//! Lean `RTDB.Query.Aggregates` folds the same step (`junction`, `junctionFold`) and proves the answer is NULL exactly
//! when no input is present (`junctionFold_none_iff`), is the conjunction of the present inputs for EVERY
//! (`every_all`) and their disjunction for ANY (`any_any`), depends on no row order (`junctionFold_perm`), and that a
//! typed input refuses exactly when some present input is not a boolean (`reduceTyped_refuses_iff`). Verus area
//! `junction` checks the code against the spec, and link area `junction` proves the code equal to the Lean step.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The step: the first boolean is taken; then EVERY keeps the conjunction and ANY the disjunction.
// lean-link: junction
pub open spec fn junction(previous: Option<bool>, value: bool, every: bool) -> bool {
    match previous {
        None => value,
        Some(p) => if every { p && value } else { p || value },
    }
}

}

/// The reduction of EVERY (`every`) or ANY after one more boolean `value`, given the reduction so far, `None` before
/// the first boolean.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == junction(previous, value, every),
))]
// lean-link: junction = RTDB.Query.Aggregates.junction
pub fn joins(previous: Option<bool>, value: bool, every: bool) -> bool {
    match previous {
        None => value,
        Some(previous) => if every { previous && value } else { previous || value },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_first_boolean_is_taken_then_every_conjoins_and_any_disjoins() {
        for value in [false, true] {
            assert_eq!(joins(None, value, true), value);
            assert_eq!(joins(None, value, false), value);
        }
        assert!(!joins(Some(true), false, true) && !joins(Some(false), true, true) && joins(Some(true), true, true));
        assert!(joins(Some(true), false, false) && joins(Some(false), true, false) && !joins(Some(false), false, false));
    }
}
