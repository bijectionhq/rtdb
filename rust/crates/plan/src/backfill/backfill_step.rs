//! Which backfill expressions can be recognized and moved below a projection.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A lower bound must be conjoined with the upper bound.
/// A missing written basis can only be an alternative to the upper bound.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Junction { And, Or, Other }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((op is And && lower) || (op is Or && !lower)),
))]
pub(crate) fn span_form(op: Junction, lower: bool) -> bool {
    match op {
        Junction::And => lower,
        Junction::Or => !lower,
        Junction::Other => false,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Operand { Column, Literal, Parameter, Computed }

/// Only literals and bound parameters stay fixed when the stored column is replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (operand is Literal || operand is Parameter),
))]
pub(crate) fn is_constant(operand: Operand) -> bool {
    matches!(operand, Operand::Literal | Operand::Parameter)
}

/// A test against a constant can be evaluated on either the stored or the substituted value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((left is Column && (right is Literal || right is Parameter))
        || (right is Column && (left is Literal || left is Parameter))),
))]
pub(crate) fn holds_constant(left: Operand, right: Operand) -> bool {
    (matches!(left, Operand::Column) && is_constant(right))
        || (matches!(right, Operand::Column) && is_constant(left))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (subject is Column && !negated && constants),
))]
pub(crate) fn list_test(subject: Operand, negated: bool, constants: bool) -> bool {
    !negated && matches!(subject, Operand::Column) && constants
}

/// One stored cell and its literal substitute must account for every column in the predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (columns == 1 && parts is Some),
    out is Some ==> out == parts,
))]
pub(crate) fn goes_beneath<T>(columns: usize, parts: Option<(T, T)>) -> Option<(T, T)> {
    if columns == 1 { parts } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (positional || backfill),
))]
pub(crate) fn never_fails(positional: bool, backfill: bool) -> bool {
    positional || backfill
}

/// Even one backfill can insert a missing column before an existing key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> backfills > 0,
))]
pub(crate) fn needs_order(backfills: usize) -> bool {
    backfills != 0
}

/// A reusable plan depends on the table identity, visible columns and both kinds of history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (oid == planned_oid && columns && backfills && drops),
))]
pub(crate) fn reads_alike(
    oid: Option<i32>, planned_oid: Option<i32>, columns: bool, backfills: bool, drops: bool,
) -> bool {
    let same_table = match (oid, planned_oid) {
        (Some(a), Some(b)) => a == b,
        (None, None) => true,
        _ => false,
    };
    same_table && columns && backfills && drops
}
