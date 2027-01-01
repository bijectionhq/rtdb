//! Which backfill expressions can be recognized and moved below a projection.

use crate::{backfill_span::SpanBytes, binary_op::BinaryOp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the written basis comes from when a scan shows backfilled columns.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ScanBasis<T> { Plain, Reuse(T), Append }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !shows_backfill { ScanBasis::Plain } else {
        match written {
            Some(field) => ScanBasis::Reuse(field),
            None => ScanBasis::Append,
        }
    },
))]
pub(crate) fn scan_basis<T>(shows_backfill: bool, written: Option<T>) -> ScanBasis<T> {
    match (shows_backfill, written) {
        (false, _) => ScanBasis::Plain,
        (true, Some(field)) => ScanBasis::Reuse(field),
        (true, None) => ScanBasis::Append,
    }
}

/// The first test either admits an unversioned row or imposes the last drop as a lower bound.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct VersionTest {
    pub junction: BinaryOp,
    pub lower: Option<(BinaryOp, [u8; 8])>,
    pub upper: (BinaryOp, [u8; 8]),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.upper == (BinaryOp::Lt, span.added),
    span.from is None ==> out.lower is None && out.junction is Or,
    span.from matches Some(from) ==> out.lower == Some((BinaryOp::GtEq, from)) && out.junction is And,
))]
pub(crate) fn version_test(span: SpanBytes) -> VersionTest {
    let upper = (BinaryOp::Lt, span.added);
    match span.from {
        Some(from) => VersionTest { junction: BinaryOp::And, lower: Some((BinaryOp::GtEq, from)), upper },
        None => VersionTest { junction: BinaryOp::Or, lower: None, upper },
    }
}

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

/// A COALESCE has no basis. A CASE must use a column as the basis of its reconstructed span.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (stored.0 is Column && value.0 is Literal && (basis is None || basis == Some(Operand::Column))),
    out is Some ==> out == Some((stored.1, value.1)),
))]
pub(crate) fn projection<T>(stored: (Operand, T), value: (Operand, T), basis: Option<Operand>) -> Option<(T, T)> {
    match (stored, value, basis) {
        ((Operand::Column, cell), (Operand::Literal, fill), None | Some(Operand::Column)) => Some((cell, fill)),
        _ => None,
    }
}

/// Every disjunct must be safe to repeat on the stored and substituted values.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Predicate { Disjunction, Comparison, Refuse }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Disjunction <==> op is Or,
    out is Comparison <==> (op is Eq || op is Lt || op is LtEq || op is Gt || op is GtEq),
))]
pub(crate) fn predicate(op: BinaryOp) -> Predicate {
    match op {
        BinaryOp::Or => Predicate::Disjunction,
        BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => Predicate::Comparison,
        _ => Predicate::Refuse,
    }
}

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

/// Only a conjunction can carry a lower bound. Only a disjunction can admit an absent basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((op is And && lower) || (op is Or && !lower)),
))]
pub(crate) fn span_step(op: BinaryOp, lower: bool) -> bool {
    let junction = match op {
        BinaryOp::And => Junction::And,
        BinaryOp::Or => Junction::Or,
        _ => Junction::Other,
    };
    span_form(junction, lower)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn span_shape_requires_the_right_connective() {
    assert!(span_step(BinaryOp::And, true));
    assert!(span_step(BinaryOp::Or, false));
    assert!(!span_step(BinaryOp::Or, true));
    assert!(!span_step(BinaryOp::Eq, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires valid_predicate ==> call_requires(parts, ()),
    ensures
        !valid_predicate ==> out is None,
        valid_predicate ==> call_ensures(parts, (), out),
))]
pub(crate) fn probe_parts<T, F: FnOnce() -> Option<T>>(valid_predicate: bool, parts: F) -> Option<T> {
    if valid_predicate { parts() } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (column == output),
))]
pub(crate) fn replace_backfill_column(column: u32, output: u32) -> bool {
    column == output
}
