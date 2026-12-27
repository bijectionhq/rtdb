//! Composition of refusal details, tuple admission and bounded pauses.

use crate::bound_step::scope_value_admitted;
use crate::pause_step::bounded_nanos;
use crate::received_w42_step::resolved;
use vstd::prelude::*;

verus! {

/// Once a limit or stock has been decoded, the outer refusal cannot erase that choice.
proof fn nested_detail<T>(detail: Option<T>, category: T, unknown: T)
    ensures
        resolved(Some(resolved(detail, category)), unknown) == resolved(detail, category),
        resolved(detail, resolved(Some(category), unknown)) == resolved(detail, category),
{
}

/// Making a column nullable preserves all existing tuples and only adds nulls.
fn widen_column(fits: bool, null: bool, other: bool) {
    let wide = scope_value_admitted(fits, true, null);
    let narrow = scope_value_admitted(fits, false, null);
    assert((other && wide) == (other && (narrow || null)));
}

/// Missing columns fail both the type and nullability checks.
fn missing_column(column: Option<(bool, bool)>, null: bool) {
    let (fits, nullable) = crate::received_w42_step::resolve(column, (false, false));
    let admitted = scope_value_admitted(fits, nullable, null);
    assert(admitted == match column {
        Some((ty, optional)) => ty || (optional && null),
        None => false,
    });
}

/// A shorter pause cannot pass a longer one when both are converted.
fn ordered_pauses(short: u128, long: u128)
    requires short <= long,
{
    let a = bounded_nanos(short);
    let b = bounded_nanos(long);
    assert(a <= b);
    assert(short < long && short < u64::MAX ==> a < b);
    assert(short >= u64::MAX ==> a == b);
}

}
