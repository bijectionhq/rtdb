//! Which equalities a condition gives, and which of them are new. Verus area `w21_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::logical::ScalarType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn joined(one: Option<usize>, other: Option<usize>) -> Option<(usize, usize)> {
    match (one, other) { (Some(a), Some(b)) => Some((a, b)), _ => None }
}

/// Two columns are of one class only where both have one.
pub open spec fn shares(one: Option<usize>, other: Option<usize>) -> bool { one is Some && one == other }

pub open spec fn fresh(known: bool, derived: bool) -> bool { !known && !derived }

}

/// The planner only propagates constants over these scalar types, without any coercion.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((*ty) is Bool || (*ty) is I8 || (*ty) is I16 || (*ty) is I32
        || (*ty) is I64 || (*ty) is Utf8 || (*ty) is Uuid),
))]
pub(crate) fn exact_scalar(ty: &ScalarType) -> bool {
    matches!(ty, ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32
        | ScalarType::I64 | ScalarType::Utf8 | ScalarType::Uuid)
}

/// The side that is compared as a column, and then the side that is compared with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left_is_column { (left, right) } else { (right, left) },
))]
pub(crate) fn column_first<T>(left_is_column: bool, left: T, right: T) -> (T, T) {
    if left_is_column { (left, right) } else { (right, left) }
}

/// The position of a column that the schema holds under the type of the equation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_type { at } else { None },
))]
pub(crate) fn typed_position(at: Option<usize>, same_type: bool) -> Option<usize> {
    if same_type { at } else { None }
}

/// An equation of two columns, if the schema holds both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(one, other),
))]
pub(crate) fn equation(one: Option<usize>, other: Option<usize>) -> Option<(usize, usize)> {
    match (one, other) {
        (Some(a), Some(b)) => Some((a, b)),
        _ => None,
    }
}

/// Columns have classes once there is an equation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> equations != 0,
))]
pub(crate) fn has_classes(equations: usize) -> bool {
    equations > 0
}

/// Whether two columns are of one class.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shares(one, other),
))]
pub(crate) fn same_class(one: Option<usize>, other: Option<usize>) -> bool {
    match (one, other) {
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

/// A class implies the equality of two different columns. That of a column with itself drops the rows without a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_class && !same_column),
))]
// lean-link: equal_columns = RTDB.Query.Relational.impliesEquality
pub(crate) fn implies(same_column: bool, same_class: bool) -> bool {
    same_class && !same_column
}

/// An implied equality is added where the condition does not state it and no other column gave it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh(known, derived),
))]
pub(crate) fn is_fresh(known: bool, derived: bool) -> bool {
    !known && !derived
}

/// An input's constraint counts if it is an equality with a constant that is not listed yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (constant && !listed),
))]
pub(crate) fn is_new_constant(constant: bool, listed: bool) -> bool {
    constant && !listed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if known || derived { None } else { Some(test) },
))]
pub(super) fn fresh_test<T>(known: bool, derived: bool, test: T) -> Option<T> {
    if is_fresh(known, derived) { Some(test) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if constant && !listed { Some(test) } else { None },
))]
pub(super) fn constant_test<T>(constant: bool, listed: bool, test: T) -> Option<T> {
    if is_new_constant(constant, listed) { Some(test) } else { None }
}
