//! Which comparisons move a row back, and which classes of key legs a sort may order in part.
//! Verus area `w21_c07_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;
use rtdb_storage_encoding::logical::ScalarType;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a comparison does with the values of one leg of a key type.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LegClass {
    /// It can refuse two of them.
    Refusing,
    /// Whole numbers, which compare exactly.
    Exact,
    /// Other numbers.
    Inexact,
    Plain,
}

/// The classes that the legs of a key type have between them.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Legs {
    pub(crate) may_refuse: bool,
    pub(crate) exact: bool,
    pub(crate) inexact: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn joined(legs: Legs, class: LegClass) -> Legs {
    Legs {
        may_refuse: legs.may_refuse || class is Refusing,
        exact: legs.exact || class is Exact,
        inexact: legs.inexact || class is Inexact,
    }
}

}

/// Partial sorting excludes fallible comparisons and keys that mix integer and other numeric legs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refusing <==> ((*ty) is Interval || (*ty) is IntervalMonthDayMicro || (*ty) is Uri),
    out is Exact <==> ((*ty) is I8 || (*ty) is I16 || (*ty) is I32 || (*ty) is I64
        || (*ty) is U8 || (*ty) is U16 || (*ty) is U32 || (*ty) is U64),
    out is Inexact <==> ((*ty) is F16 || (*ty) is F32 || (*ty) is F64 || (*ty) is Decimal),
))]
pub(crate) fn scalar_class(ty: &ScalarType) -> LegClass {
    use rtdb_storage_encoding::logical::ScalarType as S;
    match ty {
        S::Interval(_) | S::IntervalMonthDayMicro | S::Uri => LegClass::Refusing,
        S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 => LegClass::Exact,
        S::F16 | S::F32 | S::F64 | S::Decimal { .. } => LegClass::Inexact,
        _ => LegClass::Plain,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> class is Refusing))]
pub(crate) fn refuses(class: LegClass) -> bool {
    matches!(class, LegClass::Refusing)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> class is Exact))]
pub(crate) fn is_exact(class: LegClass) -> bool {
    matches!(class, LegClass::Exact)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> class is Inexact))]
pub(crate) fn is_inexact(class: LegClass) -> bool {
    matches!(class, LegClass::Inexact)
}

/// The classes of a type without legs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out.may_refuse, !out.exact, !out.inexact))]
pub(crate) fn no_legs() -> Legs {
    Legs { may_refuse: false, exact: false, inexact: false }
}

/// The classes with one more leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(legs, class)))]
pub(crate) fn with_leg(legs: Legs, class: LegClass) -> Legs {
    Legs {
        may_refuse: legs.may_refuse || refuses(class),
        exact: legs.exact || is_exact(class),
        inexact: legs.inexact || is_inexact(class),
    }
}

/// Whether the left row of a comparison stands after the right one. Two that tie keep their order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> order is Greater))]
pub(crate) fn stands_after(order: Ordering) -> bool {
    matches!(order, Ordering::Greater)
}

/// Reversing a run preserves stability only when every pair strictly decreases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (if reverse { order is Greater } else { order is Less || order is Equal }),
))]
pub(super) fn extends_run(order: Ordering, reverse: bool) -> bool {
    match order {
        Ordering::Less | Ordering::Equal => !reverse,
        Ordering::Greater => reverse,
    }
}

/// Whether a tuple of types still has to be joined, given its place among those that were.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> place is None))]
pub(crate) fn joins_types(place: Option<usize>) -> bool {
    match place {
        Some(_) => false,
        None => true,
    }
}
