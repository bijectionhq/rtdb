//! Which comparisons move a row back, and which classes of key legs a sort may order in part.
//! Verus area `w21_c07_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a comparison does with the values of one leg of a key type.
#[derive(Clone, Copy)]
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

/// Whether a tuple of types still has to be joined, given its place among those that were.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> place is None))]
pub(crate) fn joins_types(place: Option<usize>) -> bool {
    match place {
        Some(_) => false,
        None => true,
    }
}
