//! Which declared type can receive a widened integer or a nested value.

#![allow(unexpected_cfgs)]

use rtdb_value::{coercion::Width, logical::ScalarType, widening::widens};

#[cfg(verus_keep_ghost)]
use rtdb_value::coercion::most;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Leg<T> {
    Missing,
    Exact,
    Shape(T),
    Integer(Width, T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn bits(scalar: ScalarType) -> Option<Width> {
    if scalar is I8 { Some(Width::W8) }
    else if scalar is I16 { Some(Width::W16) }
    else if scalar is I32 { Some(Width::W32) }
    else if scalar is I64 { Some(Width::W64) }
    else { None }
}

/// Exact membership stops all rewriting, even after a wider candidate.
/// Structural ties retain the first matching form.
pub(crate) open spec fn selected<T>(before: Leg<T>, next: Leg<T>) -> Leg<T> {
    match (before, next) {
        (Leg::Exact, _) | (_, Leg::Exact) => Leg::Exact,
        (Leg::Missing, _) => next,
        (Leg::Integer(a, _), Leg::Integer(b, _)) if most(a) < most(b) => next,
        _ => before,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bits(*scalar)))]
fn signed_width(scalar: &ScalarType) -> Option<Width> {
    match scalar {
        ScalarType::I8 => Some(Width::W8),
        ScalarType::I16 => Some(Width::W16),
        ScalarType::I32 => Some(Width::W32),
        ScalarType::I64 => Some(Width::W64),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((*scalar) is I8 || (*scalar) is I16 || (*scalar) is I32),
))]
pub(crate) fn short_integer(scalar: &ScalarType) -> bool {
    matches!(signed_width(scalar), Some(Width::W8 | Width::W16 | Width::W32))
}

/// A numeric fallback is available only between signed integers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (bits(*own), bits(*target)) {
        (Some(_), Some(width)) => Leg::Integer(width, leg),
        _ => Leg::Missing,
    },
))]
pub(crate) fn integer_leg<T>(own: &ScalarType, target: &ScalarType, leg: T) -> Leg<T> {
    match (signed_width(own), signed_width(target)) {
        (Some(_), Some(width)) => Leg::Integer(width, leg),
        _ => Leg::Missing,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == selected(before, next),
    match (before, next) {
        (Leg::Integer(a, _), Leg::Integer(b, _)) =>
            out matches Leg::Integer(w, _) && most(a) <= most(w) && most(b) <= most(w),
        _ => true,
    },
))]
pub(crate) fn preferred_leg<T: Copy>(before: Leg<T>, next: Leg<T>) -> Leg<T> {
    match (before, next) {
        (_, Leg::Exact) => Leg::Exact,
        (Leg::Missing, _) => next,
        (Leg::Integer(a, _), Leg::Integer(b, _)) => if widens(b, a) { before } else { next },
        _ => before,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_widest_leg_keeps_its_own_payload_and_an_exact_leg_always_wins() {
    use ScalarType as S;
    let narrow = integer_leg(&S::I64, &S::I8, 1);
    let wider = integer_leg(&S::I64, &S::I32, 2);
    assert_eq!(preferred_leg(narrow, wider), Leg::Integer(Width::W32, 2));
    assert_eq!(preferred_leg(wider, narrow), wider);
    assert_eq!(preferred_leg(wider, Leg::Exact), Leg::Exact);
    assert_eq!(preferred_leg(Leg::Exact, wider), Leg::Exact);
    assert_eq!(preferred_leg(Leg::Shape(1), Leg::Shape(2)), Leg::Shape(1));
    assert_eq!(integer_leg(&S::U64, &S::I32, 1), Leg::Missing);
    assert_eq!(integer_leg(&S::I64, &S::U32, 1), Leg::Missing);
    assert!(!short_integer(&S::U8));
    assert!(!short_integer(&S::I64));
    assert!(short_integer(&S::I32));
}
