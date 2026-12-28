//! Which declared type can receive a widened integer or a nested value.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{
    coercion::{Refusal, Width, narrowed},
    held::Held,
    logical::ScalarType,
    widening::widens,
};

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::coercion::{fits, most};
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

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Restored {
    Keep,
    I8(i8),
    I16(i16),
    I32(i32),
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Members<T> {
    Keep(T),
    Rebuild { values: T, bytes: usize },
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

pub(crate) open spec fn restored(held: Held<'_>, target: ScalarType) -> Result<Restored, Refusal> {
    match (held, bits(target)) {
        (Held::Signed { value, .. }, Some(width)) => {
            if !fits(value as int, width) { Err(Refusal::Overflow) }
            else {
                Ok(match width {
                    Width::W8 => Restored::I8(value as i8),
                    Width::W16 => Restored::I16(value as i16),
                    Width::W32 => Restored::I32(value as i32),
                    Width::W64 => Restored::Keep,
                })
            }
        },
        _ => Ok(Restored::Keep),
    }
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

/// Exact membership and an absent alternative both leave the original value untouched.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match best {
        Leg::Shape(ty) | Leg::Integer(_, ty) => Some(ty),
        Leg::Missing | Leg::Exact => None,
    },
))]
pub(crate) fn rewrite_leg<T>(best: Leg<T>) -> Option<T> {
    match best {
        Leg::Exact | Leg::Missing => None,
        Leg::Shape(leg) | Leg::Integer(_, leg) => Some(leg),
    }
}

/// A list leg can describe a rewrite only when its collection kind agrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if same_kind { Leg::Shape(leg) } else { Leg::Missing }),
))]
pub(crate) fn list_leg_step<T>(same_kind: bool, leg: T) -> Leg<T> {
    if same_kind { Leg::Shape(leg) } else { Leg::Missing }
}

/// A widened signed cell returns to its declared width only if the whole number fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == restored(held, *target)))]
pub(crate) fn restore(held: Held<'_>, target: &ScalarType) -> Result<Restored, Refusal> {
    let Held::Signed { value, .. } = held else { return Ok(Restored::Keep); };
    let Some(width) = signed_width(target) else { return Ok(Restored::Keep); };
    let number = match narrowed(value as i128, width) {
        Ok(number) => number,
        Err(why) => return Err(why),
    };
    Ok(match width {
        Width::W8 => Restored::I8(number as i8),
        Width::W16 => Restored::I16(number as i16),
        Width::W32 => Restored::I32(number as i32),
        Width::W64 => Restored::Keep,
    })
}

/// Reuse an already typed list, even where allocating another copy would overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(Members::Keep(original)) ==> same_element && original == values,
    same_element ==> out == Some(Members::Keep(values)),
    out is None <==> (!same_element && count * size > usize::MAX),
    out matches Some(Members::Rebuild { values: original, bytes }) ==> original == values && bytes == count * size,
))]
pub(crate) fn members<T>(same_element: bool, count: usize, size: usize, values: T) -> Option<Members<T>> {
    if same_element { return Some(Members::Keep(values)); }
    match count.checked_mul(size) {
        Some(bytes) => Some(Members::Rebuild { values, bytes }),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn list_reuse_skips_the_charge_and_rebuilding_keeps_every_member() {
    assert_eq!(members(true, usize::MAX, 2, 5), Some(Members::Keep(5)));
    assert_eq!(members(false, usize::MAX, 2, 5), None);
    assert_eq!(members(false, 0, 3, 5), Some(Members::Rebuild { values: 5, bytes: 0 }));
    assert_eq!(members(false, 7, 3, 5), Some(Members::Rebuild { values: 5, bytes: 21 }));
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
