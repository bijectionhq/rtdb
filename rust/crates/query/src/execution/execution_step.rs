//! What the binding of Apply arguments and the opening of a list decide from counts, sizes and flags.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn addressable(bytes: int) -> Option<usize> {
    if bytes <= usize::MAX { Some(bytes as usize) } else { None }
}
}

/// The width of a parameter layout that also holds the parameter at `index`, or none where no width does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> index == usize::MAX,
        out matches Some(wide) ==> wide > index && wide >= width && (wide == width || wide == index + 1),
))]
pub(super) fn width_with(width: usize, index: usize) -> Option<usize> {
    if index == usize::MAX {
        None
    } else if index < width {
        Some(width)
    } else {
        Some(index + 1)
    }
}

/// The bytes of a layout of `width` types of `each` bytes and its fixed part, without what the types own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressable(width * each + 256)))]
pub(super) fn layout_bytes(width: usize, each: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 <= width as int * each as int) by (nonlinear_arith) requires width >= 0, each >= 0; }
    match width.checked_mul(each) {
        Some(bytes) => bytes.checked_add(256),
        None => None,
    }
}

/// The bytes of the slots of `count` arguments of `each` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressable(count * each)))]
pub(super) fn slot_bytes(count: usize, each: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(0 <= count as int * each as int) by (nonlinear_arith) requires count >= 0, each >= 0; }
    count.checked_mul(each)
}

/// The bytes that a type owns beside its own slot, which is already reserved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires inline <= retained,
    ensures out + inline == retained,
))]
pub(super) fn owned_bytes(retained: usize, inline: usize) -> usize {
    retained - inline
}

/// Whether an execution enters the scope of an operator: something observes it, and it is in none yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !rooted && (analysed || traced)))]
pub(super) fn enters_operator(rooted: bool, analysed: bool, traced: bool) -> bool {
    !rooted && (analysed || traced)
}

/// The rows of a page of a list: as asked, or by the option.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        asked matches Some(rows) ==> out == rows,
        asked is None ==> out == standing,
))]
pub(super) fn page_rows(asked: Option<usize>, standing: usize) -> usize {
    match asked {
        Some(rows) => rows,
        None => standing,
    }
}

/// Whether an expression gives no element, whatever its value: it has a type, and none of its legs is a list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !untyped && !lists))]
pub(super) fn gives_no_list(untyped: bool, lists: bool) -> bool {
    !untyped && !lists
}

/// The bytes of the field that a packed list keeps, and its fixed part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressable(field + 512)))]
pub(super) fn packed_bytes(field: usize) -> Option<usize> {
    field.checked_add(512)
}
