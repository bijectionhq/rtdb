//! A recorded refusal has one declared wire label. A caller kind can
//! supply a default only when no owner declaration names that code.
//! The details codec supplies the kind and prior-use flag separately.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use {vstd::prelude::*, vstd::std_specs::cmp::*};

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn exact<T: PartialEq>() -> bool {
    T::obeys_eq_spec() && forall|a: T, b: T| #[trigger] a.eq_spec(&b) <==> a == b
}

pub(super) open spec fn first_wire<I, C>(table: Seq<(I, C)>, tag: I, i: int) -> bool {
    0 <= i < table.len() && table[i].0 == tag &&
        forall|j: int| 0 <= j < i ==> #[trigger] table[j].0 != tag
}

pub(super) open spec fn first_code<I, C>(table: Seq<(I, C)>, code: C, i: int) -> bool {
    0 <= i < table.len() && table[i].1 == code &&
        forall|j: int| 0 <= j < i ==> #[trigger] table[j].1 != code
}

pub(super) open spec fn declares<I, C>(table: Seq<(I, C)>, code: C, fallback: Option<I>, tag: I) -> bool {
    (exists|i: int| #[trigger] first_code(table, code, i) && table[i].0 == tag &&
        (exists|j: int| #[trigger] first_wire(table, tag, j) && table[j].1 == code))
    || (fallback == Some(tag)
        && (forall|i: int| 0 <= i < table.len() ==> #[trigger] table[i].1 != code)
        && (forall|i: int| 0 <= i < table.len() ==> #[trigger] table[i].0 != tag))
}

/// A kind that has an explicit declaration cannot be represented by
/// another tag, even if it is also eligible for a default.
pub(super) proof fn canonical<I, C>(table: Seq<(I, C)>, code: C, fallback: Option<I>, a: I, b: I)
    requires declares(table, code, fallback, a), declares(table, code, fallback, b),
    ensures a == b,
{
    if exists|i: int| #[trigger] first_code(table, code, i) {
        let i = choose|i: int| first_code(table, code, i);
        assert forall|j: int| #[trigger] first_code(table, code, j) implies i == j by {
            if i < j { assert(table[i].1 != code); }
            if j < i { assert(table[j].1 != code); }
        }
    }
}

/// A shared tag is either one declared code, or a default for both
/// codes. Only in the second case do we need the payload to tell them apart.
pub(super) proof fn needs_details<I, C>(
    table: Seq<(I, C)>, tag: I, a: C, b: C, left: Option<I>, right: Option<I>,
)
    requires declares(table, a, left, tag), declares(table, b, right, tag), a != b,
    ensures
        left == Some(tag), right == Some(tag),
        forall|i: int| 0 <= i < table.len() ==> #[trigger] table[i].0 != tag,
{
    if exists|i: int| #[trigger] first_wire(table, tag, i) {
        let i = choose|i: int| first_wire(table, tag, i);
        assert forall|j: int| #[trigger] first_wire(table, tag, j) implies i == j by {
            if i < j { assert(table[i].0 != tag); }
            if j < i { assert(table[j].0 != tag); }
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exact::<I>(),
    ensures
        out matches Some(c) ==> exists|i: int| #[trigger] first_wire(table@, tag, i) && table@[i].1 == *c,
        out is None ==> forall|i: int| 0 <= i < table.len() ==> #[trigger] table@[i].0 != tag,
))]
pub(super) fn lookup<I: PartialEq, C>(table: &[(I, C)], tag: I) -> Option<&C> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant exact::<I>(), i <= table.len(), forall|j: int| 0 <= j < i ==> #[trigger] table@[j].0 != tag,
        decreases table.len() - i,
    ))]
    while i < table.len() {
        if table[i].0 == tag {
            #[cfg(verus_keep_ghost)]
            proof! { assert(first_wire(table@, tag, i as int)); }
            return Some(&table[i].1);
        }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exact::<C>(),
    ensures
        out matches Some(tag) ==> exists|i: int| #[trigger] first_code(table@, *code, i) && table@[i].0 == tag,
        out is None ==> forall|i: int| 0 <= i < table.len() ==> #[trigger] table@[i].1 != *code,
))]
fn declared<I: Copy, C: PartialEq>(table: &[(I, C)], code: &C) -> Option<I> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant exact::<C>(), i <= table.len(), forall|j: int| 0 <= j < i ==> #[trigger] table@[j].1 != *code,
        decreases table.len() - i,
    ))]
    while i < table.len() {
        if table[i].1 == *code {
            #[cfg(verus_keep_ghost)]
            proof! { assert(first_code(table@, *code, i as int)); }
            return Some(table[i].0);
        }
        i += 1;
    }
    None
}

/// Refuse a declaration that would restore a different code. The
/// invariant holds even if a future declaration collides with a tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exact::<I>(), exact::<C>(),
    ensures
        out matches Some(tag) ==> consistent && !unknown && declares(table@, *code, fallback, tag) &&
            (received is None || received == Some(tag)),
        forall|tag: I| consistent && !unknown && #[trigger] declares(table@, *code, fallback, tag) &&
            (received is None || received == Some(tag)) ==> out == Some(tag),
))]
pub(super) fn select<I: Copy + PartialEq, C: PartialEq>(
    table: &[(I, C)], code: &C, fallback: Option<I>, consistent: bool, unknown: bool,
    received: Option<I>,
) -> Option<I> {
    if !consistent || unknown { return None; }
    let canonical = match declared(table, code) {
        Some(tag) => {
            if *lookup(table, tag)? != *code { return None; }
            tag
        }
        None => {
            let tag = fallback?;
            if lookup(table, tag).is_some() { return None; }
            tag
        }
    };
    if let Some(tag) = received {
        if tag != canonical { return None; }
    }
    Some(canonical)
}
