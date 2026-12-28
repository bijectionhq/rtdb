//! A recorded refusal has one declared wire label. A caller kind can
//! supply a default only when no owner declaration names that code.
//! The details codec supplies the kind and prior-use flag separately.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::error::Code;
#[cfg(verus_keep_ghost)]
use rtdb_value::error::{one_code, same_kind::one_kind_of_a_third};

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn first_wire(table: Seq<(i32, Code)>, tag: i32, i: int) -> bool {
    0 <= i < table.len() && table[i].0 == tag &&
        forall|j: int| 0 <= j < i ==> #[trigger] table[j].0 != tag
}

pub(super) open spec fn first_code(table: Seq<(i32, Code)>, code: Code, i: int) -> bool {
    0 <= i < table.len() && one_code(table[i].1, code) &&
        forall|j: int| 0 <= j < i ==> !one_code(#[trigger] table[j].1, code)
}

pub(super) open spec fn declares(table: Seq<(i32, Code)>, code: Code, fallback: Option<i32>, tag: i32) -> bool {
    (exists|i: int| #[trigger] first_code(table, code, i) && table[i].0 == tag &&
        (exists|j: int| #[trigger] first_wire(table, tag, j) && one_code(table[j].1, code)))
    || (fallback == Some(tag)
        && (forall|i: int| 0 <= i < table.len() ==> !one_code(#[trigger] table[i].1, code))
        && (forall|i: int| 0 <= i < table.len() ==> #[trigger] table[i].0 != tag))
}

/// A kind that has an explicit declaration cannot be represented by
/// another tag, even if it is also eligible for a default.
pub(super) proof fn canonical(table: Seq<(i32, Code)>, code: Code, fallback: Option<i32>, a: i32, b: i32)
    requires declares(table, code, fallback, a), declares(table, code, fallback, b),
    ensures a == b,
{
    if exists|i: int| #[trigger] first_code(table, code, i) {
        let i = choose|i: int| first_code(table, code, i);
        assert forall|j: int| #[trigger] first_code(table, code, j) implies i == j by {
            if i < j { assert(!one_code(table[i].1, code)); }
            if j < i { assert(!one_code(table[j].1, code)); }
        }
    }
}

/// Codes that are one with a third are one with each other.
proof fn one_code_of_a_third(third: Code, left: Code, right: Code)
    requires one_code(third, left), one_code(third, right),
    ensures one_code(left, right),
{
    one_kind_of_a_third(third.kind, left.kind, right.kind);
}

/// A shared tag is either one declared code, or a default for both
/// codes. Only in the second case do we need the payload to tell them apart.
pub(super) proof fn needs_details(
    table: Seq<(i32, Code)>, tag: i32, a: Code, b: Code, left: Option<i32>, right: Option<i32>,
)
    requires declares(table, a, left, tag), declares(table, b, right, tag), !one_code(a, b),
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
        one_code_of_a_third(table[i].1, a, b);
    }
}

/// A code that is one with a declared code has the label of that code.
pub(super) proof fn one_label(table: Seq<(i32, Code)>, code: Code, same: Code, fallback: Option<i32>, tag: i32)
    requires one_code(same, code), declares(table, code, fallback, tag),
    ensures declares(table, same, fallback, tag),
{
    one_code_of_a_third(same, code, same);
    assert forall|other: Code| #[trigger] one_code(other, code) == one_code(other, same) by {
        if one_code(other, code) {
            one_code_of_a_third(other, code, other);
            one_code_of_a_third(code, other, same);
        }
        if one_code(other, same) {
            one_code_of_a_third(other, same, other);
            one_code_of_a_third(same, other, code);
        }
    }
    if exists|i: int| #[trigger] first_code(table, code, i) {
        let i = choose|i: int| #[trigger] first_code(table, code, i) && table[i].0 == tag;
        let j = choose|j: int| #[trigger] first_wire(table, tag, j) && one_code(table[j].1, code);
        assert forall|k: int| 0 <= k < i implies !one_code(#[trigger] table[k].1, same) by {
            assert(!one_code(table[k].1, code));
        }
        assert(first_code(table, same, i));
        assert(first_wire(table, tag, j) && one_code(table[j].1, same));
    } else {
        assert forall|k: int| 0 <= k < table.len() implies !one_code(#[trigger] table[k].1, same) by {
            assert(!one_code(table[k].1, code));
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(c) ==> exists|i: int| #[trigger] first_wire(table@, tag, i) && table@[i].1 == *c,
        out is None ==> forall|i: int| 0 <= i < table.len() ==> #[trigger] table@[i].0 != tag,
))]
pub(super) fn lookup(table: &[(i32, Code)], tag: i32) -> Option<&Code> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= table.len(), forall|j: int| 0 <= j < i ==> #[trigger] table@[j].0 != tag,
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
    ensures
        out matches Some(tag) ==> exists|i: int| #[trigger] first_code(table@, *code, i) && table@[i].0 == tag,
        out is None ==> forall|i: int| 0 <= i < table.len() ==> !one_code(#[trigger] table@[i].1, *code),
))]
fn declared(table: &[(i32, Code)], code: &Code) -> Option<i32> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= table.len(), forall|j: int| 0 <= j < i ==> !one_code(#[trigger] table@[j].1, *code),
        decreases table.len() - i,
    ))]
    while i < table.len() {
        if table[i].1.is(code) {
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
    ensures
        out matches Some(tag) ==> consistent && !unknown && declares(table@, *code, fallback, tag) &&
            (received is None || received == Some(tag)),
        forall|tag: i32| consistent && !unknown && #[trigger] declares(table@, *code, fallback, tag) &&
            (received is None || received == Some(tag)) ==> out == Some(tag),
))]
pub(super) fn canonical_tag(
    table: &[(i32, Code)], code: &Code, fallback: Option<i32>, consistent: bool, unknown: bool,
    received: Option<i32>,
) -> Option<i32> {
    if !consistent || unknown { return None; }
    let canonical = match declared(table, code) {
        Some(tag) => {
            if !lookup(table, tag)?.is(code) { return None; }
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
