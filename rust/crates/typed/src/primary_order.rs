#![allow(unexpected_cfgs)]

//! Primary order shared by row queries, cursor admission and Count pages.

use std::cmp::Ordering;

use rtdb_value::lex;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type Coordinate = (Seq<u8>, i64);

pub open spec fn before(a: Coordinate, b: Coordinate) -> bool {
    lex::before(a.0, b.0) || (a.0 == b.0 && a.1 < b.1)
}

pub open spec fn precedes_in(reverse: bool, a: Coordinate, b: Coordinate) -> bool {
    before((if reverse { b.0 } else { a.0 }, a.1), (if reverse { a.0 } else { b.0 }, b.1))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == before((left@, from), (right@, at)),
        (out == Ordering::Greater) == before((right@, at), (left@, from)),
        (out == Ordering::Equal) == (left@ == right@ && from == at),
))]
fn compare(left: &[u8], from: i64, right: &[u8], at: i64) -> Ordering {
    match lex::compare(left, right) {
        Ordering::Equal => from.cmp(&at),
        order => order,
    }
}

/// Compare a candidate with a row or exclusive cursor. A key-only bound
/// covers the whole key. Reversing keys never reverses slices within a key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == precedes_in(
            reverse, (key@, from), (cursor.0@, cursor.1.unwrap_or(from)),
        ),
        (out == Ordering::Greater) == precedes_in(
            reverse, (cursor.0@, cursor.1.unwrap_or(from)), (key@, from),
        ),
        (out == Ordering::Equal) == (key@ == cursor.0@ && from == cursor.1.unwrap_or(from)),
        key@ == cursor.0@ ==> ((out == Ordering::Greater) == (cursor.1 matches Some(at) && from > at)),
))]
pub fn primary_cmp(
    reverse: bool, key: &[u8], from: i64, cursor: (&[u8], Option<i64>),
) -> Ordering {
    let (bound, start) = cursor;
    let at = match start { Some(time) => time, None => from };
    if reverse { compare(bound, from, key, at) } else { compare(key, from, bound, at) }
}
