//! Which cell of a document states a locality value, and where a SQL row without one lies.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The place key and the cell of a row. A row without a locality value has the empty key, at home.
pub open spec fn lies_at<C>(placed: Option<(Seq<u8>, C)>, home: C) -> (Seq<u8>, C) {
    match placed { Some(placed) => placed, None => (Seq::empty(), home) }
}

pub closed spec fn key_and_cell<C>(placed: Option<(Vec<u8>, C)>) -> Option<(Seq<u8>, C)> {
    match placed { Some((key, cell)) => Some((key@, cell)), None => None }
}

} // verus!

/// Borrow the original bytes until an untyped locality actually needs an owned identity.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LocalityKey<'a, V> {
    Typed(V),
    Binary(&'a [u8]),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded {
        Ok(value) => if key@.len() > 0 { LocalityKey::Typed(value) } else { LocalityKey::Binary(key) },
        Err(_) => LocalityKey::Binary(key),
    },
))]
pub(crate) fn locality_key<V, E>(key: &[u8], decoded: Result<V, E>) -> LocalityKey<'_, V> {
    if key.len() == 0 { return LocalityKey::Binary(key); }
    match decoded {
        Ok(value) => LocalityKey::Typed(value),
        Err(_) => LocalityKey::Binary(key),
    }
}

/// The value of a cell that holds one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if absent { None } else { Some(value) },
))]
pub(crate) fn stated<V>(absent: bool, value: V) -> Option<V> {
    if absent { None } else { Some(value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0@, out.1) == lies_at(key_and_cell(placed), home),
))]
pub(crate) fn placed_or_home<C>(placed: Option<(Vec<u8>, C)>, home: C) -> (Vec<u8>, C) {
    match placed {
        Some(placed) => placed,
        None => (Vec::new(), home),
    }
}
