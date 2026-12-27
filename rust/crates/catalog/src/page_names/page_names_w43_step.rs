//! A direct key and a digest key occupy disjoint page subspaces.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Key<T> {
    Direct,
    Root(T),
    MissingDigest,
    UnexpectedDigest,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn selected<T>(top: bool, digest: Option<T>) -> Key<T> {
    if top {
        match digest {
            Some(value) => Key::Root(value),
            None => Key::MissingDigest,
        }
    } else if digest.is_some() {
        Key::UnexpectedDigest
    } else {
        Key::Direct
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(top, digest),
))]
pub(super) fn select<T>(top: bool, digest: Option<T>) -> Key<T> {
    match (top, digest) {
        (false, None) => Key::Direct,
        (false, Some(_)) => Key::UnexpectedDigest,
        (true, None) => Key::MissingDigest,
        (true, Some(value)) => Key::Root(value),
    }
}
