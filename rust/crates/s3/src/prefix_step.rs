//! S3 addressing defaults, optional key validation and prefix composition.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Prefix<B, R> {
    Bare,
    Base(B),
    Root(R),
    Join(B, R),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn composition<B, R>(base: Option<B>, root: Option<R>) -> Prefix<B, R> {
    match (base, root) {
        (None, None) => Prefix::Bare,
        (Some(b), None) => Prefix::Base(b),
        (None, Some(r)) => Prefix::Root(r),
        (Some(b), Some(r)) => Prefix::Join(b, r),
    }
}

pub(crate) open spec fn validated<T, E>(key: Result<T, E>) -> Result<Option<T>, E> {
    match key { Ok(k) => Ok(Some(k)), Err(e) => Err(e) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out,
))]
pub(super) fn default_path_style() -> bool {
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes != 0),
))]
pub(super) fn has_text(bytes: usize) -> bool {
    bytes > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes == 0 { None } else { Some(prefix) },
))]
pub(super) fn configured<T>(prefix: T, bytes: usize) -> Option<T> {
    if has_text(bytes) { Some(prefix) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == validated(key),
))]
pub(super) fn present<T, E>(key: Result<T, E>) -> Result<Option<T>, E> {
    match key { Ok(value) => Ok(Some(value)), Err(error) => Err(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match key { Some(k) => validated(k), None => Ok(None) },
))]
pub(super) fn parsed<T, E>(key: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match key { Some(k) => present(k), None => Ok(None) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == composition(None, root),
))]
pub(super) fn without_base<B, R>(root: Option<R>) -> Prefix<B, R> {
    match root { Some(r) => Prefix::Root(r), None => Prefix::Bare }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == composition(Some(base), root),
))]
pub(super) fn with_base<B, R>(base: B, root: Option<R>) -> Prefix<B, R> {
    match root { Some(r) => Prefix::Join(base, r), None => Prefix::Base(base) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == composition(base, root),
))]
pub(super) fn plan<B, R>(base: Option<B>, root: Option<R>) -> Prefix<B, R> {
    match base { Some(b) => with_base(b, root), None => without_base(root) }
}
