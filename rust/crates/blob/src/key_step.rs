//! Physical directory plans and byte extents for storage keys.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Path<T> { Single(T), Join(T, T) }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn capped(size: int) -> int {
    if size <= usize::MAX { size } else { usize::MAX as int }
}

pub(crate) open spec fn qualified<T>(prefix: Option<T>, key: T) -> Path<T> {
    match prefix {
        Some(root) => Path::Join(root, key),
        None => Path::Single(key),
    }
}

pub(crate) open spec fn listing<T>(base: Option<T>, directory: Option<T>) -> Option<Path<T>> {
    match directory {
        Some(key) => Some(qualified(base, key)),
        None => match base { Some(root) => Some(Path::Single(root)), None => None },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(bytes as int + extra as int),
))]
pub(crate) fn add_extent(bytes: usize, extra: usize) -> usize {
    if extra > usize::MAX - bytes { usize::MAX } else { bytes + extra }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(bytes as int + 1),
))]
pub(crate) fn directory_extent(bytes: usize) -> usize {
    add_extent(bytes, 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(base as int + 1 + suffix as int),
))]
pub(crate) fn join_extent(base: usize, suffix: usize) -> usize {
    add_extent(directory_extent(base), suffix)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == qualified(prefix, key),
))]
pub(crate) fn qualify<T>(prefix: Option<T>, key: T) -> Path<T> {
    match prefix {
        None => Path::Single(key),
        Some(root) => Path::Join(root, key),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == listing(base, directory),
))]
pub(crate) fn directory<T>(base: Option<T>, directory: Option<T>) -> Option<Path<T>> {
    match directory {
        Some(key) => Some(qualify(base, key)),
        None => match base {
            Some(root) => Some(Path::Single(root)),
            None => None,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> character == '/',
))]
pub(crate) fn is_separator(character: char) -> bool {
    character == '/'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> trimmed_bytes == 0,
))]
pub(crate) fn is_root(trimmed_bytes: usize) -> bool {
    trimmed_bytes == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires maximum < usize::MAX,
    ensures out == match listing {
        Some(text) => Ok(Some(text)), None => Err((maximum + 1) as usize),
    },
))]
pub(crate) fn listed_directory<T>(listing: Option<T>, maximum: usize) -> Result<Option<T>, usize> {
    match listing {
        Some(text) => Ok(Some(text)),
        None => Err(directory_extent(maximum)),
    }
}
