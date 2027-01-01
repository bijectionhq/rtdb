//! Cache replay, expression equality and ordered conjunction binding.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn comparable(schema: bool, left: usize, right: usize) -> bool {
    schema && left == right
}

pub open spec fn nonempty(width: usize) -> bool { width > 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match cached {
        Some(value) => out == Ok::<T, F>(value),
        None => out == Err::<T, F>(build),
    },
))]
pub(crate) fn cached_or_build<T, F>(cached: Option<T>, build: F) -> Result<T, F> {
    match cached {
        Some(value) => Ok(value),
        None => Err(build),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match binding {
        Ok(value) => out == Ok::<Option<T>, E>(Some(value)),
        Err(error) => out == Err::<Option<T>, E>(error),
    },
))]
pub(crate) fn optional_binding<T, E>(binding: Result<T, E>) -> Result<Option<T>, E> {
    match binding {
        Ok(value) => Ok(Some(value)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match cached {
        None => out == Ok::<Option<T>, E>(None),
        Some(Ok(value)) => out == Ok::<Option<T>, E>(Some(value)),
        Some(Err(error)) => out == Err::<Option<T>, E>(error),
    },
))]
pub(crate) fn replay<T, E>(cached: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match cached {
        Some(result) => optional_binding(result),
        None => Ok(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left == right),
))]
pub(crate) fn same_arity(left: usize, right: usize) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nonempty(width),
))]
pub(crate) fn has_expressions(width: usize) -> bool {
    width != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !comparable(schema, left, right) { Some(false) }
        else if nonempty(left) { None } else { Some(true) },
))]
pub(crate) fn comparison(schema: bool, left: usize, right: usize) -> Option<bool> {
    if !schema || !same_arity(left, right) {
        Some(false)
    } else if has_expressions(left) {
        None
    } else {
        Some(true)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (width > 0),
))]
pub(crate) fn has_parameters(width: usize) -> bool {
    width > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count == 1),
))]
pub(crate) fn single_conjunct(count: usize) -> bool {
    count == 1
}

/// Each level includes the previous one's read obligations.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReadRequirement { ScanKeys, Catalog, Database, SearchScore }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (requirement is Database || requirement is SearchScore
        || (track_catalog && requirement is Catalog)),
))]
pub(super) fn reads_database(requirement: ReadRequirement, track_catalog: bool) -> bool {
    match requirement {
        ReadRequirement::ScanKeys => false,
        ReadRequirement::Catalog => track_catalog,
        ReadRequirement::Database | ReadRequirement::SearchScore => true,
    }
}
