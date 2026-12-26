//! Index precedence and count constraint changes within one staged write.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn present(ordered: bool, side: bool) -> bool { ordered || side }

pub open spec fn absent(range: bool, grouped: bool) -> bool { !range && !grouped }

pub open spec fn unchanged(prior: Option<bool>) -> bool { prior == Some(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures known matches Some(table) ==> out == table,
        known is None ==> out == undefined,
))]
pub(crate) fn previous<'a, T>(known: Option<&'a T>, undefined: &'a T) -> &'a T {
    match known {
        Some(table) => table,
        None => undefined,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == present(ordered, side),
))]
pub(crate) fn was_indexed(ordered: bool, side: bool) -> bool {
    ordered || side
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unchanged(prior),
))]
pub(crate) fn same_definition(prior: Option<bool>) -> bool {
    match prior {
        Some(same) => same,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures next matches Some(pair) ==> out == Some(pair.1),
        next is None ==> out is None,
))]
pub(crate) fn install<T>(next: Option<(bool, T)>) -> Option<T> {
    match next {
        Some((_, declaration)) => Some(declaration),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !declared,
))]
pub(crate) fn needs_table(declared: bool) -> bool {
    !declared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == absent(range, grouped),
))]
pub(crate) fn removed(range: bool, grouped: bool) -> bool {
    !range && !grouped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match width {
        None => out is None,
        Some(bytes) => out == Some(bytes as u64),
    },
))]
pub(crate) fn prefix_width(width: Option<u32>) -> Option<u64> {
    match width {
        Some(bytes) => Some(bytes as u64),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == schema@.len(), out.1 == table@.len(),
))]
pub(crate) fn key_lengths(schema: &[u8], table: &[u8]) -> (usize, usize) {
    (schema.len(), table.len())
}
