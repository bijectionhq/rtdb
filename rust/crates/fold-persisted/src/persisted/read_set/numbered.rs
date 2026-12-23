//! The entries of a read by the number that the read gave them. The Verus area is `settled_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The entry a read gave the number `at`. Without it the read could lack a row, so the read stops with what `miss` says.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(miss, ()),
    ensures
        at < entries@.len() ==> (out matches Ok(entry) && *entry == entries@[at as int]),
        at >= entries@.len() ==> (out matches Err(refusal) && call_ensures(miss, (), refusal)),
))]
pub(super) fn numbered<T, E, Miss: FnOnce() -> E>(entries: &[T], at: usize, miss: Miss) -> Result<&T, E> {
    if at < entries.len() { Ok(&entries[at]) } else { Err(miss()) }
}
