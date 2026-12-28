//! Shared index prefix limits and key decoding.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum leading-value prefixes one query seeks an ordered index with.
pub const MAX_ORDERED_PREFIXES: usize = 1024;

/// The prefix of `key` consumed by a reader that left `rest` unread.
/// Only the length of the remainder matters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> rest@.len() <= key@.len(),
        out matches Some(prefix) ==> prefix@.len() + rest@.len() == key@.len()
            && prefix@ == key@.subrange(0, key@.len() - rest@.len()),
))]
pub fn consumed<'a>(key: &'a [u8], rest: &[u8]) -> Option<&'a [u8]> {
    if rest.len() > key.len() { return None; }
    let used = key.len() - rest.len();
    let (prefix, _) = key.split_at(used);
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@ =~= key@.subrange(0, used as int)); }
    Some(prefix)
}
