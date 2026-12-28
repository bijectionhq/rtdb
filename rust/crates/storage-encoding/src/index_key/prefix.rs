//! The part of a key that a reader took.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

#[cfg(test)]
mod tests {
    use super::consumed;

    #[test]
    fn consumed_returns_the_prefix_before_the_unread_bytes() {
        let key = b"abcde";
        assert_eq!(consumed(key, b""), Some(key.as_slice()));
        assert_eq!(consumed(key, b"de"), Some(b"abc".as_slice()));
        assert_eq!(consumed(key, key), Some(b"".as_slice()));
        assert_eq!(consumed(key, b"abcdef"), None);
    }
}
