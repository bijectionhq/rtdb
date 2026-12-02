#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, slice::slice_subrange};

#[cfg(not(verus_keep_ghost))]
fn slice_subrange(bytes: &[u8], start: usize, end: usize) -> &[u8] {
    &bytes[start..end]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (bytes@.len() > 0),
        out matches Some((header, body)) ==> header == bytes@[0] && body@ == bytes@.skip(1),
))]
pub(super) fn split_header(bytes: &[u8]) -> Option<(u8, &[u8])> {
    if bytes.is_empty() {
        return None;
    }
    let body = slice_subrange(bytes, 1, bytes.len());
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(body@ =~= bytes@.skip(1));
    }
    Some((bytes[0], body))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (prefix@.len() <= bytes@.len() && bytes@.take(prefix@.len() as int) == prefix@),
        out matches Some(body) ==> bytes@ == prefix@ + body@ && body@ == bytes@.skip(prefix@.len() as int),
))]
pub(super) fn strip_prefix<'a>(bytes: &'a [u8], prefix: &[u8]) -> Option<&'a [u8]> {
    if prefix.len() > bytes.len() {
        return None;
    }
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= prefix.len() <= bytes.len(),
            forall|past: int| 0 <= past < index ==> #[trigger] bytes@[past] == prefix@[past],
        decreases prefix.len() - index,
    ))]
    while index < prefix.len() {
        if bytes[index] != prefix[index] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(bytes@.take(prefix@.len() as int)[index as int] == bytes@[index as int]);
            }
            return None;
        }
        index += 1;
    }
    let body = slice_subrange(bytes, prefix.len(), bytes.len());
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(prefix@.len() as int) =~= prefix@);
        assert(body@ =~= bytes@.skip(prefix@.len() as int));
        assert(bytes@ =~= prefix@ + body@);
    }
    Some(body)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires prefix@.len() + body@.len() <= isize::MAX,
    ensures out@ == prefix@ + body@,
))]
pub(super) fn join_bytes(prefix: &[u8], body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(prefix.len() + body.len());
    bytes.extend_from_slice(prefix);
    bytes.extend_from_slice(body);
    bytes
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn framing_byte_prefix_covers_empty_short_matching_and_mismatched_slices() {
        assert_eq!(split_header(b""), None);
        assert_eq!(split_header(b"x"), Some((b'x', b"".as_slice())));
        assert_eq!(split_header(b"xbody"), Some((b'x', b"body".as_slice())));
        for bytes in [b"".as_slice(), b"x", b"ab", b"abc", b"abcdef"] {
            for prefix in [b"".as_slice(), b"abc", b"abd", b"abcdefg"] {
                assert_eq!(strip_prefix(bytes, prefix), bytes.strip_prefix(prefix));
                assert_eq!(
                    strip_prefix(&join_bytes(prefix, bytes), prefix),
                    Some(bytes)
                );
            }
        }
    }
}
