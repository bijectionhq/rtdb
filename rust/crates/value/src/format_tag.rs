//! The name and version that open a stored object, checked before anything behind them is decoded.
//!
//! A tag is the ASCII name of one format and its version, ended by the only NUL byte in it: `rtdb/erase-entry/v1\0`. The
//! NUL makes the tags prefix free, so bytes that open under one tag open under no other. A format whose layout changes
//! takes the next version, and every object of the earlier version is then refused instead of read under the new layout.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A tag ends in its only NUL byte.
pub open spec fn terminated(tag: Seq<u8>) -> bool {
    tag.len() > 0 && tag.last() == 0 && forall|i: int| 0 <= i < tag.len() - 1 ==> tag[i] != 0
}

} // verus!

/// `tag`, checked where it is declared: a constant whose tag does not end in its only NUL byte does not compile.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
#[allow(clippy::indexing_slicing, reason = "The tag is not empty, so both indexes are in it.")]
pub const fn named(tag: &'static [u8]) -> &'static [u8] {
    assert!(!tag.is_empty(), "a format tag has a name");
    let last = tag.len() - 1;
    let mut at = 0;
    while at < last {
        assert!(tag[at] != 0, "a format tag ends at its first NUL byte");
        at += 1;
    }
    assert!(tag[last] == 0, "a format tag ends in a NUL byte");
    tag
}

/// What `bytes` holds behind `tag`, or `None` when they open under any other tag or none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some == (bytes@.len() >= tag@.len() && bytes@.take(tag@.len() as int) == tag@),
    out matches Some(body) ==> bytes@ == tag@ + body@,
))]
pub fn body<'a>(tag: &[u8], bytes: &'a [u8]) -> Option<&'a [u8]> {
    if bytes.len() < tag.len() || !bytes.starts_with(tag) { return None; }
    let body = &bytes[tag.len()..];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(tag@.len() as int) =~= tag@);
        assert(bytes@ =~= tag@ + body@);
    }
    Some(body)
}

#[cfg(test)]
mod tests {
    use super::{body, named};

    const FIRST: &[u8] = named(b"rtdb/test/v1\0");
    const SECOND: &[u8] = named(b"rtdb/test/v2\0");
    const ELEVENTH: &[u8] = named(b"rtdb/test/v11\0");

    #[test]
    fn bytes_open_under_their_own_tag_alone() {
        let stored = [FIRST, b"body"].concat();
        assert_eq!(body(FIRST, &stored), Some(b"body".as_slice()));
        assert_eq!(body(FIRST, FIRST), Some([].as_slice()));
        for other in [SECOND, ELEVENTH] {
            assert_eq!(body(other, &stored), None);
            assert_eq!(body(FIRST, &[other, b"body"].concat()), None);
        }
        assert_eq!(body(FIRST, b"body"), None, "bytes from before the tag are refused");
        for cut in 0..FIRST.len() { assert_eq!(body(FIRST, &FIRST[..cut]), None); }
    }
}
