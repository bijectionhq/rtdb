//! What a configuration text may allocate, reserved before it is parsed. A bound past `usize` is none.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// How many of the first `end` bytes open a tag, which is `!`.
pub(crate) open spec fn tags_in(text: Seq<u8>, end: int) -> int
    decreases end,
{
    if end <= 0 { 0 } else { tags_in(text, end - 1) + if text[end - 1] == 33 { 1int } else { 0int } }
}
/// `%TAG`
pub(crate) open spec fn names_tag(line: Seq<u8>) -> bool {
    line.len() >= 4 && line[0] == 37 && line[1] == 84 && line[2] == 65 && line[3] == 71
}
}

/// The parser and configuration expansion of an environment value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if length * 64 + 4096 <= usize::MAX { Some((length * 64 + 4096) as usize) } else { None },
))]
pub(super) fn environment_bound(length: usize) -> Option<usize> {
    match length.checked_mul(64) {
        Some(bytes) => bytes.checked_add(4096),
        None => None,
    }
}

/// A scalar of the document.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if length * 32 <= usize::MAX { Some((length * 32) as usize) } else { None },
))]
pub(super) fn text_bound(length: usize) -> Option<usize> {
    length.checked_mul(32)
}

/// A tag of the document.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if length * 32 + 4096 <= usize::MAX { Some((length * 32 + 4096) as usize) } else { None },
))]
pub(super) fn tag_bound(length: usize) -> Option<usize> {
    match length.checked_mul(32) {
        Some(bytes) => bytes.checked_add(4096),
        None => None,
    }
}

/// The parser over a whole document, in which each tag can expand to the longest declared prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if length * 512 + tags * prefix * 32 + 65536 <= usize::MAX { Some((length * 512 + tags * prefix * 32 + 65536) as usize) } else { None },
))]
pub(super) fn document_bound(length: usize, tags: usize, prefix: usize) -> Option<usize> {
    let named = match tags.checked_mul(prefix) {
        Some(named) => named,
        None => return None,
    };
    let expanded = match named.checked_mul(32) {
        Some(expanded) => expanded,
        None => return None,
    };
    let parsed = match length.checked_mul(512) {
        Some(parsed) => parsed,
        None => return None,
    };
    match parsed.checked_add(expanded) {
        Some(bytes) => bytes.checked_add(65536),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= text.len(),
        out as int == tags_in(text@, text@.len() as int),
))]
pub(super) fn count_tags(text: &[u8]) -> usize {
    let mut count = 0usize;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= text.len(),
            count <= i,
            count as int == tags_in(text@, i as int),
        decreases text.len() - i,
    ))]
    while i < text.len() {
        if text[i] == 33 {
            count += 1;
        }
        i += 1;
    }
    count
}

/// Whether a line declares a tag prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == names_tag(line@),
))]
pub(super) fn tag_directive(line: &[u8]) -> bool {
    line.len() >= 4 && line[0] == 37 && line[1] == 84 && line[2] == 65 && line[3] == 71
}

/// The longest line so far that declares a prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= longest,
        directive ==> out >= length,
        out == longest || (directive && out == length),
))]
pub(super) fn longer_prefix(longest: usize, length: usize, directive: bool) -> usize {
    if directive && length > longest { length } else { longest }
}
