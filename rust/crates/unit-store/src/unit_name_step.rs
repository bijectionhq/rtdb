//! Where the parts of an object key begin and end, by the slashes between them.
//!
//! A part is told by its two offsets, so the caller reads the text of the key itself.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `word` stands in `raw` at `from`.
pub open spec fn holds_at(raw: Seq<u8>, from: int, word: Seq<u8>) -> bool {
    &&& from + word.len() <= raw.len()
    &&& forall|i: int| 0 <= i < word.len() ==> raw[from + i] == #[trigger] word[i]
}

/// The first slash from `from` on, or the end of `raw`.
#[verifier::opaque]
pub open spec fn first_slash(raw: Seq<u8>, from: int) -> int
    decreases raw.len() - from,
{
    if from >= raw.len() { raw.len() as int }
    else if raw[from] == 47 { from }
    else { first_slash(raw, from + 1) }
}

/// The part between `before`, which starts the key, and a slash that `behind` follows.
pub open spec fn between(raw: Seq<u8>, before: Seq<u8>, behind: Seq<u8>) -> Option<(int, int)> {
    let from = before.len() as int;
    let to = first_slash(raw, from);
    if holds_at(raw, 0, before) && to < raw.len() && holds_at(raw, to + 1, behind) { Some((from, to)) } else { None }
}

/// Where the names of `family` begin in a storage domain below `root`.
pub open spec fn family_from(raw: Seq<u8>, root: Seq<u8>, family: Seq<u8>) -> Option<int> {
    match between(raw, root, family) {
        Some(domain) => Some(domain.1 + 1 + family.len()),
        None => None,
    }
}

}

/// The end of `word`, if it stands in `raw` at `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(end) ==> holds_at(raw@, from as int, word@) && end == from + word@.len(),
        out is None ==> !holds_at(raw@, from as int, word@),
))]
pub(crate) fn word_end(raw: &[u8], from: usize, word: &[u8]) -> Option<usize> {
    if from > raw.len() || word.len() > raw.len() - from {
        return None;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= word@.len(),
            from + word@.len() <= raw@.len(),
            raw@.len() <= usize::MAX,
            forall|i: int| 0 <= i < at ==> raw@[from + i] == #[trigger] word@[i],
        decreases word@.len() - at,
    ))]
    while at < word.len() {
        if raw[from + at] != word[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(raw@[from + at as int] != word@[at as int]); }
            return None;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(from + word@.len() <= raw.len()); }
    Some(from + word.len())
}

/// The first slash from `from` on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at < raw@.len() && at == first_slash(raw@, from as int),
        out is None ==> first_slash(raw@, from as int) == raw@.len(),
))]
pub(crate) fn slash(raw: &[u8], from: usize) -> Option<usize> {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant first_slash(raw@, at as int) == first_slash(raw@, from as int),
        decreases raw@.len() - at,
    ))]
    while at < raw.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(first_slash(raw@, at as int) == (if raw@[at as int] == 47 {
                at as int
            } else {
                first_slash(raw@, at + 1)
            })) by { reveal(first_slash); }
        }
        if raw[at] == 47 {
            return Some(at);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(first_slash(raw@, at as int) == raw@.len()) by { reveal(first_slash); } }
    None
}

/// The part between `before`, which starts the key, and a slash that `behind` follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(part) ==> between(raw@, before@, behind@) == Some((part.0 as int, part.1 as int)),
        out is None ==> between(raw@, before@, behind@) is None,
))]
pub(crate) fn part_between(raw: &[u8], before: &[u8], behind: &[u8]) -> Option<(usize, usize)> {
    let _ = raw.len();
    match word_end(raw, 0, before) {
        None => None,
        Some(from) => match slash(raw, from) {
            None => None,
            Some(to) => match word_end(raw, to + 1, behind) {
                None => None,
                Some(_) => Some((from, to)),
            },
        },
    }
}

/// Where the names of `family` begin in a storage domain below `root`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(from) ==> family_from(raw@, root@, family@) == Some(from as int),
        out is None ==> family_from(raw@, root@, family@) is None,
))]
pub(crate) fn family_part(raw: &[u8], root: &[u8], family: &[u8]) -> Option<usize> {
    let _ = raw.len();
    match part_between(raw, root, family) {
        Some((_, to)) => Some(to + 1 + family.len()),
        None => None,
    }
}

/// The part from `from` on, if a slash ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(part) ==> part.0 == from && part.1 < raw@.len() && part.1 == first_slash(raw@, from as int),
        out is None ==> first_slash(raw@, from as int) == raw@.len(),
))]
pub(crate) fn closed_part(raw: &[u8], from: usize) -> Option<(usize, usize)> {
    match slash(raw, from) {
        Some(to) => Some((from, to)),
        None => None,
    }
}

/// The part from `from` on, which a slash or the key's end ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == from, out.1 == first_slash(raw@, from as int)))]
pub(crate) fn open_part(raw: &[u8], from: usize) -> (usize, usize) {
    match slash(raw, from) {
        Some(to) => (from, to),
        None => (from, raw.len()),
    }
}

/// The part behind the slash at `end`. A part that ends with the key has none behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> end < raw@.len(),
        out matches Some(part) ==> part.0 == end + 1 && part.1 == first_slash(raw@, end + 1),
))]
pub(crate) fn next_part(raw: &[u8], end: usize) -> Option<(usize, usize)> {
    if end < raw.len() { Some(open_part(raw, end + 1)) } else { None }
}

/// Whether the key is the directory of one archive: a storage domain, `family` and one part more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (family_from(raw@, root@, family@) matches Some(from) && first_slash(raw@, from) == raw@.len()),
))]
pub(crate) fn is_archive(raw: &[u8], root: &[u8], family: &[u8]) -> bool {
    match family_part(raw, root, family) {
        Some(from) => slash(raw, from).is_none(),
        None => false,
    }
}

/// Whether the key is the directory `name` or lies below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (holds_at(raw@, 0, name@) && (raw@.len() == name@.len() || raw@[name@.len() as int] == 47)),
))]
pub(crate) fn lies_in(raw: &[u8], name: &[u8]) -> bool {
    match word_end(raw, 0, name) {
        Some(end) => end == raw.len() || raw[end] == 47,
        None => false,
    }
}
