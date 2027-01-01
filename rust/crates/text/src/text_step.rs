//! Where a long word is cut, what a folded letter becomes, and which words give no token.
//!
//! `verification/verus/w14_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The longest token in bytes. The crate gives it out as `MAX_TOKEN_BYTES`.
pub(crate) const TOKEN_BYTES: usize = 65_530;

/// What the lowercase of a letter becomes under full case folding.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Folded {
    /// Sharp s, which folds to two letters.
    DoubleS,
    /// The sigma of a word's end, which folds to the one inside a word.
    Sigma,
    Same,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A token of `length` bytes takes `width` more.
pub open spec fn fits(length: int, width: int) -> bool { length + width <= 65_530 }

/// A word gives no token: it is empty, or a listed stop word of an analyzer that drops these.
pub open spec fn silent(empty: bool, filters: bool, listed: bool) -> bool { empty || (filters && listed) }

}

/// Where a character of `width` bytes goes after `length` bytes of a token: whether the token ends before it, and how long the
/// token with the character is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length <= 65_530, 1 <= width <= 4,
    ensures
        out.0 == !fits(length as int, width as int),
        out.1 == if out.0 { width as int } else { length + width },
        1 <= out.1 <= 65_530,
))]
pub(crate) fn placed(length: usize, width: usize) -> (bool, usize) {
    if width > TOKEN_BYTES - length { (true, width) } else { (false, length + width) }
}

/// Whether this byte changes when an ASCII word is lowercased.
#[allow(clippy::manual_range_contains, reason = "The proof reads the two comparisons.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0x41 <= byte <= 0x5A))]
pub(crate) fn ascii_capital(byte: u8) -> bool { 0x41 <= byte && byte <= 0x5A }

/// How many bytes of the rest of an ASCII word its next token takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= rest, out <= 65_530,
        rest > 0 ==> out > 0,
        out < rest ==> out == 65_530,
))]
pub(crate) fn ascii_token(rest: usize) -> usize {
    if rest > TOKEN_BYTES { TOKEN_BYTES } else { rest }
}

/// Whether bytes of a word are left for another token.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rest > 0)))]
pub(crate) fn has_rest(rest: usize) -> bool { rest != 0 }

/// The fold of the lowercase letter with this code point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is DoubleS <==> letter == 0xDF,
        out is Sigma <==> letter == 0x3C2,
))]
pub(crate) fn folded(letter: u32) -> Folded {
    if letter == 0xDF {
        Folded::DoubleS
    } else if letter == 0x3C2 {
        Folded::Sigma
    } else {
        Folded::Same
    }
}

/// Whether the character with this code point ends an elided article: the straight apostrophe or the typographic one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (letter == 0x27 || letter == 0x2019)))]
pub(crate) fn is_apostrophe(letter: u32) -> bool { letter == 0x27 || letter == 0x2019 }

/// Whether a word gives no token.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == silent(empty, filters, listed)))]
pub(crate) fn gives_none(empty: bool, filters: bool, listed: bool) -> bool {
    if empty { true } else { filters && listed }
}

/// The count after one more token. Each token takes a byte of its text or more, so no count reaches the last number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tokens < usize::MAX,
    ensures out == tokens + 1,
))]
pub(crate) fn counted(tokens: usize) -> usize { tokens + 1 }

/// Whether a text gave no token.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (tokens == 0)))]
pub(crate) fn none_counted(tokens: usize) -> bool { tokens == 0 }

/// The history flag has exactly two encodings in a catalog declaration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> flag == 0,
        out == Some(true) <==> flag == 1,
        out is None <==> flag > 1,
))]
pub(crate) fn history_flag(flag: u8) -> Option<bool> {
    match flag {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// The analyzer name consumes the entire tail of the declaration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> declared as int == remaining as int,
))]
pub(crate) fn analyzer_extent(declared: u8, remaining: usize) -> bool {
    declared as usize == remaining
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeaderError {
    Header,
    History,
    Extent,
}

/// Read the entire catalog entry before the analyzer name is interpreted as text.
#[allow(clippy::indexing_slicing, reason = "All three header bytes are present before indexing.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ok) <==> (bytes@.len() >= 3 && bytes@[0] == 1 && bytes@[1] <= 1
        && bytes@.len() == 3 + bytes@[2] as int),
    out matches Ok(fields) ==> fields.0 == (bytes@[1] == 1)
        && fields.1@ == bytes@.subrange(3, bytes@.len() as int),
    out matches Err(HeaderError::Header) <==> (bytes@.len() < 3 || bytes@[0] != 1),
    out matches Err(HeaderError::History) <==> (bytes@.len() >= 3 && bytes@[0] == 1 && bytes@[1] > 1),
    out matches Err(HeaderError::Extent) <==> (bytes@.len() >= 3 && bytes@[0] == 1 && bytes@[1] <= 1
        && bytes@.len() != 3 + bytes@[2] as int),
))]
pub(crate) fn read_header(bytes: &[u8]) -> Result<(bool, &[u8]), HeaderError> {
    if bytes.len() < 3 || bytes[0] != 1 { return Err(HeaderError::Header); }
    let history = match history_flag(bytes[1]) {
        Some(history) => history,
        None => return Err(HeaderError::History),
    };
    let (_, name) = bytes.split_at(3);
    if !analyzer_extent(bytes[2], name.len()) { return Err(HeaderError::Extent); }
    Ok((history, name))
}

/// Analyzer names in the catalog have a one-byte length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires name@.len() <= u8::MAX,
    ensures
        out@.len() == name@.len() + 3,
        out@[0] == 1, out@[1] == (if history { 1u8 } else { 0u8 }), out@[2] == name@.len(),
        out@.subrange(3, out@.len() as int) == name@,
))]
pub(crate) fn write_header(history: bool, name: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + name.len());
    out.push(1);
    out.push(if history { 1 } else { 0 });
    out.push(name.len() as u8);
    out.extend_from_slice(name);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@.subrange(3, out@.len() as int) =~= name@); }
    out
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ordered(ranges: Seq<(u32, u32)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ranges.len() ==>
        (#[trigger] ranges[i]).0 <= (#[trigger] ranges[j]).0 && ranges[i].1 <= ranges[j].1
}
}

/// A hit always names a containing interval.
/// On the ordered Unicode tables, a miss excludes every interval.
#[allow(clippy::indexing_slicing, reason = "The midpoint lies inside the nonempty search window.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> (exists|i: int| 0 <= i < ranges@.len() && (#[trigger] ranges@[i]).0 <= point <= ranges@[i].1),
    !out && ordered(ranges@) ==> (forall|i: int| 0 <= i < ranges@.len() ==>
        point < (#[trigger] ranges@[i]).0 || ranges@[i].1 < point),
))]
pub(crate) fn in_ranges(ranges: &[(u32, u32)], point: u32) -> bool {
    let mut lo = 0;
    let mut hi = ranges.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            lo <= hi <= ranges@.len(),
            ordered(ranges@) ==> (forall|i: int| 0 <= i < lo ==> (#[trigger] ranges@[i]).1 < point),
            ordered(ranges@) ==> (forall|i: int| hi <= i < ranges@.len() ==> point < (#[trigger] ranges@[i]).0),
        decreases hi - lo,
    ))]
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (first, last) = ranges[mid];
        if last < point {
            #[cfg(verus_keep_ghost)]
            proof! {
                if ordered(ranges@) {
                    assert forall|i: int| 0 <= i <= mid implies (#[trigger] ranges@[i]).1 < point by {
                        assert(ranges@[i].1 <= ranges@[mid as int].1);
                    }
                }
            }
            lo = mid + 1;
        } else if point < first {
            #[cfg(verus_keep_ghost)]
            proof! {
                if ordered(ranges@) {
                    assert forall|i: int| mid <= i < ranges@.len() implies point < (#[trigger] ranges@[i]).0 by {
                        assert(ranges@[mid as int].0 <= ranges@[i].0);
                    }
                }
            }
            hi = mid;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ranges@[mid as int].0 <= point <= ranges@[mid as int].1); }
            return true;
        }
    }
    false
}
