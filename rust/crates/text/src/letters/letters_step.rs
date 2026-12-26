//! What an ASCII character is, where the lowercase of another one stands, and when a sigma is final.
//!
//! `verification/verus/w23_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the lowercase of a character comes from.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Lowering {
    /// The lowercase of an ASCII character.
    Ascii(u8),
    /// The dotted capital I, the one character with two in its lowercase.
    Dotted,
    /// The table has it, or the character stays as it is.
    Table,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn digit(code: u32) -> bool { 0x30 <= code && code <= 0x39 }

pub open spec fn capital(code: u32) -> bool { 0x41 <= code && code <= 0x5A }

pub open spec fn small(code: u32) -> bool { 0x61 <= code && code <= 0x7A }

/// The ASCII characters that case passes over.
pub open spec fn passed_over(code: u32) -> bool {
    code == 0x27 || code == 0x2E || code == 0x3A || code == 0x5E || code == 0x60
}

/// The lowercase of an ASCII character.
pub open spec fn lowered(code: u32) -> int { if capital(code) { code + 32 } else { code as int } }

/// The pairs stand in the order of their first characters.
pub open spec fn sorted(pairs: Seq<(char, char)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < pairs.len() ==>
        ((#[trigger] pairs[i]).0 as u32) < ((#[trigger] pairs[j]).0 as u32)
}
}

/// Whether a character is ASCII, which the tables leave out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> code < 0x80))]
pub(super) fn is_ascii(code: u32) -> bool {
    code < 0x80
}

/// Whether an ASCII character is a letter. Each of them has case.
#[allow(clippy::manual_range_contains, reason = "The proof reads the two comparisons.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> capital(code) || small(code)))]
pub(super) fn ascii_letter(code: u32) -> bool {
    (0x41 <= code && code <= 0x5A) || (0x61 <= code && code <= 0x7A)
}

/// Whether an ASCII character is a letter or a digit.
#[allow(clippy::manual_range_contains, reason = "The proof reads the two comparisons.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digit(code) || capital(code) || small(code)))]
pub(super) fn ascii_alphanumeric(code: u32) -> bool {
    (0x30 <= code && code <= 0x39) || ascii_letter(code)
}

/// Whether case passes over an ASCII character: the apostrophe, full stop, colon, circumflex and grave accent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> passed_over(code)))]
pub(super) fn ascii_passed_over(code: u32) -> bool {
    code == 0x27 || code == 0x2E || code == 0x3A || code == 0x5E || code == 0x60
}

/// Where the lowercase of the character with this code point comes from.
#[allow(clippy::manual_range_contains, reason = "The proof reads the two comparisons.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Dotted <==> code == 0x130,
    out is Ascii <==> code < 0x80,
    out matches Lowering::Ascii(lower) ==> lower == lowered(code),
))]
pub(super) fn lowering(code: u32) -> Lowering {
    if code == 0x130 {
        Lowering::Dotted
    } else if code >= 0x80 {
        Lowering::Table
    } else if 0x41 <= code && code <= 0x5A {
        Lowering::Ascii((code + 32) as u8)
    } else {
        Lowering::Ascii(code as u8)
    }
}

/// Where a character stands among the first ones of the pairs. A hit always names it, and in a sorted table a miss
/// says that it is not there.
#[allow(clippy::indexing_slicing, reason = "The midpoint lies inside the nonempty search window.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(at) ==> at < pairs@.len() && pairs@[at as int].0 == wanted,
    out is None && sorted(pairs@) ==> (forall|i: int| 0 <= i < pairs@.len() ==> (#[trigger] pairs@[i]).0 != wanted),
))]
pub(super) fn place_of(pairs: &[(char, char)], wanted: char) -> Option<usize> {
    let mut lo = 0usize;
    let mut hi = pairs.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            lo <= hi <= pairs@.len(),
            sorted(pairs@) ==> (forall|i: int| 0 <= i < lo ==> (#[trigger] pairs@[i]).0 != wanted),
            sorted(pairs@) ==> (forall|i: int| hi <= i < pairs@.len() ==> (#[trigger] pairs@[i]).0 != wanted),
        decreases hi - lo,
    ))]
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (held, _) = pairs[mid];
        if held == wanted { return Some(mid); }
        if (held as u32) < (wanted as u32) {
            #[cfg(verus_keep_ghost)]
            proof! {
                if sorted(pairs@) {
                    assert forall|i: int| 0 <= i <= mid implies (#[trigger] pairs@[i]).0 != wanted by {
                        if i < mid { assert((pairs@[i].0 as u32) < (pairs@[mid as int].0 as u32)); }
                    }
                }
            }
            lo = mid + 1;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                if sorted(pairs@) {
                    assert forall|i: int| mid <= i < pairs@.len() implies (#[trigger] pairs@[i]).0 != wanted by {
                        if mid < i { assert((pairs@[mid as int].0 as u32) < (pairs@[i].0 as u32)); }
                    }
                }
            }
            hi = mid;
        }
    }
    None
}

/// The table supplies both the lookup key and its replacement. A miss leaves the character alone.
#[allow(clippy::indexing_slicing, reason = "The search returns only an index of the supplied pairs.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    character == 'İ' ==> out == ('i', Some('\u{307}')),
    character != 'İ' ==> out.1 == None,
    (character as u32) < 0x80 ==> (out.0 as u32) == lowered(character as u32),
    (character as u32) >= 0x80 && character != 'İ' ==> (
        (exists|i: int| 0 <= i < pairs@.len() && #[trigger] pairs@[i] == (character, out.0))
        || out.0 == character && (sorted(pairs@) ==> (
            forall|i: int| 0 <= i < pairs@.len() ==> (#[trigger] pairs@[i]).0 != character
        ))
    ),
))]
pub(super) fn lower_pair(character: char, pairs: &[(char, char)]) -> (char, Option<char>) {
    match lowering(character as u32) {
        Lowering::Dotted => ('i', Some('\u{307}')),
        Lowering::Ascii(lower) => (lower as char, None),
        Lowering::Table => match place_of(pairs, character) {
            Some(at) => {
                let mapped = pairs[at].1;
                #[cfg(verus_keep_ghost)]
                proof! { assert(pairs@[at as int] == (character, mapped)); }
                (mapped, None)
            }
            None => (character, None),
        },
    }
}

/// Whether a character is the capital sigma, whose lowercase depends on where it stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> code == 0x3A3))]
pub(super) fn is_capital_sigma(code: u32) -> bool {
    code == 0x3A3
}

/// Whether a sigma ends its word: a cased character stands before it, and none after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cased_before && !cased_after))]
pub(super) fn ends_word(cased_before: bool, cased_after: bool) -> bool {
    cased_before && !cased_after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if cased_before && !cased_after { 'ς' } else { 'σ' },
))]
pub(super) fn sigma(cased_before: bool, cased_after: bool) -> char {
    if ends_word(cased_before, cased_after) { 'ς' } else { 'σ' }
}
