//! Unquoted identifiers over bytes: where a part of a qualified name ends, the spaces around it, whether it may be
//! written unquoted, and its case folding.
//!
//! A qualified name is parts separated by `.`, with SQL whitespace (space, tab, line feed, carriage return, vertical
//! tab, form feed) around each. An unquoted part ends at the next `.` (`part_end`), loses its trailing spaces
//! (`trim_end`), must be non-empty and hold no `"` (`admits`), and is folded to ASCII lowercase (`fold`). A name is
//! written unquoted only when it is a lowercase letter or `_` followed by lowercase letters, digits and `_` (`simple`,
//! spec `unquoted_name`),
//! and such a name reads back as itself (`simple_reads_back`): it holds no `.`, no space and no `"`, and folding leaves
//! it unchanged. Verus area `sql_ident`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// SQL whitespace.
pub open spec fn space(byte: u8) -> bool {
    byte == 32 || byte == 9 || byte == 10 || byte == 13 || byte == 11 || byte == 12
}

/// ASCII lowercase of one byte.
pub open spec fn lower(byte: u8) -> u8 {
    if 65 <= byte && byte <= 90 { (byte + 32) as u8 } else { byte }
}

pub open spec fn folded(raw: Seq<u8>) -> Seq<u8> {
    Seq::new(raw.len(), |i: int| lower(raw[i]))
}

pub open spec fn word_byte(byte: u8) -> bool {
    (97 <= byte && byte <= 122) || (48 <= byte && byte <= 57) || byte == 95
}

/// A name written unquoted: a lowercase letter or `_`, then lowercase letters, digits and `_`.
pub open spec fn unquoted_name(ident: Seq<u8>) -> bool {
    ident.len() > 0
        && ((97 <= ident[0] && ident[0] <= 122) || ident[0] == 95)
        && forall|i: int| 0 <= i < ident.len() ==> #[trigger] word_byte(ident[i])
}

/// A simple name reads back as itself: no `.` ends it early, no space is trimmed, no `"` refuses it, and folding
/// leaves it unchanged.
pub proof fn simple_reads_back(ident: Seq<u8>)
    requires unquoted_name(ident),
    ensures
        folded(ident) == ident,
        forall|i: int| 0 <= i < ident.len() ==> ident[i] != 46 && ident[i] != 34 && !space(#[trigger] ident[i]),
{
    assert forall|i: int| 0 <= i < ident.len() implies #[trigger] folded(ident)[i] == ident[i] by {
        assert(word_byte(ident[i]));
    }
    assert(folded(ident) =~= ident);
    assert forall|i: int| 0 <= i < ident.len() implies ident[i] != 46 && ident[i] != 34 && !space(#[trigger] ident[i]) by {
        assert(word_byte(ident[i]));
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == space(byte),
))]
fn is_space(byte: u8) -> bool {
    byte == b' ' || byte == b'\t' || byte == b'\n' || byte == b'\r' || byte == 11 || byte == 12
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == word_byte(byte),
))]
fn is_word_byte(byte: u8) -> bool {
    (byte >= b'a' && byte <= b'z') || (byte >= b'0' && byte <= b'9') || byte == b'_'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lower(byte),
))]
fn lower_byte(byte: u8) -> u8 {
    if byte >= b'A' && byte <= b'Z' { byte + 32 } else { byte }
}

/// The first byte at or after `from` that is not a space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= text@.len(),
    ensures
        from <= out <= text@.len(),
        forall|i: int| from <= i < out ==> space(#[trigger] text@[i]),
        out == text@.len() || !space(text@[out as int]),
))]
pub fn skip_spaces(text: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= text@.len(),
            forall|i: int| from <= i < at ==> space(#[trigger] text@[i]),
        decreases text@.len() - at,
    ))]
    while at < text.len() && is_space(text[at]) {
        at += 1;
    }
    at
}

/// Where the part starting at `from` ends: the next `.`, or the end of the text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= text@.len(),
    ensures
        from <= out <= text@.len(),
        forall|i: int| from <= i < out ==> #[trigger] text@[i] != 46,
        out == text@.len() || text@[out as int] == 46,
))]
pub fn part_end(text: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= text@.len(),
            forall|i: int| from <= i < at ==> #[trigger] text@[i] != 46,
        decreases text@.len() - at,
    ))]
    while at < text.len() && text[at] != b'.' {
        at += 1;
    }
    at
}

/// The end of the part `text[from..end]` without its trailing spaces.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= end <= text@.len(),
    ensures
        from <= out <= end,
        forall|i: int| out <= i < end ==> space(#[trigger] text@[i]),
        out == from || !space(text@[out - 1]),
))]
pub fn trim_end(text: &[u8], from: usize, end: usize) -> usize {
    let mut at = end;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= end,
            end <= text@.len(),
            forall|i: int| at <= i < end ==> space(#[trigger] text@[i]),
        decreases at,
    ))]
    while at > from && is_space(text[at - 1]) {
        at -= 1;
    }
    at
}

/// Whether an unquoted part names something: it is non-empty and holds no `"`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (word@.len() > 0 && forall|i: int| 0 <= i < word@.len() ==> #[trigger] word@[i] != 34),
))]
pub fn admits(word: &[u8]) -> bool {
    if word.is_empty() {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= word@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] word@[j] != 34,
        decreases word@.len() - i,
    ))]
    while i < word.len() {
        if word[i] == b'"' {
            return false;
        }
        i += 1;
    }
    true
}

/// Unquoted case folding: ASCII uppercase letters become lowercase, every other byte stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == folded(raw@),
))]
pub fn fold(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= raw@.len(),
            out@.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] out@[j] == lower(raw@[j]),
        decreases raw@.len() - i,
    ))]
    while i < raw.len() {
        out.push(lower_byte(raw[i]));
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ =~= folded(raw@));
    }
    out
}

/// Whether a name can be written unquoted, as far as its bytes go: a lowercase letter or `_`, then lowercase letters,
/// digits and `_`. A keyword is quoted besides.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unquoted_name(ident@),
))]
pub fn simple(ident: &[u8]) -> bool {
    if ident.is_empty() {
        return false;
    }
    let first = ident[0];
    if !((first >= b'a' && first <= b'z') || first == b'_') {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ident@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] word_byte(ident@[j]),
        decreases ident@.len() - i,
    ))]
    while i < ident.len() {
        if !is_word_byte(ident[i]) {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_unquoted_decisions_read_a_qualified_name() {
        let text = b"  Ab c . x";
        let start = skip_spaces(text, 0);
        assert_eq!(start, 2);
        let end = part_end(text, start);
        assert_eq!(end, 7);
        assert_eq!(trim_end(text, start, end), 6);
        assert!(admits(&text[start..6]) && !admits(b"") && !admits(b"a\"b"));
        assert_eq!(fold(b"AbC_9\xc3\xa9"), b"abc_9\xc3\xa9");
        assert!(simple(b"_a9") && simple(b"normal") && !simple(b"9a") && !simple(b"Foo") && !simple(b""));
        assert_eq!(skip_spaces(b"\t\x0b\x0c\r\n x", 0), 6);
    }
}
