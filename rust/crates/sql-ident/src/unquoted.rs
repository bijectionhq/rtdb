//! Unquoted identifiers over bytes: where a part of a qualified name ends, the spaces around it, whether it may be
//! written unquoted, and its case folding.
//!
//! A qualified name is parts separated by `.`, with SQL whitespace (space, tab, line feed, carriage return, vertical
//! tab, form feed) around each. An unquoted part is an identifier as PostgreSQL reads one (`word_end`): an ASCII letter,
//! `_` or a character outside ASCII, then also digits and `$`. It is folded to ASCII lowercase (`fold`). A name is
//! written unquoted only when it is a lowercase letter or `_` followed by lowercase letters, digits and `_` (`simple`,
//! spec `unquoted_name`),
//! and such a name reads back as itself (`simple_reads_back`): the reader takes all its bytes, and folding leaves it
//! unchanged. Verus area `sql_ident`.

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

/// An identifier starts with an ASCII letter, `_` or a byte of a character outside ASCII, as in PostgreSQL.
pub open spec fn starts_word(byte: u8) -> bool {
    (97 <= byte && byte <= 122) || (65 <= byte && byte <= 90) || byte == 95 || byte >= 128
}

/// What follows can also be a digit or `$`.
pub open spec fn in_word(byte: u8) -> bool { starts_word(byte) || (48 <= byte && byte <= 57) || byte == 36 }

/// A name written unquoted: a lowercase letter or `_`, then lowercase letters, digits and `_`.
pub open spec fn unquoted_name(ident: Seq<u8>) -> bool {
    ident.len() > 0
        && ((97 <= ident[0] && ident[0] <= 122) || ident[0] == 95)
        && forall|i: int| 0 <= i < ident.len() ==> #[trigger] word_byte(ident[i])
}

/// A simple name reads back as itself: the reader starts at its first byte and takes each byte of it, and folding leaves
/// it unchanged.
pub proof fn simple_reads_back(ident: Seq<u8>)
    requires unquoted_name(ident),
    ensures
        folded(ident) == ident,
        starts_word(ident[0]),
        forall|i: int| 0 <= i < ident.len() ==> in_word(#[trigger] ident[i]),
{
    assert forall|i: int| 0 <= i < ident.len() implies #[trigger] folded(ident)[i] == ident[i] by {
        assert(word_byte(ident[i]));
    }
    assert(folded(ident) =~= ident);
    assert forall|i: int| 0 <= i < ident.len() implies in_word(#[trigger] ident[i]) by {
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == starts_word(byte),
))]
fn is_start(byte: u8) -> bool {
    (byte >= b'a' && byte <= b'z') || (byte >= b'A' && byte <= b'Z') || byte == b'_' || byte >= 128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == in_word(byte),
))]
fn is_in_word(byte: u8) -> bool {
    is_start(byte) || (byte >= b'0' && byte <= b'9') || byte == b'$'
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

/// Where the identifier that starts at `from` ends: the longest run of its bytes. It is `from` where none starts there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= text@.len(),
    ensures
        from <= out <= text@.len(),
        from < out <==> from < text@.len() && starts_word(text@[from as int]),
        forall|i: int| from <= i < out ==> in_word(#[trigger] text@[i]),
        from < out < text@.len() ==> !in_word(text@[out as int]),
))]
pub fn word_end(text: &[u8], from: usize) -> usize {
    if from >= text.len() || !is_start(text[from]) {
        return from;
    }
    let mut at = from + 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from < at <= text@.len(),
            forall|i: int| from <= i < at ==> in_word(#[trigger] text@[i]),
        decreases text@.len() - at,
    ))]
    while at < text.len() && is_in_word(text[at]) {
        at += 1;
    }
    at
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

/// The lexer has already unescaped a delimited identifier.
/// Preserve it byte for byte, and fold an ordinary name to a fixed point of ASCII lowercasing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == if quoted { raw@ } else { folded(raw@) },
        !quoted ==> folded(out@) == out@,
))]
pub fn normalize(raw: &[u8], quoted: bool) -> Vec<u8> {
    if quoted {
        let mut out = Vec::new();
        out.extend_from_slice(raw);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= raw@); }
        out
    } else {
        let out = fold(raw);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < out@.len() implies #[trigger] folded(out@)[i] == out@[i] by {
                assert(out@[i] == lower(raw@[i]));
                assert(!(65 <= out@[i] && out@[i] <= 90));
            }
            assert(folded(out@) =~= out@);
        }
        out
    }
}

/// Unquoted case folding over a byte subrange `raw[start..end]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end <= raw@.len(),
    ensures out@ == folded(raw@.subrange(start as int, end as int)),
))]
pub fn fold_range(raw: &[u8], start: usize, end: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= i <= end <= raw@.len(),
            out@.len() == i - start,
            forall|j: int| 0 <= j < out@.len() ==> #[trigger] out@[j] == lower(raw@[start as int + j]),
        decreases end - i,
    ))]
    while i < end {
        let byte = lower_byte(raw[i]);
        out.push(byte);
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ =~= folded(raw@.subrange(start as int, end as int)));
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
        assert_eq!(word_end(text, start), 4);
        assert_eq!(word_end(b"_a$9\xc3\xa9.b", 0), 6);
        for no_word in [&b""[..], b"9a", b"$a", b".a", b"\"a\"", b" a"] {
            assert_eq!(word_end(no_word, 0), 0);
        }
        assert_eq!(fold(b"AbC_9\xc3\xa9"), b"abc_9\xc3\xa9");
        assert!(simple(b"_a9") && simple(b"normal") && !simple(b"9a") && !simple(b"Foo") && !simple(b""));
        assert_eq!(skip_spaces(b"\t\x0b\x0c\r\n x", 0), 6);
    }
}
