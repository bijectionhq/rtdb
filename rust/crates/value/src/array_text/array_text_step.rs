//! What each character of a PostgreSQL array text does to the member that is being read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a character of an array text does.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ArrayMove {
    /// A strict member goes on after its closing quote.
    Trailing,
    /// A strict member opens a quote, which nothing may stand before.
    Opening,
    Quote,
    Escape,
    Separator,
    Nested,
    Text,
}

/// What `character` does to a member, where `after` says that its quote was closed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Trailing <==> (strict && after && character != ',' && !white),
        (out is Opening || out is Quote) ==> character == '"',
        out is Opening ==> strict && !quoted,
        (out is Quote && strict) ==> quoted,
        out is Escape ==> character == '\\',
        out is Separator <==> (character == ',' && !quoted),
        out is Nested ==> !quoted && (character == '{' || character == '}'),
        out is Text ==> character != '"' && character != '\\'
            && (quoted || (character != ',' && character != '{' && character != '}')),
))]
pub(super) fn array_move(character: char, white: bool, quoted: bool, strict: bool, after: bool) -> ArrayMove {
    if strict && after && character != ',' && !white {
        ArrayMove::Trailing
    } else if character == '"' {
        if strict && !quoted { ArrayMove::Opening } else { ArrayMove::Quote }
    } else if character == '\\' {
        ArrayMove::Escape
    } else if quoted {
        ArrayMove::Text
    } else if character == ',' {
        ArrayMove::Separator
    } else if character == '{' || character == '}' {
        ArrayMove::Nested
    } else {
        ArrayMove::Text
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (quoted || escaped),
))]
pub(super) fn unterminated(quoted: bool, escaped: bool) -> bool {
    quoted || escaped
}

/// Whether a member without quotes is `NULL` in any case.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (text@.len() == 4 && (text@[0] == b'N' || text@[0] == b'n') && (text@[1] == b'U' || text@[1] == b'u')
        && (text@[2] == b'L' || text@[2] == b'l') && (text@[3] == b'L' || text@[3] == b'l')),
))]
pub(super) fn null_member(text: &[u8]) -> bool {
    text.len() == 4 && (text[0] == b'N' || text[0] == b'n') && (text[1] == b'U' || text[1] == b'u')
        && (text[2] == b'L' || text[2] == b'l') && (text[3] == b'L' || text[3] == b'l')
}
