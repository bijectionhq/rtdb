//! Agreement between the SQL token scanner and the qualified-name reader.

use crate::{lexer_step, unquoted};
use vstd::prelude::*;

verus! {

/// Starting at a SQL word, the qualified-name reader can run farther exactly when
/// the first byte left by the lexer belongs to a non-ASCII character.
fn word_boundaries(text: &[u8], start: usize) -> (ends: (usize, usize))
    requires start < text@.len(), lexer_step::begins_word(text@[start as int]),
    ensures
        start < ends.0 <= ends.1 <= text@.len(),
        ends.0 < ends.1 <==> (ends.0 < text@.len() && text@[ends.0 as int] >= 128),
{
    let token = lexer_step::word_end(text, start);
    let part = unquoted::word_end(text, start);
    proof {
        assert(unquoted::starts_word(text@[start as int]));
        assert(lexer_step::in_word(text@[start as int]));
        if part < token {
            assert(lexer_step::in_word(text@[part as int]));
            assert(unquoted::in_word(text@[part as int]));
        }
        if token < part {
            assert(unquoted::in_word(text@[token as int]));
            assert(!lexer_step::in_word(text@[token as int]));
        }
    }
    (token, part)
}

/// A simple spelling, terminated by a dot or end of input, forms exactly one word.
/// Neither the E' nor U&' string prefixes intercept it, and normalization preserves it.
fn printed_part(text: &[u8], cut: usize) -> (name: Vec<u8>)
    requires
        0 < cut <= text@.len(),
        cut == text@.len() || text@[cut as int] == 46,
        unquoted::unquoted_name(text@.subrange(0, cut as int)),
    ensures name@ == text@.subrange(0, cut as int),
{
    let ghost spelling = text@.subrange(0, cut as int);
    proof {
        unquoted::simple_reads_back(spelling);
        assert(spelling[0] == text@[0]);
        assert(lexer_step::begins_word(text@[0]));
        if cut > 1 {
            assert(spelling[1] == text@[1]);
            assert(unquoted::word_byte(spelling[1]));
        }
    }
    let second = if text.len() > 1 { Some(text[1]) } else { None };
    let third = if text.len() > 2 { Some(text[2]) } else { None };
    let kind = lexer_step::lead(text[0], second, third);
    assert(kind is Word);
    let (token, part) = word_boundaries(text, 0);
    proof {
        if part < cut {
            assert(spelling[part as int] == text@[part as int]);
            assert(unquoted::in_word(spelling[part as int]));
        }
        if cut < part {
            assert(unquoted::in_word(text@[cut as int]));
        }
        assert(part == cut);
        if token < part {
            assert(spelling[token as int] == text@[token as int]);
            assert(unquoted::word_byte(spelling[token as int]));
        }
        assert(token == cut);
    }
    unquoted::fold_range(text, 0, token)
}

}
