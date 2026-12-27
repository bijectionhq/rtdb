//! Agreement between the SQL token scanner and the qualified-name reader.

use crate::{lexer_step, qualified, quoting, unquoted};
use vstd::prelude::*;

verus! {

/// Prefix mode agrees with every successful strict parse, even with arbitrarily many parts.
fn qualified_modes(text: &[u8]) {
    let strict = qualified::parse_qualified_bytes(text, true);
    let prefix = qualified::parse_qualified_bytes(text, false);
    assert(strict is Some ==> prefix is Some);
    assert(prefix matches Some(parts) ==> (0 < parts@.len() && 2 * parts@.len() <= text@.len() + 1));
    if let (Some(full), Some(head)) = (strict, prefix) {
        assert(qualified::names_view(full@) == qualified::names_view(head@));
    }
}

/// One rendered part consumes exactly its span.
/// A dot commits the parser to reading the suffix.
proof fn read_rendered_part(text: Seq<u8>, start: int, end: int, ident: Seq<u8>, strict: bool)
    requires
        0 <= start <= end <= text.len(),
        end == text.len() || (!unquoted::in_word(text[end]) && !unquoted::space(text[end])
            && text[end] != quoting::QUOTE),
        text.subrange(start, end) == quoting::quoted(ident)
            || (text.subrange(start, end) == ident && unquoted::unquoted_name(ident)),
    ensures
        qualified::parse_qualified_spec(text, start, strict) == if end == text.len() {
            Some(seq![ident])
        } else if text[end] == qualified::DOT {
            qualified::append_parsed(seq![ident], qualified::parse_qualified_spec(text, end + 1, strict))
        } else if strict {
            None
        } else {
            Some(seq![ident])
        },
{
    let part = text.subrange(start, end);
    if part == quoting::quoted(ident) {
        let rest = text.subrange(end, text.len() as int);
        assert(part.len() == quoting::quoted(ident).len());
        assert(quoting::quoted(ident) == seq![quoting::QUOTE] + quoting::escaped(ident) + seq![quoting::QUOTE]);
        assert(end == start + quoting::escaped(ident).len() + 2);
        assert(text[start] == part[0] && part[0] == quoting::QUOTE);
        if end < text.len() {
            assert(rest[0] == text[end]);
        }
        quoting::round_trip(ident, rest);
        assert(text.subrange(start + 1, end) =~= part.subrange(1, part.len() as int));
        assert(part.subrange(1, part.len() as int) =~= quoting::escaped(ident) + seq![quoting::QUOTE]);
        assert(text.subrange(start + 1, text.len() as int)
            =~= quoting::escaped(ident) + seq![quoting::QUOTE] + rest);
        assert(quoting::body(text.subrange(start + 1, text.len() as int))
            == Some((ident, (end - start - 1) as nat)));
    } else {
        unquoted::simple_reads_back(ident);
        assert(start < end && text[start] == ident[0]);
        assert(text[start] != quoting::QUOTE);
        assert forall|i: int| start <= i < end implies unquoted::in_word(#[trigger] text[i]) by {
            assert(text[i] == ident[i - start]);
            assert(unquoted::in_word(ident[i - start]));
        }
        qualified::word_end_unique(text, start, end);
    }
    qualified::spaces_end_unique(text, start, start);
    qualified::spaces_end_unique(text, end, end);
    reveal(qualified::parse_qualified_spec);
}

/// A call opener ends the rendered name in prefix mode and invalidates the strict read.
fn rendered_call(spellings: &[&[u8]], ident: &[u8], args: &[u8]) {
    let mut text = qualified::quote_ident_bytes(spellings, ident);
    let ghost name = text@;
    text.push(b'(');
    text.extend_from_slice(args);
    proof {
        let end = name.len() as int;
        assert(text@.subrange(0, end) =~= name);
        assert(text@[end] == b'(');
        read_rendered_part(text@, 0, end, ident@, true);
        read_rendered_part(text@, 0, end, ident@, false);
    }
    let complete = qualified::parse_qualified_bytes(text.as_slice(), true);
    let prefix = qualified::parse_qualified_bytes(text.as_slice(), false);
    assert(complete is None);
    assert(prefix is Some);
    assert(prefix matches Some(parts) ==> qualified::names_view(parts@) == seq![ident@]);
}

/// Quoting and strict or prefix parsing compose even for the empty name and for embedded dots.
fn rendered_name(spellings: &[&[u8]], ident: &[u8], strict: bool) -> (out: Option<Vec<Vec<u8>>>)
    ensures out is Some, out matches Some(parts) ==> qualified::names_view(parts@) == seq![ident@],
{
    let text = qualified::quote_ident_bytes(spellings, ident);
    proof {
        assert(text@.subrange(0, text@.len() as int) =~= text@);
        read_rendered_part(text@, 0, text@.len() as int, ident@, strict);
    }
    qualified::parse_qualified_bytes(text.as_slice(), strict)
}

/// A quoted dot cannot move the boundary between two rendered names.
fn rendered_pair(spellings: &[&[u8]], first: &[u8], second: &[u8], strict: bool) {
    let mut text = qualified::quote_ident_bytes(spellings, first);
    let tail = qualified::quote_ident_bytes(spellings, second);
    let ghost head = text@;
    text.push(qualified::DOT);
    text.extend_from_slice(tail.as_slice());
    proof {
        let cut = head.len() as int;
        let end = text@.len() as int;
        assert(text@.subrange(0, cut) =~= head);
        assert(text@[cut] == qualified::DOT);
        assert(text@.subrange(cut + 1, end) =~= tail@);
        read_rendered_part(text@, cut + 1, end, second@, strict);
        read_rendered_part(text@, 0, cut, first@, strict);
        assert(seq![first@] + seq![second@] =~= seq![first@, second@]);
    }
    let result = qualified::parse_qualified_bytes(text.as_slice(), strict);
    assert(result is Some);
    assert(result matches Some(parts) ==> qualified::names_view(parts@) == seq![first@, second@]);
}

/// Starting at a SQL word, the qualified-name reader can run farther exactly when
/// the first byte left by the lexer belongs to a non-ASCII character.
fn word_boundaries(text: &[u8], start: usize) -> (ends: (usize, usize))
    requires start < text@.len(), lexer_step::begins_word(text@[start as int]),
    ensures
        start < ends.0 <= ends.1 <= text@.len(),
        ends.0 < ends.1 <==> (ends.0 < text@.len() && text@[ends.0 as int] >= 128),
        forall|i: int| start <= i < ends.1 ==> unquoted::in_word(#[trigger] text@[i]),
        ends.1 == text@.len() || !unquoted::in_word(text@[ends.1 as int]),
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
