//! Qualified identifier parsing and unquoted-vs-quoted rendering over bytes.
//!
//! Combines the verified keyword table (`lexicon`), unquoted scanner (`unquoted`), and quoted reader/writer (`quoting`)
//! so every identifier decision is proved. Verus area `sql_ident`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{lexicon, quoting, unquoted};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DOT: u8 = b'.';

#[cfg(verus_keep_ghost)]
verus! {

/// The first byte at or after `from` that is not SQL whitespace.
#[verifier::opaque]
pub open spec fn spaces_end(bytes: Seq<u8>, from: int) -> int
    decreases bytes.len() - from,
{
    if from < 0 || from >= bytes.len() {
        bytes.len() as int
    } else if unquoted::space(bytes[from]) {
        spaces_end(bytes, from + 1)
    } else {
        from
    }
}

/// The end of a run of in-word bytes starting at `at`.
#[verifier::opaque]
pub open spec fn word_tail_end(bytes: Seq<u8>, at: int) -> int
    decreases bytes.len() - at,
{
    if at < 0 || at >= bytes.len() {
        bytes.len() as int
    } else if unquoted::in_word(bytes[at]) {
        word_tail_end(bytes, at + 1)
    } else {
        at
    }
}

/// Where an unquoted identifier starting at `from` ends (`from` when none starts there).
pub open spec fn word_end_at(bytes: Seq<u8>, from: int) -> int {
    if 0 <= from < bytes.len() && unquoted::starts_word(bytes[from]) {
        word_tail_end(bytes, from + 1)
    } else {
        from
    }
}

pub open spec fn names_view(names: Seq<Vec<u8>>) -> Seq<Seq<u8>> {
    Seq::new(names.len(), |i: int| names[i]@)
}

pub open spec fn append_parsed(prefix: Seq<Seq<u8>>, rest: Option<Seq<Seq<u8>>>) -> Option<Seq<Seq<u8>>> {
    match rest {
        Some(parts) => Some(prefix + parts),
        None => None,
    }
}

/// Specification of parsing a `.`-separated qualified identifier starting at `from`.
#[verifier::opaque]
pub open spec fn parse_qualified_spec(bytes: Seq<u8>, from: int, strict: bool) -> Option<Seq<Seq<u8>>>
    decreases bytes.len() - from,
{
    if from < 0 || from > bytes.len() {
        None
    } else {
        let start = spaces_end(bytes, from);
        if start < from || start >= bytes.len() {
            None
        } else if bytes[start] == quoting::QUOTE {
            match quoting::body(bytes.subrange(start + 1, bytes.len() as int)) {
                None => None,
                Some(read) => {
                    let after = start + 1 + read.1;
                    let sep = spaces_end(bytes, after);
                    if sep >= after && sep < bytes.len() && bytes[sep] == DOT && sep + 1 > from {
                        match parse_qualified_spec(bytes, sep + 1, strict) {
                            Some(rest) => Some(seq![read.0] + rest),
                            None => None,
                        }
                    } else if sep < bytes.len() && strict {
                        None
                    } else {
                        Some(seq![read.0])
                    }
                }
            }
        } else {
            let end = word_end_at(bytes, start);
            if end <= start || end > bytes.len() {
                None
            } else {
                let name = unquoted::folded(bytes.subrange(start, end));
                let sep = spaces_end(bytes, end);
                if sep >= end && sep < bytes.len() && bytes[sep] == DOT && sep + 1 > from {
                    match parse_qualified_spec(bytes, sep + 1, strict) {
                        Some(rest) => Some(seq![name] + rest),
                        None => None,
                    }
                } else if sep < bytes.len() && strict {
                    None
                } else {
                    Some(seq![name])
                }
            }
        }
    }
}

pub proof fn spaces_end_unique(bytes: Seq<u8>, from: int, out: int)
    requires
        0 <= from <= out <= bytes.len(),
        forall|i: int| from <= i < out ==> unquoted::space(#[trigger] bytes[i]),
        out == bytes.len() || !unquoted::space(bytes[out]),
    ensures
        out == spaces_end(bytes, from),
    decreases out - from,
{
    reveal(spaces_end);
    if from < out {
        assert(unquoted::space(bytes[from]));
        spaces_end_unique(bytes, from + 1, out);
    }
}

pub proof fn word_tail_unique(bytes: Seq<u8>, at: int, out: int)
    requires
        0 <= at <= out <= bytes.len(),
        forall|i: int| at <= i < out ==> unquoted::in_word(#[trigger] bytes[i]),
        out == bytes.len() || !unquoted::in_word(bytes[out]),
    ensures
        out == word_tail_end(bytes, at),
    decreases out - at,
{
    reveal(word_tail_end);
    if at < out {
        assert(unquoted::in_word(bytes[at]));
        word_tail_unique(bytes, at + 1, out);
    }
}

pub proof fn word_end_unique(bytes: Seq<u8>, from: int, out: int)
    requires
        0 <= from <= out <= bytes.len(),
        from < out <==> (from < bytes.len() && unquoted::starts_word(bytes[from])),
        forall|i: int| from <= i < out ==> unquoted::in_word(#[trigger] bytes[i]),
        from < out < bytes.len() ==> !unquoted::in_word(bytes[out]),
    ensures
        out == word_end_at(bytes, from),
{
    if from < out {
        word_tail_unique(bytes, from + 1, out);
    }
}

pub proof fn body_bounds(text: Seq<u8>)
    ensures
        match quoting::body(text) {
            Some(read) => 1 <= read.1 && read.1 <= text.len(),
            None => true,
        },
    decreases text.len(),
{
    reveal(quoting::body);
    if text.len() > 0 {
        if text[0] != quoting::QUOTE {
            body_bounds(text.drop_first());
        } else if text.len() >= 2 && text[1] == quoting::QUOTE {
            body_bounds(text.subrange(2, text.len() as int));
        }
    }
}

}

/// Whether `ident` can be written unquoted in rendered SQL without case-folding change and without colliding with a keyword.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unquoted::unquoted_name(ident@) && lexicon::spells_none(spellings@, ident@)),
))]
pub fn is_unquoted_identifier(spellings: &[&[u8]], ident: &[u8]) -> bool {
    unquoted::simple(ident) && !lexicon::is_keyword_in(spellings, ident)
}

/// Renders `ident` either unquoted (when `is_unquoted_identifier`) or double-quoted with embedded `"` doubled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == if unquoted::unquoted_name(ident@) && lexicon::spells_none(spellings@, ident@) {
            ident@
        } else {
            quoting::quoted(ident@)
        },
))]
pub fn quote_ident_bytes(spellings: &[&[u8]], ident: &[u8]) -> Vec<u8> {
    if is_unquoted_identifier(spellings, ident) {
        let mut out = Vec::new();
        out.extend_from_slice(ident);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= ident@); }
        out
    } else {
        quoting::quote(ident)
    }
}

/// Splits a qualified SQL name over bytes into its identifier parts.
/// A successful strict read has exactly the same parts as a prefix read.
/// Each part consumes at least one byte, with a dot between consecutive parts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(parts) ==> (0 < parts@.len() && 2 * parts@.len() <= bytes@.len() + 1
            && parse_qualified_spec(bytes@, 0, false) == Some(names_view(parts@))),
        match parse_qualified_spec(bytes@, 0, strict) {
            Some(parts) => out matches Some(got) && names_view(got@) == parts,
            None => out is None,
        },
))]
pub fn parse_qualified_bytes(bytes: &[u8], strict: bool) -> Option<Vec<Vec<u8>>> {
    let mut names: Vec<Vec<u8>> = Vec::new();
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(names_view(names@) =~= Seq::<Seq<u8>>::empty());
        match parse_qualified_spec(bytes@, 0, strict) {
            Some(parts) => assert(Seq::<Seq<u8>>::empty() + parts =~= parts),
            None => {},
        }
        match parse_qualified_spec(bytes@, 0, false) {
            Some(parts) => assert(Seq::<Seq<u8>>::empty() + parts =~= parts),
            None => {},
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            2 * names@.len() <= at <= bytes@.len(),
            parse_qualified_spec(bytes@, 0, strict)
                == append_parsed(names_view(names@), parse_qualified_spec(bytes@, at as int, strict)),
            parse_qualified_spec(bytes@, 0, false)
                == append_parsed(names_view(names@), parse_qualified_spec(bytes@, at as int, false)),
        decreases bytes@.len() - at,
    ))]
    loop {
        let start = unquoted::skip_spaces(bytes, at);
        #[cfg(verus_keep_ghost)]
        proof! {
            spaces_end_unique(bytes@, at as int, start as int);
            reveal(parse_qualified_spec);
        }
        let next_at: usize;
        if start < bytes.len() && bytes[start] == quoting::QUOTE {
            #[cfg(verus_keep_ghost)]
            proof! {
                body_bounds(bytes@.subrange(start as int + 1, bytes@.len() as int));
            }
            let (name, end) = match quoting::read_quoted(bytes, start + 1) {
                Some(pair) => pair,
                None => return None,
            };
            names.push(name);
            next_at = end;
        } else {
            let end = unquoted::word_end(bytes, start);
            #[cfg(verus_keep_ghost)]
            proof! {
                word_end_unique(bytes@, start as int, end as int);
            }
            if end == start {
                return None;
            }
            names.push(unquoted::fold_range(bytes, start, end));
            next_at = end;
        }
        let sep = unquoted::skip_spaces(bytes, next_at);
        #[cfg(verus_keep_ghost)]
        proof! {
            spaces_end_unique(bytes@, next_at as int, sep as int);
            assert(names_view(names@) =~= names_view(names@.drop_last()).push(names@.last()@));
        }
        if sep < bytes.len() && bytes[sep] == DOT {
            #[cfg(verus_keep_ghost)]
            proof! {
                let prev_names = names_view(names@.drop_last());
                let part = names@.last()@;
                assert(prev_names + seq![part] =~= names_view(names@));
                match parse_qualified_spec(bytes@, sep as int + 1, strict) {
                    Some(rest) => assert(prev_names + (seq![part] + rest) =~= names_view(names@) + rest),
                    None => {},
                }
                match parse_qualified_spec(bytes@, sep as int + 1, false) {
                    Some(rest) => assert(prev_names + (seq![part] + rest) =~= names_view(names@) + rest),
                    None => {},
                }
            }
            at = sep + 1;
        } else if sep < bytes.len() && strict {
            return None;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                let prev_names = names_view(names@.drop_last());
                let part = names@.last()@;
                assert(prev_names + seq![part] =~= names_view(names@));
            }
            return Some(names);
        }
    }
}
