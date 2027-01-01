//! Where each lexeme of a SQL text ends, and what its first bytes say it is.
//!
//! Every scan answers the end of the lexeme in the bytes of the text and never passes the end of the text.
//! `verification/verus/w17_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a lexeme is, as its first bytes tell it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lead {
    /// `E'...'`, in either case.
    Escaped,
    /// `U&'...'`, which this grammar refuses.
    Unicode,
    /// `'...'`
    Text,
    /// `"..."` or a name between backticks.
    Name,
    /// `$1`
    Parameter,
    /// `$tag$...$tag$`, or a dollar sign that stands for nothing.
    Dollar,
    Number,
    Word,
    /// Punctuation, or a character that begins no lexeme.
    Symbol,
}

/// What a character does inside a quoted lexeme.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Quoted {
    /// It stands for itself.
    Plain,
    /// It is the first of two quotes, which stand for one.
    Doubled,
    /// It ends the lexeme.
    Closes,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn space(byte: u8) -> bool {
    byte == 32 || byte == 9 || byte == 10 || byte == 12 || byte == 13
}

pub(crate) open spec fn digit(byte: u8) -> bool { 48 <= byte <= 57 }

pub(crate) open spec fn letter(byte: u8) -> bool { 65 <= byte <= 90 || 97 <= byte <= 122 }

pub(crate) open spec fn begins_word(byte: u8) -> bool { letter(byte) || byte == 95 }

pub(crate) open spec fn tag(byte: u8) -> bool { letter(byte) || digit(byte) || byte == 95 }

pub(crate) open spec fn in_word(byte: u8) -> bool { tag(byte) || byte == 36 }

/// The two bytes stand in the text at `at`.
pub(crate) open spec fn stands(bytes: Seq<u8>, at: int, first: u8, second: u8) -> bool {
    0 <= at && at + 1 < bytes.len() && bytes[at] == first && bytes[at + 1] == second
}

/// Where a block comment ends that is `depth` deep at `at`. None where the text ends first.
#[verifier::opaque]
pub(crate) open spec fn closed_at(bytes: Seq<u8>, at: int, depth: int) -> Option<int>
    decreases bytes.len() - at,
{
    if depth <= 0 {
        Some(at)
    } else if at < 0 || at >= bytes.len() {
        None
    } else if stands(bytes, at, 47, 42) {
        closed_at(bytes, at + 2, depth + 1)
    } else if stands(bytes, at, 42, 47) {
        closed_at(bytes, at + 2, depth - 1)
    } else {
        closed_at(bytes, at + 1, depth)
    }
}

/// The digits of a run end at `end`.
pub(crate) open spec fn digits_end(bytes: Seq<u8>, from: int, end: int) -> bool {
    &&& from <= end <= bytes.len()
    &&& forall|i: int| from <= i < end ==> digit(#[trigger] bytes[i])
    &&& end < bytes.len() ==> !digit(bytes[end])
}
}

/// Whether a byte is white space between lexemes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> space(byte)))]
pub(crate) fn is_space(byte: u8) -> bool {
    byte == 32 || byte == 9 || byte == 10 || byte == 12 || byte == 13
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digit(byte)))]
pub(crate) fn is_digit(byte: u8) -> bool {
    48 <= byte && byte <= 57
}

/// Whether a byte begins a word: an ASCII letter or an underscore.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> begins_word(byte)))]
pub(crate) fn starts_word(byte: u8) -> bool {
    (65 <= byte && byte <= 90) || (97 <= byte && byte <= 122) || byte == 95
}

/// Whether a byte may stand in the tag of a dollar-quoted string.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tag(byte)))]
pub(crate) fn in_tag(byte: u8) -> bool {
    starts_word(byte) || is_digit(byte)
}

/// Whether every byte of a tag may stand in one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < bytes@.len() ==> tag(#[trigger] bytes@[i]),
))]
pub(crate) fn is_tag(bytes: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> tag(#[trigger] bytes@[i]),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if !in_tag(bytes[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!tag(bytes@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the two bytes stand in the text at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stands(bytes@, at as int, first, second),
))]
pub(crate) fn pair_at(bytes: &[u8], at: usize, first: u8, second: u8) -> bool {
    at < bytes.len() && bytes.len() - at > 1 && bytes[at] == first && bytes[at + 1] == second
}

/// Where the white space from `from` on ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures
        from <= out <= bytes@.len(),
        forall|i: int| from <= i < out ==> space(#[trigger] bytes@[i]),
        out < bytes@.len() ==> !space(bytes@[out as int]),
))]
pub(crate) fn space_end(bytes: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= bytes@.len(),
            forall|i: int| from <= i < at ==> space(#[trigger] bytes@[i]),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if !is_space(bytes[at]) {
            return at;
        }
        at += 1;
    }
    at
}

/// Where the line comment from `from` on ends: behind its line feed, or at the end of the text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures
        from <= out <= bytes@.len(),
        forall|i: int| from <= i < out - 1 ==> #[trigger] bytes@[i] != 10,
        out < bytes@.len() ==> from < out && bytes@[out - 1] == 10,
))]
pub(crate) fn line_end(bytes: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= bytes@.len(),
            forall|i: int| from <= i < at ==> #[trigger] bytes@[i] != 10,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] == 10 {
            return at + 1;
        }
        at += 1;
    }
    at
}

/// Where the block comment whose text begins at `from` ends. Comments nest. None where the text ends inside of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures
        out matches Some(end) ==> closed_at(bytes@, from as int, 1) == Some(end as int) && end <= bytes@.len(),
        out is None ==> closed_at(bytes@, from as int, 1) is None,
))]
pub(crate) fn comment_end(bytes: &[u8], from: usize) -> Option<usize> {
    let mut at = from;
    let mut depth = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= bytes@.len(), 1 <= depth, depth <= at - from + 1,
            closed_at(bytes@, from as int, 1) == closed_at(bytes@, at as int, depth as int),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(closed_at); }
        if pair_at(bytes, at, 47, 42) {
            at += 2;
            depth += 1;
        } else if pair_at(bytes, at, 42, 47) {
            at += 2;
            if depth == 1 {
                #[cfg(verus_keep_ghost)]
                proof! { assert(closed_at(bytes@, at as int, 0) == Some(at as int)); }
                return Some(at);
            }
            depth -= 1;
        } else {
            at += 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(closed_at(bytes@, at as int, depth as int) is None) by { reveal(closed_at); } }
    None
}

/// Where the digits from `from` on end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures digits_end(bytes@, from as int, out as int),
))]
pub(crate) fn digit_end(bytes: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= bytes@.len(),
            forall|i: int| from <= i < at ==> digit(#[trigger] bytes@[i]),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if !is_digit(bytes[at]) {
            return at;
        }
        at += 1;
    }
    at
}

/// Where the fraction at `from` ends. A point without a digit behind it is no fraction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures
        from <= out <= bytes@.len(),
        out > from <==> (from + 1 < bytes@.len() && bytes@[from as int] == 46 && digit(bytes@[from + 1])),
        out > from ==> out > from + 1 && digits_end(bytes@, from + 1, out as int),
))]
pub(crate) fn fraction_end(bytes: &[u8], from: usize) -> usize {
    if from < bytes.len() && bytes.len() - from > 1 && bytes[from] == 46 && is_digit(bytes[from + 1]) {
        digit_end(bytes, from + 1)
    } else {
        from
    }
}

/// Where the exponent at `from` ends. An `e` without digits behind it and its sign is no exponent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures
        from <= out <= bytes@.len(),
        out > from ==> (bytes@[from as int] == 101 || bytes@[from as int] == 69) && digit(bytes@[out - 1]),
        out > from && out < bytes@.len() ==> !digit(bytes@[out as int]),
        from + 1 < bytes@.len() && (bytes@[from as int] == 101 || bytes@[from as int] == 69) && digit(bytes@[from + 1]) ==> out > from,
))]
pub(crate) fn exponent_end(bytes: &[u8], from: usize) -> usize {
    if from >= bytes.len() || (bytes[from] != 101 && bytes[from] != 69) {
        return from;
    }
    let after = from + 1;
    let start = if after < bytes.len() && (bytes[after] == 43 || bytes[after] == 45) { after + 1 } else { after };
    let end = digit_end(bytes, start);
    if end == start { from } else { end }
}

/// Where the word from `from` on ends. Every byte of a character beyond ASCII ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures
        from <= out <= bytes@.len(),
        forall|i: int| from <= i < out ==> in_word(#[trigger] bytes@[i]),
        out < bytes@.len() ==> !in_word(bytes@[out as int]),
))]
pub(crate) fn word_end(bytes: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= bytes@.len(),
            forall|i: int| from <= i < at ==> in_word(#[trigger] bytes@[i]),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if !in_tag(bytes[at]) && bytes[at] != 36 {
            return at;
        }
        at += 1;
    }
    at
}

/// What the lexeme is that begins with `first`. `second` and `third` are the bytes behind it, where the text has them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Escaped <==> ((first == 101 || first == 69) && second == Some(39u8)),
        out is Unicode <==> ((first == 117 || first == 85) && second == Some(38u8) && third == Some(39u8)),
        out is Text <==> first == 39,
        out is Name <==> (first == 34 || first == 96),
        out is Parameter <==> (first == 36 && (second matches Some(next) && digit(next))),
        out is Dollar <==> (first == 36 && !(second matches Some(next) && digit(next))),
        out is Number <==> digit(first),
        out is Word <==> (begins_word(first) && !(out is Escaped) && !(out is Unicode)),
))]
pub(crate) fn lead(first: u8, second: Option<u8>, third: Option<u8>) -> Lead {
    let quote_next = match second { Some(next) => next == 39, None => false };
    let digit_next = match second { Some(next) => is_digit(next), None => false };
    let prefix_next = match (second, third) { (Some(next), Some(last)) => next == 38 && last == 39, _ => false };
    if (first == 101 || first == 69) && quote_next {
        Lead::Escaped
    } else if (first == 117 || first == 85) && prefix_next {
        Lead::Unicode
    } else if first == 39 {
        Lead::Text
    } else if first == 34 || first == 96 {
        Lead::Name
    } else if first == 36 {
        if digit_next { Lead::Parameter } else { Lead::Dollar }
    } else if is_digit(first) {
        Lead::Number
    } else if starts_word(first) {
        Lead::Word
    } else {
        Lead::Symbol
    }
}

/// What a character does in a lexeme between quotes. `quote` says that it is the quote, and `again` that one more follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Plain <==> !quote,
        out is Doubled <==> (quote && again),
        out is Closes <==> (quote && !again),
))]
pub(crate) fn quoted(quote: bool, again: bool) -> Quoted {
    if !quote {
        Quoted::Plain
    } else if again {
        Quoted::Doubled
    } else {
        Quoted::Closes
    }
}

/// The character that stands behind a backslash for another one. Any character without a meaning of its own is itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        letter == 'n' ==> out == '\n',
        letter == 'r' ==> out == '\r',
        letter == 't' ==> out == '\t',
        letter == 'b' ==> out == '\u{8}',
        letter == 'f' ==> out == '\u{c}',
        letter != 'n' && letter != 'r' && letter != 't' && letter != 'b' && letter != 'f' ==> out == letter,
))]
pub(crate) fn unescaped(letter: char) -> char {
    if letter == 'n' {
        '\n'
    } else if letter == 'r' {
        '\r'
    } else if letter == 't' {
        '\t'
    } else if letter == 'b' {
        '\u{8}'
    } else if letter == 'f' {
        '\u{c}'
    } else {
        letter
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuoteReader {
    Escaped,
    Unicode,
    Text,
    Name,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reader {
    Quote(QuoteReader),
    Dollar { parameter: bool },
    Number,
    Word,
    Symbol,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (lead is Escaped) ==> out == (Reader::Quote(QuoteReader::Escaped)),
    (lead is Unicode) ==> out == (Reader::Quote(QuoteReader::Unicode)),
    (lead is Text) ==> out == (Reader::Quote(QuoteReader::Text)),
    (lead is Name) ==> out == (Reader::Quote(QuoteReader::Name)),
    (lead is Parameter) ==> out == (Reader::Dollar { parameter: true }),
    (lead is Dollar) ==> out == (Reader::Dollar { parameter: false }),
    (lead is Number) ==> out == (Reader::Number),
    (lead is Word) ==> out == (Reader::Word),
    (lead is Symbol) ==> out == (Reader::Symbol),
))]
pub(crate) fn reader(lead: Lead) -> Reader {
    match lead {
        Lead::Escaped => Reader::Quote(QuoteReader::Escaped),
        Lead::Unicode => Reader::Quote(QuoteReader::Unicode),
        Lead::Text => Reader::Quote(QuoteReader::Text),
        Lead::Name => Reader::Quote(QuoteReader::Name),
        Lead::Parameter => Reader::Dollar { parameter: true },
        Lead::Dollar => Reader::Dollar { parameter: false },
        Lead::Number => Reader::Number,
        Lead::Word => Reader::Word,
        Lead::Symbol => Reader::Symbol,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if slash { Err(()) } else { Ok(quoted) }),
))]
pub(crate) fn name_piece(slash: bool, quoted: Quoted) -> Result<Quoted, ()> {
    if slash { Err(()) } else { Ok(quoted) }
}
