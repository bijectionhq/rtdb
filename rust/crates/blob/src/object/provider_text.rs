//! What a provider's text says: the range of a partial response, where a body ends, and whether an entity tag names bytes.
//! A text is refused, or read as exactly what it says. Verus area `provider_text`.
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `bytes first-last/total`. `total` is `None` where the provider writes `*`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(crate) struct StatedRange {
    pub(crate) first: u64,
    pub(crate) last: u64,
    pub(crate) total: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn is_digit(byte: u8) -> bool { 48 <= byte <= 57 }

pub(crate) open spec fn all_digits(text: Seq<u8>, from: int, to: int) -> bool {
    forall|i: int| from <= i < to ==> is_digit(#[trigger] text[i])
}

/// The number that the digits in `from..to` spell, the first highest.
pub(crate) open spec fn spelled(text: Seq<u8>, from: int, to: int) -> int
    decreases to - from,
{
    if to <= from { 0 } else { 10 * spelled(text, from, to - 1) + (text[to - 1] - 48) }
}

pub(crate) open spec fn is_number(text: Seq<u8>, from: int, to: int, value: u64) -> bool {
    from < to && all_digits(text, from, to) && spelled(text, from, to) == value
}

/// `lower` is a small letter, and `byte` is that letter in either case.
pub(crate) open spec fn is_letter(byte: u8, lower: u8) -> bool { byte == lower || byte + 32 == lower }

pub(crate) open spec fn names_bytes(text: Seq<u8>) -> bool {
    text.len() > 6 && is_letter(text[0], 98) && is_letter(text[1], 121) && is_letter(text[2], 116)
        && is_letter(text[3], 101) && is_letter(text[4], 115) && text[5] == 32
}

/// The text says `range`, with its hyphen at `hyphen` and its slash at `slash`.
pub(crate) open spec fn says_at(text: Seq<u8>, range: StatedRange, hyphen: int, slash: int) -> bool {
    &&& names_bytes(text)
    &&& 6 < hyphen && hyphen + 1 < slash && slash + 1 < text.len()
    &&& text[hyphen] == 45 && text[slash] == 47
    &&& is_number(text, 6, hyphen, range.first)
    &&& is_number(text, hyphen + 1, slash, range.last)
    &&& match range.total {
        None => slash + 2 == text.len() && text[slash + 1] == 42,
        Some(total) => is_number(text, slash + 1, text.len() as int, total),
    }
}

pub(crate) open spec fn says(text: Seq<u8>, range: StatedRange) -> bool {
    exists|hyphen: int, slash: int| says_at(text, range, hyphen, slash)
}

/// The digits that begin at `from` go to `end` and no further.
spec fn digits_end(text: Seq<u8>, from: int, end: int) -> bool {
    from <= end <= text.len() && all_digits(text, from, end) && (end < text.len() ==> !is_digit(text[end]))
}

proof fn one_end(text: Seq<u8>, from: int, end: int, other: int)
    requires
        digits_end(text, from, end), from <= other < text.len(), all_digits(text, from, other), !is_digit(text[other]),
    ensures
        other == end,
{
    if other < end { assert(is_digit(text[other])); }
    if end < other { assert(is_digit(text[end])); }
}

pub(crate) open spec fn is_blank(byte: u8) -> bool {
    byte == 32 || byte == 9 || byte == 10 || byte == 12 || byte == 13
}

pub(crate) open spec fn all_blank(text: Seq<u8>, from: int, to: int) -> bool {
    forall|i: int| from <= i < to ==> is_blank(#[trigger] text[i])
}

/// The word stands at `at`, blanks stand around it, and it is the last of the list, which has a comma before `start`.
pub(crate) open spec fn chunked_at(text: Seq<u8>, start: int, at: int) -> bool {
    &&& 0 <= start <= at && at + 7 <= text.len()
    &&& start == 0 || text[start - 1] == 44
    &&& all_blank(text, start, at) && all_blank(text, at + 7, text.len() as int)
    &&& is_letter(text[at], 99) && is_letter(text[at + 1], 104) && is_letter(text[at + 2], 117) && is_letter(text[at + 3], 110)
    &&& is_letter(text[at + 4], 107) && is_letter(text[at + 5], 101) && is_letter(text[at + 6], 100)
}

pub(crate) open spec fn ends_chunked(text: Seq<u8>) -> bool {
    exists|start: int, at: int| chunked_at(text, start, at)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_digit(byte)))]
fn digit(byte: u8) -> bool { 48 <= byte && byte <= 57 }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 97 <= lower <= 122,
    ensures out == is_letter(byte, lower),
))]
fn letter(byte: u8, lower: u8) -> bool { byte == lower || byte == lower - 32 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_blank(byte)))]
fn blank(byte: u8) -> bool { byte == 32 || byte == 9 || byte == 10 || byte == 12 || byte == 13 }

/// The end of the digits that begin at `from`, and their number. `None`: there is none, or it is above 64 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= text.len(),
    ensures
        digits_end(text@, from as int, out.0 as int),
        out.1 matches Some(value) ==> is_number(text@, from as int, out.0 as int, value),
        out.1 is None ==> from == out.0 || spelled(text@, from as int, out.0 as int) > u64::MAX,
))]
fn number(text: &[u8], from: usize) -> (usize, Option<u64>) {
    let mut at = from;
    let mut value = Some(0u64);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= text.len(), all_digits(text@, from as int, at as int),
            value matches Some(value) ==> spelled(text@, from as int, at as int) == value,
            value is None ==> spelled(text@, from as int, at as int) > u64::MAX,
        decreases text.len() - at,
    ))]
    while at < text.len() && digit(text[at]) {
        let more = (text[at] - 48) as u64;
        value = match value {
            Some(value) if value <= (u64::MAX - more) / 10 => Some(value * 10 + more),
            _ => None,
        };
        at += 1;
    }
    if at == from { (at, None) } else { (at, value) }
}

/// The range that a `Content-Range` states, or `None` for a text that states none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(range) ==> says(text@, range),
    out is None ==> forall|range: StatedRange| !says(text@, range),
))]
pub(crate) fn stated_range(text: &[u8]) -> Option<StatedRange> {
    if text.len() <= 6 || !letter(text[0], b'b') || !letter(text[1], b'y') || !letter(text[2], b't')
        || !letter(text[3], b'e') || !letter(text[4], b's') || text[5] != b' '
    {
        return None;
    }
    let (hyphen, first) = number(text, 6);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|range: StatedRange, h: int, s: int| says_at(text@, range, h, s) implies h == hyphen && first == Some(range.first) by {
            one_end(text@, 6, hyphen as int, h);
        }
    }
    let Some(first) = first else { return None };
    if hyphen >= text.len() || text[hyphen] != b'-' {
        return None;
    }
    let (slash, last) = number(text, hyphen + 1);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|range: StatedRange, h: int, s: int| says_at(text@, range, h, s) implies s == slash && last == Some(range.last) by {
            assert(h == hyphen);
            one_end(text@, hyphen + 1, slash as int, s);
        }
    }
    let Some(last) = last else { return None };
    if slash >= text.len() || text[slash] != b'/' {
        return None;
    }
    if text.len() - slash == 2 && text[slash + 1] == b'*' {
        let range = StatedRange { first, last, total: None };
        #[cfg(verus_keep_ghost)]
        proof! { assert(says_at(text@, range, hyphen as int, slash as int)); }
        return Some(range);
    }
    let (end, total) = number(text, slash + 1);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|range: StatedRange, h: int, s: int| says_at(text@, range, h, s) implies end == text.len() && total is Some by {
            assert(s == slash);
            assert(range.total is Some);
            if end < text.len() { assert(is_digit(text@[end as int])); }
        }
    }
    if end != text.len() {
        return None;
    }
    let Some(total) = total else { return None };
    let range = StatedRange { first, last, total: Some(total) };
    #[cfg(verus_keep_ghost)]
    proof! { assert(says_at(text@, range, hyphen as int, slash as int)); }
    Some(range)
}

/// Whether the last coding of a `Transfer-Encoding` is `chunked`, so that the body says itself where it ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends_chunked(codings@)))]
pub(crate) fn is_chunked(codings: &[u8]) -> bool {
    let mut end = codings.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant end <= codings.len(), all_blank(codings@, end as int, codings.len() as int),
        decreases end,
    ))]
    while end > 0 && blank(codings[end - 1]) {
        end -= 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: int, a: int| chunked_at(codings@, s, a) implies a + 7 == end by {
            assert(!is_blank(codings@[a + 6]));
            if a + 7 < end { assert(is_blank(codings@[end - 1])); }
        }
    }
    if end < 7 {
        return false;
    }
    let at = end - 7;
    if !letter(codings[at], b'c') || !letter(codings[at + 1], b'h') || !letter(codings[at + 2], b'u')
        || !letter(codings[at + 3], b'n') || !letter(codings[at + 4], b'k') || !letter(codings[at + 5], b'e')
        || !letter(codings[at + 6], b'd')
    {
        return false;
    }
    let mut start = at;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant start <= at, at <= codings.len(), all_blank(codings@, start as int, at as int),
        decreases start,
    ))]
    while start > 0 && blank(codings[start - 1]) {
        start -= 1;
    }
    let first = start == 0 || codings[start - 1] == b',';
    #[cfg(verus_keep_ghost)]
    proof! {
        if first { assert(chunked_at(codings@, start as int, at as int)); }
        assert forall|s: int, a: int| chunked_at(codings@, s, a) implies first by {
            assert(a == at);
            if s < start { assert(is_blank(codings@[start - 1])); }
            if start < s { assert(is_blank(codings@[s - 1])); }
        }
    }
    first
}

/// Whether an entity tag, without the blanks around it, names the exact bytes of a version. A weak one names what it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (tag@.len() > 0 && !(tag@.len() > 1 && is_letter(tag@[0], 119) && tag@[1] == 47)),
))]
pub(crate) fn is_strong(tag: &[u8]) -> bool {
    tag.len() > 0 && !(tag.len() > 1 && letter(tag[0], b'w') && tag[1] == b'/')
}

/// What a page of children leaves unsaid.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct Unsaid {
    pub(crate) unreadable: u64,
    pub(crate) missing: bool,
}

/// One entry of a provider's page.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Entry {
    /// The page gave the same name before.
    Twice,
    /// It has no name, or one that is no child of the directory.
    Unreadable,
    Named,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unsaid {
    /// Takes an object that the page gives, `beyond` the asked number of entries or not. Whether its name is told.
    #[cfg_attr(verus_keep_ghost, verus_spec(told => ensures
        told == (entry is Named),
        told || final(self).missing || final(self).unreadable > old(self).unreadable,
        old(self).missing || beyond ==> final(self).missing,
        final(self).unreadable >= old(self).unreadable,
        final(self).missing ==> old(self).missing || beyond || entry is Twice || old(self).unreadable == u64::MAX,
    ))]
    pub(crate) fn object(&mut self, entry: Entry, beyond: bool) -> bool {
        self.missing = self.missing || beyond;
        match entry {
            Entry::Named => return true,
            Entry::Twice => self.missing = true,
            Entry::Unreadable => if self.unreadable == u64::MAX { self.missing = true } else { self.unreadable += 1 },
        }
        false
    }

    /// The same for a directory. One without a name may stand for any number of names, so it isn't counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(told => ensures
        told == (entry is Named),
        final(self).missing == (old(self).missing || beyond || !told),
        final(self).unreadable == old(self).unreadable,
    ))]
    pub(crate) fn directory(&mut self, entry: Entry, beyond: bool) -> bool {
        let told = matches!(entry, Entry::Named);
        self.missing = self.missing || beyond || !told;
        told
    }
}
