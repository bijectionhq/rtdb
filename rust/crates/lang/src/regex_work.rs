//! Regex flag admission and search work for REGEXP_REPLACE.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum pattern byte length admitted by RTDB.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PATTERN_BYTES: usize = 64 * 1024;

/// Admission and scratch accounting use the same UTF-8 byte count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes <= 65536,
    out matches Some(charge) ==> charge == 64 * bytes,
))]
pub(crate) fn compile_scratch(bytes: usize) -> Option<usize> {
    if bytes > PATTERN_BYTES { None } else { Some(bytes * 64) }
}

/// The compiler holds two copies of its automata and the PikeVM may allocate
/// two capture tables per NFA state.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct CompilePlan {
    pub(crate) scratch: usize,
    pub(crate) program: usize,
    pub(crate) per_capture: usize,
    pub(crate) nfa: usize,
    pub(crate) dfa: usize,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes <= 65536,
    out matches Some(plan) ==> (
        plan.scratch == 64 * bytes && plan.nfa == 262144 && plan.dfa == 65536
        && plan.program == 2 * (plan.nfa + plan.dfa) && plan.per_capture == 2 * plan.nfa
    ),
))]
pub(crate) fn compile_plan(bytes: usize) -> Option<CompilePlan> {
    let scratch = match compile_scratch(bytes) { Some(size) => size, None => return None };
    let nfa = 256usize * 1024;
    let dfa = 64usize * 1024;
    Some(CompilePlan { scratch, program: 2 * (nfa + dfa), per_capture: 2 * nfa, nfa, dfa })
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SyntaxFault { Backreference, LookAround, NestLimit, Other }

/// A parser limit is distinct from an unsupported feature and malformed syntax.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ((fault is Backreference) || (fault is LookAround)) ==> out == unsupported,
    fault is NestLimit ==> out == limit,
    fault is Other ==> out == invalid,
))]
pub(crate) fn syntax_code<T>(fault: SyntaxFault, unsupported: T, limit: T, invalid: T) -> T {
    match fault {
        SyntaxFault::Backreference | SyntaxFault::LookAround => unsupported,
        SyntaxFault::NestLimit => limit,
        SyntaxFault::Other => invalid,
    }
}

/// REGEXP_REPLACE admits only an optional text flag argument after its template.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    arity == 0 ==> out == Some(empty),
    arity == 1 ==> out == first_text,
    arity > 1 ==> out is None,
))]
pub(crate) fn replacement_flags<T>(arity: usize, first_text: Option<T>, empty: T) -> Option<T> {
    match arity {
        0 => Some(empty),
        1 => first_text,
        _ => None,
    }
}

/// Typed flags admitted by RTDB regular expressions (`i`, `s`, `m`, `x`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RegexFlags {
    pub case_insensitive: bool,
    pub dot_matches_new_line: bool,
    pub multi_line: bool,
    pub ignore_whitespace: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RegexFlags {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.case_insensitive, !out.dot_matches_new_line, !out.multi_line, !out.ignore_whitespace,
    ))]
    fn default() -> Self {
        Self { case_insensitive: false, dot_matches_new_line: false, multi_line: false, ignore_whitespace: false }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RegexFlags {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> (ch == 'i' || ch == 's' || ch == 'm' || ch == 'x'),
            out matches Some(next) ==> next.case_insensitive == (self.case_insensitive || ch == 'i'),
            out matches Some(next) ==> next.dot_matches_new_line == (self.dot_matches_new_line || ch == 's'),
            out matches Some(next) ==> next.multi_line == (self.multi_line || ch == 'm'),
            out matches Some(next) ==> next.ignore_whitespace == (self.ignore_whitespace || ch == 'x'),
    ))]
    pub(crate) fn with_flag(self, ch: char) -> Option<Self> {
        let mut next = self;
        if ch == 'i' { next.case_insensitive = true; }
        else if ch == 's' { next.dot_matches_new_line = true; }
        else if ch == 'm' { next.multi_line = true; }
        else if ch == 'x' { next.ignore_whitespace = true; }
        else { return None; }
        Some(next)
    }
}

/// Allow 64 MiB of work plus 128 positions per input byte, capped at the machine limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if 67108864 + 128 * (size as int) > usize::MAX as int {
            usize::MAX as int
        } else {
            67108864 + 128 * (size as int)
        },
))]
pub(crate) fn search_budget(size: usize) -> usize {
    (64 * 1024 * 1024usize).saturating_add(size.saturating_mul(128))
}

/// Every admitted search spends at least one position, even on an empty suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (start <= size && (size as int - start as int) < remaining as int),
        out matches Some(left) ==> (left < remaining
            && left as int + (size as int - start as int) + 1 == remaining as int),
))]
pub(crate) fn charge_search(remaining: usize, size: usize, start: usize) -> Option<usize> {
    if start > size {
        return None;
    }
    let suffix = size - start;
    if remaining <= suffix { None } else { Some(remaining - suffix - 1) }
}

/// Capacity after a replacement append, retaining spare space or growing geometrically.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= current && out >= needed,
    needed <= current ==> out == current,
    needed > current ==> out as int == if 2 * current > usize::MAX {
        usize::MAX as int
    } else if 2 * current > needed { 2 * current } else { needed as int },
))]
pub(crate) fn replacement_capacity(current: usize, needed: usize) -> usize {
    if needed <= current { return current; }
    let doubled = current.saturating_mul(2);
    if doubled > needed { doubled } else { needed }
}

/// Two hexadecimal digits per input byte and four such buffers for pattern rewriting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if 2 * input + 8 * pattern > usize::MAX {
        usize::MAX as int
    } else { 2 * input + 8 * pattern },
))]
pub(crate) fn binary_like_bytes(input: usize, pattern: usize) -> usize {
    input.saturating_mul(2).saturating_add(pattern.saturating_mul(8))
}

/// Wildcards stand for pairs in the displayed hex text, even across a byte boundary.
/// A percent consumes the shared digit in an overlapping "25f".
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first == '2' && second == Some('5') { ('%', true) }
        else if first == '5' && second == Some('f') { ('_', true) }
        else { (first, false) },
))]
pub(crate) fn hex_place(first: char, second: Option<char>) -> (char, bool) {
    match (first, second) {
        ('2', Some('5')) => ('%', true),
        ('5', Some('f')) => ('_', true),
        _ => (first, false),
    }
}

/// Every byte before the next capture introducer belongs to one literal.
/// Both introducers are ASCII so a UTF-8 string can be split at the returned byte count.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the byte index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= text@.len(),
    out < text@.len() ==> (text@[out as int] == 36 || text@[out as int] == 92),
    forall|i: int| 0 <= i < out ==> (#[trigger] text@[i] != 36 && text@[i] != 92),
))]
pub(crate) fn literal_prefix(text: &[u8]) -> usize {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= text@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] text@[i] != 36 && text@[i] != 92),
        decreases text@.len() - at,
    ))]
    while at < text.len() {
        if text[at] == b'$' || text[at] == b'\\' { return at; }
        at += 1;
    }
    at
}

/// Resume after one scalar, even when the previous match suppresses this empty one.
/// A width of zero means that the search reached the end of the text.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out.0 is Some) <==> (width > 0 && end + width <= usize::MAX),
    out.0 matches Some(next) ==> next > end && next == end + width,
    out.1 <==> last != Some(end),
))]
pub(crate) fn empty_match(end: usize, width: usize, last: Option<usize>) -> (Option<usize>, bool) {
    let next = if width == 0 { None } else { end.checked_add(width) };
    let emit = match last { Some(previous) => previous != end, None => true };
    (next, emit)
}

/// Consuming matches resume at their end, even if they immediately follow another.
/// For an empty match the caller supplies the width of the following scalar or zero at EOF.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    empty_width is None ==> out == (Some(end), true),
    empty_width matches Some(width) ==> (
        ((out.0 is Some) <==> (width > 0 && end + width <= usize::MAX))
        && (out.0 matches Some(next) ==> next > end && next == end + width)
        && (out.1 <==> last != Some(end))
    ),
))]
pub(crate) fn next_match(end: usize, empty_width: Option<usize>, last: Option<usize>) -> (Option<usize>, bool) {
    match empty_width {
        Some(width) => empty_match(end, width, last),
        None => (Some(end), true),
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The base-ten value of the first n bytes, or a negative value if they contain a non-digit.
pub open spec fn capture_number(text: Seq<u8>, n: nat) -> int
    decreases n,
{
    if n == 0 { 0 }
    else if 48 <= text[n - 1] <= 57 {
        10 * capture_number(text, (n - 1) as nat) + (text[n - 1] - 48)
    } else { -1 }
}

pub open spec fn digit_first(text: Seq<u8>) -> bool {
    text.len() > 0 && 48 <= text[0] <= 57
}

pub open spec fn braced(text: Seq<u8>) -> bool {
    text.len() > 0 && text[0] == 123 && exists|i: int| 1 <= i < text.len() && #[trigger] text[i] == 125
}

pub open spec fn first_close(text: Seq<u8>, end: usize) -> bool {
    &&& 1 <= end < text.len()
    &&& text[end as int] == 125
    &&& forall|i: int| 1 <= i < end ==> #[trigger] text[i] != 125
}

}

/// Decode the same ASCII digit in a group index and in its undefined-group diagnostic.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 48 <= byte <= 57,
    out matches Some(digit) ==> (digit == byte - 48 && digit <= 9),
))]
pub(crate) fn capture_digit(byte: u8) -> Option<u8> {
    if byte < b'0' || byte > b'9' { None } else { Some(byte - b'0') }
}

/// A capture index has to remain strictly below the number of capture slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (48 <= byte <= 57 && 10 * group + (byte - 48) < count),
    out matches Some(next) ==> (next == 10 * group + (byte - 48) && next < count),
))]
fn extend_capture(group: usize, byte: u8, count: usize) -> Option<usize> {
    let digit = match capture_digit(byte) { Some(digit) => digit, None => return None };
    let next = 10 * (group as u128) + digit as u128;
    if next < count as u128 { Some(next as usize) } else { None }
}

/// Consume digits until the next one would name a missing capture.
/// A zero width leaves the caller to distinguish a bad first digit from a nonnumeric template.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the byte index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 <= text@.len(),
    out.0 == capture_number(text@, out.1 as nat),
    out.1 > 0 ==> out.0 < count,
    forall|i: int| 0 <= i < out.1 ==> 48 <= #[trigger] text@[i] <= 57,
    out.1 < text@.len() ==> (
        capture_number(text@, out.1 as nat + 1) < 0 ||
        capture_number(text@, out.1 as nat + 1) >= count
    ),
))]
pub(crate) fn capture_prefix(text: &[u8], count: usize) -> (usize, usize) {
    let (mut group, mut used) = (0usize, 0usize);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            used <= text@.len(),
            group == capture_number(text@, used as nat),
            used > 0 ==> group < count,
            forall|i: int| 0 <= i < used ==> 48 <= #[trigger] text@[i] <= 57,
        decreases text@.len() - used,
    ))]
    while used < text.len() {
        match extend_capture(group, text[used], count) {
            Some(next) => group = next,
            None => return (group, used),
        }
        used += 1;
    }
    (group, used)
}

/// Braces are ASCII delimiters, so the first closing byte ends a complete UTF-8 name.
#[allow(clippy::indexing_slicing, reason = "Both the first byte and each subsequent byte are guarded by the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> braced(text@),
    out matches Some(end) ==> first_close(text@, end),
))]
fn name_end(text: &[u8]) -> Option<usize> {
    if text.is_empty() || text[0] != b'{' { return None; }
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= text@.len(),
            text@[0] == 123,
            forall|i: int| 1 <= i < at ==> #[trigger] text@[i] != 125,
        decreases text@.len() - at,
    ))]
    while at < text.len() {
        if text[at] == b'}' {
            #[cfg(verus_keep_ghost)]
            proof! { assert(exists|i: int| 1 <= i < text@.len() && #[trigger] text@[i] == 125) by {
                assert(text@[at as int] == 125);
            } }
            return Some(at);
        }
        at += 1;
    }
    None
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reference {
    Number(usize, usize),
    Undefined(u8),
    Escape,
    Name(usize),
    Missing,
}

/// Both introducers take numeric groups. Only a dollar introduces a braced name.
#[allow(clippy::indexing_slicing, reason = "An empty suffix has no first digit.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Escape) <==> (slash && !digit_first(text@)),
    (out is Name) <==> (!slash && braced(text@)),
    (out is Missing) <==> (!slash && !digit_first(text@) && !braced(text@)),
    (out is Undefined) <==> (digit_first(text@) && text@[0] - 48 >= count),
    (out is Number) <==> (digit_first(text@) && text@[0] - 48 < count),
    out matches Reference::Undefined(digit) ==> digit == text@[0] - 48,
    out matches Reference::Name(end) ==> first_close(text@, end),
    out matches Reference::Number(group, used) ==> (
        0 < used <= text@.len() && group < count && group == capture_number(text@, used as nat)
        && (forall|i: int| 0 <= i < used ==> 48 <= #[trigger] text@[i] <= 57)
        && (used < text@.len() ==> (capture_number(text@, used as nat + 1) < 0 ||
            capture_number(text@, used as nat + 1) >= count))),
))]
pub(crate) fn reference(slash: bool, text: &[u8], count: usize) -> Reference {
    let first = if text.is_empty() { None } else { capture_digit(text[0]) };
    if let Some(digit) = first {
        if digit as usize >= count { return Reference::Undefined(digit); }
        let (group, used) = capture_prefix(text, count);
        #[cfg(verus_keep_ghost)]
        proof! { assert(used > 0) by { reveal_with_fuel(capture_number, 2); } }
        Reference::Number(group, used)
    } else if slash {
        Reference::Escape
    } else {
        match name_end(text) {
            Some(end) => Reference::Name(end),
            None => Reference::Missing,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_runs_stop_at_the_first_introducer_in_utf8_bytes() {
        assert_eq!(literal_prefix("é🦀$0\\1".as_bytes()), 6);
        assert_eq!(literal_prefix("é\\$0".as_bytes()), 2);
        assert_eq!(literal_prefix(b"$"), 0);
        assert_eq!(literal_prefix(b"\\"), 0);
        assert_eq!(literal_prefix(b"abc"), 3);
        assert_eq!(literal_prefix(b""), 0);
    }

    #[test]
    fn a_single_text_argument_is_the_only_supported_tail() {
        assert_eq!(replacement_flags(0, None, ""), Some(""));
        assert_eq!(replacement_flags(1, Some("i"), ""), Some("i"));
        assert_eq!(replacement_flags(1, None, ""), None);
        assert_eq!(replacement_flags(2, Some("i"), ""), None);
    }

    #[test]
    fn numeric_references_precede_escapes_and_names_end_at_the_first_close() {
        for slash in [false, true] {
            assert_eq!(reference(slash, b"0129", 13), Reference::Number(12, 3));
            assert_eq!(reference(slash, b"3", 3), Reference::Undefined(3));
        }
        assert_eq!(reference(false, "{é}x}".as_bytes(), 1), Reference::Name(3));
        assert_eq!(reference(true, b"{x}", 1), Reference::Escape);
        assert_eq!(reference(false, b"{x", 1), Reference::Missing);
        assert_eq!(reference(false, b"", 1), Reference::Missing);
        assert_eq!(reference(false, b"{}", 1), Reference::Name(1));
    }

    #[test]
    fn matching_resumes_at_the_next_possible_utf8_boundary() {
        assert_eq!(next_match(1, None, Some(0)), (Some(1), true));
        assert_eq!(next_match(1, Some(4), Some(1)), (Some(5), false));
        assert_eq!(next_match(1, Some(4), None), (Some(5), true));
        assert_eq!(next_match(5, Some(0), Some(1)), (None, true));
        assert_eq!(next_match(5, Some(0), Some(5)), (None, false));
    }

    #[test]
    fn the_last_admitted_pattern_reserves_four_mib() {
        let plan = compile_plan(PATTERN_BYTES).unwrap();
        assert_eq!((plan.nfa, plan.dfa), (262_144, 65_536));
        assert_eq!((plan.program, plan.per_capture), (655_360, 524_288));
        assert_eq!(plan.scratch, 4_194_304);
        assert!(compile_plan(PATTERN_BYTES + 1).is_none());
        assert_eq!(compile_scratch(0), Some(0));
        assert_eq!(compile_scratch(65_536), Some(4_194_304));
        assert_eq!(compile_scratch(65_537), None);
        assert_eq!(compile_scratch(usize::MAX), None);
    }

    #[test]
    fn replacement_takes_only_the_defined_capture_prefix() {
        assert_eq!(capture_digit(b'/'), None);
        assert_eq!(capture_digit(b'0'), Some(0));
        assert_eq!(capture_digit(b'9'), Some(9));
        assert_eq!(capture_digit(b':'), None);
        assert_eq!(capture_prefix(b"0129", 13), (12, 3));
        assert_eq!(capture_prefix(b"12", 12), (1, 1));
        assert_eq!(capture_prefix(b"3", 3), (0, 0));
        assert_eq!(capture_prefix(b"0x", 1), (0, 1));
        assert_eq!(capture_prefix(b"", 1), (0, 0));
        assert_eq!(extend_capture(usize::MAX, b'0', usize::MAX), None);
    }

    #[test]
    fn pattern_and_replacement_capacity_saturate_without_wrapping() {
        assert_eq!(replacement_capacity(12, 12), 12);
        assert_eq!(replacement_capacity(12, 13), 24);
        assert_eq!(replacement_capacity(12, 25), 25);
        assert_eq!(replacement_capacity(usize::MAX - 2, usize::MAX - 1), usize::MAX);
        assert_eq!(binary_like_bytes(5, 2), 26);
        assert_eq!(binary_like_bytes(usize::MAX / 2, 1), usize::MAX);
    }

    #[test]
    fn the_end_position_costs_one_even_at_the_machine_limit() {
        assert_eq!(search_budget(usize::MAX), usize::MAX);
        assert_eq!(charge_search(usize::MAX, usize::MAX, 0), None);
        assert_eq!(charge_search(usize::MAX, usize::MAX, 1), Some(0));
        assert_eq!(charge_search(1, usize::MAX, usize::MAX), Some(0));
        assert_eq!(charge_search(0, 0, 0), None);
        assert_eq!(charge_search(1, 0, 1), None);
    }
}
