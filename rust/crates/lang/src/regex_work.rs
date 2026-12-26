//! Regex flag admission and search work for REGEXP_REPLACE.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Typed flags admitted by RTDB regular expressions (`i`, `s`, `m`, `x`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RegexFlags {
    pub case_insensitive: bool,
    pub dot_matches_new_line: bool,
    pub multi_line: bool,
    pub ignore_whitespace: bool,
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

#[cfg(test)]
mod tests {
    use super::*;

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
