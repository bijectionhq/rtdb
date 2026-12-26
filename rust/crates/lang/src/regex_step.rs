//! Byte-wise SQL LIKE decisions and offsets used by regular-expression replacements.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LikeAction { Open, Consume, Retry }

type Checkpoint = Option<(usize, usize)>;
type Cursor = (usize, usize, Checkpoint);

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: binary_like = RTDB.Query.BinaryLike.isPercent
pub open spec fn percent_spec(token: u8) -> bool { token == 37 }

// lean-link: binary_like = RTDB.Query.BinaryLike.consumesByte
pub open spec fn consumes_spec(token: u8, byte: u8) -> bool {
    token != 37 && (token == 95 || token == byte)
}

pub(crate) open spec fn retry(checkpoint: Checkpoint) -> Option<Cursor> {
    match checkpoint {
        Some((end, after)) if end < usize::MAX => {
            let next = (end + 1) as usize;
            Some((next, after, Some((next, after))))
        }
        _ => None,
    }
}

pub open spec fn reached(open: Checkpoint) -> int {
    match open { None => 0, Some((end, _)) => end as int }
}

/// A percent may be extended from its current end, never from a later position.
pub open spec fn in_bounds(input: Seq<u8>, pattern: Seq<u8>, at: usize, next: usize, open: Checkpoint) -> bool {
    &&& reached(open) <= at <= input.len() <= usize::MAX
    &&& next <= pattern.len() <= usize::MAX
    &&& (open matches Some(saved) ==> saved.1 <= next)
}

/// The shortest expansion of the most recent percent is tried first.
/// A retry increases its end. Between retries the pattern advances.
pub open spec fn accepts(input: Seq<u8>, pattern: Seq<u8>, at: usize, next: usize, open: Checkpoint) -> bool
    decreases usize::MAX - reached(open), usize::MAX - next,
{
    if !in_bounds(input, pattern, at, next, open) {
        false
    } else if at == input.len() {
        forall|i: int| next <= i < pattern.len() ==> percent_spec(#[trigger] pattern[i])
    } else if next < pattern.len() && percent_spec(pattern[next as int]) {
        let after = (next + 1) as usize;
        accepts(input, pattern, at, after, Some((at, after)))
    } else if next < pattern.len() && consumes_spec(pattern[next as int], input[at as int]) {
        accepts(input, pattern, (at + 1) as usize, (next + 1) as usize, open)
    } else {
        match open {
            None => false,
            Some((end, after)) => {
                let later = (end + 1) as usize;
                accepts(input, pattern, later, after, Some((later, after)))
            }
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> percent_spec(token)))]
pub(crate) fn percent(token: u8) -> bool {
    token == b'%'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> consumes_spec(token, byte)))]
fn consumes(token: u8, byte: u8) -> bool {
    !percent(token) && (token == b'_' || token == byte)
}

/// A percent always starts a new retry point, even when the input byte is itself a percent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open <==> (token matches Some(t) && percent_spec(t)),
    out is Consume <==> (token matches Some(t) && consumes_spec(t, byte)),
    out is Retry <==> (token is None || (token matches Some(t) && !percent_spec(t) && !consumes_spec(t, byte))),
))]
pub(crate) fn like_transition(token: Option<u8>, byte: u8) -> LikeAction {
    let Some(t) = token else { return LikeAction::Retry };
    if percent(t) { LikeAction::Open }
    else if consumes(t, byte) { LikeAction::Consume }
    else { LikeAction::Retry }
}

/// Give one more byte to the most recent percent and retry the pattern suffix after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retry(checkpoint)))]
pub(crate) fn extend_percent(checkpoint: Checkpoint) -> Option<Cursor> {
    let (end, after) = match checkpoint { Some(pair) => pair, None => return None };
    let next = match end.checked_add(1) { Some(next) => next, None => return None };
    Some((next, after, Some((next, after))))
}

/// Only percent tokens can match an empty suffix.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the pattern index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (forall|i: int| start <= i < pattern@.len() ==> percent_spec(#[trigger] pattern@[i])),
))]
fn empty_suffix(pattern: &[u8], start: usize) -> bool {
    let mut next = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= next,
            forall|i: int| start <= i < next ==> percent_spec(#[trigger] pattern@[i]),
        decreases pattern@.len() - next,
    ))]
    while next < pattern.len() {
        if !percent(pattern[next]) { return false; }
        next += 1;
    }
    true
}

/// SQL LIKE over BINARY matches bytes, including zero and non-UTF-8 bytes.
#[allow(clippy::indexing_slicing, reason = "The loop and token guards bound the two byte indices.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == accepts(input@, pattern@, 0, 0, None),
))]
pub fn bytes_like(input: &[u8], pattern: &[u8]) -> bool {
    let (mut at, mut next) = (0usize, 0usize);
    let mut open: Checkpoint = None;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            in_bounds(input@, pattern@, at, next, open),
            accepts(input@, pattern@, 0, 0, None) == accepts(input@, pattern@, at, next, open),
        decreases input@.len() - reached(open), pattern@.len() - next,
    ))]
    while at < input.len() {
        let token = if next < pattern.len() { Some(pattern[next]) } else { None };
        match like_transition(token, input[at]) {
            LikeAction::Open => {
                next += 1;
                open = Some((at, next));
            }
            LikeAction::Consume => {
                at += 1;
                next += 1;
            }
            LikeAction::Retry => {
                let cursor = match extend_percent(open) {
                    Some(cursor) => cursor,
                    None => return false,
                };
                at = cursor.0;
                next = cursor.1;
                open = cursor.2;
            }
        }
    }
    empty_suffix(pattern, next)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    last is None ==> out == 0,
    last matches Some(end) ==> out == end,
))]
pub(crate) fn unmatched_start(last: Option<usize>) -> usize {
    match last { Some(end) => end, None => 0 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn retries_can_rewind_both_offsets_but_always_extend_the_last_percent() {
        assert!(bytes_like(b"aabaaab", b"%aaab"));
        assert!(bytes_like(b"xxa\0\xffb", b"%a%_b%%"));
        assert!(!bytes_like(b"ab", b"%ab_"));
        assert!(!bytes_like(b"x", b""));
        assert!(bytes_like(b"", b"%%%"));
        assert!(!bytes_like(b"", b"%_%"));
    }

    #[test]
    fn percent_never_consumes_the_literal_percent_as_a_single_byte() {
        assert_eq!(like_transition(Some(b'%'), b'%'), LikeAction::Open);
        assert_eq!(like_transition(Some(b'_'), 0xff), LikeAction::Consume);
        assert_eq!(like_transition(Some(0), 0), LikeAction::Consume);
        assert_eq!(like_transition(Some(0), 1), LikeAction::Retry);
        assert_eq!(like_transition(None, b'_'), LikeAction::Retry);
    }

    #[test]
    fn retry_keeps_the_pattern_suffix_and_advances_its_checkpoint() {
        assert_eq!(extend_percent(None), None);
        assert_eq!(extend_percent(Some((4, 2))), Some((5, 2, Some((5, 2)))));
        assert_eq!(extend_percent(Some((usize::MAX, 2))), None);
        assert_eq!(unmatched_start(None), 0);
        assert_eq!(unmatched_start(Some(17)), 17);
    }
}
