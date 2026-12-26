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

pub(crate) open spec fn many(token: u8) -> bool { token == 37 }

pub(crate) open spec fn one(token: u8, byte: u8) -> bool {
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

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> many(token)))]
pub(crate) fn percent(token: u8) -> bool {
    token == b'%'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one(token, byte)))]
fn consumes(token: u8, byte: u8) -> bool {
    !percent(token) && (token == b'_' || token == byte)
}

/// A percent always starts a new retry point, even when the input byte is itself a percent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open <==> (token matches Some(t) && many(t)),
    out is Consume <==> (token matches Some(t) && one(t, byte)),
    out is Retry <==> (token is None || (token matches Some(t) && !many(t) && !one(t, byte))),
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
