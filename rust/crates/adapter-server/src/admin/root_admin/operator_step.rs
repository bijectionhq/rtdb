//! How much one operator connection may ask of the server at a time, and in whose words a refusal is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The calls that one connection may have open.
pub open spec fn open_calls() -> int { 16 }

/// The admitted connections that wait for the server.
pub open spec fn waiting() -> int { 32 }

}

/// How many admitted connections wait for the server. A queue of none cannot be made.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == waiting(), out > 0))]
pub(super) fn queued_connections() -> usize {
    32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == open_calls()))]
pub(super) fn connection_streams() -> u32 {
    16
}

/// How many calls of one connection run at a time: each one that it may open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == open_calls()))]
pub(super) fn connection_calls() -> usize {
    connection_streams() as usize
}

/// The refusal that the server encoded, or else the plain one that its status words.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        encoded matches Some(told) ==> out == told,
        encoded is None ==> out == plain,
))]
pub(super) fn worded<T>(encoded: Option<T>, plain: T) -> T {
    match encoded {
        Some(told) => told,
        None => plain,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_encoded_refusal_precedes_the_words_of_its_status() {
        assert_eq!(worded(Some("encoded"), "plain"), "encoded");
        assert_eq!(worded(None, "plain"), "plain");
    }

    #[test]
    fn a_connection_runs_every_call_that_it_may_open() {
        assert_eq!(connection_calls(), connection_streams() as usize);
    }
}
