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
pub fn queued_connections() -> usize {
    32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == open_calls()))]
pub fn connection_streams() -> u32 {
    16
}

/// How many calls of one connection run at a time: each one that it may open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == open_calls()))]
pub fn connection_calls() -> usize {
    connection_streams() as usize
}

/// Move and drain discard the successful reply but retain the full refusal status.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> reply is Ok,
        reply matches Err(status) ==> out == Err(status),
))]
pub(crate) fn acknowledge<T, E>(reply: Result<T, E>) -> Result<(), E> {
    match reply {
        Ok(_) => Ok(()),
        Err(status) => Err(status),
    }
}

/// The refusal that the server encoded, or else the plain one that its status words.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        encoded matches Some(told) ==> out == told,
        encoded is None ==> out == plain,
))]
pub fn worded<T>(encoded: Option<T>, plain: T) -> T {
    match encoded {
        Some(told) => told,
        None => plain,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_successful_orders_are_acknowledged() {
        assert_eq!(acknowledge::<_, u8>(Ok(42)), Ok(()));
        assert_eq!(acknowledge::<u32, _>(Err("refused")), Err("refused"));
    }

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
