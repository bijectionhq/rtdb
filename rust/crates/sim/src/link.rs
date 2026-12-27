//! Decisions made between drawing a link fault and delivering a call.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_client_api::schema::Awaited;

use crate::trace::CallEnd;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: sim_values = RTDB.Serve.SimValues.injects
pub open spec fn injects_spec(chance: u32, draw: u64) -> bool {
    draw % 1000 < chance
}

// lean-link: sim_values = RTDB.Serve.SimValues.reachable
pub open spec fn can_reach(cut: bool, running: bool) -> bool {
    !cut && running
}

// lean-link: sim_values = RTDB.Serve.SimValues.answered
pub open spec fn reply_visible(request_lost: bool, answer_lost: bool) -> bool {
    !request_lost && !answer_lost
}
}

/// A disabled fault must leave the next draw for the next enabled fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> chance > 0))]
pub(crate) fn needs_draw(chance: u32) -> bool { chance != 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> injects_spec(chance, draw)))]
pub(crate) fn injects(chance: u32, draw: u64) -> bool { draw % 1000 < chance as u64 }

/// The inclusive range has at most u64::MAX slots, even for a longer duration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= bound,
        out == match draw {
            None => 0int,
            Some(value) => value as int % (if bound < u64::MAX { bound as int + 1 } else { u64::MAX as int }),
        },
))]
pub(crate) fn delay_micros(bound: u128, draw: Option<u64>) -> u64 {
    let slots = if bound < u64::MAX as u128 { bound as u64 + 1 } else { u64::MAX };
    match draw {
        Some(value) => {
            #[cfg(verus_keep_ghost)]
            proof! { vstd::arithmetic::div_mod::lemma_mod_bound(value as int, slots as int); }
            value % slots
        }
        None => 0,
    }
}

/// Why a caller has no answer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
#[derive(Clone, Copy)]
pub(crate) enum Lost {
    /// Nothing was carried out.
    Unreachable,
    /// The caller cannot tell whether it was.
    Unanswered,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lost == Lost::Unanswered))]
pub(crate) fn prior_use_unknown(lost: Lost) -> bool {
    match lost { Lost::Unreachable => false, Lost::Unanswered => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_ok() <==> can_reach(cut, session.is_some()),
        match out {
            Ok(value) => session == Some(value),
            Err(error) => error == Lost::Unreachable,
        },
))]
pub(crate) fn connected<T>(cut: bool, session: Option<T>) -> Result<T, Lost> {
    match session {
        Some(value) if !cut => Ok(value),
        _ => Err(Lost::Unreachable),
    }
}

/// Both outcomes require executing the request.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
#[derive(Clone, Copy)]
pub(crate) enum Reply { Deliver, Discard }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Err(reason) => request_lost && reason == (CallEnd::LostRequest, Lost::Unanswered),
        Ok(Reply::Discard) => !request_lost && answer_lost,
        Ok(Reply::Deliver) => reply_visible(request_lost, answer_lost),
    },
))]
pub(crate) fn route(request_lost: bool, answer_lost: bool) -> Result<Reply, (CallEnd, Lost)> {
    if request_lost { Err((CallEnd::LostRequest, Lost::Unanswered)) }
    else if answer_lost { Ok(Reply::Discard) }
    else { Ok(Reply::Deliver) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reply {
        Reply::Discard => CallEnd::LostAnswer,
        Reply::Deliver => CallEnd::Answered,
    },
))]
pub(crate) fn observed(reply: Reply) -> CallEnd {
    match reply { Reply::Discard => CallEnd::LostAnswer, Reply::Deliver => CallEnd::Answered }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if reply == Reply::Deliver { Ok(done) } else { Err(Lost::Unanswered) },
))]
pub(crate) fn deliver<T>(reply: Reply, done: T) -> Result<T, Lost> {
    match reply { Reply::Discard => Err(Lost::Unanswered), Reply::Deliver => Ok(done) }
}

/// Only a missing answer can arrive on a subsequent call. There is no background build.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> awaited == Awaited::Answer,
))]
pub(crate) fn retry_after_pause(awaited: Awaited) -> bool {
    match awaited { Awaited::Answer => true, Awaited::Build => false }
}

/// A dropped pending call leaves the same uncertainty as a lost reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer { Some(value) => Ok(value), None => Err(Lost::Unanswered) },
))]
pub(crate) fn immediate<T>(answer: Option<T>) -> Result<T, Lost> {
    match answer { Some(value) => Ok(value), None => Err(Lost::Unanswered) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn faults_consume_only_enabled_draws_and_use_half_open_buckets() {
        assert!(!needs_draw(0));
        assert!(needs_draw(1));
        assert!(!injects(0, 0));
        assert!(injects(20, 1019));
        assert!(!injects(20, 1020));
        assert!(injects(1000, 999));
        assert_eq!(delay_micros(0, Some(99)), 0);
        assert_eq!(delay_micros(9, Some(19)), 9);
        assert_eq!(delay_micros(9, Some(20)), 0);
        assert_eq!(delay_micros(u128::MAX, Some(u64::MAX)), 0);
        assert_eq!(delay_micros(9, None), 0);
    }

    #[test]
    fn pausing_can_only_help_a_missing_answer() {
        assert!(retry_after_pause(Awaited::Answer));
        assert!(!retry_after_pause(Awaited::Build));
    }

    #[test]
    fn only_a_disconnected_call_is_known_not_to_have_run() {
        assert_eq!(connected(true, Some(7)), Err(Lost::Unreachable));
        assert_eq!(connected(false, None::<u8>), Err(Lost::Unreachable));
        assert_eq!(connected(false, Some(7)), Ok(7));
        assert!(!prior_use_unknown(Lost::Unreachable));
        assert_eq!(route(true, true), Err((CallEnd::LostRequest, Lost::Unanswered)));
        assert_eq!(route(true, false), Err((CallEnd::LostRequest, Lost::Unanswered)));
        assert_eq!(route(false, true), Ok(Reply::Discard));
        assert_eq!(observed(Reply::Discard), CallEnd::LostAnswer);
        assert_eq!(deliver(Reply::Discard, 7), Err(Lost::Unanswered));
        assert_eq!(route(false, false), Ok(Reply::Deliver));
        assert_eq!(observed(Reply::Deliver), CallEnd::Answered);
        assert_eq!(deliver(Reply::Deliver, 7), Ok(7));
        assert_eq!(immediate(Some(7)), Ok(7));
        assert_eq!(immediate(None::<u8>), Err(Lost::Unanswered));
        assert!(prior_use_unknown(Lost::Unanswered));
    }
}
