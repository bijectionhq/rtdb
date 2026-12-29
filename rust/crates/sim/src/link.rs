//! Caller pin names, link fault sampling and call delivery.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_client_api::schema::Awaited;

#[cfg(verus_keep_ghost)]
use crate::trace::can_reach;
use crate::trace::{Call, CallEnd, EffectKind};

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: sim_values = RTDB.Serve.SimValues.pinId
pub open spec fn pin_id_spec(draw: u128) -> nat {
    (draw as nat) % 18446744073709551616
}

// lean-link: sim_values = RTDB.Serve.SimValues.samples
pub open spec fn sample_enabled(chance: u32) -> bool {
    chance > 0
}

// lean-link: sim_values = RTDB.Serve.SimValues.injects
pub open spec fn injects_spec(chance: u32, draw: u64) -> bool {
    draw % 1000 < chance
}

// lean-link: sim_values = RTDB.Serve.SimValues.executes
pub open spec fn executes_request(connected: bool, request_lost: bool) -> bool {
    connected && !request_lost
}

// lean-link: sim_values = RTDB.Serve.SimValues.answered
pub open spec fn reply_visible(request_lost: bool, answer_lost: bool) -> bool {
    !request_lost && !answer_lost
}

// lean-link: sim_values = RTDB.Serve.SimValues.callerAnswer
pub open spec fn caller_answer(delivered: bool, ready: bool) -> bool {
    delivered && ready
}
}

/// A pin takes the low word of one full caller draw.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pin_id_spec(draw)))]
pub(crate) fn pin_id(draw: u128) -> u64 {
    (draw % 0x1_0000_0000_0000_0000) as u64
}

/// A disabled fault must leave the next draw for the next enabled fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sample_enabled(chance)))]
pub(crate) fn needs_draw(chance: u32) -> bool { chance != 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match draw {
        Some(value) => injects_spec(chance, value),
        None => false,
    },
))]
pub(crate) fn injects(chance: u32, draw: Option<u64>) -> bool {
    match draw { Some(value) => value % 1000 < chance as u64, None => false }
}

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
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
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
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub(crate) enum Reply { Deliver, Discard }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Err(reason) => request_lost && reason == Lost::Unanswered,
        Ok(Reply::Discard) => !request_lost && answer_lost,
        Ok(Reply::Deliver) => reply_visible(request_lost, answer_lost),
    },
))]
fn route(request_lost: bool, answer_lost: bool) -> Result<Reply, Lost> {
    if request_lost { Err(Lost::Unanswered) }
    else if answer_lost { Ok(Reply::Discard) }
    else { Ok(Reply::Deliver) }
}

/// Before execution there is no head observation. Only a dropped request leaves the caller uncertain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (EffectKind::Called {
        call,
        end: if lost == Lost::Unreachable { CallEnd::Unreachable } else { CallEnd::LostRequest },
        version: None,
    }),
))]
fn missed(call: Call, lost: Lost) -> EffectKind {
    let end = match lost { Lost::Unreachable => CallEnd::Unreachable, Lost::Unanswered => CallEnd::LostRequest };
    EffectKind::Called { call, end, version: None }
}

/// Only a connected session draws the two losses, in request then answer order.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct Attempt<T> {
    pub(crate) session: T,
    pub(crate) request_lost: bool,
    pub(crate) answer_lost: bool,
}

/// Return the session for execution or the failure and its complete trace entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_ok() <==> executes_request(sampled.is_ok(), match sampled {
            Ok(attempt) => attempt.request_lost,
            Err(_) => false,
        }),
        match sampled {
            Err(lost) => out == Err((lost, EffectKind::Called {
                call,
                end: if lost == Lost::Unreachable { CallEnd::Unreachable } else { CallEnd::LostRequest },
                version: None,
            })),
            Ok(attempt) => if attempt.request_lost {
                out == Err((Lost::Unanswered, EffectKind::Called { call, end: CallEnd::LostRequest, version: None }))
            } else {
                out == Ok((attempt.session, if attempt.answer_lost { Reply::Discard } else { Reply::Deliver }))
            },
        },
))]
pub(crate) fn arrival<T>(call: Call, sampled: Result<Attempt<T>, Lost>) -> Result<(T, Reply), (Lost, EffectKind)> {
    let lost = match sampled {
        Err(lost) => lost,
        Ok(attempt) => match route(attempt.request_lost, attempt.answer_lost) {
            Ok(reply) => return Ok((attempt.session, reply)),
            Err(lost) => lost,
        },
    };
    Err((lost, missed(call, lost)))
}

/// Losing the answer cannot erase the head observed after execution.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (EffectKind::Called {
        call,
        end: if reply == Reply::Discard { CallEnd::LostAnswer } else { CallEnd::Answered },
        version,
    }),
))]
pub(crate) fn observed(call: Call, reply: Reply, version: Option<u64>) -> EffectKind {
    let end = match reply { Reply::Discard => CallEnd::LostAnswer, Reply::Deliver => CallEnd::Answered };
    EffectKind::Called { call, end, version }
}

/// An executed call that is still pending leaves the same uncertainty as a lost reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_ok() <==> caller_answer(reply == Reply::Deliver, done.is_some()),
        match out {
            Ok(value) => done == Some(value),
            Err(lost) => lost == Lost::Unanswered,
        },
))]
pub(crate) fn deliver<T>(reply: Reply, done: Option<T>) -> Result<T, Lost> {
    match (reply, done) {
        (Reply::Deliver, Some(value)) => Ok(value),
        (Reply::Deliver, None) => Err(Lost::Unanswered),
        (Reply::Discard, _) => Err(Lost::Unanswered),
    }
}

/// Only a missing answer can arrive on a subsequent call. There is no background build.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> awaited == Awaited::Answer,
))]
pub(crate) fn retry_after_pause(awaited: Awaited) -> bool {
    match awaited { Awaited::Answer => true, Awaited::Build => false }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pin_names_keep_exactly_the_low_word() {
        assert_eq!(pin_id(1u128 << 64), 0);
        assert_eq!(pin_id(u64::MAX as u128), u64::MAX);
        assert_eq!(pin_id(0xfedc_ba98_7654_3210_0123_4567_89ab_cdef), 0x0123_4567_89ab_cdef);
    }

    #[test]
    fn faults_consume_only_enabled_draws_and_use_half_open_buckets() {
        assert!(!needs_draw(0));
        assert!(needs_draw(1));
        assert!(!injects(0, Some(0)));
        assert!(injects(20, Some(1019)));
        assert!(!injects(20, Some(1020)));
        assert!(injects(1000, Some(999)));
        assert!(!injects(1000, None));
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
        assert_eq!(route(true, true), Err(Lost::Unanswered));
        assert_eq!(route(true, false), Err(Lost::Unanswered));
        assert_eq!(route(false, true), Ok(Reply::Discard));
        assert_eq!(route(false, false), Ok(Reply::Deliver));
        assert!(prior_use_unknown(Lost::Unanswered));
    }

    #[test]
    fn a_lost_request_and_a_lost_answer_leave_the_same_uncertainty_but_different_traces() {
        let call = Call::Submit;
        let lost = route(true, false).unwrap_err();
        let reply = route(false, true).unwrap();
        assert_ne!(lost, Lost::Unreachable);
        assert_ne!(reply, Reply::Deliver);
        assert_eq!(deliver(reply, Some(7)), Err(lost));
        assert_ne!(missed(call, lost), observed(call, reply, None));
    }

    #[test]
    fn only_a_ready_delivered_answer_reaches_the_caller() {
        assert_eq!(deliver(Reply::Deliver, Some(7)), Ok(7));
        assert_eq!(deliver(Reply::Discard, Some(7)), Err(Lost::Unanswered));
        assert_eq!(deliver::<u8>(Reply::Deliver, None), Err(Lost::Unanswered));
        assert_eq!(deliver::<u8>(Reply::Discard, None), Err(Lost::Unanswered));
    }

    #[test]
    fn arrival_preserves_the_session_or_reports_why_it_never_ran() {
        let call = Call::Submit;
        let sample = |request_lost, answer_lost| Ok(Attempt { session: 7, request_lost, answer_lost });
        let failure = |lost, end| Err((lost, EffectKind::Called { call, end, version: None }));
        assert_eq!(arrival(call, sample(false, false)), Ok((7, Reply::Deliver)));
        assert_eq!(arrival(call, sample(false, true)), Ok((7, Reply::Discard)));
        assert_eq!(arrival(call, sample(true, true)), failure(Lost::Unanswered, CallEnd::LostRequest));
        assert_eq!(arrival(call, sample(true, false)), failure(Lost::Unanswered, CallEnd::LostRequest));
        assert_eq!(arrival::<i32>(call, Err(Lost::Unreachable)), failure(Lost::Unreachable, CallEnd::Unreachable));
    }

    #[test]
    fn only_executed_calls_can_record_a_head_even_when_the_answer_is_lost() {
        let call = Call::Submit;
        let event = |end, version| EffectKind::Called { call, end, version };
        assert_eq!(missed(call, Lost::Unreachable), event(CallEnd::Unreachable, None));
        assert_eq!(missed(call, Lost::Unanswered), event(CallEnd::LostRequest, None));
        assert_eq!(observed(call, Reply::Discard, Some(7)), event(CallEnd::LostAnswer, Some(7)));
        assert_eq!(observed(call, Reply::Deliver, Some(8)), event(CallEnd::Answered, Some(8)));
        assert_eq!(observed(call, Reply::Deliver, None), event(CallEnd::Answered, None));
    }
}
