//! A break of the served log from its first refusal to its end.

use crate::breaks::*;
use vstd::prelude::*;

verus! {

/// However often the log is tried again and refused, an observer sees one break with one number, and the log is not told as
/// working. The next break after a success has another number.
pub(crate) fn only_a_success_ends_a_break(log: Breaks<u8>, tries: u8, code: u8) -> (out: (u64, u64))
    requires
        log.wf(),
        log.standing() is None,
        log.begun() < u64::MAX - 1,
    ensures
        out.0 == log.begun() + 1,
        out.1 == out.0 + 1,
{
    let mut log = log.begin().refused(code);
    let first = match log.now() { Some(now) => now.number, None => 0 };
    let mut at: u8 = 0;
    while at < tries
        invariant
            log.wf(),
            log.standing() matches Some(now) && now.number == first && now.code is Some,
            log.begun() == first,
        decreases tries - at,
    {
        log = log.begin().refused(code);
        let works = log.works();
        assert(!works);
        at += 1;
    }
    let next = log.succeeded().begin();
    (first, match next.now() { Some(now) => now.number, None => 0 })
}

}
