// What the callers of `span` rely on.
use crate::{span::*, timestamp::Timestamp, written::*};
use vstd::prelude::*;

verus! {

/// The interval of a write that commits at `time` lies at or after the start that a decision at an earlier `cut` read from.
pub(crate) fn a_write_starts_nowhere_below_what_was_read(valid: Option<ValidTime>, cut: Timestamp, time: Timestamp) -> (out: (Timestamp, Written))
    requires cut.0 <= time.0,
    ensures out.1 matches Written::Over(from, to) ==> out.0.0 <= from.0,
{
    let read = least_start(valid, cut);
    proof {
        if holds_over(valid, time) is Over {
            assert(fits(micros(named(valid).0, time)));
            assert(read.0 <= micros(named(valid).0, time));
        }
    }
    (read, written(valid, time))
}

/// A row that is put with a lifetime is live from its start until it ends, and at no instant after that.
pub(crate) fn a_put_row_lives_from_its_start_to_its_end(time: i64, to: i64, ttl: u64, at: i64) -> (live: Option<bool>)
    requires time <= at, at < to,
    ensures
        (live is Some) == (0 < ttl && ttl <= i64::MAX && time + ttl <= i64::MAX),
        live matches Some(live) ==> live == (at < time + ttl),
{
    match expires_at(time, ttl) {
        None => None,
        Some(end) => {
            let until = lives_until(time, to, Some(end));
            proof { assert(is_before(at, until) <==> is_before(at, end)); }
            Some(at < until)
        }
    }
}

}
