// What the time values of `rtdb_value::time` promise to every reader of history.
use crate::big_endian;
use crate::event_position::EventPosition;
use crate::interval::{Interval, TemporalBounds};
use crate::origin_bytes;
use crate::position::TransactionKey;
use crate::timestamp::{EpochError, Timestamp};
use vstd::prelude::*;

verus! {

/// Splitting and reading back a microsecond preserves both extrema as well as ordinary times.
pub fn epoch_parts_read_back(at: Timestamp) -> (out: Result<Timestamp, EpochError>)
    ensures out matches Ok(recovered) && recovered.0 == at.0,
{
    let (seconds, nanos) = at.epoch_parts();
    let read = Timestamp::epoch_micros(seconds, nanos);
    proof {
        match read {
            Ok(_) => {},
            Err(EpochError::InvalidNanos) => assert(false),
            Err(EpochError::Overflow) => assert(false),
        }
    }
    read
}

/// Two intervals that only touch share no time.
pub fn touching_intervals_never_meet(left: Interval, right: Interval) -> (out: bool)
    requires left.ends().1 <= right.ends().0,
    ensures !out,
{
    left.intersects(right)
}

/// A fragment that is clipped answers no valid time outside the request.
pub fn a_clipped_fragment_stays_inside_the_request(request: TemporalBounds, fragment: TemporalBounds, time: Timestamp)
    -> (out: Option<bool>)
    ensures
        (out is Some) == (fragment.valid_time.meets(request.valid_time) && fragment.system_time.meets(request.system_time)),
        out matches Some(hit) ==> hit == (request.valid_time.holds(time.0 as int) && fragment.valid_time.holds(time.0 as int)),
{
    match request.admit_fragment(fragment, true) {
        Some(kept) => Some(kept.valid_time.contains(time)),
        None => None,
    }
}

/// At most one transaction wrote an event, also among transactions that share a system time.
pub fn one_transaction_wrote_an_event(
    position: Option<EventPosition>, system_from: Timestamp, first: TransactionKey, second: TransactionKey,
) -> (out: (bool, bool))
    ensures
        out.0 == (position matches Some(at) && at.transaction.0 == first.tx_id.0 && system_from.0 == first.system_time.0),
        out.1 == (position matches Some(at) && at.transaction.0 == second.tx_id.0 && system_from.0 == second.system_time.0),
        out.0 && out.1 ==> first.tx_id.0 == second.tx_id.0 && first.system_time.0 == second.system_time.0,
{
    let by_first = EventPosition::written_in(position, system_from, first);
    let by_second = EventPosition::written_in(position, system_from, second);
    (by_first, by_second)
}

/// An origin gives back the ordinal and the tail that it was made from.
pub fn an_origin_reads_back(commit: [u8; 16], ordinal: u64, source: u64) -> (out: (u64, u64))
    ensures out == (ordinal, source),
{
    let bytes = origin_bytes::encode(commit, ordinal, source);
    let read_ordinal = origin_bytes::ordinal(bytes);
    let read_source = origin_bytes::source(bytes);
    proof {
        let (n, s) = (big_endian::bytes(ordinal), big_endian::bytes(source));
        let (from_ordinal, from_source) = (bytes@.skip(16), bytes@.skip(24));
        assert(from_ordinal[0] == n[0] && from_ordinal[1] == n[1] && from_ordinal[2] == n[2] && from_ordinal[3] == n[3]
            && from_ordinal[4] == n[4] && from_ordinal[5] == n[5] && from_ordinal[6] == n[6] && from_ordinal[7] == n[7]);
        assert(from_source[0] == s[0] && from_source[1] == s[1] && from_source[2] == s[2] && from_source[3] == s[3]
            && from_source[4] == s[4] && from_source[5] == s[5] && from_source[6] == s[6] && from_source[7] == s[7]);
        big_endian::value_bytes(ordinal);
        big_endian::value_bytes(source);
    }
    (read_ordinal, read_source)
}

/// The interval from a time through a later one holds both, unless the later one is the unbounded end.
pub fn an_inclusive_end_is_held(first: Timestamp, last: Timestamp) -> (out: Result<Interval, ()>)
    requires first.0 <= last.0 < i64::MAX,
    ensures out matches Ok(range) && range.holds(first.0 as int) && range.holds(last.0 as int)
        && range.ends().0 == first.0 && range.ends().1 == last.0 + 1,
{
    let refuse = || -> (out: ()) { () };
    Interval::ordered(first, last.following_or_last(), refuse)
}

}
