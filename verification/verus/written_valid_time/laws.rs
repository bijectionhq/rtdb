// The interval of a row write (`rtdb_tx::valid_time::written`).
use crate::{time::Interval, timestamp::Timestamp, written::*};
use vstd::prelude::*;

verus! {

/// A write that is taken holds over some time, whatever it names.
proof fn a_written_row_holds_somewhere(valid: Option<ValidTime>, time: Timestamp)
    ensures holds_over(valid, time) matches Written::Over(from, to) ==> from.0 < to.0,
{
}

/// A write without a valid time holds from its commit on, and is refused only at the last timestamp.
proof fn a_write_without_a_valid_time_holds_from_its_commit(time: Timestamp)
    ensures
        time.0 < i64::MAX ==> holds_over(None, time) == Written::Over(time, Timestamp(i64::MAX)),
        time.0 == i64::MAX ==> holds_over(None, time) == Written::Empty,
{
}

/// The commit time does not move an interval that was named by instants.
proof fn a_literal_does_not_follow_the_commit(interval: Interval, first: Timestamp, second: Timestamp)
    ensures
        holds_over(Some(ValidTime::Literal(interval)), first) == holds_over(Some(ValidTime::Literal(interval)), second),
        !(holds_over(Some(ValidTime::Literal(interval)), first) is OutOfRange),
{
}

/// The test used to admit labelled writes excludes every commit-dependent interval.
pub fn literal_admission_fixes_the_write(valid: ValidTime, first: Timestamp, second: Timestamp) {
    if valid.is_literal() {
        let a = written(Some(valid), first);
        let b = written(Some(valid), second);
        proof {
            if let ValidTime::Literal(interval) = valid {
                a_literal_does_not_follow_the_commit(interval, first, second);
            }
        }
        assert(a == b && !(a is OutOfRange));
    }
}

}
