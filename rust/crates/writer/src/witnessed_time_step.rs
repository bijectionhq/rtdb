//! When a witness advances, travels with an entry, or survives replay.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(latest matches Some(bound) && bound >= sample)),
))]
pub(super) fn advances(latest: Option<i64>, sample: i64) -> bool { match latest { None => true, Some(bound) => sample > bound } }

/// No reading, an unassigned reading, or the position carrying it.
/// A carrier at either extreme only adds a possible check under the lock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    pending is None ==> out == 0,
    pending matches Some(None) ==> out == u64::MAX,
    pending matches Some(Some(at)) ==> out == at,
))]
pub(super) fn fold_hint(pending: Option<Option<u64>>) -> u64 {
    match pending { None => 0, Some(None) => u64::MAX, Some(Some(at)) => at }
}

/// Every unassigned reading and every carrier at this position needs the exact check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (hint == u64::MAX || hint == at),
))]
pub(super) fn may_carry(hint: u64, at: u64) -> bool { hint == u64::MAX || hint == at }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (carrier is None || carrier == Some(at)),
))]
pub(super) fn can_fold(carrier: Option<u64>, at: u64) -> bool { match carrier { None => true, Some(position) => position == at } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (carrier matches Some(at) && from <= at <= through),
))]
pub(super) fn committed(carrier: Option<u64>, from: u64, through: u64) -> bool { match carrier { None => false, Some(at) => from <= at && at <= through } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if carrier == Some(at) { None } else { carrier }),
))]
pub(super) fn after_reseal(carrier: Option<u64>, at: u64) -> Option<u64> { match carrier { Some(position) if position == at => None, _ => carrier } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match carrier { Some(at) => if at <= head { carrier } else { None }, None => None }),
))]
pub(super) fn after_withdrawal(carrier: Option<u64>, head: u64) -> Option<u64> { match carrier { Some(position) if position > head => None, _ => carrier } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match (replayed, head) {
        (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
        (None, _) => head,
        (_, None) => replayed,
    }),
))]
pub(super) fn recorded_floor(replayed: Option<i64>, head: Option<i64>) -> Option<i64> {
    match (replayed, head) {
        (Some(a), Some(b)) => if a < b { head } else { replayed },
        (None, _) => head,
        (_, None) => replayed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(recorded matches Some(bound) && pending <= bound)),
))]
pub(super) fn still_pending(recorded: Option<i64>, pending: i64) -> bool { match recorded { None => true, Some(bound) => bound < pending } }
