//! The part of valid time that a write reads and stores: how far down its interval can start, how long its row lives inside
//! that interval, and when a lifetime ends. `verification/verus/row_span` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

use super::written::{ValidTime, ValidTimeBound};
#[cfg(verus_keep_ghost)]
use super::written::{fits, micros, named};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: row_span = RTDB.Transaction.RowLifetime.expiry
pub open spec fn expires_at_spec(time: i64, micros: u64) -> Option<i64> {
    let finish = time as int + micros as int;
    if micros > 0 && micros as int <= i64::MAX as int && finish <= i64::MAX as int {
        Some(finish as i64)
    } else {
        None
    }
}

// lean-link: row_span = RTDB.Transaction.RowLifetime.splitAt
pub open spec fn lives_until_spec(lo: i64, hi: i64, expires: Option<i64>) -> i64 {
    match expires {
        Some(expiry) => if expiry <= lo { lo } else if expiry < hi { expiry } else { hi },
        None => hi,
    }
}

}

/// The least instant at which a write that commits at `cut` or later can start. A decision that read its row from there on has
/// read all that the write meets, whenever it commits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|time: Timestamp| cut.0 <= time.0 && fits(micros(named(valid).0, time)) ==> out.0 <= #[trigger] micros(named(valid).0, time),
        out.0 == micros(named(valid).0, cut) || out == cut || out.0 == i64::MIN,
))]
pub fn least_start(valid: Option<ValidTime>, cut: Timestamp) -> Timestamp {
    let from = match valid {
        None => return cut,
        Some(ValidTime::Literal(interval)) => return interval.lower(),
        Some(ValidTime::Relative { from, to: _ }) => from,
    };
    match from {
        ValidTimeBound::Instant(at) => at,
        ValidTimeBound::TransactionMicros(offset) => {
            if offset < 0 {
                match cut.0.checked_add(offset) { Some(from) => Timestamp(from), None => Timestamp(i64::MIN) }
            } else { cut }
        }
    }
}

/// Where the row of a put over `[from, to)` stops being live, by the time it expires at. The put is stored up to there, and a
/// deletion from there on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= to,
    ensures
        out == lives_until_spec(from, to, expires),
        from <= out && out <= to,
        expires is None ==> out == to,
        expires matches Some(end) ==> forall|at: i64| from <= at && at < to ==> (#[trigger] is_before(at, out) <==> is_before(at, end)),
))]
pub fn lives_until(from: i64, to: i64, expires: Option<i64>) -> i64 {
    match expires {
        None => to,
        Some(end) => {
            if end <= from { return from; }
            if end < to { end } else { to }
        }
    }
}

/// When a row that is put at `time` with a lifetime of `micros` expires. `None` for no lifetime, and for one that would end after
/// the last timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == expires_at_spec(time, micros),
        out matches Some(end) ==> time < end && end == time + micros,
        out is None ==> micros == 0 || micros > i64::MAX || time + micros > i64::MAX,
))]
pub fn expires_at(time: i64, micros: u64) -> Option<i64> {
    if micros == 0 || micros > i64::MAX as u64 { return None; }
    time.checked_add_unsigned(micros)
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn is_before(at: i64, end: i64) -> bool { at < end }

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_later_commit_starts_no_write_below_what_was_read() {
        let relative = |offset| Some(ValidTime::Relative {
            from: ValidTimeBound::TransactionMicros(offset), to: ValidTimeBound::Instant(Timestamp::MAX),
        });
        assert_eq!(least_start(None, Timestamp(7)), Timestamp(7));
        assert_eq!((least_start(relative(-5), Timestamp(7)), least_start(relative(5), Timestamp(7))), (Timestamp(2), Timestamp(7)));
        assert_eq!(least_start(relative(i64::MIN), Timestamp(-7)), Timestamp::MIN);
    }

    #[test]
    fn a_row_lives_inside_its_interval_and_expires_at_its_end() {
        assert_eq!(lives_until(3, 9, None), 9);
        assert_eq!([2, 3, 5, 9, 12].map(|end| lives_until(3, 9, Some(end))), [3, 3, 5, 9, 9]);
        assert_eq!((expires_at(5, 0), expires_at(5, 2)), (None, Some(7)));
        assert_eq!((expires_at(5, i64::MAX as u64), expires_at(-5, i64::MAX as u64 + 1)), (None, None));
        assert_eq!(expires_at(i64::MIN, i64::MAX as u64), Some(-1));
        assert_eq!(expires_at(i64::MAX - 1, 1), Some(i64::MAX));
        assert_eq!(expires_at(i64::MAX - 1, 2), None);
        assert_eq!(lives_until(5, 5, Some(4)), 5);
    }
}
