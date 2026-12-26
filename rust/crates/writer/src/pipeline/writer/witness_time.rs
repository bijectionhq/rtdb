#![allow(unexpected_cfgs)]

//! When a write may take its commit time from the append's own witness.
//!
//! A batched write that commits without a prepared clock witness takes the interval `[lower, ceiling]` the seat can
//! still witness at append: `lower` is the latest safe witness already held, `ceiling` the latest time the append can be
//! stamped. The write may use it only where every time in it is admissible ([`WitnessTime::of`]): the whole interval
//! lies before the request's `before` bound, and a keyed retry's whole interval lies before its retry horizon above a
//! real witness, where its key must still be admitted at `lower` (`KeyedAtLower`). Otherwise the write waits for a
//! prepared witness. The law is `witness_interval_admissible`: an admitted interval never reaches either bound. Verus
//! area `retained_watch_ack` checks `of` against [`witness_time`]; link area `cut_action` proves it equal to Lean
//! `RTDB.Writer.AppendWitness.time`.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a write may take the append's witness interval as its commit time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: cut_action
pub(super) enum WitnessTime {
    /// Some time in the interval is inadmissible: the write needs a prepared witness.
    Refused,
    /// Every time in the interval is admissible.
    Open,
    /// Every time in the interval is admissible once the retry key is admitted at `lower`.
    KeyedAtLower,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: cut_action = RTDB.Writer.AppendWitness.mayProbe
pub(super) open spec fn may_probe_spec(
    ordinary: bool, publication: bool, fence: bool, raw_start: bool, raw_end: bool, effective_start: bool,
) -> bool {
    ordinary && !publication && !fence && !raw_start && !raw_end && !effective_start
}

// lean-link: cut_action = RTDB.Writer.AppendWitness.receiptAbsent
pub(super) open spec fn receipt_absent_spec<T, E>(lookup: Result<Option<T>, E>) -> bool {
    match lookup {
        Err(_) => false,
        Ok(Some(_)) => false,
        Ok(None) => true,
    }
}

/// The decision for an interval that ends before the request's `before` bound, under its retry `horizon`.
// lean-link: cut_action
pub(super) open spec fn witness_horizon(horizon: Option<i64>, lower: i64, ceiling: i64) -> WitnessTime {
    match horizon {
        None => WitnessTime::Open,
        Some(h) => if i64::MIN < lower && ceiling < h { WitnessTime::KeyedAtLower } else { WitnessTime::Refused },
    }
}

/// The decision for the interval `[lower, ceiling]` under the request's `before` bound and retry `horizon`.
// lean-link: cut_action = RTDB.Writer.AppendWitness.time
pub(super) open spec fn witness_time(before: Option<i64>, horizon: Option<i64>, lower: i64, ceiling: i64) -> WitnessTime {
    match before {
        Some(b) => if b <= ceiling { WitnessTime::Refused } else { witness_horizon(horizon, lower, ceiling) },
        None => witness_horizon(horizon, lower, ceiling),
    }
}

/// An admitted interval lies wholly before the request's `before` bound and, for a keyed retry, before its horizon and
/// above the unwitnessed minimum.
pub(super) proof fn witness_interval_admissible(before: Option<i64>, horizon: Option<i64>, lower: i64, ceiling: i64)
    ensures
        !(witness_time(before, horizon, lower, ceiling) is Refused) ==> match before {
            Some(b) => ceiling < b,
            None => true,
        },
        witness_time(before, horizon, lower, ceiling) is KeyedAtLower <==> (
            horizon is Some && i64::MIN < lower && ceiling < horizon->0
                && match before { Some(b) => ceiling < b, None => true }
        ),
        witness_time(before, horizon, lower, ceiling) is Open <==> (
            horizon is None && match before { Some(b) => ceiling < b, None => true }
        ),
{
}

} // verus!

/// The effective upper bound is checked against the actual witness interval by `WitnessTime::of`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == may_probe_spec(ordinary, publication, fence, raw_start, raw_end, effective_start),
))]
pub(super) fn may_probe(
    ordinary: bool, publication: bool, fence: bool, raw_start: bool, raw_end: bool, effective_start: bool,
) -> bool {
    ordinary && !(publication || fence || raw_start || raw_end || effective_start)
}

/// A durable read still owed cannot stand in for the absence of a retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == receipt_absent_spec(lookup)))]
pub(super) fn receipt_absent<T, E>(lookup: Result<Option<T>, E>) -> bool {
    match lookup {
        Ok(None) => true,
        Ok(Some(_)) | Err(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WitnessTime {
    /// The decision for the interval `[lower, ceiling]` ([`witness_time`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == witness_time(before, horizon, lower, ceiling),
    ))]
    pub(super) fn of(before: Option<i64>, horizon: Option<i64>, lower: i64, ceiling: i64) -> Self {
        let ends_before = match before {
            Some(b) => ceiling < b,
            None => true,
        };
        if !ends_before {
            return Self::Refused;
        }
        match horizon {
            None => Self::Open,
            Some(h) => {
                if i64::MIN < lower && ceiling < h { Self::KeyedAtLower } else { Self::Refused }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_open_time_needs_an_ordinary_order_and_a_complete_receipt_miss() {
        assert!(may_probe(true, false, false, false, false, false));
        assert!(!may_probe(false, false, false, false, false, false));
        assert!(!may_probe(true, true, false, false, false, false));
        assert!(!may_probe(true, false, true, false, false, false));
        assert!(!may_probe(true, false, false, true, false, false));
        assert!(!may_probe(true, false, false, false, true, false));
        assert!(!may_probe(true, false, false, false, false, true));
        assert!(receipt_absent::<u64, u8>(Ok(None)));
        assert!(!receipt_absent::<u64, u8>(Ok(Some(0))));
        assert!(!receipt_absent::<u64, u8>(Err(0)));
    }
}
