//! Pure Verus-verifiable receipt admission and finish-race step functions (Pass C3).
//!
//! Self-contained module with no async or store types: generic over the recorded outcome `O`,
//! with request-fingerprint equality passed as a `bool`.
//!
//! `verification/verus/receipt_step` mounts this file; its contracts state `admitStep` and `finishStep` of
//! `RTDB.Cell.ReceiptRace`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `checks`' expiry refusal: the key was issued at or below the confirmed watermark.
pub open spec fn receipt_expired(issued_at: int, watermark: int) -> bool {
    issued_at <= watermark
}

/// `checks`' skew refusal: the key was issued past `now` plus the skew ceiling.
pub open spec fn receipt_skewed(issued_at: int, now: int, max_skew: int) -> bool {
    now + max_skew < issued_at
}

/// `admitStep`: expiry, then skew, then the receipt the admission began on.
pub open spec fn admits<O: Clone>(
    issued_at: i64,
    now: i64,
    max_skew: i64,
    watermark: i64,
    existing: Option<&ExistingReceipt<O>>,
    step: ReceiptAdmissionStep<O>,
) -> bool {
    if receipt_expired(issued_at as int, watermark as int) {
        step is Expired
    } else if receipt_skewed(issued_at as int, now as int, max_skew as int) {
        step is FutureSkew
    } else {
        match existing {
            None => step is Dispatch,
            Some(held) => if !held.fingerprint_matches {
                step is Conflict
            } else {
                match held.outcome {
                    Some(outcome) => match step {
                        ReceiptAdmissionStep::Replay(replayed) => cloned(outcome, replayed),
                        _ => false,
                    },
                    None => step is Dispatch,
                }
            },
        }
    }
}

/// `finishStep`: an applied finish records its own outcome; a lost one answers from the receipt it reads back.
pub open spec fn finishes<O: Clone>(
    dispatched: O,
    applied: bool,
    recorded: Option<&ExistingReceipt<O>>,
    step: FinishReceiptStep<O>,
) -> bool {
    if applied {
        step == FinishReceiptStep::Recorded(dispatched)
    } else {
        match recorded {
            None => step is Unavailable,
            Some(held) => if !held.fingerprint_matches {
                step is Conflict
            } else {
                match held.outcome {
                    Some(winner) => match step {
                        FinishReceiptStep::ReplayWinner(answered) => cloned(winner, answered),
                        _ => false,
                    },
                    None => step is Unavailable,
                }
            },
        }
    }
}

}

/// Pure view of an existing receipt record for [`admit_receipt_step`] and [`finish_receipt_step`].
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub struct ExistingReceipt<O> {
    pub fingerprint_matches: bool,
    pub outcome: Option<O>,
}

/// Pure decision of receipt admission given the confirmed pool watermark, skew ceiling,
/// and any existing receipt view (Pass C3).
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub enum ReceiptAdmissionStep<O> {
    /// Key `issued_at_millis` is at or below the pool's `expired_through` watermark.
    Expired,
    /// Key `issued_at_millis` exceeds `now_millis + max_future_skew_millis`.
    FutureSkew,
    /// An existing receipt carries a different request fingerprint.
    Conflict,
    /// An existing receipt already holds a recorded outcome — replay without dispatching.
    Replay(O),
    /// Proceed to dispatch the lifecycle act.
    Dispatch,
}

/// Pure step function for C3 receipt admission (Verus-verifiable, no async, no store types).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures admits(issued_at_millis, now_millis, max_future_skew_millis, watermark_millis, existing, out),
))]
pub fn admit_receipt_step<O: Clone>(
    issued_at_millis: i64,
    now_millis: i64,
    max_future_skew_millis: i64,
    watermark_millis: i64,
    existing: Option<&ExistingReceipt<O>>,
) -> ReceiptAdmissionStep<O> {
    if issued_at_millis <= watermark_millis {
        return ReceiptAdmissionStep::Expired;
    }
    if issued_at_millis as i128 > now_millis as i128 + max_future_skew_millis as i128 {
        return ReceiptAdmissionStep::FutureSkew;
    }
    if let Some(record) = existing {
        if !record.fingerprint_matches {
            return ReceiptAdmissionStep::Conflict;
        }
        if let Some(outcome) = &record.outcome {
            return ReceiptAdmissionStep::Replay(outcome.clone());
        }
    }
    ReceiptAdmissionStep::Dispatch
}

/// Pure decision after attempting `finish_receipt` CAS (Pass C3).
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub enum FinishReceiptStep<O> {
    /// Our CAS won; our dispatched outcome is now the recorded receipt outcome.
    Recorded(O),
    /// Another concurrent caller won `finish_receipt`; answer from the recorded receipt.
    ReplayWinner(O),
    /// The receipt now holds a different request fingerprint.
    Conflict,
    /// Receipt was missing or remained unfinished after contention.
    Unavailable,
}

/// Pure step function resolving the `finish_receipt` race (Verus-verifiable, no async, no store types).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures finishes(dispatched, applied, recorded, out),
))]
pub fn finish_receipt_step<O: Clone>(
    dispatched: O,
    applied: bool,
    recorded: Option<&ExistingReceipt<O>>,
) -> FinishReceiptStep<O> {
    if applied {
        return FinishReceiptStep::Recorded(dispatched);
    }
    match recorded {
        Some(existing) if !existing.fingerprint_matches => FinishReceiptStep::Conflict,
        Some(existing) => match &existing.outcome {
            Some(winner) => FinishReceiptStep::ReplayWinner(winner.clone()),
            None => FinishReceiptStep::Unavailable,
        },
        None => FinishReceiptStep::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admit_and_finish_steps_enforce_watermark_skew_fingerprint_replay_and_race_winner() {
        let pending = ExistingReceipt::<u64> { fingerprint_matches: true, outcome: None };
        let finished = ExistingReceipt { fingerprint_matches: true, outcome: Some(5) };
        let other = ExistingReceipt::<u64> { fingerprint_matches: false, outcome: None };

        assert_eq!(admit_receipt_step::<u64>(100, 200, 10, 100, None), ReceiptAdmissionStep::Expired);
        assert_eq!(admit_receipt_step::<u64>(250, 200, 10, 50, None), ReceiptAdmissionStep::FutureSkew);
        assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&other)), ReceiptAdmissionStep::Conflict);
        assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&finished)), ReceiptAdmissionStep::Replay(5));
        assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&pending)), ReceiptAdmissionStep::Dispatch);
        assert_eq!(admit_receipt_step::<u64>(100, 200, 10, 50, None), ReceiptAdmissionStep::Dispatch);

        assert_eq!(finish_receipt_step(5, true, Some(&finished)), FinishReceiptStep::Recorded(5));
        assert_eq!(finish_receipt_step(6, false, Some(&finished)), FinishReceiptStep::ReplayWinner(5));
        assert_eq!(finish_receipt_step(7, false, Some(&other)), FinishReceiptStep::Conflict);
        assert_eq!(finish_receipt_step(7, false, Some(&pending)), FinishReceiptStep::Unavailable);
        assert_eq!(finish_receipt_step(7, false, None), FinishReceiptStep::Unavailable);
    }

    #[test]
    fn admit_receipt_step_i64_min_is_always_expired_and_skew_bounds_handle_extremes() {
        // `issued_at_millis == i64::MIN` is at or below every i64 watermark, so it is always Expired.
        assert_eq!(admit_receipt_step::<u64>(i64::MIN, i64::MIN, -1, i64::MIN, None), ReceiptAdmissionStep::Expired);
        assert_eq!(admit_receipt_step::<u64>(i64::MIN, 0, 10, i64::MIN, None), ReceiptAdmissionStep::Expired);
        assert_eq!(admit_receipt_step::<u64>(i64::MIN, i64::MAX, i64::MAX, i64::MIN, None), ReceiptAdmissionStep::Expired);

        // Positive sum overflow above i64::MAX never spuriously rejects i64::MAX.
        assert_eq!(admit_receipt_step::<u64>(i64::MAX, i64::MAX, 100, 0, None), ReceiptAdmissionStep::Dispatch);
        // Negative sum below i64::MIN rejects any issued_at above watermark.
        assert_eq!(admit_receipt_step::<u64>(i64::MIN + 1, i64::MIN, -1, i64::MIN, None), ReceiptAdmissionStep::FutureSkew);
    }
}
