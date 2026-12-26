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

// lean-link: receipt_step = RTDB.Cell.ReceiptRace.attachRecovery
pub open spec fn attach_recovery_spec(
    held: Option<(bool, bool)>, claim: Option<Option<(bool, bool)>>,
) -> (bool, bool) {
    let stale = held == Some((false, false));
    let own = claim == Some(Some((true, true)));
    (stale && (claim is None || own), (held is None || stale) && own)
}

// lean-link: receipt_step = RTDB.Cell.ReceiptRace.attachAbandoned
pub open spec fn attach_abandoned_spec<E>(discard_selected: bool, disposition: Result<Option<bool>, E>) -> bool {
    discard_selected && disposition == Ok(Some(true))
}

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

/// What a caller outside the audience of a database learns of its own order: its receipt answers it, a key past the
/// watermark may have had one, and otherwise the order was never admitted.
pub open spec fn outsider_learns(held: bool, issued_at: i64, watermark: i64, step: OutsiderStep) -> bool {
    if held {
        step is Replay
    } else if receipt_expired(issued_at as int, watermark as int) {
        step is Expired
    } else {
        step is NeverAdmitted
    }
}

/// Whether a refused order has left nothing behind under its key: this attempt wrote the first receipt of the key, it was
/// refused `for_certain`, that receipt is still `unfinished`, this attempt is `alone` under it, and no other pool can hold one.
pub open spec fn left_nothing(first: bool, for_certain: bool, unfinished: bool, alone: bool, only_here: bool) -> bool {
    first && for_certain && unfinished && alone && only_here
}

/// Whether no fork stands under a key, where nothing else tells of one. An order that began and has no outcome counts as under
/// way until its key has expired and its reservation is over.
pub open spec fn no_fork_stands(receipt: ForkReceipt, issued_at: i64, watermark: i64, now: i64) -> bool {
    match receipt {
        ForkReceipt::Absent => true,
        ForkReceipt::Forked => false,
        ForkReceipt::Unfinished { expires_at } => receipt_expired(issued_at as int, watermark as int)
            && match expires_at { None => true, Some(at) => at < now },
    }
}

/// What is known of an order of which its object shows nothing. That alone is no proof that it did nothing, so only the receipts
/// can rule it out.
pub open spec fn unseen(begun: bool, only_here: bool, issued_at: i64, watermark: i64, step: UnseenOrder) -> bool {
    if receipt_expired(issued_at as int, watermark as int) {
        step is Expired
    } else if begun || !only_here {
        step is Unsettled
    } else {
        step is NeverAdmitted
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ExistingReceipt<O> {
    pub fingerprint_matches: bool,
    pub outcome: Option<O>,
}

/// Pure decision of receipt admission given the confirmed pool watermark, skew ceiling,
/// and any existing receipt view (Pass C3).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What the receipts tell of an order whose caller is outside the audience of its database, also since disposal deleted
/// the birth record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OutsiderStep {
    /// The caller's own admitted order. Its receipt answers it.
    Replay,
    /// The key is at or below the watermark, so its receipt may have been deleted. Nothing tells whether the order acted.
    Expired,
    /// No receipt was found for a key whose receipt would still be kept. The order did nothing under this key.
    NeverAdmitted,
}

/// `held`: the key's receipt holds this order. `watermark_millis` was read after the receipt, because a receipt is deleted
/// only once the watermark has passed its key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures outsider_learns(held, issued_at_millis, watermark_millis, out),
))]
pub fn outsider_step(held: bool, issued_at_millis: i64, watermark_millis: i64) -> OutsiderStep {
    if held {
        return OutsiderStep::Replay;
    }
    if issued_at_millis <= watermark_millis {
        return OutsiderStep::Expired;
    }
    OutsiderStep::NeverAdmitted
}

/// Where the route of the database of an order leads, as far as it was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReceiptRoute {
    /// The order names its pool itself, and no database.
    Pool,
    /// The route could not be read.
    Unread,
    /// No route stands. `bears`: the order bears the database, so it had none before.
    Unrouted { bears: bool },
    /// The route that the database was born with. It never moved.
    First,
    Moved,
}

/// Whether no other pool can hold a receipt of the order. A receipt stays in the pool that wrote it when its database moves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> route is Pool || route is First || route == (ReceiptRoute::Unrouted { bears: true }),
))]
pub fn keeps_every_receipt(route: ReceiptRoute) -> bool {
    match route {
        ReceiptRoute::Pool | ReceiptRoute::First => true,
        ReceiptRoute::Unrouted { bears } => bears,
        ReceiptRoute::Unread | ReceiptRoute::Moved => false,
    }
}

/// What stands under the receipt key of an attach before it begins.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttachReceipt {
    None,
    /// A receipt that has its outcome, or one of this very request.
    Settles,
    /// An unfinished receipt of another request for the same fork.
    Another,
}

/// Whose claim stands on the fork.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttachClaim {
    None,
    Own,
    Another,
}

/// What an attach does with the receipt that it finds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FreedReceipt {
    /// The receipt says nothing any more, and it goes.
    pub delete: bool,
    /// The claim of this request stands without its receipt, so the attach goes on, whatever this attempt says.
    pub goes_on: bool,
}

/// The receipt reports completion and fingerprint equality.
/// A recorded disposition without a binding still blocks reclamation.
/// A binding belongs to this request only when its reservation owner and requested name both match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out.delete, out.goes_on) == attach_recovery_spec(held, claim),
))]
pub(crate) fn attach_recovery(held: Option<(bool, bool)>, claim: Option<Option<(bool, bool)>>) -> FreedReceipt {
    let receipt = match held {
        None => AttachReceipt::None,
        Some((finished, same)) if finished || same => AttachReceipt::Settles,
        Some(_) => AttachReceipt::Another,
    };
    let standing = match claim {
        None => AttachClaim::None,
        Some(Some((true, true))) => AttachClaim::Own,
        Some(_) => AttachClaim::Another,
    };
    freed_receipt(receipt, standing)
}

/// Missing or unreadable evidence cannot turn a refusal into a final answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == attach_abandoned_spec(discard_selected, disposition),
))]
pub(crate) fn attach_abandoned<E>(discard_selected: bool, disposition: Result<Option<bool>, E>) -> bool {
    discard_selected && matches!(disposition, Ok(Some(true)))
}

/// The claim alone decides what the fork publishes. So the receipt of another request says nothing once its claim is gone, and
/// it stays while that claim stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.delete <==> held is Another && !(claim is Another),
    out.goes_on <==> !(held is Settles) && claim is Own,
))]
pub fn freed_receipt(held: AttachReceipt, claim: AttachClaim) -> FreedReceipt {
    let own = matches!(claim, AttachClaim::Own);
    match held {
        AttachReceipt::Settles => FreedReceipt { delete: false, goes_on: false },
        AttachReceipt::None => FreedReceipt { delete: false, goes_on: own },
        AttachReceipt::Another => FreedReceipt { delete: !matches!(claim, AttachClaim::Another), goes_on: own },
    }
}

/// Whether nothing that was ever ordered under the key of a refused order took effect. `first`: this attempt wrote the first
/// receipt of the key. `for_certain`: its refusal leaves nothing open. `unfinished`: the receipt still has no outcome.
/// `alone`: no other attempt had gone on under that receipt when it was read after the refusal. `only_here`: no other pool can
/// hold a receipt of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left_nothing(first, for_certain, unfinished, alone, only_here),
))]
pub fn nothing_recorded(first: bool, for_certain: bool, unfinished: bool, alone: bool, only_here: bool) -> bool {
    first && for_certain && unfinished && alone && only_here
}

/// Evidence to consult after reading a prepared child and then its retry receipt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: receipt_step
pub(crate) enum ForkReplay {
    Conflict,
    CheckPreparation,
    CheckReservation,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: receipt_step = RTDB.Cell.ReceiptRace.forkReplay
pub(crate) open spec fn fork_replay_spec(born: bool, same: Option<bool>) -> ForkReplay {
    if same == Some(false) { ForkReplay::Conflict }
    else if born { ForkReplay::CheckPreparation }
    else { ForkReplay::CheckReservation }
}

// lean-link: receipt_step = RTDB.Cell.ReceiptRace.preparationMatches
pub open spec fn preparation_matches_spec(preparation: Option<bool>) -> bool {
    preparation == Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == fork_replay_spec(born, same),
))]
pub(crate) fn fork_replay_step(born: bool, same: Option<bool>) -> ForkReplay {
    match same {
        Some(false) => ForkReplay::Conflict,
        Some(true) | None => if born { ForkReplay::CheckPreparation } else { ForkReplay::CheckReservation },
    }
}

/// A child record without preparation evidence belongs to a different birth order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == preparation_matches_spec(preparation),
))]
pub(crate) fn preparation_matches(preparation: Option<bool>) -> bool {
    matches!(preparation, Some(true))
}

/// What the receipt of a fork key says of the fork.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkReceipt {
    /// No receipt, or one of another order that is finished.
    Absent,
    /// The key forked this child.
    Forked,
    /// An order began and recorded no outcome. `expires_at` is the end of its reservation, once that was chosen.
    Unfinished { expires_at: Option<i64> },
}

/// Whether no fork stands under the key, given that neither the records nor the lineage registers tell of one. The answer is not
/// that none can come: an attempt that was admitted before the expiry can still bear the child. No Attach takes such a child,
/// and the timer of its reservation, which is armed before its first write, ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == no_fork_stands(receipt, issued_at_millis, watermark_millis, now_millis),
))]
pub fn no_fork_step(receipt: ForkReceipt, issued_at_millis: i64, watermark_millis: i64, now_millis: i64) -> bool {
    match receipt {
        ForkReceipt::Absent => true,
        ForkReceipt::Forked => false,
        ForkReceipt::Unfinished { expires_at } => {
            let reserved = match expires_at {
                Some(at) => now_millis <= at,
                None => false,
            };
            issued_at_millis <= watermark_millis && !reserved
        }
    }
}

/// What a replay tells of an order of which its object shows nothing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnseenOrder {
    /// The receipt may have been deleted, so nothing tells any more what became of the order.
    Expired,
    /// The order began, or another pool can hold its receipt.
    Unsettled,
    /// The order did nothing under this key. It can still arrive.
    NeverAdmitted,
}

/// `begun`: the key's receipt holds this order without an outcome. `only_here`: no other pool can hold a receipt of the key.
/// `watermark_millis` was read after the receipt, because a receipt is deleted only once the watermark has passed its key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures unseen(begun, only_here, issued_at_millis, watermark_millis, out),
))]
pub fn unseen_order_step(begun: bool, only_here: bool, issued_at_millis: i64, watermark_millis: i64) -> UnseenOrder {
    if issued_at_millis <= watermark_millis {
        return UnseenOrder::Expired;
    }
    if begun || !only_here {
        return UnseenOrder::Unsettled;
    }
    UnseenOrder::NeverAdmitted
}

/// Pure decision after attempting `finish_receipt` CAS (Pass C3).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    fn only_a_matching_publication_continues_an_attach_without_its_own_receipt() {
        let own = Some(Some((true, true)));
        let stale = Some((false, false));
        let keep = FreedReceipt { delete: false, goes_on: false };
        assert_eq!(attach_recovery(stale, None), FreedReceipt { delete: true, goes_on: false });
        assert_eq!(attach_recovery(stale, own), FreedReceipt { delete: true, goes_on: true });
        assert_eq!(attach_recovery(None, own), FreedReceipt { delete: false, goes_on: true });
        for other in [Some(None), Some(Some((true, false))), Some(Some((false, true)))] {
            assert_eq!(attach_recovery(stale, other), keep);
            assert_eq!(attach_recovery(None, other), keep);
        }
        assert_eq!(attach_recovery(Some((true, false)), own), keep);
        assert_eq!(attach_recovery(Some((false, true)), own), keep);
    }

    #[test]
    fn a_discard_refusal_needs_a_disposition_that_rules_out_publication() {
        assert!(!attach_abandoned(false, Ok::<_, ()>(Some(true))));
        assert!(!attach_abandoned(true, Err(())));
        assert!(!attach_abandoned(true, Ok::<_, ()>(None)));
        assert!(!attach_abandoned(true, Ok::<_, ()>(Some(false))));
        assert!(attach_abandoned(true, Ok::<_, ()>(Some(true))));
    }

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
    fn a_prepared_fork_still_checks_the_order_after_its_retry_receipt_is_gone() {
        for born in [false, true] {
            assert_eq!(fork_replay_step(born, Some(false)), ForkReplay::Conflict);
        }
        for same in [Some(true), None] {
            assert_eq!(fork_replay_step(true, same), ForkReplay::CheckPreparation);
            assert_eq!(fork_replay_step(false, same), ForkReplay::CheckReservation);
        }
        assert!(!preparation_matches(None));
        assert!(!preparation_matches(Some(false)));
        assert!(preparation_matches(Some(true)));
    }

    #[test]
    fn a_fork_key_is_free_only_without_a_fork_or_once_its_unfinished_order_is_over() {
        let open = |expires_at| ForkReceipt::Unfinished { expires_at };
        for (receipt, issued_at, now, free) in [
            (ForkReceipt::Absent, 100, 200, true), (ForkReceipt::Forked, 100, 200, false), (ForkReceipt::Forked, 50, 200, false),
            (open(None), 100, 200, false), (open(Some(150)), 100, 200, false),
            (open(None), 50, 200, true), (open(Some(150)), 50, 200, true), (open(Some(200)), 50, 200, false), (open(Some(300)), 50, 200, false),
        ] {
            assert_eq!(no_fork_step(receipt, issued_at, 50, now), free, "{receipt:?} issued at {issued_at}");
        }
    }

    #[test]
    fn an_unseen_order_is_ruled_out_only_by_every_receipt_that_could_hold_it() {
        for (begun, only_here, issued_at, told) in [
            (false, true, 51, UnseenOrder::NeverAdmitted), (true, true, 51, UnseenOrder::Unsettled),
            (false, false, 51, UnseenOrder::Unsettled), (false, true, 50, UnseenOrder::Expired), (true, false, 50, UnseenOrder::Expired),
        ] {
            assert_eq!(unseen_order_step(begun, only_here, issued_at, 50), told);
        }
    }

    #[test]
    fn only_a_first_certain_refusal_with_an_open_receipt_no_other_attempt_and_no_other_pool_left_nothing() {
        for case in 0..32_u8 {
            let [first, for_certain, unfinished, alone, only_here] = [1, 2, 4, 8, 16].map(|bit| case & bit != 0);
            assert_eq!(nothing_recorded(first, for_certain, unfinished, alone, only_here), case == 31, "{case}");
        }
    }

    #[test]
    fn an_outsider_gets_its_receipt_or_learns_whether_one_can_have_existed() {
        assert_eq!(outsider_step(true, 100, 100), OutsiderStep::Replay);
        assert_eq!(outsider_step(false, 100, 100), OutsiderStep::Expired);
        assert_eq!(outsider_step(false, 101, 100), OutsiderStep::NeverAdmitted);
        assert_eq!(outsider_step(false, i64::MIN, i64::MIN), OutsiderStep::Expired);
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
