//! Pure Verus-verifiable membership renewal planning and transition step functions (Pass C4).
//!
//! Self-contained module with no async or store types.
//!
//! `verification/verus/membership_step` mounts this file; its contracts state `renew` of `RTDB.Cell.Membership`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `holdsRecord`: the readback is `own`, not `foreign`.
// lean-link: membership_step = RTDB.Cell.Membership.holdsRecord
pub open spec fn holds_record(same_node: bool, same_instance: bool, ended: bool) -> bool {
    same_node && same_instance && !ended
}

/// `Presence.observed`: the tag the next conditional write expects (`None` is an Absent-CAS).
pub open spec fn observed<T>(state: RenewState<T>) -> Option<T> {
    match state {
        RenewState::Active { tag, expires_at_millis: _ } => Some(tag),
        RenewState::Lapsed { since_millis: _, last_tag } => last_tag,
        _ => None,
    }
}

/// `b` is `a` or a clone of it, for an optional tag.
pub open spec fn cloned_tag<T: Clone>(a: Option<T>, b: Option<T>) -> bool {
    match a {
        None => b is None,
        Some(tag) => b is Some && cloned(tag, b->Some_0),
    }
}

/// `plan_renew`'s prior expiry: an advertisement's expiry, or a lapse's `since`.
pub open spec fn prior_of<T>(state: RenewState<T>) -> Option<i64> {
    match state {
        RenewState::Active { tag: _, expires_at_millis } => Some(expires_at_millis),
        RenewState::Lapsed { since_millis, last_tag: _ } => Some(since_millis),
        _ => None,
    }
}

/// `plan_renew`: a displaced agent plans no write; any other expects its observed tag.
pub open spec fn plans<T: Clone>(state: RenewState<T>, plan: Option<(Option<T>, Option<i64>)>) -> bool {
    match plan {
        None => state is Displaced,
        Some((expected, prior)) => !(state is Displaced) && cloned_tag(observed(state), expected)
            && prior == prior_of(state),
    }
}

/// `ownSince`: the `since` of a lapse on an adopted own record that has already expired.
pub open spec fn own_since<T>(current: RenewState<T>, expires_at: i64) -> i64 {
    match current {
        RenewState::Lapsed { since_millis, last_tag: _ } => since_millis,
        _ => expires_at,
    }
}

/// `rejoinSince`, with `plan_renew`'s prior expiry: the `since` of a lapse on an absent record.
pub open spec fn rejoin_since<T>(current: RenewState<T>, now: i64, prior_expiry: Option<i64>) -> i64 {
    match current {
        RenewState::Lapsed { since_millis, last_tag: _ } => since_millis,
        _ => match prior_expiry {
            Some(expiry) => expiry,
            None => now,
        },
    }
}

/// `afterFailure`, with `plan_renew`'s prior expiry: a lapsed agent keeps its lapse, an advertisement past its
/// expiry lapses at that expiry with its observed tag, and anything else is kept.
pub open spec fn after_failure<T: Clone>(
    current: RenewState<T>,
    now: i64,
    prior_expiry: Option<i64>,
    next: RenewState<T>,
) -> bool {
    match current {
        RenewState::Lapsed { since_millis, last_tag } => match next {
            RenewState::Lapsed { since_millis: kept_since, last_tag: kept_tag } =>
                kept_since == since_millis && cloned_tag(last_tag, kept_tag),
            _ => false,
        },
        _ => if prior_expiry is Some && now >= prior_expiry->Some_0 {
            match next {
                RenewState::Lapsed { since_millis, last_tag } =>
                    since_millis == prior_expiry->Some_0 && cloned_tag(observed(current), last_tag),
                _ => false,
            }
        } else {
            match current {
                RenewState::Active { tag, expires_at_millis } => match next {
                    RenewState::Active { tag: kept_tag, expires_at_millis: kept_expiry } =>
                        cloned(tag, kept_tag) && cloned(expires_at_millis, kept_expiry),
                    _ => false,
                },
                RenewState::Starting => next is Starting,
                _ => next is Displaced,
            }
        },
    }
}

/// `renew`: a displaced agent stays displaced; otherwise `answered` on the classified write outcome.
pub open spec fn renews<T: Clone>(
    current: RenewState<T>,
    now: i64,
    prior_expiry: Option<i64>,
    outcome: RenewWriteOutcome<T>,
    next: RenewState<T>,
) -> bool {
    if current is Displaced {
        next is Displaced
    } else {
        match outcome {
            RenewWriteOutcome::Applied { tag, expires_at_millis } =>
                next == (RenewState::Active { tag, expires_at_millis }),
            RenewWriteOutcome::ConflictOwnPresent { tag, expires_at_millis } =>
                if now >= expires_at_millis {
                    next == (RenewState::Lapsed {
                        since_millis: own_since(current, expires_at_millis),
                        last_tag: Some(tag),
                    })
                } else {
                    next == (RenewState::Active { tag, expires_at_millis })
                },
            RenewWriteOutcome::ConflictForeignPresent => next is Displaced,
            RenewWriteOutcome::ConflictAbsent =>
                next == (RenewState::<T>::Lapsed { since_millis: rejoin_since(current, now, prior_expiry), last_tag: None }),
            RenewWriteOutcome::TransportError => after_failure(current, now, prior_expiry, next),
        }
    }
}

}

/// Store-free mirror of `PresenceState` for Verus-verifiable pure transition steps (Pass C4).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenewState<T> {
    Starting,
    Active { tag: T, expires_at_millis: i64 },
    Lapsed { since_millis: i64, last_tag: Option<T> },
    Displaced,
}

/// Disambiguated outcome of one conditional member write attempt (no async, no store types).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenewWriteOutcome<T> {
    /// Conditional write applied, yielding the new observed tag and expiry.
    Applied { tag: T, expires_at_millis: i64 },
    /// Conflict readback observed a PRESENT record belonging to this same node and process
    /// instance (e.g. a prior renewal's CAS applied while its reply was lost) -> adopt its tag
    /// without displacing.
    ConflictOwnPresent { tag: T, expires_at_millis: i64 },
    /// Conflict readback observed a PRESENT foreign record -> terminal displacement.
    ConflictForeignPresent,
    /// Conflict readback observed an ABSENT record (our expired record was deleted) -> lapsed,
    /// clearing `last_tag` so the next attempt rejoins via Absent-CAS without draining.
    ConflictAbsent,
    /// Transient transport/store failure during write or readback -> never displaces.
    TransportError,
}

/// Whether a record read under this process's own member key is its own standing: written by this node, by this process
/// instance, and not settled as ended by an operator. Any other record that is present displaces the process.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == holds_record(same_node, same_instance, ended),
))]
pub fn owns_record(same_node: bool, same_instance: bool, ended: bool) -> bool {
    same_node && same_instance && !ended
}

/// Pure planning step for `MembershipAgent::renew_once` (no async, no store types; Pass C4).
///
/// Returns `None` when already terminally [`RenewState::Displaced`]; otherwise returns the
/// expected conditional tag (`None` for Absent-CAS) and any prior advertisement expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures plans(*state, out),
))]
pub fn plan_renew<T: Clone>(state: &RenewState<T>) -> Option<(Option<T>, Option<i64>)> {
    match state {
        RenewState::Displaced => None,
        RenewState::Starting => Some((None, None)),
        RenewState::Active { tag, expires_at_millis } => {
            Some((Some(tag.clone()), Some(*expires_at_millis)))
        }
        RenewState::Lapsed { last_tag, since_millis } => Some((last_tag.clone(), Some(*since_millis))),
    }
}

/// Pure transition step for `MembershipAgent::renew_once` (no async, no store types; Pass C4).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures renews(*current, now_millis, prior_expiry, outcome, out),
))]
pub fn renew_step<T: Clone>(
    current: &RenewState<T>,
    now_millis: i64,
    prior_expiry: Option<i64>,
    outcome: RenewWriteOutcome<T>,
) -> RenewState<T> {
    if matches!(current, RenewState::Displaced) {
        return RenewState::Displaced;
    }
    match outcome {
        RenewWriteOutcome::Applied { tag, expires_at_millis } => {
            RenewState::Active { tag, expires_at_millis }
        }
        RenewWriteOutcome::ConflictOwnPresent { tag, expires_at_millis } => {
            if now_millis >= expires_at_millis {
                let since_millis = match current {
                    RenewState::Lapsed { since_millis, .. } => *since_millis,
                    _ => expires_at_millis,
                };
                RenewState::Lapsed { since_millis, last_tag: Some(tag) }
            } else {
                RenewState::Active { tag, expires_at_millis }
            }
        }
        RenewWriteOutcome::ConflictForeignPresent => RenewState::Displaced,
        RenewWriteOutcome::ConflictAbsent => {
            let since_millis = match current {
                RenewState::Lapsed { since_millis, .. } => *since_millis,
                _ => prior_expiry.unwrap_or(now_millis),
            };
            RenewState::Lapsed { since_millis, last_tag: None }
        }
        RenewWriteOutcome::TransportError => match current {
            RenewState::Lapsed { since_millis, last_tag } => {
                RenewState::Lapsed { since_millis: *since_millis, last_tag: last_tag.clone() }
            }
            _ if matches!(prior_expiry, Some(e) if now_millis >= e) => {
                let last_tag = match current {
                    RenewState::Active { tag, .. } => Some(tag.clone()),
                    _ => None,
                };
                RenewState::Lapsed { since_millis: prior_expiry.unwrap_or(now_millis), last_tag }
            }
            other => other.clone(),
        },
    }
}

/// What the registers answered when a process that advertises itself asked for the media of its pool.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaAnswer {
    /// The pool is bound to the media that the process opened.
    Confirmed,
    /// The pool has other media, or the process may not ask. Asking again changes neither.
    Refused,
    /// No answer.
    Unknown,
}

/// What a process does after it asked whether it may enter its pool.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryStep {
    Enter,
    /// Ask again after a heartbeat.
    Wait,
    /// Withdraw the advertisement and end with an error.
    End,
}

/// Whether a process may enter its pool. `now_millis` is read after the answer came, and `advertised_until` is the expiry
/// of its advertisement, if it has one. An operator who moves the media lists the advertised processes after he took the
/// binding away, so only a confirmation that came while the advertisement still held proves that he saw this process.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Enter == (answer is Confirmed && advertised_until is Some && now_millis < advertised_until->Some_0),
        out is End == (!(out is Enter) && (answer is Refused || waited_millis >= limit_millis)),
))]
pub fn entry_step(
    answer: MediaAnswer, advertised_until: Option<i64>, now_millis: i64, waited_millis: u64, limit_millis: u64,
) -> EntryStep {
    let held = match advertised_until {
        Some(until) => now_millis < until,
        None => false,
    };
    match answer {
        MediaAnswer::Confirmed if held => EntryStep::Enter,
        MediaAnswer::Refused => EntryStep::End,
        _ => if waited_millis >= limit_millis { EntryStep::End } else { EntryStep::Wait },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match state {
        RenewState::Active { tag, .. } => (Some(tag), None),
        RenewState::Lapsed { last_tag, .. } => (None, last_tag),
        RenewState::Starting | RenewState::Displaced => (None, None),
    }),
))]
pub(crate) fn withdraw_sources<T>(state: RenewState<T>) -> (Option<T>, Option<T>) {
    match state {
        RenewState::Active { tag, .. } => (Some(tag), None),
        RenewState::Lapsed { last_tag, .. } => (None, last_tag),
        RenewState::Starting | RenewState::Displaced => (None, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_process_enters_on_a_confirmation_while_its_advertisement_holds_and_waits_only_so_long() {
        use EntryStep::{End, Enter, Wait};
        use MediaAnswer::{Confirmed, Refused, Unknown};
        for (answer, until, waited, step) in [
            (Confirmed, Some(11), 0, Enter), (Confirmed, Some(11), 9, Enter),
            (Confirmed, Some(10), 0, Wait), (Confirmed, None, 0, Wait), (Confirmed, Some(10), 5, End),
            (Refused, Some(11), 0, End), (Refused, None, 0, End),
            (Unknown, Some(11), 4, Wait), (Unknown, Some(11), 5, End),
        ] {
            assert_eq!(entry_step(answer, until, 10, waited, 5), step, "{answer:?} {until:?} {waited}");
        }
    }

    #[test]
    fn pure_renew_step_distinguishes_own_absent_and_foreign_conflicts() {
        let active = RenewState::Active { tag: "t1", expires_at_millis: 100 };
        assert_eq!(plan_renew(&active), Some((Some("t1"), Some(100))));
        assert_eq!(plan_renew(&RenewState::<&str>::Displaced), None);

        let lapsed = renew_step(&active, 120, Some(100), RenewWriteOutcome::ConflictAbsent);
        assert_eq!(lapsed, RenewState::Lapsed { since_millis: 100, last_tag: None });
        assert_eq!(plan_renew(&lapsed), Some((None, Some(100))));

        assert_eq!(
            renew_step(&active, 120, Some(100), RenewWriteOutcome::ConflictForeignPresent),
            RenewState::Displaced,
        );
        assert_eq!(
            renew_step(&lapsed, 125, Some(100), RenewWriteOutcome::ConflictForeignPresent),
            RenewState::Displaced,
        );

        assert_eq!(
            renew_step(&active, 50, Some(100), RenewWriteOutcome::TransportError),
            active,
        );
        assert_eq!(
            renew_step(&active, 100, Some(100), RenewWriteOutcome::TransportError),
            RenewState::Lapsed { since_millis: 100, last_tag: Some("t1") },
        );

        assert_eq!(
            renew_step(&active, 50, Some(100), RenewWriteOutcome::ConflictOwnPresent { tag: "t2", expires_at_millis: 150 }),
            RenewState::Active { tag: "t2", expires_at_millis: 150 },
        );
        assert_eq!(
            renew_step(&active, 200, Some(100), RenewWriteOutcome::ConflictOwnPresent { tag: "t2", expires_at_millis: 150 }),
            RenewState::Lapsed { since_millis: 150, last_tag: Some("t2") },
        );
    }
}
