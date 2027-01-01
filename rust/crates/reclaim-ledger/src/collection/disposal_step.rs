//! What the disposal of a database may write down as its end: at which position the log ended, that its keys are gone, and
//! until when a lease on one of them can run. Verus area `disposal_step`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LateRoot {
    Retire,
    UnlistedBirth,
    Held,
}

/// Only the birth name is probed even when absent from the listing.
/// A failed close for any listed root leaves the birth record in place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Retire <==> closed,
    out is UnlistedBirth <==> (!closed && is_birth && !birth_listed),
    out is Held <==> (!closed && (!is_birth || birth_listed)),
))]
pub(super) fn late_root_step(closed: bool, is_birth: bool, birth_listed: bool) -> LateRoot {
    if closed { return LateRoot::Retire; }
    if is_birth && !birth_listed { LateRoot::UnlistedBirth } else { LateRoot::Held }
}

/// Only an empty listing after successful withdrawal lets the prepared receipt advance.
/// A withdrawal that must wait supplies no listing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> roots == Some(0usize),
    out is Some ==> out == Some(record),
))]
pub(super) fn settlement_step<R>(record: R, roots: Option<usize>) -> Option<R> {
    match roots {
        Some(0) => Some(record),
        Some(_) | None => None,
    }
}

/// After unlink and birth removal, only the named parent may forget a fenced child's tombstone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (ready && recorded == Some(parent)),
))]
pub(super) fn child_tombstone_step(ready: bool, recorded: Option<u128>, parent: u128) -> bool {
    match recorded {
        Some(owner) => ready && owner == parent,
        None => false,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case", deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum DisposalEnd {
    /// An admitted, checked drop at this final log position.
    Dropped { end: u64 },
    /// A checked fork ended at its inherited cut before sealing birth.
    UnsealedFork { end: u64 },
    /// A checked unborn fence precludes any local log.
    Unborn,
    /// Object collection after a checked loss does not certify its volatile tail.
    DeclaredLoss,
}

/// The keys of a log that ended at `end` are gone, and every lease on one ends by `until`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Completion {
    pub(super) end: u64,
    /// In microseconds.
    pub(super) until: i64,
}

/// What a write of the receipt does with the one that stands.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Receipt {
    /// Create the missing receipt or raise its deadline under the observed tag.
    Write(Completion),
    /// The receipt that stands says it already.
    Stands,
    /// It names another end of the same log.
    Conflict,
}

/// Two records of one database disagree about its ending.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Disagree;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: loss_record = RTDB.Reclaim.LossRecord.Ready
pub(super) open spec fn publishable_spec(bound: (u64, i64), fresh: (u64, i64)) -> bool {
    bound.0 == fresh.0 && bound.1 <= fresh.1
}

/// `held` is no earlier than `leases`, where there are any.
pub(super) open spec fn outlasts(held: Completion, leases: Option<i64>) -> bool {
    leases matches Some(last) ==> last <= held.until
}

/// The position that a receipt names for `ending`. An unborn database ended before its first one.
pub(super) open spec fn end_of(ending: DisposalEnd) -> u64 {
    match ending {
        DisposalEnd::Dropped { end } | DisposalEnd::UnsealedFork { end } => end,
        DisposalEnd::Unborn | DisposalEnd::DeclaredLoss => 0,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DisposalEnd {
    /// Only a stored loss can release the checked end of a lost log.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> self is DeclaredLoss,
            out matches Ok(end) ==> end == checked,
    ))]
    pub(super) fn loss_end(self, checked: u64) -> Result<u64, Disagree> {
        match self {
            Self::DeclaredLoss => Ok(checked),
            Self::Dropped { .. } | Self::UnsealedFork { .. } | Self::Unborn => Err(Disagree),
        }
    }

    /// The last position of a local log that was dropped. An unborn database has no log, and a loss does not say where its log ended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(at) ==> self == (DisposalEnd::Dropped { end: at }) || self == (DisposalEnd::UnsealedFork { end: at }),
            out is None <==> self is Unborn || self is DeclaredLoss,
    ))]
    pub(super) fn log_end(self) -> Option<u64> {
        match self {
            Self::Dropped { end } | Self::UnsealedFork { end } => Some(end),
            Self::Unborn | Self::DeclaredLoss => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self == other))]
    fn is(self, other: Self) -> bool {
        match (self, other) {
            (Self::Dropped { end: a }, Self::Dropped { end: b }) => a == b,
            (Self::UnsealedFork { end: a }, Self::UnsealedFork { end: b }) => a == b,
            (Self::Unborn, Self::Unborn) | (Self::DeclaredLoss, Self::DeclaredLoss) => true,
            _ => false,
        }
    }
}

/// The one ending that all records of a database name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(None) ==> endings@.len() == 0,
        out matches Ok(Some(one)) ==> endings@.len() > 0 && forall|i: int| 0 <= i < endings@.len() ==> #[trigger] endings@[i] == one,
        out is Err ==> exists|i: int| 0 < i < endings@.len() && #[trigger] endings@[i] != endings@[0],
))]
pub(super) fn agreed(endings: &[DisposalEnd]) -> Result<Option<DisposalEnd>, Disagree> {
    if endings.is_empty() { return Ok(None); }
    let one = endings[0];
    let mut i: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i <= endings@.len(), one == endings@[0],
            forall|k: int| 0 <= k < i ==> #[trigger] endings@[k] == one,
        decreases endings@.len() - i,
    ))]
    while i < endings.len() {
        if !endings[i].is(one) { return Err(Disagree); }
        i += 1;
    }
    Ok(Some(one))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Completion {
    /// The deadline, where the proof is one of the log that ended at `end`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Some(until) ==> self == (Completion { end, until }), out is None <==> self.end != end,
    ))]
    pub(super) fn at(self, end: u64) -> Option<i64> {
        if self.end == end { Some(self.until) } else { None }
    }

    /// The same end, once the key leases of the database are over too.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.end == self.end && self.until <= out.until && outlasts(out, leases),
            out.until == self.until || leases == Some(out.until),
    ))]
    pub(super) fn joined(self, leases: Option<i64>) -> Self {
        let until = match leases {
            Some(last) if last > self.until => last,
            _ => self.until,
        };
        Self { end: self.end, until }
    }

    /// An occupied permanent receipt is a successful replay only for the identical end and deadline.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> current == Some(self),
    ))]
    pub(super) fn settled_write_step(self, current: Option<Self>) -> Result<(), Disagree> {
        let Some(held) = current else { return Err(Disagree) };
        if held.end == self.end && held.until == self.until { Ok(()) } else { Err(Disagree) }
    }

    /// What becomes of the receipt `current` when this one is to be written. Its end never changes and its deadline never falls.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Conflict <==> (current matches Some(held) && held.end != self.end),
            out is Stands <==> (current matches Some(held) && held.end == self.end && self.until <= held.until),
            out matches Receipt::Write(next) ==> next == self &&
                (current matches Some(held) ==> held.end == self.end && held.until < next.until),
    ))]
    pub(super) fn ready_write_step(self, current: Option<Self>) -> Receipt {
        let Some(held) = current else { return Receipt::Write(self) };
        if held.end != self.end { return Receipt::Conflict; }
        if self.until <= held.until { Receipt::Stands } else { Receipt::Write(self) }
    }
}

/// The receipt that the disposal of a database may write, or none yet. `evidence` says that no key of its log is left, and
/// `unjournalled` that nothing of a log was ever given up. An attempt that never bore its database has no log; every other
/// ending waits for the proof of exactly its own end. A declared loss is completed from its checked end and never here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(made) ==> {
            &&& !(ending is DeclaredLoss)
            &&& made.end == end_of(ending)
            &&& (ending is Unborn && unjournalled) || (evidence matches Some(gone) && gone.end == made.end && gone.until <= made.until)
            &&& outlasts(made, leases)
        },
        out is Some <==> !(ending is DeclaredLoss)
            && ((ending is Unborn && unjournalled) || (evidence matches Some(gone) && gone.end == end_of(ending))),
        out matches Some(made) ==> {
            let base = match evidence {
                Some(gone) => (if (ending is Unborn) && unjournalled { i64::MIN } else { gone.until }),
                None => i64::MIN,
            };
            &&& base <= made.until
            &&& (made.until == base || leases == Some(made.until))
        },
))]
pub(super) fn completion(
    ending: DisposalEnd, unjournalled: bool, evidence: Option<Completion>, leases: Option<i64>,
) -> Option<Completion> {
    if let DisposalEnd::Unborn = ending {
        if unjournalled { return Some(Completion { end: 0, until: i64::MIN }.joined(leases)); }
    }
    let end = match ending {
        DisposalEnd::Dropped { end } | DisposalEnd::UnsealedFork { end } => end,
        DisposalEnd::Unborn => 0,
        DisposalEnd::DeclaredLoss => return None,
    };
    let Some(gone) = evidence else { return None };
    if gone.at(end).is_none() { return None; }
    Some(gone.joined(leases))
}

/// Reopening Ready after the lease seal may raise the deadline but cannot change the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == publishable_spec((bound.end, bound.until), (fresh.end, fresh.until)),
))]
pub(super) fn publishable(bound: Completion, fresh: Completion) -> bool {
    fresh.end == bound.end && fresh.until >= bound.until
}

/// A missing Ready is no evidence after the sweep.
/// Publish the fresh receipt itself so a raised deadline is never lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (fresh matches Some(record) && record.end == bound.end && record.until >= bound.until),
    out is Some ==> out == fresh,
))]
pub(super) fn publication_step(bound: Completion, fresh: Option<Completion>) -> Option<Completion> {
    let Some(record) = fresh else { return None };
    if publishable(bound, record) { Some(record) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Completion, child_tombstone_step, publication_step, settlement_step};

    #[test]
    fn a_permanent_receipt_cannot_be_raised_or_retargeted_on_replay() {
        let record = Completion { end: 9, until: 11 };
        assert!(record.settled_write_step(None).is_err());
        assert!(record.settled_write_step(Some(record)).is_ok());
        assert!(record.settled_write_step(Some(Completion { end: 8, ..record })).is_err());
        assert!(record.settled_write_step(Some(Completion { until: 10, ..record })).is_err());
        assert!(record.settled_write_step(Some(Completion { until: 12, ..record })).is_err());
    }

    #[test]
    fn only_a_fresh_empty_listing_releases_the_prepared_receipt() {
        let record = Completion { end: 9, until: 11 };
        assert_eq!(settlement_step(record, None), None);
        assert_eq!(settlement_step(record, Some(1)), None);
        assert_eq!(settlement_step(record, Some(0)), Some(record));
    }

    #[test]
    fn a_child_tombstone_needs_both_readiness_and_its_own_parent() {
        assert!(!child_tombstone_step(false, Some(7), 7));
        assert!(!child_tombstone_step(true, None, 7));
        assert!(!child_tombstone_step(true, Some(8), 7));
        assert!(child_tombstone_step(true, Some(7), 7));
    }

    #[test]
    fn the_post_sweep_read_must_keep_the_end_and_carry_the_latest_deadline() {
        let bound = Completion { end: 3, until: 5 };
        let raised = Completion { until: 7, ..bound };
        assert_eq!(publication_step(bound, None), None);
        assert_eq!(publication_step(bound, Some(raised)), Some(raised));
        assert_eq!(publication_step(raised, Some(bound)), None);
        assert_eq!(publication_step(bound, Some(Completion { end: 4, ..raised })), None);
    }
}

/// Carry the joined deadline across a lost comparison.
/// A successful final attempt wins over exhaustion.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left > 0,
    ensures
        done ==> out == Some(Ok(next)),
        out is None <==> (!done && left == 1),
        !done && left > 1 ==> out == Some(Err(((left - 1) as usize, next))),
))]
pub(super) fn lease_reply<T>(left: usize, done: bool, next: T) -> Option<Result<T, (usize, T)>> {
    if done { return Some(Ok(next)); }
    if left <= 1 { return None; }
    Some(Err((left - 1, next)))
}

#[cfg(test)]
#[test]
fn the_last_lease_comparison_can_still_succeed() {
    assert_eq!(lease_reply(2, false, 17), Some(Err((1, 17))));
    assert_eq!(lease_reply(1, false, 19), None);
    assert_eq!(lease_reply(1, true, 19), Some(Ok(19)));
}

/// Read the next disposal barrier only after observing the absence of its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> !present,
    out is Some ==> out == Some(next),
))]
pub(super) fn after_absence<T>(present: bool, next: T) -> Option<T> {
    if present { None } else { Some(next) }
}
