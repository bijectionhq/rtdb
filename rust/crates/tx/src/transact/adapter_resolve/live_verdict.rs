//! The verdict on a live witness, from the evidence of every owner at one cut.
//!
//! `verification/verus/live_verdict` mounts this file and proves [`judged`] equal to `verdict`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the owners observed of one witness since its cut.
#[derive(Clone, Copy)]
pub(crate) struct Observed {
    /// The earliest definition, erase or restore that makes the witness stale. An owner may see one past the judged cut.
    pub(crate) conflict: Option<u64>,
    /// The first commit, router change or epoch change that the footprint rechecks.
    pub(crate) change: Option<u64>,
    /// Whether the clock alone moved a window total by now.
    pub(crate) lapsed: bool,
    /// When the first row that the witness read expires.
    pub(crate) expiry: Option<i64>,
    /// When the clock moves a window total next.
    pub(crate) due: Option<i64>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Verdict {
    /// The commit that invalidated the witness, or the judged cut where only the clock did.
    Invalidated(u64),
    /// The time to judge the witness again, if one is known.
    Stable(Option<i64>),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn sooner(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x <= y { x } else { y }),
        (Some(x), None) => Some(x),
        (None, other) => other,
    }
}

/// `out` is the earliest known position of `changes`, or `through` where none is known or lies below it.
pub(crate) open spec fn earliest_cause(changes: Seq<Option<u64>>, through: u64, out: u64) -> bool {
    &&& out <= through
    &&& forall|i: int| 0 <= i < changes.len() && (#[trigger] changes[i]) is Some ==> out <= changes[i]->0
    &&& out == through || changes.contains(Some(out))
}

/// A conflict invalidates at the earlier of its own commit and the first change, then a change alone does, then the clock.
pub(crate) open spec fn verdict(seen: Observed, now: i64, through: u64) -> Verdict {
    if let Some(at) = seen.conflict {
        let at = if at <= through { at } else { through };
        Verdict::Invalidated(if let Some(first) = seen.change { if first < at { first } else { at } } else { at })
    } else if let Some(at) = seen.change {
        Verdict::Invalidated(at)
    } else if seen.lapsed || (seen.expiry matches Some(at) && at <= now) {
        Verdict::Invalidated(through)
    } else {
        Verdict::Stable(sooner(seen.expiry, seen.due))
    }
}

} // verus!

/// The commit that a conflict names: the earliest of the `changes` that caused it. A change that records no position is passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures earliest_cause(changes@, through, out)))]
pub(crate) fn cause(changes: &[Option<u64>], through: u64) -> u64 {
    let mut first = through;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= changes.len(), earliest_cause(changes@.take(i as int), through, first),
        decreases changes.len() - i,
    ))]
    while i < changes.len() {
        let change = changes[i];
        let next = match change {
            Some(at) if at < first => at,
            _ => first,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            let (seen, more) = (changes@.take(i as int), changes@.take(i + 1));
            assert(more =~= seen.push(changes@[i as int]));
            assert(more[i as int] == changes@[i as int]);
            assert forall|j: int| 0 <= j < more.len() && (#[trigger] more[j]) is Some implies next <= more[j]->0 by {
                if j < i { assert(seen[j] == more[j]); }
            }
            if next != through && next == first {
                let j = choose|j: int| 0 <= j < seen.len() && seen[j] == Some(first);
                assert(more[j] == Some(first));
            }
        }
        first = next;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(changes@.take(i as int) =~= changes@); }
    first
}

/// The verdict at the cut `through`, whose time is `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(seen, now, through)))]
pub(crate) fn judged(seen: Observed, now: i64, through: u64) -> Verdict {
    if let Some(at) = seen.conflict {
        let at = if at <= through { at } else { through };
        return Verdict::Invalidated(match seen.change {
            Some(first) if first < at => first,
            _ => at,
        });
    }
    if let Some(at) = seen.change { return Verdict::Invalidated(at); }
    let expired = match seen.expiry {
        Some(at) => at <= now,
        None => false,
    };
    if seen.lapsed || expired { return Verdict::Invalidated(through); }
    Verdict::Stable(match (seen.expiry, seen.due) {
        (Some(expiry), Some(due)) => Some(if expiry <= due { expiry } else { due }),
        (Some(expiry), None) => Some(expiry),
        (None, due) => due,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_conflict_names_the_commit_that_caused_it_and_not_the_judged_head() {
        assert_eq!(cause(&[Some(12), Some(9), None, Some(14)], 15), 9);
        assert_eq!(cause(&[None], 15), 15);
        assert_eq!(cause(&[Some(17)], 15), 15);
    }
}
