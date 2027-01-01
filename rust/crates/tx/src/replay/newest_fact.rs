//! One witness of a frame, folded into the newest fact that a replay keeps and into the bound that the head folds.
//!
//! Both take each witness here and only here, in a replay as in the promotion of a writer's own group. So no kept fact is
//! later than the bound of the head. `verification/verus/replayed_witness` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// `held` raised to `low`.
    pub open spec fn raised(held: Option<int>, low: int) -> int {
        match held {
            Some(held) => if held >= low { held } else { low },
            None => low,
        }
    }

    /// The bound of a head in microseconds.
    pub open spec fn bound_of(bound: Option<Timestamp>) -> Option<int> {
        match bound { Some(bound) => Some(bound.0 as int), None => None }
    }

    /// The lower bound of each fact.
    pub type LowerBound<F> = spec_fn(F) -> int;

    /// The lower bound of a fact.
    pub closed spec fn low_of<F>(held: Option<F>, at: LowerBound<F>) -> Option<int> {
        match held { Some(held) => Some(at(held)), None => None }
    }

    /// The kept fact is no later than the bound of the head.
    pub open spec fn covered(fact: Option<int>, bound: Option<int>) -> bool {
        fact matches Some(fact) ==> (bound matches Some(bound) && fact <= bound)
    }

    /// `later` answers for `held` and `next` a fact whose lower bound is the later of the two.
    pub open spec fn joins<F, Later: FnOnce(F, F) -> F>(later: Later, held: F, next: F, at: LowerBound<F>) -> bool {
        &&& call_requires(later, (held, next))
        &&& forall|out: F| #[trigger] call_ensures(later, (held, next), out) ==> at(out) == raised(Some(at(held)), at(next))
    }

    /// `at` gives `fact` the lower bound `low` and `later` joins any held fact with `fact` under `at`.
    pub open spec fn bounds<F, Later: FnOnce(F, F) -> F>(
        later: Later, newest: Option<F>, fact: F, low: i64, at: LowerBound<F>,
    ) -> bool {
        &&& at(fact) == low
        &&& newest matches Some(held) ==> joins(later, held, fact, at)
    }
}

/// Folds `fact`, whose lower bound is `low`, into `newest`, and answers the bound of a head that held `bound` before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        *old(newest) matches Some(held) ==> call_requires(later, (held, fact)),
    ensures
        out.0 == raised(bound_of(bound), low as int),
        forall|at: LowerBound<F>| #[trigger] bounds(later, *old(newest), fact, low, at) ==> {
            &&& low_of(*final(newest), at) == Some(raised(low_of(*old(newest), at), low as int))
            &&& covered(low_of(*old(newest), at), bound_of(bound))
                ==> covered(low_of(*final(newest), at), Some(out.0 as int))
        },
))]
pub(super) fn fold<F: Copy, Later: FnOnce(F, F) -> F>(
    newest: &mut Option<F>, bound: Option<Timestamp>, fact: F, low: i64, later: Later,
) -> Timestamp {
    *newest = Some(match *newest {
        Some(held) => later(held, fact),
        None => fact,
    });
    match bound {
        Some(held) if held.0 >= low => held,
        _ => Timestamp(low),
    }
}
