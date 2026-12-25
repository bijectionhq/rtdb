//! When a person is told that another pool keeps refusing.
//!
//! Times are milliseconds since the node started. The Verus area `refusal_told` proves the step.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long a pool may refuse the same database, without one success between, before a person is told, and how long until
/// they are told again while it lasts.
pub(super) const TOLD_EVERY: u64 = 3_600_000;
/// A refusal older than this belongs to an earlier trouble. A due that fails is tried again well within it.
pub(super) const FORGOTTEN_AFTER: u64 = 24 * 3_600_000;

/// One pool's unbroken refusals of one database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Refused {
    pub since: u64,
    pub last: u64,
    pub told: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a refusal at `now` belongs to the trouble that stands.
pub(super) open spec fn goes_on(standing: Option<Refused>, now: u64) -> bool {
    standing is Some && now - standing->Some_0.last < FORGOTTEN_AFTER
}

/// How long nobody was told of the trouble that stands.
pub(super) open spec fn untold_for(standing: Refused, now: u64) -> int {
    now - (match standing.told { Some(told) => told, None => standing.since })
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if now > from { now - from } else { 0 }))]
fn passed(from: u64, now: u64) -> u64 { if now > from { now - from } else { 0 } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Refused {
    /// Whether this trouble still stands at `now`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == goes_on(Some(self), now)))]
    pub(super) fn stands(self, now: u64) -> bool { passed(self.last, now) < FORGOTTEN_AFTER }

    /// The refusals with one more at `now`, and whether a person is told now.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.0.last == now,
            goes_on(standing, now) ==> out.0.since == standing->Some_0.since,
            !goes_on(standing, now) ==> out.0.since == now,
            out.1 <==> goes_on(standing, now) && untold_for(standing->Some_0, now) >= TOLD_EVERY,
            out.1 ==> out.0.told == Some(now),
            !out.1 ==> out.0.told == if goes_on(standing, now) { standing->Some_0.told } else { None },
    ))]
    pub(super) fn again(standing: Option<Self>, now: u64) -> (Self, bool) {
        let standing = match standing {
            Some(standing) => if standing.stands(now) { standing } else { Self { since: now, last: now, told: None } },
            None => Self { since: now, last: now, told: None },
        };
        let from = match standing.told { Some(told) => told, None => standing.since };
        let tells = passed(from, now) >= TOLD_EVERY;
        (Self { since: standing.since, last: now, told: if tells { Some(now) } else { standing.told } }, tells)
    }
}
