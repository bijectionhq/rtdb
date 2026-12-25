//! When a database that pages of deadlines name as not judged becomes an incident. Verus area `unjudged_lasting`.
//!
//! A database that moves or restarts is named for a moment. One that is named again and again for a long time has a deadline that
//! nobody can tell, and an operator has to look at it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long a database may be named before an operator is told.
const LASTING_SECONDS: u64 = 600;
/// How far two namings may lie apart and still be of one trouble. A reader that asks at a steady pace asks more often.
const APART_SECONDS: u64 = 600;

/// Since when pages name a database without a longer pause, when the last one did, and whether an operator was told.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Named {
    pub(super) since: u64,
    pub(super) last: u64,
    pub(super) told: bool,
}

/// What stands of a database that a page names at `now`, and whether an operator is told by this page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0.last == now,
        out.0.since <= now,
        out.1 ==> out.0.told && out.0.since + 600 <= now && before is Some && !before->0.told && before->0.last + 600 >= now,
        before matches Some(named) && named.last + 600 >= now && named.since + 600 <= now ==> out.0.told && out.1 == !named.told,
))]
pub(super) fn named_again(before: Option<Named>, now: u64) -> (Named, bool) {
    let begins = Named { since: now, last: now, told: false };
    let named = match before {
        Some(named) => named,
        None => return (begins, false),
    };
    if named.since > now { return (begins, false); }
    if is_over(named, now) { return (begins, false); }
    let lasts = now - named.since >= LASTING_SECONDS;
    (Named { since: named.since, last: now, told: named.told || lasts }, lasts && !named.told)
}

/// Whether the trouble of a database that no page named since `named` is over at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named.last + 600 < now))]
pub(super) fn is_over(named: Named, now: u64) -> bool { now > named.last && now - named.last > APART_SECONDS }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_lasting_trouble_is_told_once() {
        let (first, told) = named_again(None, 100);
        assert_eq!((first, told), (Named { since: 100, last: 100, told: false }, false));
        let (second, told) = named_again(Some(first), 400);
        assert_eq!((second, told), (Named { since: 100, last: 400, told: false }, false));
        let (third, told) = named_again(Some(second), 700);
        assert_eq!((third, told), (Named { since: 100, last: 700, told: true }, true));
        assert_eq!(named_again(Some(third), 1300), (Named { since: 100, last: 1300, told: true }, false));
        assert_eq!(named_again(Some(third), 1301), (Named { since: 1301, last: 1301, told: false }, false), "a pause ends the trouble");
        assert!(!is_over(third, 1300) && is_over(third, 1301));
    }
}
