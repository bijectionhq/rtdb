//! When a database that pages of deadlines name as not judged becomes an incident. Verus area `unjudged_lasting`.
//!
//! A database that moves or restarts is named for a moment. One that is named again and again for a long time has a deadline that
//! nobody can tell, and an operator has to look at it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long a database may be named before an operator is told.
pub(super) const LASTING_SECONDS: u64 = 600;
/// How far two namings may lie apart and still be of one trouble. A reader that asks at a steady pace asks more often.
pub(super) const APART_SECONDS: u64 = 600;

/// How many databases this node follows at once.
const FOLLOWED: usize = 1024;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held as int + incoming as int > 1024),
))]
pub(super) fn prune_before_page(held: usize, incoming: usize) -> bool {
    held > FOLLOWED || incoming > FOLLOWED - held
}

/// At capacity every existing trouble still receives updates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (known || held < 1024),
))]
pub(super) fn follow_name(held: usize, known: bool) -> bool {
    known || held < FOLLOWED
}

/// Pruning and reporting use the same inclusive ten-minute window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (now <= last + 600),
))]
pub(super) fn recent(last: u64, now: u64) -> bool {
    now <= last || now - last <= APART_SECONDS
}

/// Since when pages name a database without a longer pause, when the last one did, and whether an operator was told.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
        before matches Some(named) ==> (named.last + 600 >= now && named.since + 600 <= now ==> out.0.told && out.1 == !named.told),
))]
pub(super) fn named_again(before: Option<Named>, now: u64) -> (Named, bool) {
    let begins = Named { since: now, last: now, told: false };
    let named = match before {
        Some(named) => named,
        None => return (begins, false),
    };
    if named.since > now { return (begins, false); }
    if !recent(named.last, now) { return (begins, false); }
    let lasts = now - named.since >= LASTING_SECONDS;
    (Named { since: named.since, last: now, told: named.told || lasts }, lasts && !named.told)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn pruning_keeps_boundary_names_and_a_full_table_still_updates_them() {
        assert!(!prune_before_page(1023, 1));
        assert!(prune_before_page(1024, 1));
        assert!(prune_before_page(1, usize::MAX));
        assert!(!follow_name(1024, false));
        assert!(follow_name(1024, true));
        assert!(follow_name(1023, false));
        assert!(recent(100, 700));
        assert!(!recent(100, 701));
        assert!(recent(u64::MAX, 0));
    }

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
    }
}
