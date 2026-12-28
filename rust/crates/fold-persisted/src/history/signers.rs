//! Which database signed a version of a line that more than one continued.
//!
//! A regional replacement goes on with the versions of its source under an id of its own. A record keeps the id of the database
//! whose log signed it, so a reader that takes the wrong one refuses a true record or trusts a false one.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A database that signed the line through a version. What lies above it is signed by the next one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Continuation {
    pub(super) database: [u8; 16],
    pub(super) through: Version,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each database signed further than the one before it.
pub(super) open spec fn in_turn(held: Seq<Continuation>) -> bool {
    forall|i: int, j: int| 0 <= i < j < held.len() ==> (#[trigger] held[i]).through.0 < (#[trigger] held[j]).through.0
}

/// The first `count` databases had stopped before `version`, and the next one had not.
pub(super) open spec fn passed_on(held: Seq<Continuation>, version: u64, count: int) -> bool {
    &&& 0 <= count <= held.len()
    &&& forall|i: int| 0 <= i < count ==> (#[trigger] held[i]).through.0 < version
    &&& count < held.len() ==> version <= held[count].through.0
}

}

/// The database whose log signed `version` of the line that `current` holds now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    exists|count: int| #[trigger] passed_on(held@, version.0, count)
        && out == if count < held@.len() { held@[count].database } else { current },
))]
pub(super) fn signer(held: &[Continuation], version: Version, current: [u8; 16]) -> [u8; 16] {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= held@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] held@[i]).through.0 < version.0,
        decreases held@.len() - at,
    ))]
    while at < held.len() {
        if version.0 <= held[at].through.0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(passed_on(held@, version.0, at as int)); }
            return held[at].database;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(passed_on(held@, version.0, at as int)); }
    current
}

/// Whether the database that ends at `cut` signed anything after those in `held`. One that did not leaves no turn of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held@.len() == 0 || held@.last().through.0 < cut.0,
    in_turn(held@) && out ==> forall|database: [u8; 16]| in_turn(#[trigger] held@.push(Continuation { database, through: cut })),
))]
pub(super) fn takes_turn(held: &[Continuation], cut: Version) -> bool {
    let count = held.len();
    let out = count == 0 || held[count - 1].through.0 < cut.0;
    #[cfg(verus_keep_ghost)]
    proof! {
        if in_turn(held@) && out {
            assert forall|database: [u8; 16]| in_turn(#[trigger] held@.push(Continuation { database, through: cut })) by {
                let next = held@.push(Continuation { database, through: cut });
                assert forall|i: int, j: int| 0 <= i < j < next.len()
                    implies (#[trigger] next[i]).through.0 < (#[trigger] next[j]).through.0 by {
                    assert(next[i] == held@[i]);
                    if j < held@.len() {
                        assert(next[j] == held@[j]);
                    } else if i < held@.len() - 1 {
                        assert(held@[i].through.0 < held@[held@.len() - 1].through.0);
                    }
                }
            }
        }
    }
    out
}

/// Whether the databases took turns, and each of them ended between the `floor` and the `cut` of the line.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> in_turn(held@)
        && forall|i: int| 0 <= i < held@.len() ==> floor.0 <= (#[trigger] held@[i]).through.0 <= cut.0,
))]
pub(super) fn turns_within(held: &[Continuation], floor: Version, cut: Version) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= held@.len(),
            forall|i: int, j: int| 0 <= i < j < at ==> (#[trigger] held@[i]).through.0 < (#[trigger] held@[j]).through.0,
            forall|i: int| 0 <= i < at ==> floor.0 <= (#[trigger] held@[i]).through.0 <= cut.0,
        decreases held@.len() - at,
    ))]
    while at < held.len() {
        let through = held[at].through.0;
        if through < floor.0 || cut.0 < through { return false; }
        if at > 0 && through <= held[at - 1].through.0 { return false; }
        at += 1;
    }
    true
}

/// Whether a stored record of `version` can lie on a line at `cut` that keeps nothing below `floor`. A merge can carry a routed
/// receipt later than the receiver's last transaction, but below the version of its placement. A record of `local` slots has no
/// route, so none comes that way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> floor.0 <= version.0,
    out && cut.0 < version.0 ==> version.0 < placement.0 && !local,
    floor.0 <= version.0 <= cut.0 ==> out,
    floor.0 <= version.0 && version.0 < placement.0 && !local ==> out,
))]
pub(super) fn on_line(version: Version, floor: Version, cut: Version, placement: Version, local: bool) -> bool {
    floor.0 <= version.0 && (version.0 <= cut.0 || (version.0 < placement.0 && !local))
}

/// Only a covered receipt on the retained line has an expected signer.
/// The first database that reached its version signs it, falling through to the current holder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (from is Some && from->Some_0 <= version.0 && floor.0 <= version.0
        && (version.0 <= (cut.0).0 || (!local && version.0 < placement.0))),
    out is Some ==> exists|count: int| #[trigger] passed_on(held@, version.0, count)
        && out->Some_0 == if count < held@.len() { held@[count].database } else { cut.1 },
))]
pub(super) fn expected_signer_step(
    held: &[Continuation], from: Option<u64>, version: Version, floor: Version,
    cut: (Version, [u8; 16]), placement: Version, local: bool,
) -> Option<[u8; 16]> {
    if !on_line(version, floor, cut.0, placement, local) || !super::signed_line::covers(from, version.0) {
        return None;
    }
    Some(signer(held, version, cut.1))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_receipt_needs_both_a_signed_version_and_a_place_on_the_line() {
        let held = [Continuation { database: [1; 16], through: Version(5) }];
        let expected = |from, at, local| expected_signer_step(
            &held, from, Version(at), Version(3), (Version(6), [2; 16]), Version(9), local,
        );
        assert_eq!(expected(None, 5, true), None);
        assert_eq!(expected(Some(4), 3, true), None);
        assert_eq!(expected(Some(1), 2, false), None);
        assert_eq!(expected(Some(5), 5, true), Some([1; 16]));
        assert_eq!(expected(Some(5), 6, true), Some([2; 16]));
        assert_eq!(expected(Some(5), 8, false), Some([2; 16]));
        assert_eq!(expected(Some(5), 8, true), None);
        assert_eq!(expected(Some(5), 9, false), None);
    }

    #[test]
    fn a_version_belongs_to_the_first_database_that_reached_it() {
        let held = [
            Continuation { database: [1; 16], through: Version(5) },
            Continuation { database: [2; 16], through: Version(9) },
        ];
        assert_eq!([1, 5, 6, 9, 10].map(|version| signer(&held, Version(version), [3; 16])[0]), [1, 1, 2, 2, 3]);
        assert!(takes_turn(&held, Version(10)) && !takes_turn(&held, Version(9)) && takes_turn(&[], Version(0)));
        assert!(turns_within(&held, Version(5), Version(9)));
        assert!(!turns_within(&held, Version(6), Version(9)) && !turns_within(&held, Version(5), Version(8)));
        assert!(!turns_within(&[held[1], held[0]], Version(5), Version(9)));
        assert!(!turns_within(&[held[0], held[0]], Version(5), Version(9)));
        assert!(on_line(Version(10), Version(5), Version(9), Version(11), false));
        assert_eq!(signer(&held, Version(10), [3; 16]), [3; 16]);
    }

    #[test]
    fn a_record_past_the_cut_came_by_a_route_and_below_its_placement() {
        let on = |version, local| on_line(Version(version), Version(3), Version(6), Version(9), local);
        assert!(!on(2, false) && on(3, true) && on(6, true) && on(8, false));
        assert!(!on(8, true) && !on(9, false));
    }
}
