//! What holds an image of an erased database, and when a review of one has to act.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A root whose owed erases are counted. `None` where the member published none.
pub open spec fn owes(root: Option<usize>) -> bool {
    root matches Some(count) && count > 0
}
}

/// Whether an erase owes no resolution: it names no unit, or it resolves another erase itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (units == 0 || resolves),
))]
// lean-link: erase_review = RTDB.Erase.Review.NoResolution
pub(super) fn owes_no_resolution(units: usize, resolves: bool) -> bool {
    units == 0 || resolves
}

/// A folded lineage mask can advance the image version beyond the catalog cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= cut,
        decided is None ==> out == cut,
        decided is Some ==> out >= decided->Some_0,
        out > cut ==> decided == Some(out),
))]
pub(super) fn version_through(cut: u64, decided: Option<u64>) -> u64 {
    match decided {
        Some(at) => if at > cut { at } else { cut },
        None => cut,
    }
}

/// Whether the frames and the images that an erase covers are both gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (frames && images),
))]
pub(super) fn state_destroyed(frames: bool, images: bool) -> bool {
    frames && images
}

/// Whether a review can hold a member's images only for objects that collection takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!retired && covered && audited && leases_over),
))]
pub(super) fn asks_collection(retired: bool, covered: bool, audited: bool, leases_over: bool) -> bool {
    !retired && covered && audited && leases_over
}

/// Whether one of the erases that wait for collection is late, once one more waits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (late || waiting == Some(true)),
))]
pub(super) fn late_so_far(waiting: Option<bool>, late: bool) -> bool {
    match waiting { Some(before) => late || before, None => late }
}

/// Whether a member that owes an erase is due for a wake. `None` where only its newest root can tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        waits ==> out == Some(false),
        !waits && (destroyed || (pressing && covered)) ==> out == Some(true),
        !waits && !destroyed && !(pressing && covered) ==> out is None,
))]
pub(super) fn wake_due(waits: bool, pressing: bool, covered: bool, destroyed: bool) -> Option<bool> {
    if waits {
        Some(false)
    } else if destroyed || (pressing && covered) {
        Some(true)
    } else {
        None
    }
}

/// How far a database stands from an image: 0 for the image's own, then its ancestors from the nearest. One that the image
/// does not name is the farthest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ancestor matches Some(index) ==> index < u64::MAX,
    ensures
        out == 0 <==> own,
        !own && ancestor is None ==> out == u64::MAX,
        !own && ancestor is Some ==> out == ancestor->Some_0 + 1,
))]
pub(super) fn lineage_distance(own: bool, ancestor: Option<u64>) -> u64 {
    if own {
        return 0;
    }
    match ancestor { Some(index) => index + 1, None => u64::MAX }
}

/// Whether nothing bounds what a member stored: it names no root and no birth, and nothing says that it ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (roots == 0 && !born && !ended && !disposed),
))]
pub(super) fn unpublished(roots: usize, born: bool, ended: bool, disposed: bool) -> bool {
    roots == 0 && !born && !ended && !disposed
}

/// Whether a root still owes the resolution of an erase that it was born under.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owes(root),
))]
pub(super) fn root_owes(root: Option<usize>) -> bool {
    match root { Some(count) => count > 0, None => false }
}

/// Whether a member still has to publish a root that owes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (root is None || owes(root)),
))]
pub(super) fn awaits_root(root: Option<usize>) -> bool {
    match root { Some(count) => count > 0, None => true }
}

/// Whether the next kept root takes the place of the one that orders the learned models. One of the member's own stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held_own != Some(true)),
))]
pub(super) fn replaces_model_root(held_own: Option<bool>) -> bool {
    match held_own { Some(own) => !own, None => true }
}

/// Whether a stored page is in no record of the member.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (claimed || superseded),
))]
pub(super) fn unregistered(claimed: bool, superseded: bool) -> bool {
    !claimed && !superseded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (members <= most),
))]
pub(super) fn closure_exceeds(members: usize, most: usize) -> bool {
    members > most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match newest { None => true, Some(same) => own && same }),
))]
pub(super) fn current_turn(own: bool, newest: Option<bool>) -> bool {
    match newest {
        None => true,
        Some(same) => same && own,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Retirement {
    Empty,
    Superseded,
    Review,
    Held,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> count == 0,
        out is Superseded <==> (count > 0 && follows),
        out is Review <==> (count > 0 && !follows && ended),
        out is Held <==> (count > 0 && !follows && !ended),
))]
pub(super) fn retirement(count: usize, follows: bool, ended: bool) -> Retirement {
    if count == 0 { Retirement::Empty }
    else if follows { Retirement::Superseded }
    else if ended { Retirement::Review }
    else { Retirement::Held }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Resolution {
    Named,
    Missing,
    CheckShared,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Named <==> last is Some,
        out is Missing <==> (last is None && unnamed),
        out is CheckShared <==> (last is None && !unnamed),
))]
pub(super) fn resolution_source(last: Option<u64>, unnamed: bool) -> Resolution {
    match last {
        Some(_) => Resolution::Named,
        None if unnamed => Resolution::Missing,
        None => Resolution::CheckShared,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_ended_member_still_requires_retired_key_review() {
    assert_eq!(retirement(1, false, true), Retirement::Review);
    assert_eq!(retirement(1, false, false), Retirement::Held);
    assert_eq!(retirement(1, true, true), Retirement::Superseded);
    assert_eq!(retirement(0, false, false), Retirement::Empty);
    assert!(current_turn(false, None));
    assert!(!current_turn(false, Some(true)));
    assert_eq!(resolution_source(None, true), Resolution::Missing);
    assert_eq!(resolution_source(None, false), Resolution::CheckShared);
    assert_eq!(resolution_source(Some(1), true), Resolution::Named);
}
