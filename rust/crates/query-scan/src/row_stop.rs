//! Which versions a point read of a row still needs once it knows one version at which it stops. The Verus area `row_stop`
//! mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a version stands among the versions of its row: its system time, then its transaction and ordinal.
pub type Stand = (i64, (u128, u64));

#[cfg(verus_keep_ghost)]
verus! {

/// `left` is newer than `right`. Of two versions with one system time the one of the later transaction is newer.
pub open spec fn newer(left: Stand, right: Stand) -> bool {
    left.0 > right.0 || left.0 == right.0 && (left.1.0 > right.1.0 || left.1.0 == right.1.0 && left.1.1 > right.1.1)
}

}

/// Whether the answer of a row may depend on `version`: the cut shows it, and it is no older than the one that stops the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> shown && (stop matches Some(stop) ==> !newer(stop, version)),
))]
pub fn counts(shown: bool, version: Stand, stop: Option<Stand>) -> bool {
    if !shown { return false; }
    let Some(stop) = stop else { return true };
    if version.0 != stop.0 { return version.0 > stop.0; }
    if version.1.0 != stop.1.0 { return version.1.0 > stop.1.0; }
    version.1.1 >= stop.1.1
}

#[test]
fn a_version_that_the_cut_hides_never_counts() {
    assert!(counts(true, (100, (1, 0)), None));
    assert!(!counts(false, (100, (2, 0)), None));
    assert!(!counts(false, (100, (2, 0)), Some((100, (1, 0)))));
    assert!(counts(true, (100, (2, 0)), Some((100, (1, 0)))));
    assert!(!counts(true, (100, (1, 0)), Some((100, (1, 1)))));
}
