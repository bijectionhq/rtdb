//! How low a restorable floor must stay, and whether this database's own log can record it.
//!
//! History below the floor can go, so each hold keeps the floor at or below what it reads. A floor that the owner raised
//! stands above every hold. `verification/verus/retention_floor` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The lowest of `readable` and the first `n` holds.
pub open spec fn lowest(readable: u64, holds: Seq<u64>, n: int) -> u64
    decreases n,
{
    if n <= 0 {
        readable
    } else {
        let held = lowest(readable, holds, n - 1);
        if holds[n - 1] < held { holds[n - 1] } else { held }
    }
}

pub open spec fn kept(readable: u64, holds: Seq<u64>, raised: Option<u64>) -> u64 {
    let held = lowest(readable, holds, holds.len() as int);
    match raised {
        Some(raised) => if held < raised { raised } else { held },
        None => held,
    }
}

pub open spec fn own(position: u64, opening: u64, inherited: Option<u64>) -> bool {
    position > opening && match inherited {
        Some(birth) => position > birth,
        None => true,
    }
}

} // verus!

/// The floor for a history readable from `readable` on, under `holds` and the floor that was `raised`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(readable, holds@, raised)))]
pub fn kept_floor(readable: u64, holds: &[u64], raised: Option<u64>) -> u64 {
    let mut held = readable;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= holds.len(),
            held == lowest(readable, holds@, i as int),
        decreases holds.len() - i,
    ))]
    while i < holds.len() {
        if holds[i] < held { held = holds[i]; }
        i += 1;
    }
    match raised {
        Some(raised) => if held < raised { raised } else { held },
        None => held,
    }
}

/// Whether `position` lies past both births of the log: its `opening` version, and the last version that it inherited.
/// Only such a position has a frame of this log to record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == own(position, opening, inherited)))]
pub fn past_opening(position: u64, opening: u64, inherited: Option<u64>) -> bool {
    match inherited {
        Some(birth) => position > opening && position > birth,
        None => position > opening,
    }
}

#[test]
fn a_hold_lowers_the_floor_and_a_raise_stands_above_it() {
    assert_eq!(kept_floor(9, &[], None), 9);
    assert_eq!(kept_floor(9, &[7, 4, 12], None), 4);
    assert_eq!(kept_floor(9, &[7, 4], Some(6)), 6);
    assert_eq!(kept_floor(9, &[], Some(6)), 9);
    assert!(past_opening(3, 2, None) && !past_opening(3, 3, None) && !past_opening(3, 0, Some(3)));
}
