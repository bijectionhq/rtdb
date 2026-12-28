//! Which live cuts Control signs, the field counts of its evidence and the outcome of each failover.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/recovery-proof` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lists of an observation or certificate that have a fixed number of fields.
pub(super) enum Layout {
    ObservationHeader,
    Certificate,
    Database,
    TakenOver,
}

/// The end that the bytes of a database announce.
pub(super) enum End {
    IdSpent,
    Serves,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn width(layout: Layout) -> u64 {
    match layout { Layout::ObservationHeader => 4, Layout::Certificate => 9, Layout::Database => 3, Layout::TakenOver => 5 }
}

// lean-link: certified_cut = RTDB.System.RegionReturn.observedPoint
pub(super) open spec fn observed_point_spec<T>(database: T, version: u64, open_erase: Option<u64>) -> Option<(T, u64)> {
    match open_erase {
        Some(_erase) => None,
        None => Some((database, version)),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == width(layout)))]
pub(super) fn fields(layout: Layout) -> u64 {
    match layout {
        Layout::ObservationHeader => 4,
        Layout::Certificate => 9,
        Layout::Database => 3,
        Layout::TakenOver => 5,
    }
}

/// Control signs a live image’s database and covered version only when no erase was open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == observed_point_spec(database, version, open_erase)))]
pub(super) fn observed_point<T>(database: T, version: u64, open_erase: Option<u64>) -> Option<(T, u64)> {
    if open_erase.is_none() { Some((database, version)) } else { None }
}

/// `absent` says that a null stands where the birth of the replacement would, and `found` how many fields a list there has. A list
/// of any other length is no end at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(End::IdSpent) => absent,
        Some(End::Serves) => !absent && found == Some(width(Layout::TakenOver)),
        None => !absent && found != Some(width(Layout::TakenOver)),
    },
))]
pub(super) fn end_read(absent: bool, found: Option<u64>) -> Option<End> {
    if absent {
        return Some(End::IdSpent);
    }
    match found {
        Some(count) => if count == 5 { Some(End::Serves) } else { None },
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_observation_keeps_the_exact_point_only_without_an_open_erase() {
    let database = [7u8; 16];
    assert_eq!(fields(Layout::ObservationHeader), 4);
    assert_eq!(observed_point(database, 42, None), Some((database, 42)));
    assert_eq!(observed_point(database, 42, Some(41)), None);
    assert_eq!(observed_point(database, 42, Some(42)), None);
}
