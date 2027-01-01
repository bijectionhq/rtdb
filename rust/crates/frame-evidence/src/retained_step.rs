//! Physical bounds on authenticated restore records and signed floors.
//! Versions and log positions are compared only within their own coordinates.
#![allow(unexpected_cfgs)]
#![cfg_attr(any(not(verus_keep_ghost), feature = "verus"), forbid(unsafe_code))]

use crate::frame_header::RestoredControlFields as Fields;
use rtdb_storage_encoding::coord::{Lsn, Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Both ends of the restore protocol bound the number of openings before decoding them.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PAGE_RESTORES: usize = 32;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (count <= PAGE_RESTORES)))]
pub(crate) fn page_fits(count: usize) -> bool {
    count <= PAGE_RESTORES
}

/// Coordinates from the authenticated head and its immutable birth.
pub struct Anchor {
    pub birth_position: Lsn,
    pub birth_version: Version,
    pub recorded: Lsn,
    pub floor: Version,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Anchor {
    /// The marker belongs to the birth log and both named versions follow birth.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (same_cell && same_feed && self.birth_position.0 < fields.marker_position.0
            && self.birth_version.0 < fields.marker_version.0
            && match fields.previous_marker {
                Some(previous) => self.birth_version.0 < previous.0,
                None => true,
            }),
    ))]
    pub fn admits(&self, fields: &Fields, same_cell: bool, same_feed: bool) -> bool {
        if !same_cell || !same_feed || fields.marker_position.0 <= self.birth_position.0 { return false; }
        if fields.marker_version.0 <= self.birth_version.0 { return false; }
        match fields.previous_marker {
            Some(previous) => previous.0 > self.birth_version.0,
            None => true,
        }
    }

    /// Beyond the recorded cut only the awake segment can supply the tip.
    /// At the cut both the time and any named digest must agree.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == ((fields.marker_position.0 > self.recorded.0 ==> awake)
            && (fields.marker_position.0 == self.recorded.0 ==> same_time && (digest is None || digest == Some(actual)))),
    ))]
    pub fn tip(&self, fields: &Fields, awake: bool, same_time: bool, digest: Option<[u8; 32]>, actual: [u8; 32]) -> bool {
        let marker = fields.marker_position.0;
        if marker > self.recorded.0 { return awake; }
        if marker < self.recorded.0 { return true; }
        if !same_time { return false; }
        match digest {
            None => true,
            Some(expected) => {
                let same = expected == actual;
                #[cfg(verus_keep_ghost)]
                proof! { if same { assert(expected =~= actual); } }
                same
            }
        }
    }

    /// A marker exactly at the observed floor is retained.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.floor.0 <= fields.marker_version.0)))]
    pub fn retained(&self, fields: &Fields) -> bool {
        fields.marker_version.0 >= self.floor.0
    }

    /// The terminal floor may advance or name the same cut at the observed version.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.floor.0 < at.0 || (self.floor.0 == at.0 && same_cut)),
    ))]
    pub fn keeps_floor(&self, at: Version, same_cut: bool) -> bool {
        at.0 > self.floor.0 || (at.0 == self.floor.0 && same_cut)
    }
}

/// One incarnation in an authenticated floor inventory.
/// A linked target can still promote a cut after the database passes the retired cap.
pub struct Incarnation {
    pub targets: usize,
    pub own: u64,
    pub floor: u64,
    pub retired_cap: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Incarnation {
    pub open spec fn expired_spec(self) -> bool {
        self.targets == 0 && match self.retired_cap {
            Some(cap) => cap < self.own,
            None => false,
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Incarnation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.expired_spec()))]
    pub fn expired(&self) -> bool {
        match self.retired_cap {
            Some(cap) => self.targets == 0 && cap < self.own,
            None => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.expired_spec() { self.own } else { self.floor },
    ))]
    pub fn coverage(&self) -> u64 {
        if self.expired() { self.own } else { self.floor }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if count <= PAGE_RESTORES { Some(marker) } else { None }),
))]
pub(crate) fn page_action(count: usize, marker: Option<u64>) -> Option<Option<u64>> {
    if page_fits(count) { Some(marker) } else { None }
}
