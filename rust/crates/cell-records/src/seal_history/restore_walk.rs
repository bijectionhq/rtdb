//! Choose which restore a reply reads next and where it stops.
//!
//! The caller fetches the named record between steps. History strictly
//! below the observed floor may already be reclaimed and is never named
//! for a read.

#![allow(unexpected_cfgs)]

use rtdb_history::basis::{RestoreBoundary, RestoreStep};
use rtdb_history::frame_header::RestoredControlFields;
#[cfg(verus_keep_ghost)]
use rtdb_history::frame_header::restored::{caps, decided, extend, linked, remains};
use rtdb_value::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A page being read newest first from one marker, under one observed floor.
pub(super) struct RestoreWalk {
    floor: u64,
    room: usize,
    current: Option<Version>,
    newer: Option<RestoreBoundary>,
}

#[derive(Clone, Copy)]
pub(super) enum Next {
    /// Read the record at this marker and offer it to the walk.
    Read(Version),
    /// The page is full. This marker is still at or above the floor.
    More(Version),
    Birth,
    /// The next named restore lies strictly below the floor.
    Floor,
}

#[cfg(verus_keep_ghost)]
verus! {

type Fields = RestoredControlFields;

impl RestoreWalk {
    pub closed spec fn at_floor(self) -> u64 { self.floor }

    pub closed spec fn left(self) -> int { self.room as int }

    pub closed spec fn named(self) -> Option<Version> { self.current }

    /// The state after exactly these records of this page.
    pub closed spec fn holds(self, rows: Seq<Fields>) -> bool {
        &&& linked(rows)
        &&& if rows.len() == 0 { self.newer is None && self.current is Some } else {
            &&& self.current == rows.last().previous_marker
            &&& match self.newer {
                Some(boundary) => remains(boundary, rows),
                None => self.current is None,
            }
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RestoreWalk {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.holds(Seq::empty()),
            out.named() == Some(marker),
            out.at_floor() == floor,
            out.left() == room,
    ))]
    pub(super) fn from(marker: Version, floor: u64, room: usize) -> Self {
        Self { floor, room, current: Some(marker), newer: None }
    }

    /// A retired restore ends the page before its capacity does.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Birth <==> self.named() is None,
            out is Floor <==> (self.named() matches Some(marker) && marker.0 < self.at_floor()),
            forall|marker: Version| out == Next::More(marker) <==>
                self.named() == Some(marker) && self.at_floor() <= marker.0 && self.left() == 0,
            forall|marker: Version| out == Next::Read(marker) <==>
                self.named() == Some(marker) && self.at_floor() <= marker.0 && self.left() > 0,
    ))]
    pub(super) fn next(&self) -> Next {
        match self.current {
            None => Next::Birth,
            Some(marker) => {
                if marker.0 < self.floor {
                    Next::Floor
                } else if self.room == 0 {
                    Next::More(marker)
                } else {
                    Next::Read(marker)
                }
            }
        }
    }

    /// Accept the record read at the named marker against this page's newer records.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.holds(rows@), self.left() > 0,
        ensures
            out is Some <==> self.named() == Some(fields.marker_version) && linked(rows@.push(*fields)),
            out matches Some(walk) ==> {
                &&& walk.holds(rows@.push(*fields))
                &&& walk.named() == fields.previous_marker
                &&& walk.at_floor() == self.at_floor()
                &&& walk.left() == self.left() - 1
            },
    ))]
    pub(super) fn take(
        self, fields: &RestoredControlFields,
        #[cfg(verus_keep_ghost)] rows: Ghost<Seq<Fields>>,
    ) -> Option<Self> {
        let Self { floor, room, current, newer } = self;
        if current?.0 != fields.marker_version.0 { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            extend(rows@, *fields);
            decided(newer, rows@, *fields);
            assert(rows@.len() == 0 ==> caps(rows@) =~= Seq::empty());
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost all = caps(rows@); }
        let newer = match fields.backlink(newer, #[cfg(verus_keep_ghost)] verus_exec_expr!(Ghost(all))) {
            RestoreStep::Discontinuous => return None,
            RestoreStep::Earlier(boundary) => Some(boundary),
            RestoreStep::Birth => None,
        };
        Some(Self { floor, room: room - 1, current: fields.previous_marker, newer })
    }
}
