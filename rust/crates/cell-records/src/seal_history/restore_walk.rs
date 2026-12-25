//! Choose which restore a reply reads next and where it stops.
//!
//! The caller fetches the named record between steps. History strictly
//! below the observed floor may already be reclaimed and is never named
//! for a read.

#![allow(unexpected_cfgs)]

use rtdb_history::basis::{RestoreBoundary, RestoreStep};
use rtdb_history::frame_header::RestoredControlFields;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RestoreWalk {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            exists|rows: Seq<Fields>| self.holds(rows),
            self.left() > 0,
        ensures
            forall|rows: Seq<Fields>| #[trigger] self.holds(rows) ==> {
                &&& out is Some <==> self.named() == Some(fields.marker_version) && linked(rows.push(*fields))
                &&& out matches Some(walk) ==> {
                    &&& walk.holds(rows.push(*fields))
                    &&& walk.named() == fields.previous_marker
                    &&& walk.at_floor() == self.at_floor()
                    &&& walk.left() == self.left() - 1
                }
            },
    ))]
    pub(super) fn take(self, fields: &RestoredControlFields) -> Option<Self> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost w_rows = choose|rows: Seq<Fields>| self.holds(rows);
            let ghost prev_newer = self.newer;
        }
        let Self { floor, room, current, newer } = self;
        if current?.0 != fields.marker_version.0 { return None; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            extend(w_rows, *fields);
            decided(newer, w_rows, *fields);
            assert(w_rows.len() == 0 ==> caps(w_rows) =~= Seq::empty());
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost all = caps(w_rows); }
        let newer = match fields.backlink(
            newer,
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))] verus_exec_expr!(Ghost(all)),
            #[cfg(all(verus_keep_ghost, feature = "verus"))] verus_exec_expr!(Ghost(Seq::empty())),
        ) {
            RestoreStep::Discontinuous => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|rows: Seq<Fields>| #[trigger] self.holds(rows) implies !linked(rows.push(*fields)) by {
                        let other_all = caps(rows);
                        extend(rows, *fields);
                        decided(prev_newer, rows, *fields);
                        assert(rows.len() == 0 ==> other_all =~= Seq::empty());
                        if let Some(b) = prev_newer {
                            assert forall|q: u64| 0 < q < b.bounds().0 implies
                                (#[trigger] other_all.contains(q) <==> all.contains(q)) by {
                                assert(b.unresolved().contains(q) <==> (0 < q < b.bounds().0 && all.contains(q)));
                                assert(b.unresolved().contains(q) <==> (0 < q < b.bounds().0 && other_all.contains(q)));
                            }
                            if fields.marker_version.0 == b.bounds().0 {
                                assert forall|q: u64| #[trigger] other_all.contains(q) && fields.cap_position.0 < q < fields.marker_version.0
                                    implies all.contains(q) by {
                                    assert(0 < q < b.bounds().0);
                                }
                                assert forall|q: u64| #[trigger] all.contains(q) && fields.cap_position.0 < q < fields.marker_version.0
                                    implies other_all.contains(q) by {
                                    assert(0 < q < b.bounds().0);
                                }
                            }
                        } else {
                            assert(other_all =~= all);
                        }
                    }
                }
                return None;
            }
            RestoreStep::Earlier(boundary) => Some(boundary),
            RestoreStep::Birth => None,
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|rows: Seq<Fields>| #[trigger] self.holds(rows) implies {
                &&& linked(rows.push(*fields))
                &&& match newer {
                    Some(boundary) => remains(boundary, rows.push(*fields)),
                    None => fields.previous_marker is None,
                }
            } by {
                let other_all = caps(rows);
                extend(rows, *fields);
                decided(prev_newer, rows, *fields);
                assert(rows.len() == 0 ==> other_all =~= Seq::empty());
                if let Some(b) = prev_newer {
                    assert forall|q: u64| 0 < q < b.bounds().0 implies
                        (#[trigger] other_all.contains(q) <==> all.contains(q)) by {
                        assert(b.unresolved().contains(q) <==> (0 < q < b.bounds().0 && all.contains(q)));
                        assert(b.unresolved().contains(q) <==> (0 < q < b.bounds().0 && other_all.contains(q)));
                    }
                    if let Some(next) = newer {
                        assert(next.bounds().0 < b.bounds().0);
                        assert forall|q: u64| #[trigger] next.unresolved().contains(q)
                            <==> (0 < q < next.bounds().0 && other_all.push(fields.cap_position.0).contains(q)) by {
                            let x = fields.cap_position.0;
                            assert(next.unresolved().contains(q)
                                <==> (0 < q < next.bounds().0 && all.push(x).contains(q)));
                            assert(all.push(x).contains(q) <==> (all.contains(q) || q == x)) by {
                                if all.push(x).contains(q) && q != x {
                                    let k = choose|k: int| 0 <= k < all.push(x).len() && all.push(x)[k] == q;
                                    assert(k < all.len() && all[k] == q);
                                }
                                if all.contains(q) {
                                    let k = choose|k: int| 0 <= k < all.len() && all[k] == q;
                                    assert(all.push(x)[k] == q);
                                }
                                if q == x { assert(all.push(x)[all.len() as int] == q); }
                            }
                            assert(other_all.push(x).contains(q) <==> (other_all.contains(q) || q == x)) by {
                                if other_all.push(x).contains(q) && q != x {
                                    let k = choose|k: int| 0 <= k < other_all.push(x).len() && other_all.push(x)[k] == q;
                                    assert(k < other_all.len() && other_all[k] == q);
                                }
                                if other_all.contains(q) {
                                    let k = choose|k: int| 0 <= k < other_all.len() && other_all[k] == q;
                                    assert(other_all.push(x)[k] == q);
                                }
                                if q == x { assert(other_all.push(x)[other_all.len() as int] == q); }
                            }
                            if 0 < q < next.bounds().0 && q != x {
                                assert(other_all.contains(q) <==> all.contains(q));
                            }
                        }
                    }
                } else {
                    assert(other_all =~= all);
                }
            }
        }
        Some(Self { floor, room: room - 1, current: fields.previous_marker, newer })
    }
}
