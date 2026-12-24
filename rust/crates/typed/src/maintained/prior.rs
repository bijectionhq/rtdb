//! What one event does to the rows that a ranked watch covers, and what it proves of the row that was there before.
//!
//! A watch keeps exact counts, so it takes a prior row only from that row's own image. A touch carries no image, so a touch at a
//! covered place always asks for a refill. The Verus area is `ranked_prior`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An event beside the places of a watch. `A` is the row that a put leaves, and `D` the address that a delete names.
/// `images` counts the covered prior images that the event carries. `same` says that the first one is of the address that the
/// event names.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Seen<A, D> {
    Touched { covered: bool },
    Put { after: A, covered: bool, images: usize, same: bool },
    Delete { at: D, covered: bool, images: usize, same: bool },
}

/// The covered row that a put follows.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Prior {
    /// No covered row was there.
    Absent,
    /// The one image is the row that was there.
    Known,
    /// The one image is of another address, which the row left. Nothing was at the new one.
    Moved,
    /// Several images, so none of them tells what was there.
    Unknown,
}

#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told<A, D> {
    /// The event changes no covered row.
    Nothing,
    /// The event says that a covered row changed and not how.
    Refill,
    /// Every row with an image leaves the watch.
    Left,
    Put(A, Prior),
    /// The row at the address leaves. Its image is the prior row exactly where `known` holds.
    Deleted { at: D, known: bool },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refill <==> (seen matches Seen::Touched { covered } && covered),
        out is Nothing <==> match seen {
            Seen::Touched { covered } => !covered,
            Seen::Put { covered, images, .. } => !covered && images == 0,
            Seen::Delete { covered, .. } => !covered,
        },
        out is Left <==> (seen matches Seen::Put { covered, images, .. } && !covered && images > 0),
        out matches Told::Put(row, prior) ==> (seen matches Seen::Put { after, covered, images, same } && {
            &&& covered && row == after
            &&& prior is Absent <==> images == 0
            &&& prior is Known <==> images == 1 && same
            &&& prior is Moved <==> images == 1 && !same
        }),
        out matches Told::Deleted { at: address, known } ==> (seen matches Seen::Delete { at, covered, images, same } && {
            &&& covered && address == at
            &&& known <==> images == 1 && same
        }),
))]
pub(super) fn told<A, D>(seen: Seen<A, D>) -> Told<A, D> {
    match seen {
        Seen::Touched { covered } => if covered { Told::Refill } else { Told::Nothing },
        Seen::Put { after, covered: true, images, same } => {
            let prior = match images {
                0 => Prior::Absent,
                1 => if same { Prior::Known } else { Prior::Moved },
                _ => Prior::Unknown,
            };
            Told::Put(after, prior)
        }
        Seen::Put { images, .. } => if images == 0 { Told::Nothing } else { Told::Left },
        Seen::Delete { at, covered, images, same } => {
            if covered { Told::Deleted { at, known: images == 1 && same } } else { Told::Nothing }
        }
    }
}

/// An event beside what a watch depends on whole. A definition lies in the catalog, so any row of it can redefine an index.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Notice {
    Erased,
    Schema { catalog: bool, watched: bool },
    /// A put, a delete or a touch.
    Row { catalog: bool },
}

/// Why a watch keeps nothing across an event.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Void {
    Erased,
    Redefined,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(Void::Erased) <==> notice is Erased,
        out == Some(Void::Redefined) <==> match notice {
            Notice::Erased => false,
            Notice::Schema { catalog, watched } => catalog || watched,
            Notice::Row { catalog } => catalog,
        },
))]
pub(super) fn voided(notice: Notice) -> Option<Void> {
    match notice {
        Notice::Erased => Some(Void::Erased),
        Notice::Schema { catalog, watched } => if catalog || watched { Some(Void::Redefined) } else { None },
        Notice::Row { catalog } => if catalog { Some(Void::Redefined) } else { None },
    }
}

/// What a joined watch does once both of its sides have stepped.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum JoinedStep {
    /// The pairs are as they were.
    Quiet,
    /// The watch holds no pairs, and only keeps the keys that a partner's change must not touch.
    Guard,
    Recompute,
    Refill,
}

/// A watch without every partner of its keys cannot tell the pairs of another left side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refill <==> !partners && left_changed,
        out is Guard <==> !partners && !left_changed,
        out is Recompute <==> partners && (left_changed || repaired),
        out is Quiet <==> partners && !left_changed && !repaired,
))]
pub(super) fn joined_step(partners: bool, left_changed: bool, repaired: bool) -> JoinedStep {
    match (partners, left_changed || repaired) {
        (true, true) => JoinedStep::Recompute,
        (true, false) => JoinedStep::Quiet,
        (false, _) => if left_changed { JoinedStep::Refill } else { JoinedStep::Guard },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn put(covered: bool, images: usize, same: bool) -> Told<(), ()> { told(Seen::Put { after: (), covered, images, same }) }

    fn delete(covered: bool, images: usize, same: bool) -> Told<(), ()> { told(Seen::Delete { at: (), covered, images, same }) }

    #[test]
    fn every_change_of_the_catalog_voids_a_watch() {
        assert_eq!(voided(Notice::Row { catalog: true }), Some(Void::Redefined));
        assert_eq!(voided(Notice::Row { catalog: false }), None);
        assert_eq!(voided(Notice::Schema { catalog: false, watched: false }), None);
        assert_eq!(voided(Notice::Erased), Some(Void::Erased));
    }

    #[test]
    fn a_covered_touch_always_asks_for_a_refill() {
        assert_eq!(told::<(), ()>(Seen::Touched { covered: true }), Told::Refill);
        assert_eq!(told::<(), ()>(Seen::Touched { covered: false }), Told::Nothing);
    }

    #[test]
    fn a_prior_row_is_known_only_from_its_own_single_image() {
        assert_eq!(put(true, 0, false), Told::Put((), Prior::Absent));
        assert_eq!(put(true, 1, true), Told::Put((), Prior::Known));
        assert_eq!(put(true, 1, false), Told::Put((), Prior::Moved));
        assert_eq!(put(true, 2, true), Told::Put((), Prior::Unknown));
        assert_eq!(delete(true, 1, true), Told::Deleted { at: (), known: true });
        for (images, same) in [(0, false), (1, false), (2, true)] {
            assert_eq!(delete(true, images, same), Told::Deleted { at: (), known: false });
        }
    }

    #[test]
    fn a_put_outside_the_places_takes_away_the_rows_it_replaces() {
        assert_eq!(put(false, 0, false), Told::Nothing);
        assert_eq!(put(false, 2, true), Told::Left);
        assert_eq!(delete(false, 1, true), Told::Nothing);
    }
}
