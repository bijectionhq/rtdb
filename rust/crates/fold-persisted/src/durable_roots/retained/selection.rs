//! Constraints on a retained catalog's physical image. Moving to an exact root or rechecking a pin intersects the evidence
//! held so far.

#![allow(unexpected_cfgs)]

#[cfg(not(all(verus_keep_ghost, fold_area)))]
use rtdb_reclaim_ledger::collection::{PublishedRoot, RegisteredRoot};
#[cfg(all(verus_keep_ghost, fold_area))]
use crate::register::{PublishedRoot, RegisteredRoot};
#[cfg(all(verus_keep_ghost, fold_area))]
use vstd::prelude::*;

/// The position is the registered root's, so the digest of the image alone names one object.
#[cfg_attr(not(all(verus_keep_ghost, fold_area)), derive(Clone, Copy, Debug))]
pub(super) enum Selection {
    Catalog,
    Object([u8; 32]),
}

#[cfg(all(verus_keep_ghost, fold_area))]
verus! {
/// Whether an image with this digest satisfies all the evidence held.
pub(super) open spec fn selects(held: Option<Selection>, image: [u8; 32]) -> bool {
    match held {
        None => false,
        Some(Selection::Catalog) => true,
        Some(Selection::Object(digest)) => digest == image,
    }
}

pub(super) open spec fn intersection(a: Selection, b: Selection) -> Option<Selection> {
    match a {
        Selection::Catalog => Some(b),
        Selection::Object(d) => match b {
            Selection::Catalog => Some(a),
            Selection::Object(e) => if d == e { Some(a) } else { None },
        },
    }
}

pub(super) proof fn meet_iff(a: Selection, b: Selection, image: [u8; 32])
    ensures
        selects(intersection(a, b), image) == (selects(Some(a), image) && selects(Some(b), image)),
        intersection(a, b) == intersection(b, a),
        intersection(a, a) == Some(a),
{}

pub(super) open spec fn accumulated(items: Seq<Selection>) -> Option<Selection>
    decreases items.len(),
{
    if items.len() == 0 { Some(Selection::Catalog) }
    else {
        match accumulated(items.drop_last()) {
            None => None,
            Some(a) => intersection(a, items.last()),
        }
    }
}

pub(super) proof fn recheck(items: Seq<Selection>, image: [u8; 32])
    ensures
        selects(accumulated(items), image) ==
            (forall|i: int| 0 <= i < items.len() ==> #[trigger] selects(Some(items[i]), image)),
    decreases items.len(),
{
    if items.len() > 0 {
        let prior = items.drop_last();
        recheck(prior, image);
        if let Some(a) = accumulated(prior) {
            meet_iff(a, items.last(), image);
        }
        if selects(accumulated(items), image) {
            assert forall|i: int| 0 <= i < items.len() implies #[trigger] selects(Some(items[i]), image) by {
                if i < items.len() - 1 { assert(prior[i] == items[i]); }
            }
        } else if forall|i: int| 0 <= i < items.len() ==> #[trigger] selects(Some(items[i]), image) {
            assert(selects(Some(items[items.len() - 1]), image));
            assert forall|i: int| 0 <= i < prior.len() implies #[trigger] selects(Some(prior[i]), image) by {
                assert(prior[i] == items[i]);
            }
        }
    }
}
}

#[cfg_attr(all(verus_keep_ghost, fold_area), verus_verify)]
impl Selection {
    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out => ensures
        out.0 == entry.key(),
        out.1 == match entry.constraint() { Some(d) => Self::Object(d), None => Self::Catalog },
    ))]
    pub(super) fn registered(entry: PublishedRoot<'_>) -> (RegisteredRoot, Self) {
        let selection = match entry.object() {
            Some(digest) => Self::Object(digest),
            None => Self::Catalog,
        };
        (entry.root(), selection)
    }

    #[cfg_attr(all(verus_keep_ghost, fold_area), verus_spec(out => ensures out == intersection(self, other)))]
    pub(super) fn meet(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Catalog, selected) | (selected, Self::Catalog) => Some(selected),
            (Self::Object(a), Self::Object(b)) => {
                let same = a == b;
                #[cfg(all(verus_keep_ghost, fold_area))]
                proof! { if same { assert(a =~= b); } }
                if same { Some(Self::Object(a)) } else { None }
            }
        }
    }
}
