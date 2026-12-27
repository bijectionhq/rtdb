//! Constraints on a retained catalog's physical image. Moving to a
//! checkpoint or rechecking a pin intersects the evidence held so far.

#![allow(unexpected_cfgs)]

use rtdb_log::physical::{SealedCut, digest_eq};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_reclaim_ledger::collection::{PublishedRoot, RegisteredRoot};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::register::{PublishedRoot, RegisteredRoot};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
pub(super) enum Selection<R> {
    Catalog,
    Object([u8; 32]),
    Cut(R),
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) type Projection<R> = spec_fn(R) -> [u8; 32];
/// The position, the chain and the root digest of a cut.
pub(super) type Key = (u64, [u8; 32], [u8; 32]);

pub(super) open spec fn key_of(cut: SealedCut) -> Key { (cut.through.0, cut.chain, cut.opaque_root_digest) }

pub(super) open spec fn observed(s: Selection<SealedCut>) -> Selection<Key> {
    match s {
        Selection::Catalog => Selection::Catalog,
        Selection::Object(d) => Selection::Object(d),
        Selection::Cut(r) => Selection::Cut(key_of(r)),
    }
}

pub(super) open spec fn answer(a: Option<Selection<SealedCut>>) -> Option<Selection<Key>> {
    match a { Some(s) => Some(observed(s)), None => None }
}

pub(super) open spec fn selects<R>(a: Option<Selection<R>>, r: R, key: Projection<R>) -> bool {
    match a {
        None => false,
        Some(Selection::Catalog) => true,
        Some(Selection::Object(d)) => key(r) == d,
        Some(Selection::Cut(held)) => held == r,
    }
}

pub(super) open spec fn intersection<R>(
    a: Selection<R>, b: Selection<R>, key: Projection<R>,
) -> Option<Selection<R>> {
    match a {
        Selection::Catalog => Some(b),
        Selection::Object(d) => match b {
            Selection::Catalog => Some(a),
            Selection::Object(e) => if d == e { Some(a) } else { None },
            Selection::Cut(r) => if key(r) == d { Some(b) } else { None },
        },
        Selection::Cut(r) => if selects(Some(b), r, key) { Some(a) } else { None },
    }
}

// One exact cut has a witness even if many cuts can
// name one image. Its other fields cannot be coarsened to a digest.
pub(super) proof fn exact<R>(a: Selection<R>, r: R, key: Projection<R>)
    ensures
        intersection(a, Selection::Cut(r), key) ==
            if selects(Some(a), r, key) { Some(Selection::Cut(r)) } else { None },
{}

pub(super) proof fn meet_iff<R>(a: Selection<R>, b: Selection<R>, key: Projection<R>, r: R)
    ensures
        selects(intersection(a, b, key), r, key) == (selects(Some(a), r, key) && selects(Some(b), r, key)),
        intersection(a, b, key) == intersection(b, a, key),
        intersection(a, a, key) == Some(a),
{}

pub(super) open spec fn accumulated<R>(items: Seq<Selection<R>>, key: Projection<R>) -> Option<Selection<R>>
    decreases items.len(),
{
    if items.len() == 0 { Some(Selection::Catalog) }
    else {
        match accumulated(items.drop_last(), key) {
            None => None,
            Some(a) => intersection(a, items.last(), key),
        }
    }
}

pub(super) proof fn recheck<R>(items: Seq<Selection<R>>, key: Projection<R>, r: R)
    ensures
        selects(accumulated(items, key), r, key) ==
            (forall|i: int| 0 <= i < items.len() ==> #[trigger] selects(Some(items[i]), r, key)),
    decreases items.len(),
{
    if items.len() > 0 {
        let prior = items.drop_last();
        recheck(prior, key, r);
        if let Some(a) = accumulated(prior, key) {
            meet_iff(a, items.last(), key, r);
        }
        if selects(accumulated(items, key), r, key) {
            assert forall|i: int| 0 <= i < items.len() implies #[trigger] selects(Some(items[i]), r, key) by {
                if i < items.len() - 1 { assert(prior[i] == items[i]); }
            }
        } else if forall|i: int| 0 <= i < items.len() ==> #[trigger] selects(Some(items[i]), r, key) {
            assert(selects(Some(items[items.len() - 1]), r, key));
            assert forall|i: int| 0 <= i < prior.len() implies #[trigger] selects(Some(prior[i]), r, key) by {
                assert(prior[i] == items[i]);
            }
        }
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Selection<SealedCut> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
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

    /// Preserve the position and the chain even when two cuts carry the
    /// same whole-image digest.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures answer(out) == intersection(observed(self), observed(other), |k: Key| k.2),
    ))]
    pub(super) fn meet(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Catalog, selected) | (selected, Self::Catalog) => Some(selected),
            (Self::Object(a), Self::Object(b)) => {
                if digest_eq(&a, &b) { Some(Self::Object(a)) } else { None }
            }
            (Self::Object(d), Self::Cut(r)) | (Self::Cut(r), Self::Object(d)) => {
                if digest_eq(&d, &r.opaque_root_digest) { Some(Self::Cut(r)) } else { None }
            }
            (Self::Cut(a), Self::Cut(b)) => {
                let same = a.through.0 == b.through.0 && digest_eq(&a.chain, &b.chain)
                    && digest_eq(&a.opaque_root_digest, &b.opaque_root_digest);
                if same { Some(Self::Cut(a)) } else { None }
            }
        }
    }
}
