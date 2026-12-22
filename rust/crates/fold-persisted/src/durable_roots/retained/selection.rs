//! Constraints on a retained catalog's physical image. Moving to a
//! checkpoint or rechecking a pin intersects the evidence held so far.

#![allow(unexpected_cfgs)]

use logkeeper_contract::RootReference;
#[cfg(not(verus_keep_ghost))]
use rtdb_reclaim_ledger::collection::{PublishedRoot, RegisteredRoot};
#[cfg(verus_keep_ghost)]
use crate::register::{PublishedRoot, RegisteredRoot};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug))]
pub(super) enum Selection<R> {
    Catalog,
    Object([u8; 32]),
    Checkpoint(R),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Projection<R> = spec_fn(R) -> [u8; 32];
pub(super) type Key = ((Seq<char>, Seq<char>, Seq<char>, u128), u64, [u8; 32], [u8; 32], u64);

pub(super) open spec fn observed(s: Selection<RootReference>) -> Selection<Key> {
    match s {
        Selection::Catalog => Selection::Catalog,
        Selection::Object(d) => Selection::Object(d),
        Selection::Checkpoint(r) => Selection::Checkpoint(r.key()),
    }
}

pub(super) open spec fn answer(a: Option<Selection<RootReference>>) -> Option<Selection<Key>> {
    match a { Some(s) => Some(observed(s)), None => None }
}

pub(super) open spec fn selects<R>(a: Option<Selection<R>>, r: R, key: Projection<R>) -> bool {
    match a {
        None => false,
        Some(Selection::Catalog) => true,
        Some(Selection::Object(d)) => key(r) == d,
        Some(Selection::Checkpoint(held)) => held == r,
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
            Selection::Checkpoint(r) => if key(r) == d { Some(b) } else { None },
        },
        Selection::Checkpoint(r) => if selects(Some(b), r, key) { Some(a) } else { None },
    }
}

// One exact checkpoint has a witness even if many references can
// point at one image. Its other fields cannot be coarsened to a digest.
pub(super) proof fn exact<R>(a: Selection<R>, r: R, key: Projection<R>)
    ensures
        intersection(a, Selection::Checkpoint(r), key) ==
            if selects(Some(a), r, key) { Some(Selection::Checkpoint(r)) } else { None },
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a == b)))]
fn same_object(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let same = *a == *b;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(*a =~= *b); } }
    same
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Selection<RootReference> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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

    /// Preserve the original pool, chain and masking position even
    /// when two references carry the same whole-image digest.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer(out) == intersection(observed(self), observed(other), |k: Key| k.3),
    ))]
    pub(super) fn meet(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Catalog, selected) | (selected, Self::Catalog) => Some(selected),
            (Self::Object(a), Self::Object(b)) => {
                if same_object(&a, &b) { Some(Self::Object(a)) } else { None }
            }
            (Self::Object(d), Self::Checkpoint(r)) | (Self::Checkpoint(r), Self::Object(d)) => {
                if same_object(&d, &r.root) { Some(Self::Checkpoint(r)) } else { None }
            }
            (Self::Checkpoint(a), Self::Checkpoint(b)) => {
                if a == b { Some(Self::Checkpoint(a)) } else { None }
            }
        }
    }
}
