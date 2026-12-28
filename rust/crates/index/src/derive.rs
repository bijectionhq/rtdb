//! Signed section derivation and ordered projection keys.

#[path = "derive_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derive_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derive_w35_step;

use rtdb_storage_encoding::index_key::KeyRange;
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};

use crate::{
    projection::{FlatRouting, Kind, Ordered, Projection, RowImage, VectorRouting, VersionId},
    router::CommittedRouter,
    section::{IndexDelta, IndexRead, ScanDirection, SectionKey, Sign, SignedEntry, ValidSlice},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod claim;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ended;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entry_changes;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod moves;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_changes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod instant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timeline;

pub use timeline::{Edit, Timeline};

use entry_changes::{ALL_TIME, Change, Holding};

/// Adapts a stored row version for the shared valid-time index derivation.
pub trait ProjectableImage {
    type Backfill;

    fn project<'a>(&'a self, added: &'a [Self::Backfill]) -> impl RowImage + 'a;
    fn expires(&self) -> Option<i64>;
}

/// The storage key of the row an ordered index entry over `arity` columns names: its place, then after the values, its
/// ordered id.
pub fn entry_row(entry: &[u8], arity: usize) -> Option<Vec<u8>> {
    let (place, mut rest) = rtdb_storage_encoding::index_key::split_ordered_component_cow(entry)?;
    for _ in 0..arity {
        rest = rtdb_storage_encoding::index_key::skip_ordered_field(rest)?;
    }
    let (id, trailing) = rtdb_storage_encoding::index_key::split_ordered_component_cow(rest)?;
    derive_step::complete_row(trailing.len(), id.len()).then(|| rtdb_storage_encoding::row_key::row_key(&place, &id))
}

/// The ordered entry key before its version and valid-time suffix.
pub fn sliced_entry_key(entry: &[u8]) -> Option<&[u8]> {
    let (key, _) = ValidSlice::split(entry)?;
    key.get(..derive_step::key_end(key.len(), VersionId::ENCODED)?)
}

/// Streams distinct logical keys with a live version in the selected window, in index order.
pub fn ordered_keys<'section, 'read>(
    read: &'read IndexRead<'section>, range: &KeyRange, direction: ScanDirection,
    temporal: Option<(ValidSlice, i64)>,
) -> impl Iterator<Item = &'section [u8]> + use<'section, 'read> {
    let plain = temporal.is_none().then(|| read.entries(range, direction));
    let sliced = temporal.map(|(valid, now)| read.entries_valid(range, direction, valid, now));
    let mut previous = None;
    plain.into_iter().flatten().map(|entry| entry.key.as_slice())
        .chain(sliced.into_iter().flatten().map(|entry| sliced_entry_key(&entry.key).unwrap_or(&entry.key)))
        .filter(move |key| derive_step::distinct(previous.replace(*key).map(|prior| prior == *key)))
}

/// A version whose entries are asserted: what is left of its valid time.
pub struct Asserted<I> {
    pub image: I,
    /// Ordered, disjoint, nonempty half-open slices.
    pub remaining: Vec<(i64, i64)>,
}

pub struct IndexTarget<'a, B = ()> {
    pub projection: Projection,
    added: &'a [B],
    router: Option<&'a CommittedRouter>,
    pub key: SectionKey,
}

impl IndexTarget<'static> {
    /// A declaration with no typed column backfills or learned router.
    pub fn unrouted(table: TableRef, generation: u64, projection: Projection) -> Self {
        Self::new(table, generation, projection, &[])
    }
}

impl<'a, B> IndexTarget<'a, B> {
    pub fn new(table: TableRef, generation: u64, projection: Projection, added: &'a [B]) -> Self {
        let key = SectionKey { table, identity: projection.identity(), generation };
        Self { projection, added, router: None, key }
    }

    /// Binds the projection to a matching committed place router.
    pub fn with_router<'r>(&self, router: &'r CommittedRouter) -> Result<IndexTarget<'r, B>>
    where
        'a: 'r,
    {
        let scope = &router.generation.id().scope;
        if !derive_step::router_scope(
            self.key.table == scope.table, self.key.identity == scope.projection, self.key.generation, scope.table_generation,
        ) {
            return Err(crate::router::invalid_record());
        }
        IndexTarget::routed(self.projection.clone(), self.added, router)
    }

    fn routed(projection: Projection, added: &'a [B], router: &'a CommittedRouter) -> Result<Self> {
        let width = match projection.kind {
            Kind::Vector { dimensions, .. } => Some(usize::from(dimensions)),
            _ => None,
        };
        if !derive_step::vector_width(width, router.model.dimensions()) {
            return Err(crate::router::invalid_record());
        }
        Ok(Self { projection, added, router: Some(router), key: router.key.clone() })
    }
}

impl<B> IndexTarget<'_, B> {
    /// Why the index cannot hold the row of `image` ([`Projection::unindexed`]). The router of one place says nothing of the
    /// rows of another.
    pub fn unindexed<I: ProjectableImage<Backfill = B>>(&self, image: &I) -> Option<rtdb_value::error::Anomaly> {
        let projected = image.project(self.added);
        let local = self.router.map(|router| router.generation.id().scope.place == projected.place());
        if !derive_step::applies_to_place(local) { return None; }
        self.projection.unindexed(&projected)
    }
}

/// One version's entries for the valid-time slices that an event asserts or ends.
pub fn signed<I: ProjectableImage>(
    target: &IndexTarget<'_, I::Backfill>, stamp: (u64, i64), image: &I, sign: Sign, slices: &[(i64, i64)], whole: bool,
    entries: &mut Vec<SignedEntry>,
) {
    let asserts = sign == Sign::Plus;
    let one = [Change { asserts, slice: ALL_TIME }];
    match holding(&target.projection) {
        Holding::Slices => {
            let changes: Vec<_> = slices.iter().map(|&slice| Change { asserts, slice }).collect();
            write_changes(target, stamp, image, &changes, entries);
        }
        policy @ (Holding::Present | Holding::Whole) => {
            if derive_step::emit_unsliced(policy == Holding::Present, whole) {
                write_changes(target, stamp, image, &one, entries);
            }
        }
    }
}

/// How an index of the projection keeps a version.
fn holding(projection: &Projection) -> Holding {
    let folded = matches!(projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. }));
    match derive_step::slice_policy(folded, carries_valid_slices(projection)) {
        derive_step::Policy::Present => Holding::Present,
        derive_step::Policy::Slices => Holding::Slices,
        derive_step::Policy::Whole => Holding::Whole,
    }
}

/// The signed entries of the changes to one version. All of them share its image, projection and routing decision, so a
/// retraction names exactly the entries that the assertion wrote.
fn write_changes<I: ProjectableImage>(
    target: &IndexTarget<'_, I::Backfill>, stamp: (u64, i64), image: &I, changes: &[Change], entries: &mut Vec<SignedEntry>,
) {
    if changes.is_empty() { return; }
    let projected = image.project(target.added);
    let learned;
    let routing: &dyn VectorRouting = if let Some(router) = target.router {
        if projected.place() != router.generation.id().scope.place { return; }
        learned = router.model.for_generation(router.generation.id().staged_at.0);
        &learned
    } else {
        &FlatRouting
    };
    let projection = &target.projection;
    if carries_valid_slices(projection) {
        write_slices(projection, stamp, image, &projected, routing, changes, entries);
    } else {
        for change in changes {
            let (before, after) = derive_w35_step::delta_sides(change.asserts, &projected as &dyn RowImage);
            entries.extend(projection.delta(stamp, before, after, routing));
        }
    }
}

/// The signed entries of the changes to one version whose index keeps the valid time in its keys. `projected` is `image`
/// under the projection.
fn write_slices<I: ProjectableImage>(
    projection: &Projection, stamp: (u64, i64), image: &I, projected: &dyn RowImage, routing: &dyn VectorRouting,
    changes: &[Change], entries: &mut Vec<SignedEntry>,
) {
    let derived = projection.derive(projected, routing);
    let version = projected.version();
    let folded = holding(projection) == Holding::Present;
    let expiry = if folded { i64::MAX } else { image.expires().unwrap_or(i64::MAX) };
    for &Change { asserts, slice: (from, to) } in changes {
        if !derive_w35_step::holds_instant(from, to) { continue; }
        entries.extend(derived.entries.iter().map(|(key, payload, summary)| {
            let mut key = key.clone();
            version.encode(&mut key);
            ValidSlice { from, to }.append(&mut key);
            let mut payload = payload.clone();
            payload.extend_from_slice(&expiry.to_be_bytes());
            SignedEntry {
                key, version, at: stamp.0, time: stamp.1, sign: if asserts { Sign::Plus } else { Sign::Minus }, payload,
                summary: summary.clone(),
            }
        }));
    }
}

pub fn carries_valid_slices(projection: &Projection) -> bool {
    derive_step::uses_slices(
        matches!(projection.kind, Kind::Text { .. } | Kind::SqlText { .. } | Kind::Vector { .. } | Kind::Spatial { .. }),
        whole_slices(projection),
    )
}

pub fn whole_slices(projection: &Projection) -> bool {
    derive_step::ordered_slices(
        matches!(projection.kind, Kind::Ordered(Ordered::Total { .. } | Ordered::KeptTotal { .. } | Ordered::ExpiryFoldedTotal { .. })),
        matches!(projection.kind, Kind::Ordered(Ordered::SlicedRows { .. } | Ordered::SqlRows { .. })),
    )
}

/// Apply an event over the same timeline for write, history replay and file repair.
pub fn derive_event<I: ProjectableImage>(
    held: &mut Vec<Asserted<I>>, replaced: (i64, i64), put: Option<I>, stamp: Option<(u64, i64)>,
    indexes: &[IndexTarget<'_, I::Backfill>], delta: &mut IndexDelta,
) {
    let (lo, hi) = replaced;
    held.retain_mut(|version| {
        let remaining = &mut version.remaining;
        // Every interior slice ends completely. Only the two outside edges can survive.
        let Some(ended) = ended::ended(remaining, lo, hi) else { return true; };
        if let Some(stamp) = stamp {
            for target in indexes {
                let changes = entry_changes::edited(holding(&target.projection), remaining, ended, lo, hi, stamp.1);
                write_changes(target, stamp, &version.image, &changes, delta.entry(target.key.clone()).or_default());
            }
        }
        let (range, fragments) = ended.replacement();
        remaining.splice(range, fragments.into_iter().flatten());
        !remaining.is_empty()
    });
    assert_put(held, replaced, put, stamp, indexes, delta);
}

/// Shows the version that an event puts over `replaced`, which no version of `held` holds any more.
fn assert_put<I: ProjectableImage>(
    held: &mut Vec<Asserted<I>>, replaced: (i64, i64), put: Option<I>, stamp: Option<(u64, i64)>,
    indexes: &[IndexTarget<'_, I::Backfill>], delta: &mut IndexDelta,
) {
    let (lo, hi) = replaced;
    // A put over no instant shows no row, so nothing would ever retract what it asserted.
    if let Some(image) = put.filter(|_| lo < hi) {
        if let Some(stamp) = stamp {
            for target in indexes {
                let change = entry_changes::put(holding(&target.projection), replaced);
                write_changes(target, stamp, &image, &[change], delta.entry(target.key.clone()).or_default());
            }
        }
        held.push(Asserted { image, remaining: vec![replaced] });
    }
}

#[test]
fn folded_expiry_uses_the_predecessor_end_even_inside_the_outer_span() {
    let slices = [(-8, -4), (1, 3), (6, 9)];
    for at in -10..=10 {
        assert_eq!(instant::contains_instant(&slices, at), slices.iter().any(|&(lo, hi)| lo <= at && at < hi));
    }
}
