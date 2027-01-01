//! Signed section derivation and ordered projection keys.

use rtdb_index_section::derive_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derive_w35_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_layout;

use rtdb_storage_encoding::index_key::KeyRange;
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};

use crate::{
    projection::{FlatRouting, Kind, Ordered, PostingTail, Projection, RowImage, VectorRouting},
    router::CommittedRouter,
    section::{IndexDelta, IndexRead, ScanDirection, SectionKey, Sign, SignedEntry, Summary, ValidSlice},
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
    derive_step::complete_row(trailing.len(), id.len()).then(|| row_layout::row_key_injective(&place, &id))
}

pub use rtdb_index_section::section::sliced_entry_key;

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
        Holding::Slices => match slices {
            [] => {}
            &[slice] => write_changes(target, stamp, image, &[Change { asserts, slice }], entries),
            _ => {
                let changes: Vec<_> = slices.iter().map(|&slice| Change { asserts, slice }).collect();
                write_changes(target, stamp, image, &changes, entries);
            }
        },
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

fn routing_for<T: VectorRouting>(learned: Option<&T>) -> &dyn VectorRouting {
    match learned {
        Some(route) => route,
        None => &FlatRouting,
    }
}

/// The signed entries of the changes to one version. All of them share its image, projection and routing decision, so a
/// retraction names exactly the entries that the assertion wrote.
fn write_changes<I: ProjectableImage>(
    target: &IndexTarget<'_, I::Backfill>, stamp: (u64, i64), image: &I, changes: &[Change], entries: &mut Vec<SignedEntry>,
) {
    if changes.is_empty() { return; }
    let projected = image.project(target.added);
    let router = target.router;
    let same_place = router.map(|r| projected.place() == r.generation.id().scope.place);
    if !derive_w35_step::route_changes(same_place) { return; }
    let learned = router.map(|r| r.model.for_generation(r.generation.id().staged_at.0));
    let routing = routing_for(learned.as_ref());
    let projection = &target.projection;
    if carries_valid_slices(projection) {
        return write_slices(projection, stamp, image, &projected, routing, changes, entries);
    }
    for change in changes {
        let (before, after) = derive_w35_step::delta_sides(change.asserts, &projected as &dyn RowImage);
        projection.delta(stamp, before, after, routing, entries);
    }
}

/// The signed entries of the changes to one version whose index keeps the valid time in its keys. `projected` is `image`
/// under the projection.
fn write_slices<I: ProjectableImage>(
    projection: &Projection, stamp: (u64, i64), image: &I, projected: &dyn RowImage, routing: &dyn VectorRouting,
    changes: &[Change], entries: &mut Vec<SignedEntry>,
) {
    const SLICE_BYTES: usize = PostingTail::SLICE_BYTES;
    let changes = changes.iter().filter(|change| derive_w35_step::holds_instant(change.slice.0, change.slice.1));
    let mut remaining = changes.clone().count();
    if remaining == 0 { return; }
    let mut postings = projection.postings(projected, routing, PostingTail::SLICED);
    let bodies = postings.as_mut_slice();
    if bodies.is_empty() { return; }
    let version = projected.version();
    let folded = holding(projection) == Holding::Present;
    let expiry = derive_w35_step::slice_expiry(folded, image.expires());
    let version_bytes = version.to_bytes();
    let expiry_bytes = expiry.to_be_bytes();
    for (key, payload, _) in bodies.iter_mut() {
        key.reserve_exact(version_bytes.len() + SLICE_BYTES);
        key.extend_from_slice(&version_bytes);
        payload.reserve_exact(expiry_bytes.len());
        payload.extend_from_slice(&expiry_bytes);
    }

    // Keep slice-major order. The last (usually only) slice takes the originals.
    entries.reserve(remaining.saturating_mul(bodies.len()));
    for &Change { asserts, slice: (from, to) } in changes {
        let finish = |(mut key, payload, summary): (Vec<u8>, Vec<u8>, Summary)| {
            ValidSlice { from, to }.append(&mut key);
            SignedEntry {
                key, version, at: stamp.0, time: stamp.1, sign: if asserts { Sign::Plus } else { Sign::Minus }, payload,
                summary,
            }
        };
        if remaining == 1 {
            postings.append_signed(entries, finish);
            return;
        }
        remaining -= 1;
        entries.extend(bodies.iter().map(|(key, payload, summary)| {
            let mut copy = Vec::with_capacity(key.len().saturating_add(SLICE_BYTES));
            copy.extend_from_slice(key);
            finish((copy, payload.clone(), summary.clone()))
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
    if let Some(image) = derive_w35_step::visible_put(put, lo, hi) {
        if let Some(stamp) = stamp {
            for target in indexes {
                let change = entry_changes::put(holding(&target.projection), replaced);
                let entries = match delta.get_mut(&target.key) {
                    Some(entries) => entries,
                    None => delta.entry(target.key.clone()).or_default(),
                };
                write_changes(target, stamp, &image, &[change], entries);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::{SumColumn, VersionId};
    use rtdb_storage_encoding::index_key::FieldValue;

    #[test]
    fn entry_order_uses_the_place_then_the_unescaped_id() {
        use rtdb_storage_encoding::index_key::ordered_component;
        let row = |place: &[u8], id: &[u8]| {
            let mut entry = ordered_component(place);
            entry.extend(ordered_component(id));
            entry_row(&entry, 0).unwrap()
        };
        assert!(row(b"a", b"\xff") < row(b"a\0", b"\0"));
        assert!(row(b"a\0", b"x") < row(b"a\0", b"x\0"));
        assert_eq!(row(b"a\0", b"x\0"), b"a\0\xff\0\x01x\0");
    }

    struct Image;

    impl RowImage for &Image {
        fn place(&self) -> &[u8] { b"a\0b" }
        fn id(&self) -> &[u8] { b"c\0d" }
        fn version(&self) -> VersionId { VersionId { iid: [9; 16], system_from: -7, version: 3, ordinal: 5 } }
        fn field(&self, column: &str) -> FieldValue<'_> {
            match column {
                "body" => FieldValue::Utf8("zinc blue blue"),
                "value" => FieldValue::Int64(-42),
                _ => FieldValue::Null,
            }
        }
    }

    impl ProjectableImage for Image {
        type Backfill = ();
        fn project<'a>(&'a self, _: &'a [()]) -> impl RowImage + 'a { self }
        fn expires(&self) -> Option<i64> { Some(71) }
    }

    #[test]
    fn a_batch_of_puts_reuses_sections_by_table_and_generation_including_empty_projections() {
        let target = |schema: &str, generation, kind| IndexTarget::unrouted(TableRef::new(schema, "docs"), generation, Projection {
            kind, partitions: vec![], filters: vec![], sums: vec![], typed_recipe: None,
        });
        let rows = || Kind::Ordered(Ordered::Rows { columns: vec!["value".into()] });
        let indexes = [
            target("app", 1, rows()), target("app", 2, rows()), target("archive", 1, rows()),
            target("app", 1, Kind::Vector {
                column: "missing".into(), dimensions: 2, encoding: crate::projection::VectorEncoding::Typed { model: None },
                router: crate::projection::RouterScheme::LearnedPerPartition,
            }),
        ];
        let mut delta = IndexDelta::new();
        for at in 1..=64 {
            let mut held = Vec::new();
            derive_event(&mut held, (0, 100), Some(Image), Some((at, 10)), &indexes, &mut delta);
            assert_eq!(held.len(), 1);
        }
        assert_eq!(delta.len(), indexes.len());
        for target in &indexes[..3] {
            let entries = &delta[&target.key];
            assert!(entries.iter().all(|entry| entry.sign == Sign::Plus));
            assert!(entries.iter().map(|entry| entry.at).eq(1..=64));
        }
        assert!(delta[&indexes[3].key].is_empty());
    }

    #[test]
    fn signed_text_slices_preserve_order_keys_payloads_and_summaries() {
        let target = IndexTarget::unrouted(TableRef::new("app", "docs"), 1, Projection {
            kind: Kind::Text { column: "body".into(), analyzer: rtdb_text::Analyzer::Simple },
            partitions: vec![], filters: vec!["value".into()], sums: vec![SumColumn::Int64("value".into())],
            typed_recipe: None,
        });
        let changes = [
            Change { asserts: false, slice: (-8, 10) },
            Change { asserts: true, slice: (-8, -2) },
            Change { asserts: false, slice: (6, 6) },
            Change { asserts: true, slice: (4, 10) },
            Change { asserts: true, slice: (8, 7) },
        ];
        let row = &Image;
        let version = row.version();
        let mut expected = Vec::new();
        for change in changes {
            let (from, to) = change.slice;
            if from >= to { continue; }
            for (mut key, mut payload, summary) in target.projection.derive(&row, &FlatRouting).entries {
                version.encode(&mut key);
                ValidSlice { from, to }.append(&mut key);
                payload.extend_from_slice(&71i64.to_be_bytes());
                let sign = if change.asserts { Sign::Plus } else { Sign::Minus };
                expected.push(SignedEntry { key, version, at: 5, time: 12, sign, payload, summary });
            }
        }
        assert_eq!(expected.len(), 9);
        let mut entries = Vec::new();
        write_changes(&target, (5, 12), row, &changes, &mut entries);
        assert_eq!(entries, expected);
        entries.clear();
        signed(&target, (5, 12), row, Sign::Minus, &[(-8, 10)], false, &mut entries);
        signed(&target, (5, 12), row, Sign::Plus, &[(-8, -2), (6, 6), (4, 10), (8, 7)], false, &mut entries);
        signed(&target, (5, 12), row, Sign::Minus, &[(9, 9)], false, &mut entries);
        assert_eq!(entries, expected);
    }
}
