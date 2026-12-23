//! Signed section derivation and ordered projection keys.

use rtdb_value::{error::Result, id::TableRef, index_key::KeyRange};

use crate::{
    projection::{FlatRouting, Kind, Ordered, Projection, RowImage, VectorRouting, VersionId},
    router::CommittedRouter,
    section::{IndexDelta, IndexRead, ScanDirection, SectionKey, Sign, SignedEntry, ValidSlice},
};

pub mod claim;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod coverage;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod ended;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
pub mod moves;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod row_changes;
mod timeline;

pub use coverage::ValidCoverage;
pub use timeline::{Edit, Timeline};

/// Adapts a stored row version for the shared valid-time index derivation.
pub trait ProjectableImage {
    type Backfill;

    fn project<'a>(&'a self, added: &'a [Self::Backfill]) -> impl RowImage + 'a;
    fn expires(&self) -> Option<i64>;
}

/// The storage key of the row an ordered index entry over `arity` columns names: its place, then after the values, its
/// ordered id.
pub fn entry_row(entry: &[u8], arity: usize) -> Option<Vec<u8>> {
    let (place, mut rest) = rtdb_value::index_key::split_ordered_place_cow(entry)?;
    for _ in 0..arity {
        rest = rtdb_value::index_key::skip_ordered_field(rest)?;
    }
    let (id, trailing) = rtdb_value::index_key::split_ordered_place_cow(rest)?;
    (trailing.is_empty() && !id.is_empty()).then(|| rtdb_value::place::row_key(&place, &id))
}

/// The ordered entry key before its version and valid-time suffix.
pub fn sliced_entry_key(entry: &[u8]) -> Option<&[u8]> {
    let (key, _) = ValidSlice::split(entry)?;
    key.get(..key.len().checked_sub(VersionId::ENCODED)?)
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
        .filter(move |key| previous.replace(*key) != Some(*key))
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
        if self.key.table != scope.table || self.key.identity != scope.projection || self.key.generation != scope.table_generation {
            return Err(crate::router::invalid_record());
        }
        IndexTarget::routed(self.projection.clone(), self.added, router)
    }

    fn routed(projection: Projection, added: &'a [B], router: &'a CommittedRouter) -> Result<Self> {
        if !matches!(projection.kind, Kind::Vector { dimensions, .. } if usize::from(dimensions) == router.model.dimensions()) {
            return Err(crate::router::invalid_record());
        }
        Ok(Self { projection, added, router: Some(router), key: router.key.clone() })
    }
}

/// One version's entries for the valid-time slices that an event asserts or ends.
pub fn signed<I: ProjectableImage>(
    target: &IndexTarget<'_, I::Backfill>, stamp: (u64, i64), image: &I, sign: Sign, slices: &[(i64, i64)], whole: bool,
    entries: &mut Vec<SignedEntry>,
) {
    signed_change(target, stamp, image, (sign, slices), std::iter::empty(), whole, entries);
}

/// Retraction and surviving edges share the same version, projection and routing decision.
fn signed_change<I: ProjectableImage>(
    target: &IndexTarget<'_, I::Backfill>, stamp: (u64, i64), image: &I,
    (sign, slices): (Sign, &[(i64, i64)]), surviving: impl Iterator<Item = (i64, i64)>, whole: bool, entries: &mut Vec<SignedEntry>,
) {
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
        let derived = projection.derive(&projected, routing);
        let version = projected.version();
        let folded = matches!(projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. }));
        let all_time = [(i64::MIN, i64::MAX)];
        let slices = if folded { &all_time[..] } else { slices };
        let expiry = if folded { i64::MAX } else { image.expires().unwrap_or(i64::MAX) };
        let changes = slices.iter().map(|&slice| (sign, slice))
            .chain(surviving.map(|slice| (Sign::Plus, slice)));
        for (sign, (from, to)) in changes {
            if from >= to { continue; }
            entries.extend(derived.entries.iter().map(|(key, payload, summary)| {
                let mut key = key.clone();
                version.encode(&mut key);
                ValidSlice { from, to }.append(&mut key);
                let mut payload = payload.clone();
                payload.extend_from_slice(&expiry.to_be_bytes());
                SignedEntry {
                    key, version, at: stamp.0, time: stamp.1, sign, payload, summary: summary.clone(),
                }
            }));
        }
    } else if whole {
        let (before, after) = match sign {
            Sign::Minus => (Some(&projected as &dyn RowImage), None),
            Sign::Plus => (None, Some(&projected as &dyn RowImage)),
        };
        entries.extend(projection.delta(stamp, before, after, routing));
    }
}

pub fn carries_valid_slices(projection: &Projection) -> bool {
    matches!(projection.kind, Kind::Text { .. } | Kind::SqlText { .. } | Kind::Vector { .. } | Kind::Spatial { .. }) || whole_slices(projection)
}

pub fn whole_slices(projection: &Projection) -> bool {
    matches!(projection.kind, Kind::Ordered(Ordered::Total { .. } | Ordered::KeptTotal { .. }
        | Ordered::ExpiryFoldedTotal { .. } | Ordered::TotalClearance { .. } | Ordered::SlicedRows { .. } | Ordered::SqlRows { .. }))
}

/// Apply an event over the same timeline for write, history replay and file repair.
#[allow(clippy::indexing_slicing, reason = "`ended::ended` gives a run inside `remaining`; Verus proves it.")]
pub fn derive_event<I: ProjectableImage>(
    held: &mut Vec<Asserted<I>>, replaced: (i64, i64), put: Option<I>, stamp: Option<(u64, i64)>,
    indexes: &[IndexTarget<'_, I::Backfill>], delta: &mut IndexDelta,
) {
    let (lo, hi) = replaced;
    held.retain_mut(|version| {
        let remaining = &mut version.remaining;
        // Every interior slice ends completely. Only the two outside edges can survive.
        let Some(ended) = ended::ended(remaining, lo, hi) else { return true; };
        let asserted = &remaining[ended.start..ended.end];
        if let Some(stamp) = stamp {
            let removed = ended.whole(remaining.len());
            let at_stamp = std::cell::LazyCell::new(|| {
                lo <= stamp.1 && stamp.1 < hi && contains_instant(asserted, stamp.1)
            });
            for target in indexes {
                let entries = delta.entry(target.key.clone()).or_default();
                if matches!(target.projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. })) {
                    if *at_stamp {
                        signed(target, stamp, &version.image, Sign::Minus, asserted, true, entries);
                    }
                } else if carries_valid_slices(&target.projection) {
                    signed_change(target, stamp, &version.image, (Sign::Minus, asserted), ended.surviving(), true, entries);
                } else if removed {
                    signed(target, stamp, &version.image, Sign::Minus, asserted, true, entries);
                }
            }
        }
        remaining.splice(ended.start..ended.end, ended.surviving());
        !remaining.is_empty()
    });
    // A put over no instant shows no row, so nothing would ever retract what it asserted.
    if let Some(image) = put.filter(|_| lo < hi) {
        let remaining = vec![replaced];
        if let Some(stamp) = stamp {
            for target in indexes {
                signed(target, stamp, &image, Sign::Plus, &remaining, true, delta.entry(target.key.clone()).or_default());
            }
        }
        held.push(Asserted { image, remaining });
    }
}

fn contains_instant(slices: &[(i64, i64)], at: i64) -> bool {
    let next = slices.partition_point(|&(from, _)| from <= at);
    next.checked_sub(1).and_then(|last| slices.get(last)).is_some_and(|&(_, to)| at < to)
}

#[test]
fn folded_expiry_uses_the_predecessor_end_even_inside_the_outer_span() {
    let slices = [(-8, -4), (1, 3), (6, 9)];
    for at in -10..=10 {
        assert_eq!(contains_instant(&slices, at), slices.iter().any(|&(lo, hi)| lo <= at && at < hi));
    }
}
