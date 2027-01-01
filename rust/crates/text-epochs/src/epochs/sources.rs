//! Numeric source-version history for cut-bound text statistics.

#[path = "sources_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sources_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use imbl::{OrdMap, OrdSet};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use super::{CorpusDelta, ErasePartition, PartitionDelta, SampleSubtraction, StatisticsAxis, TextLabel, invalid};
use crate::epochs_step;
use rtdb_index::projection::VersionId;

pub type SourceDeltas = BTreeMap<VersionId, (TextLabel, PartitionDelta)>;

/// The sources retired at an erase cut and the ordinary signed changes at the same place and cut.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceErase {
    pub retired: BTreeSet<VersionId>,
    pub changes: SourceDeltas,
}

impl SourceErase {
    /// Every row of which this erase retires or changes a version.
    pub fn rows(&self) -> BTreeSet<[u8; 16]> {
        self.retired.iter().map(|version| version.iid).chain(changed_rows(&self.changes)).collect()
    }
}

/// Every row of which `changes` changes a version.
pub fn changed_rows(changes: &SourceDeltas) -> BTreeSet<[u8; 16]> { changes.keys().map(|version| version.iid).collect() }

/// Recorded histories and the first pending boundary of each scheduled version.
/// Two versions of the same row can share a boundary and be retired independently.
#[derive(Clone, Debug, Default)]
pub(super) struct Sources(OrdMap<VersionId, Arc<Source>>, OrdSet<(i64, VersionId)>);

impl Serialize for Sources {
    fn serialize<S: serde::Serializer>(&self, output: S) -> std::result::Result<S::Ok, S::Error> {
        output.serialize_newtype_struct("Sources", &self.0)
    }
}

impl<'de> Deserialize<'de> for Sources {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename = "Sources")]
        struct SourceHistories(OrdMap<VersionId, Arc<Source>>);

        let SourceHistories(records) = SourceHistories::deserialize(input)?;
        let boundaries = records.iter().filter_map(|(&version, source)| Some((source.first_boundary()?, version))).collect();
        Ok(Self(records, boundaries))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Source {
    label: TextLabel,
    // Path copying a history shares the immutable term and deadline maps of earlier samples.
    images: OrdMap<Version, Arc<PartitionDelta>>,
}

impl Sources {
    fn install_source(&mut self, version: VersionId, source: Arc<Source>) {
        let after = source.first_boundary();
        let before = self.0.insert(version, source).and_then(|held| held.first_boundary());
        self.move_boundary(version, before, after);
    }

    fn move_boundary(&mut self, version: VersionId, before: Option<i64>, after: Option<i64>) {
        if before == after { return; }
        if let Some(at) = before { self.1.remove(&(at, version)); }
        if let Some(at) = after { self.1.insert((at, version)); }
    }

    /// Each key in a seed names its first and only image at this cut.
    pub(super) fn seeded(at: Version, changes: SourceDeltas) -> Result<Self> {
        let mut history = Self::default();
        for (version, (label, image)) in changes {
            if let Some(image) = Source::checked_image(None, image, SourceScope::Whole)? {
                let images = OrdMap::unit(at, Arc::new(image));
                history.install_source(version, Arc::new(Source { label, images }));
            }
        }
        Ok(history)
    }

    pub(super) fn iids(&self) -> impl Iterator<Item = [u8; 16]> + '_ {
        self.0.keys().map(|version| version.iid)
    }

    pub(super) fn is_empty(&self) -> bool { self.0.is_empty() }

    /// Whether no recorded row version counts now or begins to count at a later valid time.
    pub(super) fn count_nothing(&self) -> bool {
        self.0.values().all(|source| source.current().is_none_or(|image| *image == PartitionDelta::default()))
    }

    /// Marks requested labels still held by any row version, including a retracted one.
    pub(super) fn mark_held_labels(&self, labels: &mut BTreeMap<TextLabel, bool>) {
        let mut missing = labels.len();
        for source in self.0.values() {
            if missing == 0 { break; }
            if let Some(held) = labels.get_mut(&source.label)
                && !*held
            {
                *held = true;
                missing -= 1;
            }
        }
    }

    pub(super) fn contains(&self, version: VersionId) -> bool {
        self.0.contains_key(&version)
    }

    fn records_of(&self, iid: [u8; 16]) -> impl Iterator<Item = (VersionId, &Source)> + '_ {
        let first = VersionId { iid, system_from: i64::MIN, version: 0, ordinal: 0 };
        let last = VersionId { iid, system_from: i64::MAX, version: u64::MAX, ordinal: u64::MAX };
        self.0.range(first..=last).map(|(version, source)| (*version, source.as_ref()))
    }

    pub(super) fn versions_of(&self, iid: [u8; 16]) -> impl Iterator<Item = VersionId> + '_ {
        self.records_of(iid).map(|(version, _)| version)
    }

    pub(super) fn replace_rows(
        &self, rows: &BTreeSet<rtdb_storage_encoding::id::Iid>, mut observed: SourceDeltas,
    ) -> Result<SourceDeltas> {
        for (version, source) in rows.iter().flat_map(|iid| self.records_of(iid.0)) {
            let Some(previous) = source.current() else { continue; };
            let (label, delta) = observed.entry(version).or_insert_with(|| (source.label, PartitionDelta::default()));
            if *label != source.label { return Err(invalid()); }
            delta.subtract(previous.edits());
        }
        Self::retain_changes(&mut observed);
        Ok(observed)
    }

    fn retain_changes(observed: &mut SourceDeltas) {
        observed.retain(|_, (_, delta)| {
            delta.remove_zeros();
            *delta != PartitionDelta::default()
        });
    }

    pub(super) fn due_rows(&self, time: i64) -> BTreeSet<[u8; 16]> {
        self.1.iter().take_while(|(at, _)| sources_step::is_due(Some(*at), time))
            .map(|(_, version)| version.iid).collect()
    }

    pub(super) fn erase(
        &self, at: Version, edit: &SourceErase,
    ) -> Result<(Self, BTreeMap<TextLabel, ErasePartition>)> {
        self.erase_with(at, edit, SourceScope::Whole)
    }

    fn erase_with(
        &self, at: Version, edit: &SourceErase, scope: SourceScope,
    ) -> Result<(Self, BTreeMap<TextLabel, ErasePartition>)> {
        let last = at.previous().ok_or_else(invalid)?;
        let mut next = self.clone();
        next.apply_with(at, &edit.changes, scope)?;
        let mut corrections = by_label(&edit.changes).into_iter().map(|(label, live)| {
            (label, ErasePartition { live, published: Vec::new() })
        }).collect::<BTreeMap<_, _>>();
        for version in &edit.retired {
            if let Some(previous) = self.0.get(version) {
                Self::retire_images(previous, last, scope, &mut corrections)?;
            }
            next.remove_live(version, &mut corrections);
        }
        // A missing counter and a zero counter contribute the same amount to the next subtraction.
        // Sweep the combined maps once, even when every retired document added a different term.
        if !edit.retired.is_empty() {
            for correction in corrections.values_mut() { correction.live.remove_zeros(); }
        }
        Ok((next, corrections))
    }

    fn remove_live(&mut self, version: &VersionId, corrections: &mut BTreeMap<TextLabel, ErasePartition>) {
        if let Some(erased) = self.0.remove(version)
            && let Some(live) = erased.current()
        {
            let delta = &mut corrections.entry(erased.label).or_default().live;
            delta.subtract(live.edits());
            self.move_boundary(*version, erased.first_boundary(), None);
        }
    }

    fn retire_images(previous: &Source, last: Version, scope: SourceScope, corrections: &mut BTreeMap<TextLabel, ErasePartition>) -> Result<()> {
        let mut images = previous.images.iter().peekable();
        let corrections = &mut corrections.entry(previous.label).or_default().published;
        while let Some((&from, image)) = images.next() {
            let successor = images.peek().map(|(at, _)| at.0);
            let through = sources_step::subtraction_through(from.0, successor, last.0).ok_or_else(invalid)?;
            image.subtractions(from, Version(through), scope, corrections)?;
        }
        Ok(())
    }

    pub(super) fn apply(&mut self, at: Version, changes: &SourceDeltas) -> Result<()> {
        self.apply_with(at, changes, SourceScope::Whole)
    }

    /// [`Self::apply`] for one owner's partial of a shared place (SHARD-v2 R57 §3.1): a row moved to this owner may retract
    /// here what another owner asserted, so a record's image may be the negative of a document.
    pub(super) fn apply_signed(&mut self, at: Version, changes: &SourceDeltas) -> Result<()> {
        self.apply_with(at, changes, SourceScope::Owner)
    }

    /// [`Self::erase`] over signed records: each retired record's whole signed contribution over its own sample intervals,
    /// a negative image giving back what another owner's positive one subtracts (SHARD-v2 R57 §3.1, the R51 seam).
    pub(super) fn erase_signed(
        &self, at: Version, edit: &SourceErase,
    ) -> Result<(Self, BTreeMap<TextLabel, ErasePartition>)> {
        self.erase_with(at, edit, SourceScope::Owner)
    }

    fn apply_with(&mut self, at: Version, changes: &SourceDeltas, scope: SourceScope) -> Result<()> {
        for (&version, (label, delta)) in changes {
            let mut source = self.0.get(&version).map_or_else(
                || Source { label: *label, images: OrdMap::new() },
                |source| source.as_ref().clone(),
            );
            if let Some(image) = source.changed_by(at, *label, delta, scope)? {
                source.images.insert(at, Arc::new(image));
                self.install_source(version, Arc::new(source));
            }
        }
        Ok(())
    }

    /// The sum, by label, of every record's current image: the share the records hold.
    pub(super) fn totals(&self) -> BTreeMap<TextLabel, PartitionDelta> {
        let mut totals = BTreeMap::<_, PartitionDelta>::new();
        for source in self.0.values() {
            if let Some(image) = source.current() { totals.entry(source.label).or_default().accumulate(image); }
        }
        totals
    }

    pub(super) fn rewind(&self, cap: Version) -> Self {
        let mut next = self.clone();
        for (version, source) in &self.0 {
            if source.images.get_max().is_some_and(|(at, _)| *at <= cap) { continue; }
            let images = source.images.range(..=cap).map(|(at, image)| (*at, Arc::clone(image))).collect::<OrdMap<_, _>>();
            if images.is_empty() {
                next.0.remove(version);
                next.move_boundary(*version, source.first_boundary(), None);
            } else {
                next.install_source(*version, Arc::new(Source { label: source.label, images }));
            }
        }
        next
    }

    pub(super) fn restored(&self, at: Version, successor: &Self) -> Self {
        let mut next = self.clone();
        let empty = Arc::new(PartitionDelta::default());
        for (version, previous) in &self.0 {
            let image = successor.0.get(version).and_then(|source| source.current_image()).unwrap_or(&empty);
            if previous.current_image() != Some(image) {
                let mut source = previous.as_ref().clone();
                source.images.insert(at, Arc::clone(image));
                next.install_source(*version, Arc::new(source));
            }
        }
        self.append_new(successor, &mut next);
        next
    }

    fn append_new(&self, successor: &Self, next: &mut Self) {
        for (version, source) in &successor.0 {
            if !self.0.contains_key(version) {
                next.install_source(*version, Arc::clone(source));
            }
        }
    }

    pub(super) fn valid(&self, since: Version, through: Version, labelled: bool) -> bool {
        self.0.values().all(|source| {
            sources_step::may_stand(labelled, source.label.is_some(), !source.images.is_empty())
                && source.images.iter().all(|(at, image)| {
                    sources_step::covers(since.0, through.0, at.0) && SourceScope::Whole.valid_image(image)
                })
        })
    }
}

impl PartitionDelta {
    fn subtractions(&self, from: Version, through: Version, scope: SourceScope, out: &mut Vec<SampleSubtraction>) -> Result<()> {
        let mut add = |axis, count| {
            if scope.admits_count(count) { out.push(SampleSubtraction { axis, from, through, count }); }
        };
        add(StatisticsAxis::Documents, self.corpus.documents);
        add(StatisticsAxis::Length, self.corpus.length);
        for (term, &count) in &self.corpus.frequencies {
            add(StatisticsAxis::Frequency(term.as_slice().try_into().map_err(|_| invalid())?), count);
        }
        Ok(())
    }

}

impl Source {
    fn current_image(&self) -> Option<&Arc<PartitionDelta>> {
        self.images.get_max().map(|(_, image)| image)
    }

    fn current(&self) -> Option<&PartitionDelta> {
        self.current_image().map(Arc::as_ref)
    }

    fn first_boundary(&self) -> Option<i64> {
        self.current().and_then(|image| image.expiries.first_key_value()).map(|(&boundary, _)| boundary)
    }

    /// The image that `delta` makes of the current one at `at`, where it differs from it.
    fn changed_by(&self, at: Version, label: TextLabel, delta: &PartitionDelta, scope: SourceScope) -> Result<Option<PartitionDelta>> {
        let last = self.images.get_max();
        if !sources_step::takes_record(self.label == label, last.map(|(previous, _)| previous.0), at.0) { return Err(invalid()); }
        let previous = last.map(|(_, image)| image.as_ref());
        let mut image = previous.cloned().unwrap_or_default();
        image.accumulate(delta);
        Self::checked_image(previous, image, scope)
    }

    fn checked_image(previous: Option<&PartitionDelta>, mut image: PartitionDelta, scope: SourceScope) -> Result<Option<PartitionDelta>> {
        image.remove_zeros();
        if !scope.valid_image(&image) { return Err(invalid()); }
        let unchanged = previous.map(|previous| *previous == image);
        Ok(sources_step::changes_image(unchanged, image == PartitionDelta::default()).then_some(image))
    }
}

pub fn by_label(sources: &SourceDeltas) -> BTreeMap<TextLabel, PartitionDelta> {
    let mut changes = BTreeMap::<_, PartitionDelta>::new();
    for (label, delta) in sources.values() {
        changes.entry(*label).or_default().accumulate(delta);
    }
    changes.retain(|_, delta| {
        delta.remove_zeros();
        *delta != PartitionDelta::default()
    });
    changes
}

#[derive(Clone, Copy)]
enum SourceScope { Whole, Owner }

impl SourceScope {
    fn admits_count(self, count: i128) -> bool {
        epochs_step::source_scope_admits_count(matches!(self, Self::Whole), count)
    }

    fn valid_image(self, image: &PartitionDelta) -> bool {
        let CorpusDelta { documents, length, frequencies } = &image.corpus;
        epochs_step::source_header_valid(
            sources_step::counts_one_document(*documents, self.admits_count(sources_step::sign(*documents))),
            sources_step::length_agrees(*length, *documents),
        )
            && frequencies.iter().all(|(term, count)| sources_step::term_agrees(term.len(), *count, *documents))
            // Future valid-time boundaries are separate from the source's live document at this clock.
            && image.expiries.values().all(|&count| self.admits_count(count))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_boundaries(sources: &Sources) {
        let expected = sources.0.iter().filter_map(|(&version, source)| {
            let first = source.current()?.expiries.keys().next()?;
            Some((*first, version))
        }).collect::<BTreeSet<_>>();
        assert!(sources.1.iter().eq(expected.iter()));
        for time in [i64::MIN, -6, -5, -4, 0, 7, 8, 249, 250, 300, i64::MAX] {
            let due = sources.0.iter().filter(|(_, source)| sources_step::is_due(source.first_boundary(), time))
                .map(|(version, _)| version.iid).collect::<BTreeSet<_>>();
            assert_eq!(sources.due_rows(time), due);
        }
        let bytes = bincode::serialize(sources).unwrap();
        assert_eq!(bytes, bincode::serialize(&sources.0).unwrap());
        let reopened: Sources = bincode::deserialize(&bytes).unwrap();
        assert_eq!(reopened.1, sources.1);
    }

    #[test]
    fn first_boundaries_follow_independent_versions_through_erase_rewind_and_restore() -> Result<()> {
        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 1, ordinal: 0 };
        let twin = VersionId { ordinal: 1, ..row(1) };
        let image = |changes: &[(i64, i128)]| (None, PartitionDelta {
            expiries: changes.iter().copied().collect(), ..PartitionDelta::default()
        });
        let mut seed: SourceDeltas = (2..=100).map(|id| (row(id), image(&[(i64::MAX, 1)]))).collect();
        seed.insert(row(0), image(&[(i64::MIN, 1), (7, 2)]));
        seed.insert(row(1), image(&[(-5, 1)]));
        seed.insert(twin, image(&[(-5, 1)]));
        let before = Sources::seeded(Version(10), seed)?;
        check_boundaries(&before);
        let mut updated = before.clone();
        updated.apply(Version(12), &BTreeMap::from([(row(0), image(&[(7, -1)]))]))?;
        assert!(updated.1.ptr_eq(&before.1));
        updated.apply(Version(15), &BTreeMap::from([
            (row(0), image(&[(i64::MIN, -1)])), (row(2), image(&[(i64::MAX, -1)])), (row(101), image(&[(8, 1)])),
        ]))?;
        check_boundaries(&updated);
        let erase = SourceErase {
            retired: BTreeSet::from([twin, row(101)]),
            changes: BTreeMap::from([(twin, image(&[(-5, -1), (0, 1)]))]),
        };
        let (remaining, _) = updated.erase(Version(20), &erase)?;
        check_boundaries(&remaining);
        assert_eq!(remaining.due_rows(0), BTreeSet::from([row(1).iid]));
        assert_eq!(remaining.due_rows(7), BTreeSet::from([row(0).iid, row(1).iid]));
        let capped = updated.rewind(Version(12));
        assert_eq!(capped.1, before.1);
        check_boundaries(&updated.rewind(Version(9)));
        check_boundaries(&capped.restored(Version(30), &updated));
        check_boundaries(&updated.restored(Version(30), &remaining));
        check_boundaries(&before);
        Ok(())
    }

    #[test]
    fn seeding_moves_valid_images_and_matches_a_first_application() -> Result<()> {
        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 1, ordinal: 0 };
        let image = PartitionDelta {
            corpus: CorpusDelta {
                documents: 1, length: 5, frequencies: BTreeMap::from([(vec![1; 32], 1), (vec![2; 32], 0)]),
            },
            expiries: BTreeMap::from([(5, 0), (600, 1)]),
        };
        let boundary = PartitionDelta { expiries: BTreeMap::from([(7, 2)]), ..PartitionDelta::default() };
        let empty = PartitionDelta { expiries: BTreeMap::from([(0, 0)]), ..PartitionDelta::default() };
        let seed = BTreeMap::from([
            (row(0), (None, image.clone())), (row(1), (None, image)), (row(2), (Some([2; 32]), boundary)),
            (row(3), (Some([3; 32]), empty)),
        ]);
        let terms = |image: &PartitionDelta| image.corpus.frequencies.keys().next().unwrap().as_ptr();
        let first = terms(&seed[&row(0)].1);
        let totals = by_label(&seed);
        let mut applied = Sources::default();
        applied.apply(Version(7), &seed)?;
        let seeded = Sources::seeded(Version(7), seed)?;
        assert_eq!(terms(seeded.0[&row(0)].current().unwrap()), first);
        assert_eq!(seeded.totals(), totals);
        assert_eq!(bincode::serialize(&seeded).unwrap(), bincode::serialize(&applied).unwrap());
        assert!(!seeded.contains(row(3)));
        let bad = PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 1, frequencies: BTreeMap::from([(vec![0; 31], 1)]) },
            ..PartitionDelta::default()
        };
        assert!(Sources::seeded(Version(7), BTreeMap::from([(row(4), (None, bad))])).is_err());
        Ok(())
    }

    #[test]
    fn row_replacement_visits_every_version_of_only_the_selected_rows() -> Result<()> {
        use rtdb_storage_encoding::id::Iid;
        let iid = [1; 16];
        let first = VersionId { iid, system_from: i64::MIN, version: 0, ordinal: 0 };
        let last = VersionId { iid, system_from: i64::MAX, version: u64::MAX, ordinal: u64::MAX };
        let before = VersionId { iid: [0; 16], ..last };
        let after = VersionId { iid: [2; 16], ..first };
        let label = Some([9; 32]);
        let delta = |sign| PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: 5 * sign, frequencies: BTreeMap::from([(vec![7; 32], sign)]) },
            expiries: BTreeMap::from([(250, sign)]),
        };
        let mut sources = Sources::default();
        let seed = [before, first, last, after].map(|version| (version, (label, delta(1))));
        sources.apply(Version(10), &BTreeMap::from(seed))?;
        let rows = BTreeSet::from([Iid(iid), Iid([3; 16])]);
        assert_eq!(sources.versions_of(iid).collect::<Vec<_>>(), [first, last]);
        let observed = BTreeMap::from([(first, (label, delta(1)))]);
        assert_eq!(sources.replace_rows(&rows, observed)?, BTreeMap::from([(last, (label, delta(-1)))]));
        let wrong = BTreeMap::from([(last, (None, delta(1)))]);
        assert!(sources.replace_rows(&rows, wrong).is_err());
        assert_eq!(sources.totals()[&label].corpus.documents, 4);
        Ok(())
    }

    #[test]
    fn borrowed_source_deltas_retain_zeros_until_the_whole_label_is_folded() {
        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 1, ordinal: 0 };
        let delta = |sign| PartitionDelta {
            corpus: CorpusDelta {
                documents: sign, length: 7 * sign, frequencies: BTreeMap::from([(vec![7; 32], sign), (vec![8; 32], 0)]),
            },
            expiries: BTreeMap::from([(i64::MIN, 0), (i64::MAX, sign)]),
        };
        let first = delta(1);
        let mut sum = PartitionDelta::default();
        sum.accumulate(&first);
        assert_eq!(sum, first);
        sum.accumulate(&delta(-1));
        assert_eq!(sum, delta(0));
        let label = Some([9; 32]);
        let changes = BTreeMap::from([
            (row(1), (None, first)), (row(2), (label, delta(-1))), (row(3), (None, delta(-1))),
        ]);
        let mut expected = delta(-1);
        expected.remove_zeros();
        assert_eq!(by_label(&changes), BTreeMap::from([(label, expected)]));
        assert_eq!(changes[&row(1)].1, delta(1));
        assert_eq!(changes[&row(2)].1, delta(-1));
    }

    #[test]
    fn extending_and_rewinding_share_prior_images_and_serialize_the_ordered_samples() -> Result<()> {
        let version = VersionId { iid: [1; 16], system_from: 100, version: 1, ordinal: 0 };
        let label: TextLabel = Some([2; 32]);
        let change = |sign| PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: 5 * sign, frequencies: BTreeMap::from([(vec![7; 32], sign)]) },
            expiries: BTreeMap::from([(250, sign)]),
        };
        let mut sources = Sources::default();
        let mut expected = BTreeMap::new();
        for at in 1..=70 {
            let before = sources.clone();
            let add = at % 2 == 1;
            sources.apply(Version(at), &BTreeMap::from([(version, (label, change(if add { 1 } else { -1 })))]))?;
            if let Some(previous) = before.0.get(&version) {
                let last = Version(at - 1);
                assert!(Arc::ptr_eq(&previous.images[&last], &sources.0[&version].images[&last]));
                assert_eq!(previous.images.get_max().unwrap().0, last);
            }
            expected.insert(Version(at), if add { change(1) } else { PartitionDelta::default() });
        }
        let capped = sources.rewind(Version(35));
        for (at, image) in &capped.0[&version].images {
            assert!(Arc::ptr_eq(image, &sources.0[&version].images[at]));
        }
        assert_eq!(capped.0[&version].images.len(), 35);
        let bytes = bincode::serialize(&sources).unwrap();
        assert_eq!(bytes, bincode::serialize(&BTreeMap::from([(version, (label, expected))])).unwrap());
        let reopened: Sources = bincode::deserialize(&bytes).unwrap();
        assert!(reopened.valid(Version(1), Version(70), true));
        assert_eq!(bincode::serialize(&reopened).unwrap(), bytes);
        Ok(())
    }

    #[test]
    fn rewind_shares_complete_histories_clips_spanning_ones_and_drops_future_sources() -> Result<()> {
        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 1, ordinal: 0 };
        let delta = |documents| PartitionDelta {
            corpus: CorpusDelta { documents, length: 5 * documents, frequencies: BTreeMap::from([(vec![7; 32], documents)]) },
            expiries: BTreeMap::from([(250, documents)]),
        };
        let mut sources = Sources::default();
        sources.apply(Version(10), &BTreeMap::from([(row(1), (None, delta(1))), (row(2), (None, delta(1)))]))?;
        sources.apply(Version(20), &BTreeMap::from([(row(2), (None, delta(-1))), (row(3), (None, delta(1)))]))?;

        assert!(sources.rewind(Version(9)).is_empty());
        assert!(sources.rewind(Version(20)).0.ptr_eq(&sources.0));
        let capped = sources.rewind(Version(10));
        assert!(Arc::ptr_eq(&capped.0[&row(1)], &sources.0[&row(1)]));
        assert_eq!(capped.0[&row(2)].current(), Some(&delta(1)));
        assert!(!capped.contains(row(3)));
        assert!(capped.valid(Version(10), Version(10), false));

        let restored = capped.restored(Version(30), &sources);
        assert!(Arc::ptr_eq(&restored.0[&row(1)], &sources.0[&row(1)]));
        assert_eq!(*restored.0[&row(2)].images[&Version(10)], delta(1));
        assert_eq!(*restored.0[&row(2)].images[&Version(30)], PartitionDelta::default());
        assert!(Arc::ptr_eq(&restored.0[&row(2)].images[&Version(30)], &sources.0[&row(2)].images[&Version(20)]));
        assert!(Arc::ptr_eq(&restored.0[&row(3)], &sources.0[&row(3)]));
        assert_eq!(restored.totals(), sources.totals());
        assert_eq!(sources.0[&row(2)].images.get_max().unwrap().0, Version(20));
        Ok(())
    }

    #[test]
    fn erasure_stops_each_signed_image_before_its_successor_or_the_erase_cut() -> Result<()> {
        let version = VersionId { iid: [1; 16], system_from: 100, version: 0, ordinal: 2 };
        let changes = |documents| BTreeMap::from([(version, (None, PartitionDelta {
            corpus: CorpusDelta { documents, ..CorpusDelta::default() },
            ..PartitionDelta::default()
        }))]);
        let mut sources = Sources::default();
        sources.apply_signed(Version(10), &changes(1))?;
        sources.apply_signed(Version(11), &changes(-2))?;
        let erase = SourceErase { retired: BTreeSet::from([version]), changes: SourceDeltas::new() };
        assert!(sources.erase_signed(Version(11), &erase).is_err());
        let (remaining, correction) = sources.erase_signed(Version(14), &erase)?;
        assert!(remaining.is_empty());
        assert_eq!(correction[&None].live.corpus.documents, 1);
        assert_eq!(correction[&None].published, [
            SampleSubtraction { axis: StatisticsAxis::Documents, from: Version(10), through: Version(10), count: 1 },
            SampleSubtraction { axis: StatisticsAxis::Documents, from: Version(11), through: Version(13), count: -1 },
        ]);
        Ok(())
    }

    #[test]
    fn retiring_many_documents_nets_terms_and_deadlines_once_per_label() -> Result<()> {
        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 1, ordinal: 0 };
        let document = |id: u8| PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 3, frequencies: BTreeMap::from([(vec![id; 32], 1)]) },
            expiries: BTreeMap::from([(i64::from(id) + 200, 1)]),
        };
        let label = Some([9; 32]);
        let mut sources = Sources::default();
        let mut seed: SourceDeltas = (0..64).map(|id| (row(id), (None, document(id)))).collect();
        seed.insert(row(64), (label, document(64)));
        sources.apply(Version(10), &seed)?;
        let edit = SourceErase {
            retired: seed.keys().copied().collect(),
            changes: BTreeMap::from([(row(65), (None, document(0))), (row(66), (label, document(64)))]),
        };
        let (remaining, corrections) = sources.erase(Version(20), &edit)?;
        assert_eq!(remaining.totals(), by_label(&edit.changes));
        assert_eq!(corrections[&label].live, PartitionDelta::default());
        assert_eq!(corrections[&label].published.len(), 3);
        let correction = &corrections[&None];
        assert_eq!(correction.published.len(), 64 * 3);
        assert!(correction.published.iter().all(|step| (step.from, step.through) == (Version(10), Version(19))));
        assert_eq!((correction.live.corpus.documents, correction.live.corpus.length), (-63, -189));
        assert_eq!(correction.live.corpus.frequencies, (1..64).map(|id| (vec![id; 32], -1)).collect::<BTreeMap<_, _>>());
        assert_eq!(correction.live.expiries, (201..264).map(|at| (at, -1)).collect::<BTreeMap<_, _>>());
        assert_eq!(sources.totals(), by_label(&seed));
        Ok(())
    }

    #[test]
    fn an_owner_records_signed_boundaries_without_a_live_document() -> Result<()> {
        let version = VersionId { iid: [1; 16], system_from: 100, version: 0, ordinal: 2 };
        let boundaries = PartitionDelta {
            corpus: CorpusDelta::default(),
            expiries: BTreeMap::from([(250, -1), (300, 2)]),
        };
        let changes = BTreeMap::from([(version, (None, boundaries.clone()))]);
        let mut sources = Sources::default();
        assert!(sources.clone().apply(Version(10), &changes).is_err());
        sources.apply_signed(Version(10), &changes)?;
        assert_eq!(sources.totals()[&None], boundaries);
        check_boundaries(&sources);

        let erase = SourceErase { retired: BTreeSet::from([version]), changes: SourceDeltas::new() };
        let (remaining, correction) = sources.erase_signed(Version(20), &erase)?;
        assert!(remaining.totals().is_empty());
        check_boundaries(&remaining);
        assert!(correction[&None].published.is_empty());
        assert_eq!(correction[&None].live.expiries, BTreeMap::from([(250, 1), (300, -2)]));
        Ok(())
    }

    #[test]
    fn a_retracted_source_retains_its_prior_numeric_contribution_at_the_restore_cap() -> Result<()> {
        let version = VersionId { iid: [1; 16], system_from: 100, version: 0, ordinal: 2 };
        let label = Some([2; 32]);
        let term = [3; 32].to_vec();
        let delta = |sign| PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: 4 * sign, frequencies: BTreeMap::from([(term.clone(), sign)]) },
            expiries: BTreeMap::from([(250, sign)]),
        };
        let mut sources = Sources::default();
        sources.apply(Version(10), &BTreeMap::from([(version, (label, delta(1)))]))?;
        sources.apply(Version(20), &BTreeMap::from([(version, (label, delta(-1)))]))?;
        assert_eq!(sources.0[&version].current(), Some(&PartitionDelta::default()));
        assert!(sources.valid(Version(10), Version(20), true));

        let capped = sources.rewind(Version(15));
        assert_eq!(capped.0[&version].current(), Some(&delta(1)));
        let restored = capped.restored(Version(30), &Sources::default());
        assert_eq!(*restored.0[&version].images[&Version(10)], delta(1));
        assert!(!restored.0[&version].images.contains_key(&Version(20)));
        assert_eq!(restored.0[&version].current(), Some(&PartitionDelta::default()));
        Ok(())
    }
}
