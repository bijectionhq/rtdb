//! Numeric source-version history for cut-bound text statistics.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use imbl::OrdMap;
use rtdb_value::{coord::Version, error::Result};
use serde::{Deserialize, Serialize};

use super::{CorpusDelta, ErasePartition, PartitionDelta, SampleSubtraction, StatisticsAxis, TextLabel, invalid};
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

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Sources(OrdMap<VersionId, Arc<Source>>);

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Source {
    label: TextLabel,
    images: OrdMap<Version, PartitionDelta>,
}

impl Sources {
    pub(super) fn iids(&self) -> impl Iterator<Item = [u8; 16]> + '_ {
        self.0.keys().map(|version| version.iid)
    }

    pub(super) fn is_empty(&self) -> bool { self.0.is_empty() }

    /// Whether no recorded row version counts now or begins to count at a later valid time.
    pub(super) fn count_nothing(&self) -> bool {
        self.0.values().all(|source| source.current().is_none_or(|image| *image == PartitionDelta::default()))
    }

    /// Whether some row version was ever counted under `label` here and is not erased.
    pub(super) fn holds_label(&self, label: TextLabel) -> bool {
        self.0.values().any(|source| source.label == label)
    }

    pub(super) fn labels(&self) -> BTreeSet<TextLabel> { self.0.values().map(|source| source.label).collect() }

    pub(super) fn contains(&self, version: VersionId) -> bool {
        self.0.contains_key(&version)
    }

    pub(super) fn versions_of(&self, iid: [u8; 16]) -> impl Iterator<Item = VersionId> + '_ {
        let first = VersionId { iid, system_from: i64::MIN, version: 0, ordinal: 0 };
        let last = VersionId { iid, system_from: i64::MAX, version: u64::MAX, ordinal: u64::MAX };
        self.0.range(first..=last).map(|(version, _)| *version)
    }

    pub(super) fn replace_rows(
        &self, rows: &BTreeSet<rtdb_value::id::Iid>, mut observed: SourceDeltas,
    ) -> Result<SourceDeltas> {
        for version in rows.iter().flat_map(|iid| self.versions_of(iid.0)) {
            let source = self.0.get(&version).ok_or_else(invalid)?;
            let Some(previous) = source.current() else { continue; };
            let (label, delta) = observed.entry(version).or_insert_with(|| (source.label, PartitionDelta::default()));
            if *label != source.label { return Err(invalid()); }
            delta.subtract(previous.edits());
        }
        observed.retain(|_, (_, delta)| {
            delta.remove_zeros();
            *delta != PartitionDelta::default()
        });
        Ok(observed)
    }

    pub(super) fn due_rows(&self, time: i64) -> BTreeSet<[u8; 16]> {
        self.0.iter().filter(|(_, source)| source.current()
            .and_then(|image| image.expiries.first_key_value()).is_some_and(|(&boundary, _)| boundary <= time))
            .map(|(version, _)| version.iid).collect()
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
                let mut images = previous.images.iter().peekable();
                let corrections = &mut corrections.entry(previous.label).or_default().published;
                while let Some((&from, image)) = images.next() {
                    if from > last { return Err(invalid()); }
                    let through = match images.peek() {
                        Some((next, _)) => next.previous().ok_or_else(invalid)?,
                        None => last,
                    };
                    image.subtractions(from, through, scope, corrections)?;
                }
            }
            if let Some(erased) = next.0.remove(version)
                && let Some(live) = erased.current()
            {
                let delta = &mut corrections.entry(erased.label).or_default().live;
                delta.subtract(live.edits());
                delta.remove_zeros();
            }
        }
        Ok((next, corrections))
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
            if source.label != *label || source.images.get_max().is_some_and(|(previous, _)| *previous >= at) {
                return Err(invalid());
            }
            let previous = source.current();
            let mut image = previous.cloned().unwrap_or_default();
            image.accumulate(delta.clone());
            image.remove_zeros();
            if !scope.valid_image(&image) { return Err(invalid()); }
            if previous.map_or_else(|| image != PartitionDelta::default(), |previous| *previous != image) {
                source.images.insert(at, image);
                self.0.insert(version, Arc::new(source));
            }
        }
        Ok(())
    }

    /// The sum, by label, of every record's current image: the share the records hold.
    pub(super) fn totals(&self) -> BTreeMap<TextLabel, PartitionDelta> {
        let mut totals = BTreeMap::<_, PartitionDelta>::new();
        for source in self.0.values() {
            if let Some(image) = source.current() { totals.entry(source.label).or_default().accumulate(image.clone()); }
        }
        totals
    }

    pub(super) fn rewind(&self, cap: Version) -> Self {
        Self(self.0.iter().filter_map(|(version, source)| {
            let images = source.images.range(..=cap).map(|(at, image)| (*at, image.clone())).collect::<OrdMap<_, _>>();
            (!images.is_empty()).then(|| (*version, Arc::new(Source { label: source.label, images })))
        }).collect())
    }

    pub(super) fn restored(&self, at: Version, successor: &Self) -> Self {
        let mut next = self.clone();
        for (version, previous) in &self.0 {
            let mut source = previous.as_ref().clone();
            let image = successor.0.get(version).and_then(|source| source.current()).cloned().unwrap_or_default();
            if source.current() != Some(&image) {
                source.images.insert(at, image);
                next.0.insert(*version, Arc::new(source));
            }
        }
        for (version, source) in &successor.0 {
            if !self.0.contains_key(version) {
                next.0.insert(*version, Arc::clone(source));
            }
        }
        next
    }

    pub(super) fn valid(&self, since: Version, through: Version, labelled: bool) -> bool {
        self.0.values().all(|source| {
            (labelled || source.label.is_none())
                && !source.images.is_empty()
                && source.images.iter().all(|(at, image)| (since..=through).contains(at) && SourceScope::Whole.valid_image(image))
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
    fn current(&self) -> Option<&PartitionDelta> {
        self.images.get_max().map(|(_, image)| image)
    }
}

pub fn by_label(sources: &SourceDeltas) -> BTreeMap<TextLabel, PartitionDelta> {
    let mut changes = BTreeMap::<_, PartitionDelta>::new();
    for (label, delta) in sources.values() {
        changes.entry(*label).or_default().accumulate(delta.clone());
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
        match self {
            Self::Whole => count > 0,
            Self::Owner => count != 0,
        }
    }

    fn valid_image(self, image: &PartitionDelta) -> bool {
        let CorpusDelta { documents, length, frequencies } = &image.corpus;
        let sign = documents.signum();
        (-1..=1).contains(documents)
            && (sign == 0 || self.admits_count(sign))
            && (*length == 0 || length.signum() == sign)
            && frequencies.iter().all(|(term, count)| term.len() == 32 && *count == sign && sign != 0)
            // Future valid-time boundaries are separate from the source's live document at this clock.
            && image.expiries.values().all(|&count| self.admits_count(count))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

        let erase = SourceErase { retired: BTreeSet::from([version]), changes: SourceDeltas::new() };
        let (remaining, correction) = sources.erase_signed(Version(20), &erase)?;
        assert!(remaining.totals().is_empty());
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
        assert_eq!(restored.0[&version].images[&Version(10)], delta(1));
        assert!(!restored.0[&version].images.contains_key(&Version(20)));
        assert_eq!(restored.0[&version].current(), Some(&PartitionDelta::default()));
        Ok(())
    }
}
