//! Numeric source-version history for cut-bound text statistics.

use std::{collections::BTreeMap, sync::Arc};

use imbl::OrdMap;
use rtdb_value::{coord::Version, error::Result};
use serde::{Deserialize, Serialize};

use super::{CorpusDelta, PartitionDelta, TextLabel, invalid};
use crate::projection::VersionId;

pub type SourceDeltas = BTreeMap<VersionId, (TextLabel, PartitionDelta)>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Sources(OrdMap<VersionId, Arc<Source>>);

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Source {
    label: TextLabel,
    images: OrdMap<Version, PartitionDelta>,
}

impl Sources {
    pub(super) fn apply(&mut self, at: Version, changes: &SourceDeltas) -> Result<()> {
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
            image.corpus.frequencies.retain(|_, count| *count != 0);
            image.expiries.retain(|_, count| *count != 0);
            if !valid_image(&image) { return Err(invalid()); }
            if previous.map_or_else(|| image != PartitionDelta::default(), |previous| *previous != image) {
                source.images.insert(at, image);
                self.0.insert(version, Arc::new(source));
            }
        }
        Ok(())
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
                && source.images.iter().all(|(at, image)| (since..=through).contains(at) && valid_image(image))
        })
    }
}

impl Source {
    fn current(&self) -> Option<&PartitionDelta> {
        self.images.get_max().map(|(_, image)| image)
    }
}

pub(super) fn by_label(sources: &SourceDeltas) -> BTreeMap<TextLabel, PartitionDelta> {
    let mut changes = BTreeMap::<_, PartitionDelta>::new();
    for (label, delta) in sources.values() {
        changes.entry(*label).or_default().accumulate(delta.clone());
    }
    changes.retain(|_, delta| {
        delta.corpus.frequencies.retain(|_, count| *count != 0);
        delta.expiries.retain(|_, count| *count != 0);
        *delta != PartitionDelta::default()
    });
    changes
}

fn valid_image(image: &PartitionDelta) -> bool {
    let CorpusDelta { documents, length, frequencies } = &image.corpus;
    (0..=1).contains(documents)
        && *length >= 0
        && (*documents != 0 || *length == 0)
        && frequencies.iter().all(|(term, count)| term.len() == 32 && *count == 1 && *documents == 1)
        && image.expiries.values().all(|count| *count > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retracted_source_retains_its_prior_numeric_contribution_at_the_restore_cap() -> Result<()> {
        let version = VersionId { iid: [1; 16], system_from: 100, ordinal: 2 };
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
