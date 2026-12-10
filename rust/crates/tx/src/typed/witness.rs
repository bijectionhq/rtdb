//! Generation and place admission for a typed read's derived-key witness.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::index::{
    section::SignedEntry,
    witness::{Effect, Footprint, Matcher, Use},
};
use rtdb_fold_persisted::index::{IndexDelta, SectionKey};
use rtdb_format::index_key::split_ordered_place;

/// All places whose entries a read witnessed, grouped by the section generation that served them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedFootprint {
    places: BTreeMap<SectionKey, BTreeSet<Vec<u8>>>,
    keys: Footprint,
}

impl DerivedFootprint {
    pub fn new(places: BTreeMap<SectionKey, BTreeSet<Vec<u8>>>, keys: Footprint) -> Self {
        Self { places, keys }
    }

    pub fn matcher(&self, use_as: Use) -> DerivedMatcher<'_> {
        DerivedMatcher { places: &self.places, keys: self.keys.matcher(use_as) }
    }
}

pub struct DerivedMatcher<'a> {
    places: &'a BTreeMap<SectionKey, BTreeSet<Vec<u8>>>,
    keys: Matcher<'a>,
}

impl DerivedMatcher<'_> {
    /// Match one ordered commit across its selected parts. The caller admits valid time, expiry and row authority
    /// independently of any candidate residual. The projection footprint excludes writes from every other generation.
    pub fn commit(
        &mut self,
        writes: &IndexDelta,
        invalidated: bool,
        mut admitted: impl FnMut(&SignedEntry) -> bool,
        residual: impl FnMut(&SignedEntry) -> bool,
    ) -> Effect {
        let entries = self.places.iter().filter_map(|(key, places)| Some((places, writes.get(key)?)))
            .flat_map(|(places, entries)| entries.iter().filter(move |entry| {
                split_ordered_place(&entry.key).is_some_and(|(place, _)| places.contains(&place))
            }))
            .filter(|entry| admitted(entry));
        self.keys.commit(entries, invalidated, residual)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_core::index::{projection::VersionId, section::{Sign, Summary}};
    use rtdb_format::index_key::{ordered_place, prefix_range};
    use rtdb_value::id::TableRef;

    #[test]
    fn a_derived_witness_observes_only_its_place_generation_and_scope() {
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let replaced = SectionKey { generation: 2, ..key.clone() };
        let keep = b"keep".to_vec();
        let footprint = DerivedFootprint::new(
            BTreeMap::from([(key.clone(), BTreeSet::from([keep.clone()]))]),
            Footprint::keys(vec![prefix_range(ordered_place(&keep))]),
        );
        let signed = |place: &[u8]| SignedEntry {
            key: ordered_place(place), version: VersionId { iid: [1; 16], system_from: 1, ordinal: 0 },
            at: 2, time: 2, sign: Sign::Minus, payload: vec![], summary: Summary::default(),
        };
        let misses = BTreeMap::from([(key.clone(), vec![signed(b"other")]), (replaced, vec![signed(&keep)])]);
        let hits = BTreeMap::from([(key, vec![signed(&keep)])]);
        for use_as in [Use::Live, Use::Unchanged] {
            let mut matcher = footprint.matcher(use_as);
            assert_eq!(matcher.commit(&misses, false, |_| true, |_| true), Effect::Stable);
            assert_eq!(matcher.commit(&hits, false, |_| false, |_| true), Effect::Stable);
            assert_eq!(matcher.commit(&hits, false, |_| true, |_| true), Effect::Recheck);
        }
    }
}
