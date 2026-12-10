//! Generation and place admission for a typed read's derived-key witness.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::index::{
    section::SignedEntry,
    witness::{Effect, Footprint, Matcher, Use},
};
use rtdb_fold_persisted::index::{IndexDelta, SectionKey};
use rtdb_format::index_key::split_ordered_place;

/// The signed-section dependencies of one read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedFootprint {
    projections: Vec<ProjectionFootprint>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ProjectionFootprint {
    sections: Sections,
    keys: Footprint,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Sections {
    /// The ranges themselves delimit the selection of places.
    OrderedRanges(SectionKey),
    /// Each partition contributes only its own places to the combined statistics.
    Partitioned(BTreeMap<SectionKey, BTreeSet<Vec<u8>>>),
}

impl DerivedFootprint {
    pub fn new(places: BTreeMap<SectionKey, BTreeSet<Vec<u8>>>, keys: Footprint) -> Self {
        Self { projections: vec![ProjectionFootprint { sections: Sections::Partitioned(places), keys }] }
    }

    pub fn ranges(section: SectionKey, ranges: Vec<rtdb_format::index_key::KeyRange>) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Sections::OrderedRanges(section), keys: Footprint::keys(ranges),
        }] }
    }

    pub fn combine(mut self, other: Self) -> Self {
        self.projections.extend(other.projections);
        self
    }

    pub fn matcher(&self, use_as: Use) -> DerivedMatcher<'_> {
        DerivedMatcher { projections: self.projections.iter()
            .map(|part| (&part.sections, part.keys.matcher(use_as))).collect() }
    }
}

pub struct DerivedMatcher<'a> {
    projections: Vec<(&'a Sections, Matcher<'a>)>,
}

impl DerivedMatcher<'_> {
    /// Match one ordered commit across its selected parts. The caller admits valid time, expiry and row authority
    /// independently of any candidate residual. The projection footprint excludes writes from every other generation.
    pub fn commit(
        &mut self,
        writes: &IndexDelta,
        invalidated: bool,
        mut admitted: impl FnMut(&SignedEntry) -> bool,
        mut residual: impl FnMut(&SignedEntry) -> bool,
    ) -> Effect {
        if invalidated { return Effect::Recheck; }
        let mut effect = Effect::Stable;
        for (sections, matcher) in &mut self.projections {
            let result = match sections {
                Sections::OrderedRanges(section) => {
                    let entries = writes.get(section).into_iter().flatten().filter(|entry| admitted(entry));
                    matcher.commit(entries, false, &mut residual)
                }
                Sections::Partitioned(places) => {
                    let entries = places.iter().filter_map(|(key, places)| Some((places, writes.get(key)?)))
                        .flat_map(|(places, entries)| entries.iter().filter(move |entry| {
                            split_ordered_place(&entry.key).is_some_and(|(place, _)| places.contains(&place))
                        }))
                        .filter(|entry| admitted(entry));
                    matcher.commit(entries, false, &mut residual)
                }
            };
            if result == Effect::Recheck { effect = result; }
        }
        effect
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

    #[test]
    fn a_fused_witness_keeps_each_projections_own_ranges() {
        let text = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let vector = SectionKey { identity: [2; 32], ..text.clone() };
        let text_range = prefix_range(ordered_place(b"text-place"));
        let vector_range = prefix_range(ordered_place(b"vector-place"));
        let footprint = DerivedFootprint::ranges(text.clone(), vec![text_range])
            .combine(DerivedFootprint::ranges(vector.clone(), vec![vector_range]));
        let entry = |place: &[u8]| SignedEntry {
            key: ordered_place(place), version: VersionId { iid: [1; 16], system_from: 1, ordinal: 0 },
            at: 2, time: 2, sign: Sign::Plus, payload: vec![], summary: Summary::default(),
        };
        let crossed = BTreeMap::from([(text.clone(), vec![entry(b"vector-place")]), (vector.clone(), vec![entry(b"text-place")])]);
        let mut matcher = footprint.matcher(Use::Unchanged);
        assert_eq!(matcher.commit(&crossed, false, |_| true, |_| true), Effect::Stable);
        for (key, place) in [(text, b"text-place".as_slice()), (vector, b"vector-place".as_slice())] {
            let matching = BTreeMap::from([(key, vec![entry(place)])]);
            assert_eq!(matcher.commit(&matching, false, |_| true, |_| true), Effect::Recheck);
        }
    }
}
