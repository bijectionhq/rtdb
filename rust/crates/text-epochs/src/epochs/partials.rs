//! One owner's exact signed partial of a place several shards own, and the anchor's sum of them (SHARD-v2 R57 §3.1).
//!
//! Every owner of a place keeps an exact signed partial per (place, owner, label): documents, total length and each term's
//! df, in the R35 types (i64 counts). A delta goes to the label its row is stored under, a label change is a subtraction
//! under the old label and an addition under the new, and a row moved to this owner may retract here what another owner
//! asserted, so a partial and its per-row source records may be negative. A partial is never published, banded or
//! validated as a corpus: only the sum over every owner at one pinned cut is. The owner of `Cell::anchor` holds the
//! place's published history ([`PlaceEpochs`] without sources) and advances it from that sum through
//! [`PlaceEpochs::publish_sum`], so caps, `validate` and label or term retirement are judged on the sum. At N = 1 the one
//! owner is the anchor and its own set is its partial and its history at once: nothing here runs.

use std::collections::BTreeMap;

use rtdb_storage_encoding::exact_sum::coefficient::{self, Coefficient};
use rtdb_storage_encoding::coord::{TimedCut, Version};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use super::{PartitionCounters, ZeroCounts, CorpusDelta, ErasePartition, PartitionDelta, PlaceEpochs, SourceDeltas, SourceErase, TextLabel, invalid, sources::{self, Sources}};
use crate::epochs_step;
use rtdb_index::total::{self, Overflow};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod partials_step;

/// One label's exact signed share of a place at one owner.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelPartial {
    pub documents: i64,
    pub length: i64,
    pub terms: BTreeMap<Vec<u8>, i64>,
    pub expiries: BTreeMap<i64, i64>,
}

impl LabelPartial {
    fn is_zero(&self) -> bool {
        epochs_step::partial_is_zero(self.documents, self.length, self.terms.is_empty(), self.expiries.is_empty())
    }

    fn add(&mut self, delta: &PartitionDelta) -> Result<()> {
        let mut counters = PartitionCounters {
            documents: &mut self.documents, length: &mut self.length,
            frequencies: &mut self.terms, expiries: &mut self.expiries,
        };
        counters.edit(delta.edits(), ZeroCounts::Remove, |count, change| partials_step::moved(count, change).ok_or_else(invalid))
    }

}

/// One owner's exact signed partial of one place: its share by label and the per-row source records it holds, signed.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct OwnerPartial {
    through: Version,
    labels: BTreeMap<TextLabel, LabelPartial>,
    sources: Sources,
}

impl OwnerPartial {
    /// The partial of an owner that held the place whole until now: its set's exact live counts and source records. What
    /// the giver keeps when it first shares the place, never a recount of its rows.
    pub fn of_whole(set: &PlaceEpochs) -> Result<Self> {
        let mut labels = BTreeMap::new();
        for (label, epochs) in &set.images.partitions {
            let share = label_partial_of_live(epochs, set.expiry.get(label))?;
            if !share.is_zero() { labels.insert(*label, share); }
        }
        Ok(Self { through: set.through(), labels, sources: set.sources.clone().unwrap_or_default() })
    }

    pub fn through(&self) -> Version { self.through }

    /// Refuses a partial folded past `through`, the cut of the head that holds it.
    pub fn validate(&self, through: Version) -> Result<()> {
        if !partials_step::is_within(self.through.0, through.0) { return Err(invalid()); }
        Ok(())
    }

    /// This partial as it stood at the restore cap `cap`: its per-row records rewound to `cap`, and its share by label their sum
    /// there. Never a recount of rows: the records are the partial's own.
    pub fn at_restore_cap(&self, cap: Version) -> Result<Self> {
        if partials_step::is_within(self.through.0, cap.0) { return Ok(self.clone()); }
        let sources = self.sources.rewind(cap);
        let mut labels = BTreeMap::new();
        for (label, delta) in sources.totals() {
            let mut share = LabelPartial::default();
            share.add(&delta)?;
            if !share.is_zero() { labels.insert(label, share); }
        }
        Ok(Self { through: cap, labels, sources })
    }

    /// The versions of the row `iid` whose records this partial holds, oldest first.
    pub fn source_versions(&self, iid: [u8; 16]) -> impl Iterator<Item = rtdb_index::projection::VersionId> + '_ { self.sources.versions_of(iid) }

    /// Whether this partial holds the record of `version`.
    pub fn contains_source(&self, version: rtdb_index::projection::VersionId) -> bool { self.sources.contains(version) }

    /// This owner's share of `label`, zero where it holds none.
    pub fn label(&self, label: TextLabel) -> LabelPartial { self.labels.get(&label).cloned().unwrap_or_default() }

    /// Folds this owner's signed per-row changes at its commit cut `at`, each under the label its row is stored under: a
    /// moved row's retraction may make a source record, and the share, negative. Nothing is banded or published.
    pub fn apply(&self, at: Version, changes: &SourceDeltas) -> Result<Self> {
        if !epochs_step::cut_strictly_advances(at.0, self.through.0) { return Err(invalid()); }
        let mut next = self.clone();
        next.sources.apply_signed(at, changes)?;
        for (label, delta) in sources::by_label(changes) {
            let share = next.labels.entry(label).or_default();
            share.add(&delta)?;
            if share.is_zero() { next.labels.remove(&label); }
        }
        next.through = at;
        Ok(next)
    }

    /// The R51 seam (SHARD-v2 R57 §3.1, ix-epochs2): an erase subtracts from the partial of the owner of the erased row's
    /// cell at the erase cut, here, never from another owner's or from the sum. Answers this partial with the erased sources'
    /// records retired and their live contribution subtracted, and the corrections the anchor folds into the published
    /// history: each source's signed contribution over its own sample intervals at this owner, a moved row's negative
    /// record giving back what another owner's positive one subtracts.
    pub fn erase(&self, at: Version, edit: &SourceErase) -> Result<(Self, BTreeMap<TextLabel, ErasePartition>)> {
        if !epochs_step::cut_strictly_advances(at.0, self.through.0) { return Err(invalid()); }
        let (sources, corrections) = self.sources.erase_signed(at, edit)?;
        let mut next = self.clone();
        next.sources = sources;
        for (label, correction) in &corrections {
            let share = next.labels.entry(*label).or_default();
            share.add(&correction.live)?;
            if share.is_zero() { next.labels.remove(label); }
        }
        next.through = at;
        Ok((next, corrections))
    }
}

fn label_partial_of_live(
    epochs: &super::CorpusEpochs,
    timeline: Option<&std::sync::Arc<super::ExpiryTimeline>>,
) -> Result<LabelPartial> {
    let live = &epochs.live.as_ref().ok_or_else(invalid)?.value;
    let narrow = |value: i128| partials_step::narrowed(value).ok_or_else(invalid);
    let expiries = timeline.and_then(|timeline| timeline.live.as_ref());
    Ok(LabelPartial {
        documents: narrow(live.documents)?,
        length: narrow(live.length)?,
        terms: narrow_counts(&live.terms)?,
        expiries: expiries.map(narrow_counts).transpose()?.unwrap_or_default(),
    })
}

fn narrow_counts<K: Ord + Clone, Owned: Ord + From<K>>(counts: &imbl::OrdMap<K, i128>) -> Result<BTreeMap<Owned, i64>> {
    let mut result = BTreeMap::new();
    for (key, &count) in counts.iter() {
        result.insert(Owned::from(key.clone()), partials_step::narrowed(count).ok_or_else(invalid)?);
    }
    Ok(result)
}

/// The sums of one label over the owners read so far, in a type that no number of owners overflows.
#[derive(Default)]
struct Totals<'a> {
    documents: Coefficient,
    length: Coefficient,
    frequencies: BTreeMap<&'a [u8], Coefficient>,
    expiries: BTreeMap<i64, Coefficient>,
}

impl<'a> Totals<'a> {
    fn absorb(&mut self, share: &'a LabelPartial) {
        self.documents = coefficient::add(self.documents, coefficient::widen(i128::from(share.documents)));
        self.length = coefficient::add(self.length, coefficient::widen(i128::from(share.length)));
        Self::absorb_counts(&mut self.frequencies, share.terms.iter().map(|(term, &count)| (term.as_slice(), count)));
        Self::absorb_counts(&mut self.expiries, share.expiries.iter().map(|(&at, &count)| (at, count)));
    }

    fn absorb_counts<K: Ord>(totals: &mut BTreeMap<K, Coefficient>, counts: impl Iterator<Item = (K, i64)>) {
        for (key, count) in counts {
            let change = coefficient::widen(i128::from(count));
            totals.entry(key).and_modify(|total| *total = coefficient::add(*total, change)).or_insert(change);
        }
    }

    fn finish(self) -> Result<PartitionDelta> {
        Ok(PartitionDelta {
            corpus: CorpusDelta {
                documents: finish_count(self.documents)?, length: finish_count(self.length)?,
                frequencies: finish_counts(self.frequencies)?,
            },
            expiries: finish_counts(self.expiries)?,
        })
    }
}

/// The exact sum of every owner's partial at one pinned cut, by label (SHARD-v2 R57 §3.1, R35).
/// The complete sum must fit the nonnegative signed-128-bit corpus domain. A zero label is absent.
pub fn sum_partials<'a>(owners: impl IntoIterator<Item = &'a OwnerPartial>) -> Result<BTreeMap<TextLabel, PartitionDelta>> {
    let mut labels = BTreeMap::<TextLabel, Totals<'a>>::new();
    for owner in owners {
        for (label, share) in &owner.labels { labels.entry(*label).or_default().absorb(share); }
    }
    finish_labels(labels)
}

fn finish_labels(labels: BTreeMap<TextLabel, Totals<'_>>) -> Result<BTreeMap<TextLabel, PartitionDelta>> {
    let mut result = BTreeMap::new();
    for (label, sum) in labels {
        let delta = sum.finish()?;
        if delta != PartitionDelta::default() { result.insert(label, delta); }
    }
    Ok(result)
}

fn finish_count(count: Coefficient) -> Result<i128> {
    partials_step::whole_count(total::observed_sum(count, Overflow::Refuse)).ok_or_else(invalid)
}

fn finish_counts<K: Ord, Owned: Ord + From<K>>(counts: BTreeMap<K, Coefficient>) -> Result<BTreeMap<Owned, i128>> {
    counts.into_iter().filter(|(_, count)| *count != Coefficient::default())
        .map(|(key, count)| finish_count(count).map(|value| (Owned::from(key), value))).collect()
}

impl PlaceEpochs {
    /// The published history the anchor holds of a place it starts to share: this set without its source records, which stay
    /// in the owner's partial ([`OwnerPartial::of_whole`]). Its live counts are the band reference of the next publication.
    pub fn history(&self) -> Self { Self { sources: None, ..self.clone() } }

    /// The published history of a place that is born split, with no set to start from (SHARD-v2 R57 §3.1): every axis starts
    /// empty at `cut`, the cut before the anchor's first sample, and advances on that sample through [`Self::publish_sum`] as any
    /// later one does. It holds no source records: the owners' partials are the rows' records.
    pub fn born_history(cut: TimedCut, visibility: Option<&str>) -> Result<Self> {
        Ok(Self::empty(cut.into(), visibility))
    }

    /// Whether this set is a shared place's published history, held by its anchor, rather than one owner's whole set.
    pub fn is_history(&self) -> bool { self.sources.is_none() }

    /// The anchor's publication at a sample cut (SHARD-v2 R57 §3.1): `sum` is every owner's exact partial at that pinned cut,
    /// summed by [`sum_partials`], complete. Each label is set to its sum, absent ones to zero, through the same signed fold
    /// and the same count and frequency advances an owner of a whole place runs at each commit, so the band, label
    /// and term retirement, caps and `validate` are judged on the sum and never on one owner's partial.
    pub fn publish_sum(&self, cut: TimedCut, floor: Version, mut sum: BTreeMap<TextLabel, PartitionDelta>) -> Result<Self> {
        if !epochs_step::publish_sum_allowed(self.is_history(), cut.basis.version().0, self.through().0) { return Err(invalid()); }
        for label in self.images.partitions.keys() { sum.entry(*label).or_default(); }
        let mut next = self.clone();
        next.reconcile_partitions(cut, floor, sum)?;
        next.validate(cut.basis.version())?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_totals_borrow_terms_until_the_signed_sum_is_known() -> Result<()> {
        let share = |first, second| LabelPartial {
            terms: BTreeMap::from([(vec![1; 32], first), (vec![2; 32], second)]),
            expiries: BTreeMap::from([(i64::MIN, first), (i64::MAX, second)]),
            ..LabelPartial::default()
        };
        let giver = share(i64::MAX, i64::MAX);
        let receiver = share(-i64::MAX, i64::MAX);
        let mut totals = Totals::default();
        totals.absorb(&giver);
        totals.absorb(&receiver);
        for (key, original) in totals.frequencies.keys().zip(giver.terms.keys()) {
            assert_eq!(key.as_ptr(), original.as_ptr());
        }
        let sum = totals.finish()?;
        drop((giver, receiver));
        let count = 2 * i128::from(i64::MAX);
        assert_eq!(sum.corpus.frequencies, BTreeMap::from([(vec![2; 32], count)]));
        assert_eq!(sum.expiries, BTreeMap::from([(i64::MAX, count)]));
        let negative = share(0, -1);
        let mut totals = Totals::default();
        totals.absorb(&negative);
        assert!(totals.finish().is_err());
        Ok(())
    }

    #[test]
    fn owner_partials_sum_length_and_expiries_past_i64() -> Result<()> {
        let owner = OwnerPartial {
            labels: BTreeMap::from([(None, LabelPartial {
                documents: 1,
                length: i64::MAX,
                terms: BTreeMap::new(),
                expiries: BTreeMap::from([(300, i64::MAX)]),
            })]),
            ..OwnerPartial::default()
        };

        let sum = sum_partials([&owner, &owner])?;
        assert_eq!(sum[&None].corpus.length, 2 * i128::from(i64::MAX));
        assert_eq!(sum[&None].expiries[&300], 2 * i128::from(i64::MAX));
        Ok(())
    }
    use crate::epochs::{MAX_STATISTICS_PARTITIONS, PartitionLimit};
    use rtdb_index::projection::VersionId;
    use rtdb_storage_encoding::coord::Cut;
    use rtdb_value::timestamp::Timestamp;

    fn cut(at: u64) -> TimedCut { TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(at as i64) } }

    fn row(id: u8, at: i64) -> VersionId { VersionId { iid: [id; 16], system_from: at, version: 0, ordinal: 1 } }

    fn document(label: TextLabel, sign: i128, terms: &[[u8; 32]]) -> (TextLabel, PartitionDelta) {
        (label, PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: 10 * sign, frequencies: terms.iter().map(|term| (term.to_vec(), sign)).collect() },
            expiries: BTreeMap::new(),
        })
    }

    fn whole(label: TextLabel, documents: u8, terms: &[[u8; 32]]) -> PlaceEpochs {
        let sources = (0..documents).map(|id| (row(id, 1), document(label, 1, terms))).collect();
        PlaceEpochs::from_sources(cut(1), label.map(|_| "label"), sources).unwrap()
    }

    fn published(history: &PlaceEpochs, at: u64, label: TextLabel) -> i128 {
        history.select(Version(at), 0, Some([label]), &[], 64).unwrap().unwrap().statistics.documents
    }

    #[test]
    fn a_split_place_s_sum_is_published_by_its_anchor_with_the_band() {
        let set = whole(None, 200, &[]);
        let giver = OwnerPartial::of_whole(&set).unwrap();
        let history = set.history();
        // The receiver retracts a moved row the giver still counts: its partial is negative, the sum is exact.
        let receiver = OwnerPartial::default().apply(Version(2), &BTreeMap::from([(row(3, 1), document(None, -1, &[]))])).unwrap();
        assert_eq!(receiver.label(None).documents, -1);
        let sum = sum_partials([&giver, &receiver]).unwrap();
        assert_eq!(sum[&None].corpus.documents, 199);
        let banded = history.publish_sum(cut(3), Version(0), sum).unwrap();
        assert_eq!(published(&banded, 3, None), 200, "199 lies in the band around 200: no new publication");
        let grown = (10..120).map(|id| (row(id, 4), document(None, 1, &[]))).collect();
        let receiver = receiver.apply(Version(4), &grown).unwrap();
        let moved = banded.publish_sum(cut(5), Version(0), sum_partials([&giver, &receiver]).unwrap()).unwrap();
        assert_eq!(published(&moved, 5, None), 309, "a sum outside the band is published");
        assert_eq!(published(&moved, 3, None), 200, "an earlier sample is unchanged");
    }

    #[test]
    fn a_label_and_a_term_retire_on_the_sum_across_owners() {
        let label = Some([9; 32]);
        let term = [7; 32];
        let mut sources = BTreeMap::new();
        for id in 0..=255u8 {
            for at in 1..=16 { sources.insert(VersionId { iid: [id; 16], system_from: at, version: 0, ordinal: 1 }, document(label, 1, &[term])); }
        }
        let set = PlaceEpochs::from_sources(cut(1), Some("label"), sources).unwrap();
        let giver = OwnerPartial::of_whole(&set).unwrap();
        let history = set.history();
        let frequent = |history: &PlaceEpochs, at| history.select(Version(at), 0, Some([label]), &[term], 64).unwrap().unwrap().rare;
        assert_eq!(frequent(&history, 1), vec![crate::epochs::RareTerm::Published]);
        // A moved row's retraction at the receiver takes the term's df below the threshold only in the sum.
        let receiver = OwnerPartial::default().apply(Version(2), &BTreeMap::from([(row(0, 1), document(label, -1, &[term]))])).unwrap();
        let retired = history.publish_sum(cut(3), Version(0), sum_partials([&giver, &receiver]).unwrap()).unwrap();
        assert_eq!(frequent(&retired, 3), vec![crate::epochs::RareTerm::Exact], "the term retires on the sum, for every owner");
        assert_eq!(frequent(&retired, 1), vec![crate::epochs::RareTerm::Published]);
        // Every row of the label moved and was deleted at the receiver: the label's sum is zero, the giver's partial is not.
        let mut gone = BTreeMap::new();
        for (version, (label, delta)) in sources_of(&set) {
            let mut negated = delta.clone();
            negated.corpus.documents = -negated.corpus.documents;
            negated.corpus.length = -negated.corpus.length;
            negated.corpus.frequencies.values_mut().for_each(|df| *df = -*df);
            gone.insert(version, (label, negated));
        }
        let emptied = OwnerPartial::default().apply(Version(4), &gone).unwrap();
        assert!(giver.label(label).documents > 0);
        let sum = sum_partials([&giver, &emptied]).unwrap();
        assert!(sum.is_empty(), "the label's sum is zero across owners");
        let zero = retired.publish_sum(cut(5), Version(0), sum).unwrap();
        assert_eq!(published(&zero, 5, label), 0, "the label is retired consistently: its published count is zero at the anchor");
    }

    fn sources_of(set: &PlaceEpochs) -> SourceDeltas {
        let mut deltas = SourceDeltas::new();
        for version in set.source_iids().flat_map(|iid| set.source_versions(iid).collect::<Vec<_>>()) {
            deltas.insert(version, document(Some([9; 32]), 1, &[[7; 32]]));
        }
        deltas
    }

    #[test]
    fn caps_and_validity_are_judged_on_the_sum_never_on_one_owner() {
        let labels = |range: std::ops::Range<u8>| range.map(|id| (row(id, 1), document(Some([id; 32]), 1, &[]))).collect::<SourceDeltas>();
        let set = PlaceEpochs::from_sources(cut(1), Some("label"), labels(0..40)).unwrap();
        let giver = OwnerPartial::of_whole(&set).unwrap();
        let receiver = OwnerPartial::default().apply(Version(2), &labels(40..80)).unwrap();
        let sum = sum_partials([&giver, &receiver]).unwrap();
        assert_eq!(sum.len(), 80);
        let history = set.history().publish_sum(cut(3), Version(0), sum).unwrap();
        let all = history.select(Version(3), 0, None::<Vec<TextLabel>>, &[], MAX_STATISTICS_PARTITIONS);
        assert!(matches!(all, Err(PartitionLimit)), "80 labels exceed the cap in the sum, though each owner holds 40");

        let negative = OwnerPartial::default().apply(Version(2), &BTreeMap::from([(row(1, 1), document(Some([1; 32]), -1, &[]))])).unwrap();
        assert!(sum_partials([&negative]).is_err(), "a negative partial is refused as a place, never as an owner's share");
        assert!(sum_partials([&giver, &negative]).is_ok());
    }

    #[test]
    fn at_n_1_the_anchor_s_publication_from_its_own_partial_equals_its_own_fold() {
        let set = whole(None, 200, &[]);
        let changes: SourceDeltas = (0..50).map(|id| (row(id, 1), document(None, -1, &[]))).collect();
        let folded = set.apply_sources(cut(2), changes.clone(), Version(0)).unwrap();
        let own = OwnerPartial::of_whole(&set).unwrap().apply(Version(2), &changes).unwrap();
        let summed = set.history().publish_sum(cut(2), Version(0), sum_partials([&own]).unwrap()).unwrap();
        assert_eq!(folded.statistics(Version(2), &[]), summed.statistics(Version(2), &[]));
        assert_eq!(folded.statistics(Version(1), &[]), summed.statistics(Version(1), &[]));
    }

    #[test]
    fn an_erase_subtracts_from_the_partial_of_the_erased_row_s_owner() {
        let set = whole(None, 10, &[]);
        let giver = OwnerPartial::of_whole(&set).unwrap();
        let edit = SourceErase { retired: [row(4, 1)].into_iter().collect(), changes: SourceDeltas::new() };
        let (erased, corrections) = giver.erase(Version(3), &edit).unwrap();
        assert_eq!(erased.label(None).documents, 9);
        assert_eq!(corrections[&None].live.corpus.documents, -1);
        assert!(!corrections[&None].published.is_empty(), "the anchor's history is corrected over the row's sample interval");
    }
}
