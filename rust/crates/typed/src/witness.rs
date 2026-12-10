//! Generation and place admission for a typed read's derived-key witness.

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, sync::Arc};

use bincode::Options;
use crate::index::{section::SignedEntry, witness::{Effect, Footprint, Matcher, Use}};
use crate::index::section::SectionKey;
use crate::index::section::{IndexDelta, Sign, Summary};
use rtdb_value::index_key::{KeyRange, ordered_place, prefix_range, split_ordered_place};
use rtdb_value::read_token::{DerivedReadToken, TokenPayload};
use rtdb_value::{coord::{TimedCut, Version}, error::Result, labels::ReaderScope, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::{filter::{Filter, Predicate, ValidSelect}, model::{TableName, Value}};
use crate::{index::section::WideSummary, query::{AggregateFold, Measure, TotalFrame}, seek::AggregateFields,
    submit::Overflow, text::epochs::{EpochSelection, TextEpochs}};

mod answer;
pub use answer::RecordedAnswer;

/// A witness's read scope. It includes the temporal selector and every place the
/// query may read, including family members not present at the captured cut.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WitnessSelection {
    pub table: TableName,
    pub places: BTreeSet<Vec<u8>>,
    pub families: BTreeSet<Vec<u8>>,
    pub valid: ValidSelect,
}

impl From<&Predicate> for WitnessSelection {
    fn from(predicate: &Predicate) -> Self {
        Self {
            table: predicate.table.clone(), places: predicate.places.clone(),
            families: predicate.families.clone(), valid: predicate.valid,
        }
    }
}

impl WitnessSelection {
    pub fn predicate(&self) -> Predicate {
        Predicate {
            table: self.table.clone(), places: self.places.clone(), families: self.families.clone(),
            valid: self.valid, filter: None,
        }
    }
}

/// The payload RTDB seals under the database's read-token key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WitnessEvidence {
    cut: TimedCut,
    incarnation: u64,
    scope: [u8; 32],
    // Part of the opaque seal identity. This slot carries no retention policy.
    seal_stamp: Timestamp,
    selection: WitnessSelection,
    footprint: DerivedFootprint,
}

impl WitnessEvidence {
    const ENCODING: &'static [u8] = b"rtdb.witness\x04";

    pub fn new(
        cut: TimedCut, incarnation: u64, scope: &ReaderScope, selection: WitnessSelection,
        footprint: DerivedFootprint, seal_stamp: Timestamp,
    ) -> Self {
        Self {
            cut, incarnation, scope: scope.read_fingerprint(), seal_stamp, selection, footprint,
        }
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn selection(&self) -> &WitnessSelection { &self.selection }

    pub fn footprint(&self) -> &DerivedFootprint { &self.footprint }

    /// Validate against the same captured incarnation and effective read authority
    /// the evaluator uses. The evaluator also checks that the cut is retained.
    pub fn check_context(&self, database: [u8; 16], incarnation: u64, scope: &ReaderScope) -> Result<()> {
        if self.cut.basis.database_id() != database || self.incarnation != incarnation
            || self.scope != scope.read_fingerprint()
        {
            return Err(DerivedReadToken::invalid());
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Option<Vec<u8>>> {
        if let Some(bytes) = self.try_encode()? { return Ok(Some(bytes)); }
        let mut covered = self.clone();
        while covered.footprint.merge_neighbours() {
            if let Some(bytes) = covered.try_encode()? { return Ok(Some(bytes)); }
        }
        if covered.footprint.cover_places() { return covered.try_encode(); }
        Ok(None)
    }

    fn try_encode(&self) -> Result<Option<Vec<u8>>> {
        match witness_encoding().serialized_size(self) {
            Ok(size) if size <= (DerivedReadToken::MAX_BYTES - Self::ENCODING.len()) as u64 => {
                let mut bytes = Self::ENCODING.to_vec();
                witness_encoding().serialize_into(&mut bytes, self).map_err(|_| DerivedReadToken::invalid())?;
                Ok(Some(bytes))
            }
            Ok(_) => Ok(None),
            Err(_) => Err(DerivedReadToken::invalid()),
        }
    }

    pub fn decode(authenticated: &[u8]) -> Result<Self> {
        let body = authenticated.strip_prefix(Self::ENCODING).ok_or_else(DerivedReadToken::invalid)?;
        witness_encoding().with_limit(DerivedReadToken::MAX_BYTES as u64)
            .deserialize(body).map_err(|_| DerivedReadToken::invalid())
    }
}

fn witness_encoding() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

/// The signed-section dependencies of one read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedFootprint {
    projections: Vec<ProjectionFootprint>,
    total_time: Option<TotalTime>,
}

/// The evaluation clock and first possible time-only change of a total over the captured cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TotalTime {
    pub frame: TotalFrame,
    pub recheck_at: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ProjectionFootprint {
    sections: Arc<Sections>,
    keys: Arc<Footprint>,
    epochs: Arc<TextEpochs>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Sections {
    /// The ranges themselves delimit the selection of places.
    OrderedRanges(SectionKey),
    /// Each partition contributes only its own places to the combined statistics.
    Partitioned(BTreeMap<SectionKey, BTreeSet<Vec<u8>>>),
    /// The ranges and input projection are also the arithmetic domain of a summary answer.
    Summary(SectionKey, SummaryWitness),
    Membership(MembershipRange),
}

/// A complete group in a membership section of another table.
/// The indexed row id is a logical member of the selected family.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipRange {
    pub section: SectionKey,
    pub range: KeyRange,
    pub place: Vec<u8>,
    pub family: Vec<u8>,
}

impl MembershipRange {
    pub fn member(&self, key: &[u8]) -> Option<Vec<u8>> {
        let (member, _) = split_ordered_place(key.strip_prefix(self.range.0.as_slice())?)?;
        (rtdb_value::place::family_of(&member) == self.family.as_slice()).then_some(member)
    }

    fn changed<'a>(&self, entries: impl Iterator<Item = &'a SignedEntry>) -> Effect {
        let mut delta = BTreeMap::<_, i64>::new();
        for entry in entries {
            if let Some(member) = self.member(&entry.key) {
                *delta.entry(member).or_default() += entry.signed_summary().rows;
            }
        }
        if delta.values().any(|rows| *rows != 0) { Effect::Recheck } else { Effect::Stable }
    }
}

pub(crate) type GroupInputs = BTreeMap<BTreeMap<String, Value>, i64>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CoveredInputs {
    fields: AggregateFields,
    residual: Option<Filter>,
}

impl CoveredInputs {
    pub(crate) fn new(fields: AggregateFields, residual: Option<Filter>) -> Self { Self { fields, residual } }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum SummaryWitness {
    Count { covered: Option<CoveredInputs> },
    Groups { covered: CoveredInputs, keys: Vec<String>, measures: Vec<Measure>, inputs: GroupInputs },
    Total { sums: Vec<[u8; 32]>, overflow: Overflow },
}

impl SummaryWitness {
    pub(crate) fn total(total: &WideSummary, overflow: Overflow) -> Self {
        Self::Total { sums: total.sums.iter().map(|sum| sum.to_le_bytes()).collect(), overflow }
    }

    fn commit<'a>(&mut self, entries: impl Iterator<Item = &'a SignedEntry>) -> Effect {
        let changed = match self {
            Self::Count { covered } => {
                let mut delta = 0i128;
                for entry in entries {
                    if let Some(covered) = covered {
                        let Some(prefix) = covered.fields.prefix(&entry.key) else { return Effect::Recheck; };
                        if covered.residual.as_ref().is_some_and(|filter| !prefix.matches(filter)) { continue; }
                    }
                    delta += i128::from(entry.signed_summary().rows);
                }
                delta != 0
            }
            Self::Groups { covered, keys, measures, inputs } => {
                let mut deltas = GroupInputs::new();
                for entry in entries {
                    let Some(prefix) = covered.fields.prefix(&entry.key) else { return Effect::Recheck; };
                    if covered.residual.as_ref().is_some_and(|filter| !prefix.matches(filter)) { continue; }
                    *deltas.entry(prefix.fields).or_default() += entry.signed_summary().rows;
                }
                deltas.retain(|_, rows| *rows != 0);
                if deltas.is_empty() { return Effect::Stable; }
                let answer = |inputs: &GroupInputs| {
                    let mut aggregate = AggregateFold::covered(keys, measures);
                    for (fields, rows) in inputs { aggregate.push_repeated(fields, *rows); }
                    aggregate.finish()
                };
                let before = answer(inputs);
                for (fields, delta) in deltas {
                    let rows = inputs.entry(fields).or_default();
                    *rows += delta;
                    if *rows < 0 { return Effect::Recheck; }
                }
                inputs.retain(|_, rows| *rows > 0);
                answer(inputs) != before
            }
            Self::Total { sums, overflow } => {
                use arrow_buffer::i256;
                let delta = entries.fold(WideSummary::zero(sums.len()), |delta, entry| delta.add(&entry.signed_summary()));
                let mut changed = delta.rows != 0;
                for (sum, delta) in sums.iter_mut().zip(delta.sums) {
                    let before = i256::from_le_bytes(*sum);
                    let after = before + delta;
                    changed |= crate::total::observed_sum(before, *overflow) != crate::total::observed_sum(after, *overflow);
                    *sum = after.to_le_bytes();
                }
                changed
            }
        };
        if changed { Effect::Recheck } else { Effect::Stable }
    }
}

impl DerivedFootprint {
    /// An answer evaluated from row histories instead of a signed section.
    pub(crate) fn place_selection() -> Self {
        Self { projections: Vec::new(), total_time: None }
    }

    pub fn is_place_selection(&self) -> bool { self.projections.is_empty() }

    fn merge_neighbours(&mut self) -> bool {
        self.projections.iter_mut().fold(false, |changed, projection| {
            if matches!(projection.sections.as_ref(), Sections::Summary(..) | Sections::Membership(_)) { return changed; }
            Arc::make_mut(&mut projection.keys).merge_neighbours() || changed
        })
    }

    fn cover_places(&mut self) -> bool {
        self.projections.iter_mut().fold(false, |changed, projection| {
            if matches!(projection.sections.as_ref(), Sections::Summary(..) | Sections::Membership(_)) { return changed; }
            Arc::make_mut(&mut projection.keys).cover_places() || changed
        })
    }

    pub fn new(places: BTreeMap<SectionKey, BTreeSet<Vec<u8>>>, keys: Footprint) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::Partitioned(places)), keys: Arc::new(keys), epochs: Arc::default(),
        }], total_time: None }
    }

    pub fn ranges(section: SectionKey, ranges: Vec<rtdb_value::index_key::KeyRange>) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::OrderedRanges(section)), keys: Arc::new(Footprint::keys(ranges)),
            epochs: Arc::default(),
        }], total_time: None }
    }

    pub(crate) fn summary(section: SectionKey, ranges: Vec<KeyRange>, summary: SummaryWitness) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::Summary(section, summary)), keys: Arc::new(Footprint::keys(ranges)),
            epochs: Arc::default(),
        }], total_time: None }
    }

    pub(crate) fn with_membership(mut self, membership: MembershipRange) -> Self {
        self.projections.push(ProjectionFootprint {
            keys: Arc::new(Footprint::keys(vec![membership.range.clone()])),
            sections: Arc::new(Sections::Membership(membership)), epochs: Arc::default(),
        });
        self
    }

    pub fn membership(&self) -> Option<&MembershipRange> {
        self.projections.iter().find_map(|projection| match projection.sections.as_ref() {
            Sections::Membership(membership) => Some(membership),
            _ => None,
        })
    }

    pub(crate) fn with_total_time(mut self, total_time: TotalTime) -> Self {
        self.total_time = Some(total_time);
        self
    }

    pub fn total_time(&self) -> Option<TotalTime> { self.total_time }

    pub fn fixed_summary_section(&self) -> Option<&SectionKey> {
        self.fixed_summary_projection().map(|(section, _)| section)
    }

    fn fixed_summary_projection(&self) -> Option<(&SectionKey, &Arc<Footprint>)> {
        if self.total_time.is_some_and(|time| time.frame.moving_valid_time) { return None; }
        self.projections.iter().find_map(|projection| match projection.sections.as_ref() {
            Sections::Summary(section, _) => Some((section, &projection.keys)),
            _ => None,
        })
    }

    pub fn summary_clock(
        &self, start: Timestamp, valid: ValidSelect, expirations: impl IntoIterator<Item = SignedEntry>,
    ) -> Option<SummaryClock> {
        let (section, keys) = self.fixed_summary_projection()?;
        Some(SummaryClock::new(section.clone(), Arc::clone(keys), start, valid, expirations))
    }

    /// Pair an ordered transfer to a kept count with its signed row retractions.
    /// These count-only entries belong to this judgment and never enter a stored index.
    pub fn with_kept_counts<'a>(
        &self, writes: &'a IndexDelta, valid: ValidSelect,
        mut kept_at: impl FnMut(&SectionKey, &[u8], Timestamp) -> Option<u64>,
    ) -> Result<Cow<'a, IndexDelta>> {
        let mut combined = Cow::Borrowed(writes);
        let valid_until = valid.section_window().to;
        for projection in &self.projections {
            let Sections::Summary(section, SummaryWitness::Total { .. }) = projection.sections.as_ref() else { continue; };
            let mut observed = BTreeSet::new();
            for entry in writes.get(section).into_iter().flatten().filter(|entry| entry.sign == Sign::Minus) {
                let Some((place, _)) = split_ordered_place(&entry.key) else { continue; };
                let key = ordered_place(&place);
                if entry.time >= valid_until || !projection.keys.contains_candidate(&key)
                    || !observed.insert((place.clone(), entry.time))
                {
                    continue;
                }
                let Some(count) = kept_at(section, &place, Timestamp(entry.time)) else { continue; };
                let rows = i64::try_from(count).map_err(|_| DerivedReadToken::invalid())?;
                combined.to_mut().entry(section.clone()).or_default().push(SignedEntry {
                    key, version: entry.version, at: entry.at, time: entry.time, sign: Sign::Plus,
                    payload: Vec::new(), summary: Summary { rows, ..Summary::default() },
                });
            }
        }
        Ok(combined)
    }

    /// This footprint recording the label epochs a read summed, per section and place (SHARD-v2 ix-guard, R26). A read
    /// across owners records each owner part's observation (`rtdb_writer`'s `observed_epochs`); the witness is judged
    /// against the owner of each place at the judging cut, so a change of any observed label epoch on any owner invalidates it.
    pub fn with_text_epochs(mut self, epochs: TextEpochs) -> Self {
        self.projections[0].epochs = Arc::new(epochs);
        self
    }

    pub fn combine(mut self, other: Self) -> Self {
        debug_assert!(self.total_time.is_none() && other.total_time.is_none());
        self.projections.extend(other.projections);
        self
    }

    /// The selection ranges to index per projection and generation, including text statistics.
    pub fn visit_ranges(&self, mut visit: impl FnMut(&SectionKey, &KeyRange)) {
        for projection in &self.projections {
            match projection.sections.as_ref() {
                Sections::OrderedRanges(section) | Sections::Summary(section, _) => {
                    for range in projection.keys.ranges() { visit(section, range); }
                }
                Sections::Membership(membership) => visit(&membership.section, &membership.range),
                Sections::Partitioned(partitions) => {
                    for (section, places) in partitions {
                        for place in places {
                            let range = prefix_range(ordered_place(place));
                            let (place_lo, place_hi) = &range;
                            for (lo, hi) in projection.keys.ranges_in(&range) {
                                let start = lo.max(place_lo);
                                let end = if hi.is_empty() { place_hi } else { hi.min(place_hi) };
                                if start < end { visit(section, &(start.clone(), end.clone())); }
                            }
                        }
                    }
                }
            }
        }
    }

    pub fn sections(&self) -> impl Iterator<Item = &SectionKey> {
        self.projections.iter().flat_map(|part| {
            let (single, partitioned) = match part.sections.as_ref() {
                Sections::OrderedRanges(key) | Sections::Summary(key, _) => (Some(key), None),
                Sections::Membership(membership) => (Some(&membership.section), None),
                Sections::Partitioned(partitions) => (None, Some(partitions)),
            };
            single.into_iter().chain(partitioned.into_iter().flat_map(BTreeMap::keys))
        })
    }

    /// Does every projection have a dependency at this place? An admitted write
    /// to a new family member invalidates the old enumeration.
    pub fn covers_place(&self, place: &[u8]) -> bool {
        let range = prefix_range(ordered_place(place));
        self.projections.iter().all(|part| match part.sections.as_ref() {
            Sections::OrderedRanges(_) | Sections::Summary(..) => part.keys.ranges_in(&range).next().is_some(),
            Sections::Membership(_) => true,
            Sections::Partitioned(partitions) => partitions.values().any(|places| places.contains(place)),
        })
    }

    pub fn matcher(&self, use_as: Use) -> DerivedMatcher {
        DerivedMatcher { projections: self.projections.iter()
            .map(|part| {
                let rule = match (part.sections.as_ref(), use_as) {
                    (Sections::Summary(_, summary), Use::Live) => MatchRule::Summary(Arc::clone(&part.keys), summary.clone()),
                    _ => MatchRule::Candidates(part.keys.matcher(use_as)),
                };
                (Arc::clone(&part.sections), rule, Arc::clone(&part.epochs))
            }).collect() }
    }
}

pub struct DerivedMatcher {
    projections: Vec<(Arc<Sections>, MatchRule, Arc<TextEpochs>)>,
}

/// Passive clock fold for a live summary with a fixed valid window.
/// Each expiration and each ordered write changes the same signed accumulator.
pub struct SummaryClock {
    section: SectionKey,
    keys: Arc<Footprint>,
    start: Timestamp,
    valid: crate::index::section::ValidSlice,
    pending: BTreeMap<Timestamp, Vec<SignedEntry>>,
}

impl SummaryClock {
    fn new(
        section: SectionKey, keys: Arc<Footprint>, start: Timestamp, valid: ValidSelect,
        expirations: impl IntoIterator<Item = SignedEntry>,
    ) -> Self {
        let valid = valid.section_window();
        let mut pending = BTreeMap::<_, Vec<_>>::new();
        for entry in expirations.into_iter().filter(|entry| keys.contains_candidate(&entry.key) && !entry.outside_valid_window(valid)) {
            if let Some(expiry) = entry.expiry().map(Timestamp).filter(|expiry| *expiry > start) {
                pending.entry(expiry).or_default().push(entry);
            }
        }
        Self { section, keys, start, valid, pending }
    }

    pub fn next(&self) -> Option<Timestamp> { self.pending.first_key_value().map(|(when, _)| *when) }

    pub fn advance(&mut self, through: Timestamp, matcher: &mut DerivedMatcher) -> Effect {
        while self.next().is_some_and(|when| when <= through) {
            let (_, entries) = self.pending.pop_first().expect("a clock boundary is present");
            let writes = IndexDelta::from([(self.section.clone(), entries)]);
            if matcher.commit(&writes, false, |_, _| true, |_| true) == Effect::Recheck {
                return Effect::Recheck;
            }
        }
        Effect::Stable
    }

    pub fn commit(&mut self, time: Timestamp, mut writes: IndexDelta, invalidated: bool, matcher: &mut DerivedMatcher) -> Effect {
        let time = time.max(self.start);
        if time.0.checked_sub(1).is_some_and(|before| self.advance(Timestamp(before), matcher) == Effect::Recheck) {
            return Effect::Recheck;
        }
        let entries = writes.entry(self.section.clone()).or_default();
        entries.retain(|entry| self.keys.contains_candidate(&entry.key)
            && !entry.outside_valid_window(self.valid) && entry.expiry().is_none_or(|expires| time.0 < expires));
        for entry in entries.iter() {
            if let Some(expires) = entry.expiry() {
                let mut inverse = entry.clone();
                inverse.sign = match entry.sign { Sign::Plus => Sign::Minus, Sign::Minus => Sign::Plus };
                self.pending.entry(Timestamp(expires)).or_default().push(inverse);
            }
        }
        entries.extend(self.pending.remove(&time).into_iter().flatten());
        matcher.commit(&writes, invalidated, |_, _| true, |_| true)
    }
}

enum MatchRule {
    Candidates(Matcher),
    Summary(Arc<Footprint>, SummaryWitness),
}

impl MatchRule {
    fn commit<'a>(&mut self, entries: impl Iterator<Item = &'a SignedEntry>, residual: &mut impl FnMut(&SignedEntry) -> bool) -> Effect {
        match self {
            Self::Candidates(matcher) => matcher.commit(entries, false, residual),
            Self::Summary(keys, summary) => summary.commit(entries.filter(|entry| keys.contains_candidate(&entry.key) && residual(entry))),
        }
    }
}

impl DerivedMatcher {
    /// The epoch channel of the same matcher is independent of its posting ranges.
    pub fn first_epoch_change(
        &self, mut changed: impl FnMut(&SectionKey, &[u8], &EpochSelection) -> Option<Version>,
    ) -> Option<Version> {
        self.projections.iter().flat_map(|(_, _, epochs)| epochs.iter())
            .filter_map(|((section, place), epochs)| changed(section, place, epochs)).min()
    }

    /// Match one ordered commit across its selected parts. The caller admits valid time, expiry and row authority
    /// independently of any candidate residual. The projection footprint excludes writes from every other generation.
    pub fn commit(
        &mut self,
        writes: &IndexDelta,
        invalidated: bool,
        mut admitted: impl FnMut(&SectionKey, &SignedEntry) -> bool,
        mut residual: impl FnMut(&SignedEntry) -> bool,
    ) -> Effect {
        if invalidated { return Effect::Recheck; }
        let mut effect = Effect::Stable;
        for (sections, matcher, _) in &mut self.projections {
            let result = match sections.as_ref() {
                Sections::OrderedRanges(section) | Sections::Summary(section, _) => {
                    let entries = writes.get(section).into_iter().flatten().filter(|entry| admitted(section, entry));
                    matcher.commit(entries, &mut residual)
                }
                Sections::Membership(membership) => {
                    let entries = writes.get(&membership.section).into_iter().flatten().filter(|entry| admitted(&membership.section, entry));
                    membership.changed(entries)
                }
                Sections::Partitioned(places) => {
                    let entries = places.iter().filter_map(|(key, places)| Some((key, places, writes.get(key)?)))
                        .flat_map(|(key, places, entries)| entries.iter().filter(move |entry| {
                            split_ordered_place(&entry.key).is_some_and(|(place, _)| places.contains(&place))
                        }).map(move |entry| (key, entry)))
                        .filter_map(|(key, entry)| admitted(key, entry).then_some(entry));
                    matcher.commit(entries, &mut residual)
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
    use crate::index::{projection::VersionId, section::{Sign, Summary}};
    use rtdb_value::id::TableRef;

    #[test]
    fn a_clamped_total_folds_quiet_changes_before_it_leaves_the_clamp() {
        use arrow_buffer::i256;
        use crate::index::section::Summary;

        let max = i256::from_i128(i128::MAX);
        let mut held = SummaryWitness::total(&WideSummary { rows: 1, length: 0, sums: vec![max] }, Overflow::Clamp);
        let signed = |sum| SignedEntry {
            key: Vec::new(), version: VersionId { iid: [1; 16], system_from: 1, ordinal: 0 },
            at: 2, time: 2, sign: Sign::Plus, payload: vec![], summary: Summary { rows: 0, length: 0, sums: vec![sum] },
        };
        assert_eq!(held.commit([&signed(5)].into_iter()), Effect::Stable);
        assert_eq!(held.commit([&signed(-3)].into_iter()), Effect::Stable);
        assert_eq!(held.commit([&signed(-3)].into_iter()), Effect::Recheck);
    }

    #[test]
    fn a_kept_count_joins_its_retractions_once_and_only_in_the_admitted_window() {
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let key = ordered_place(b"selected");
        let footprint = DerivedFootprint::summary(section.clone(), vec![prefix_range(key.clone())],
            SummaryWitness::total(&WideSummary::zero(0), Overflow::Refuse));
        let minus = |ordinal| SignedEntry {
            key: key.clone(), version: VersionId { iid: [1; 16], system_from: 1, ordinal },
            at: 2, time: 20, sign: Sign::Minus, payload: vec![], summary: Summary { rows: 1, ..Summary::default() },
        };
        let delta = IndexDelta::from([(section.clone(), vec![minus(0), minus(1)])]);
        let kept_at = |key: &SectionKey, place: &[u8], time| {
            (key == &section && place == b"selected" && time == Timestamp(20)).then_some(2)
        };
        let judge = |writes: &IndexDelta| footprint.matcher(Use::Live).commit(writes, false, |_, _| true, |_| true);
        assert_eq!(judge(&footprint.with_kept_counts(&delta, ValidSelect::All, kept_at).unwrap()), Effect::Stable);
        assert_eq!(judge(&footprint.with_kept_counts(&delta, ValidSelect::At(19), kept_at).unwrap()), Effect::Recheck);
        assert_eq!(judge(&footprint.with_kept_counts(&delta, ValidSelect::All, |_, _, _| None).unwrap()), Effect::Recheck);
    }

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
            assert_eq!(matcher.commit(&misses, false, |_, _| true, |_| true), Effect::Stable);
            assert_eq!(matcher.commit(&hits, false, |_, _| false, |_| true), Effect::Stable);
            assert_eq!(matcher.commit(&hits, false, |_, _| true, |_| true), Effect::Recheck);
        }
    }

    #[test]
    fn epoch_witness_rechecks_only_its_postings_or_a_published_epoch() {
        use crate::text::epochs::{CorpusDelta, PlaceEpochs};

        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let place = b"home".to_vec();
        let term = [ordered_place(&place), b"/posting/fox/".to_vec()].concat();
        let epoch = PlaceEpochs::from_corpora(Version(8), None, BTreeMap::from([(None, CorpusDelta::default())])).unwrap();
        let selected = epoch.select(Version(8), 0, Some([None]), &[], 1).unwrap().unwrap().epochs;
        let footprint = DerivedFootprint::new(
            BTreeMap::from([(section.clone(), BTreeSet::from([place.clone()]))]),
            Footprint::keys(vec![prefix_range(term.clone())]),
        ).with_text_epochs(BTreeMap::from([((section.clone(), place.clone()), selected.clone())]));
        let writes = |suffix: &[u8]| BTreeMap::from([(section.clone(), vec![SignedEntry {
            key: [ordered_place(&place), suffix.to_vec()].concat(),
            version: VersionId { iid: [1; 16], system_from: 9, ordinal: 0 },
            at: 9, time: 9, sign: Sign::Plus, payload: vec![], summary: Summary::default(),
        }])]);
        let unrelated = writes(b"/document/new");
        let posting = writes(b"/posting/fox/new");
        for use_as in [Use::Live, Use::Unchanged] {
            let mut matcher = footprint.matcher(use_as);
            assert_eq!(matcher.commit(&unrelated, false, |_, _| true, |_| true), Effect::Stable);
            assert_eq!(matcher.first_epoch_change(|_, _, _| None), None);
            assert_eq!(matcher.first_epoch_change(|key, logical_place, epochs| {
                assert_eq!(key, &section);
                assert_eq!(logical_place, place.as_slice());
                assert_eq!(epochs, &selected);
                Some(Version(10))
            }), Some(Version(10)));
            assert_eq!(matcher.commit(&posting, false, |_, _| true, |_| true), Effect::Recheck);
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
        assert_eq!(matcher.commit(&crossed, false, |_, _| true, |_| true), Effect::Stable);
        for (key, place) in [(text, b"text-place".as_slice()), (vector, b"vector-place".as_slice())] {
            let matching = BTreeMap::from([(key, vec![entry(place)])]);
            assert_eq!(matcher.commit(&matching, false, |_, _| true, |_| true), Effect::Recheck);
        }
    }

    #[test]
    fn a_witness_is_bounded_and_checks_the_read_scope_and_incarnation() {
        use rtdb_value::{coord::Cut, labels::LabelScope};
        let scope = |read, write| ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([vec![read]]), write: BTreeSet::from([vec![write]]),
        });
        let table = TableName::new("app", "docs").unwrap();
        let section = SectionKey { table: table.table_ref(), identity: [3; 32], generation: 7 };
        let cut = TimedCut { basis: Cut::new([1; 16], 42), system_time: Timestamp(45) };
        let make = |place: Vec<u8>| {
            let range = prefix_range(ordered_place(&place));
            let selection = WitnessSelection {
                table: table.clone(), places: BTreeSet::from([place]), families: BTreeSet::new(), valid: ValidSelect::All,
            };
            WitnessEvidence::new(cut, 41, &scope(9, 8), selection, DerivedFootprint::ranges(section.clone(), vec![range]), Timestamp(50))
        };
        let original = make(b"place".to_vec());
        let decoded = WitnessEvidence::decode(&original.encode().unwrap().unwrap()).unwrap();
        assert_eq!(decoded, original);
        assert!(decoded.check_context([1; 16], 41, &scope(9, 2)).is_ok());
        for (database, incarnation, reader) in [
            ([2; 16], 41, scope(9, 8)),
            ([1; 16], 42, scope(9, 8)),
            ([1; 16], 41, scope(8, 8)),
            ([1; 16], 41, ReaderScope::Unrestricted),
        ] {
            assert_eq!(decoded.check_context(database, incarnation, &reader).unwrap_err().kind,
                DerivedReadToken::invalid().kind);
        }
        assert_eq!(make(vec![7; DerivedReadToken::MAX_BYTES]).encode().unwrap(), None);
    }

    #[test]
    fn an_oversized_witness_seals_an_intermediate_cover_with_the_same_scope() {
        use rtdb_value::coord::Cut;

        let selection = WitnessSelection {
            table: TableName::new("app", "docs").unwrap(), places: BTreeSet::from([b"home".to_vec()]),
            families: BTreeSet::new(), valid: ValidSelect::All,
        };
        let section = SectionKey { table: selection.table.table_ref(), identity: [3; 32], generation: 7 };
        let key = |number: u16| [ordered_place(b"home"), vec![b'x'; 84], number.to_be_bytes().to_vec()].concat();
        let ranges: Vec<_> = (0..120).map(|number| prefix_range(key(number * 4))).collect();
        let cut = TimedCut { basis: Cut::new([1; 16], 42), system_time: Timestamp(45) };
        let witness = WitnessEvidence::new(cut, 41, &ReaderScope::Unrestricted, selection.clone(),
            DerivedFootprint::ranges(section.clone(), ranges.clone()), Timestamp(50));
        assert!(witness.try_encode().unwrap().is_none());

        let decoded = WitnessEvidence::decode(&witness.encode().unwrap().unwrap()).unwrap();
        assert_eq!(decoded.cut(), cut);
        assert_eq!(decoded.selection(), &selection);
        let mut cover = Vec::new();
        decoded.footprint().visit_ranges(|found, range| {
            assert_eq!(found, &section);
            cover.push(range.clone());
        });
        assert_eq!(cover.len(), ranges.len() / 2);
        assert!(ranges.iter().all(|(lo, hi)| cover.iter().any(|(start, end)| start <= lo && hi <= end)));
        assert!(cover.iter().all(|(lo, hi)| !(lo <= &key(6) && &key(6) < hi)));
    }

    #[test]
    fn an_interest_routes_each_range_only_under_its_own_section_generation() {
        let left = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let right = SectionKey { generation: 2, ..left.clone() };
        let place = |name: &[u8]| BTreeSet::from([name.to_vec()]);
        let footprint = DerivedFootprint::new(
            BTreeMap::from([(left.clone(), place(b"left")), (right.clone(), place(b"right"))]),
            Footprint::keys(vec![(Vec::new(), Vec::new())]),
        );
        let mut routes = BTreeMap::new();
        footprint.visit_ranges(|key, range| { routes.insert(key.clone(), range.clone()); });
        assert!(footprint.covers_place(b"left"));
        assert!(!footprint.covers_place(b"unseen"));
        assert_eq!(routes, BTreeMap::from([
            (left, prefix_range(ordered_place(b"left"))),
            (right, prefix_range(ordered_place(b"right"))),
        ]));
    }
}
