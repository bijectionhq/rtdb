//! Generation and place admission for a typed read's derived-key witness.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bincode::Options;
use crate::{footprint::{Effect, Footprint, Matcher, Use}, touch::Part};
use rtdb_index::section::{ContributorDigest, IndexDelta, IndexRead, ScanDirection, SectionKey, Sign, SignedEntry, ValidSlice, WideSummary};
use rtdb_value::index_key::{KeyRange, KeySpan, OrderedField, intersection, ordered_place, prefix_range, skip_ordered_field, split_ordered_field, split_ordered_place};
use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
use rtdb_value::{coord::{TimedCut, Version}, error::Result, id::TableRef, labels::ReaderScope, timestamp::Timestamp};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use rtdb_index::total::{Overflow, TotalFrame};
use rtdb_text_epochs::epochs::{EpochSelection, TextEpochs};

/// The payload RTDB seals under the database's read-token key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WitnessEvidence<S, A> {
    cut: TimedCut,
    incarnation: u64,
    scope: [u8; 32],
    // Part of the opaque seal identity. This slot carries no retention policy.
    seal_stamp: Timestamp,
    selection: S,
    footprint: DerivedFootprint<A>,
}

impl<S: Clone + Serialize + DeserializeOwned, A: Clone + Serialize + DeserializeOwned> WitnessEvidence<S, A> {
    const ENCODING: &'static [u8] = b"rtdb.witness\x08";
    const COMPACT_ENCODING: &'static [u8] = b"rtdb.witness.compact\x04";
    const MEMBERSHIP_ENCODING: &'static [u8] = b"rtdb.witness.membership\x05";
    const COMPACT_MEMBERSHIP_ENCODING: &'static [u8] = b"rtdb.witness.membership.compact\x05";

    pub fn new(
        cut: TimedCut, incarnation: u64, scope: &ReaderScope, selection: S,
        footprint: DerivedFootprint<A>, seal_stamp: Timestamp,
    ) -> Self {
        Self {
            cut, incarnation, scope: scope.read_fingerprint(), seal_stamp, selection, footprint,
        }
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn incarnation(&self) -> u64 { self.incarnation }

    pub fn selection(&self) -> &S { &self.selection }

    pub fn footprint(&self) -> &DerivedFootprint<A> { &self.footprint }

    pub fn footprint_mut(&mut self) -> &mut DerivedFootprint<A> { &mut self.footprint }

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
        if self.footprint.memberships().next().is_some() {
            if let Some(exact) = self.try_encode_as(Self::MEMBERSHIP_ENCODING, witness_encoding)? { return Ok(Some(exact)); }
            return self.try_encode_as(Self::COMPACT_MEMBERSHIP_ENCODING, compact_witness_encoding);
        }
        if let Some(exact) = self.try_encode_as(Self::ENCODING, witness_encoding)? { return Ok(Some(exact)); }
        self.try_encode_as(Self::COMPACT_ENCODING, compact_witness_encoding)
    }

    fn try_encode_as<O: Options>(&self, prefix: &[u8], encoding: impl Fn() -> O) -> Result<Option<Vec<u8>>> {
        let size = encoding().serialized_size(self).map_err(|_| DerivedReadToken::invalid())?;
        if size > (DerivedReadToken::MAX_BYTES - prefix.len()) as u64 { return Ok(None); }
        let mut bytes = Vec::with_capacity(prefix.len() + size as usize);
        bytes.extend_from_slice(prefix);
        encoding().serialize_into(&mut bytes, self).map_err(|_| DerivedReadToken::invalid())?;
        Ok(Some(bytes))
    }

    pub fn decode(authenticated: &[u8]) -> Result<Self> {
        if authenticated.len() > DerivedReadToken::MAX_BYTES { return Err(DerivedReadToken::invalid()); }
        if let Some(body) = authenticated.strip_prefix(Self::COMPACT_MEMBERSHIP_ENCODING) {
            return Self::decode_as(body, compact_witness_encoding(), true);
        }
        if let Some(body) = authenticated.strip_prefix(Self::MEMBERSHIP_ENCODING) {
            return Self::decode_as(body, witness_encoding(), true);
        }
        if let Some(body) = authenticated.strip_prefix(Self::COMPACT_ENCODING) {
            return Self::decode_as(body, compact_witness_encoding(), false);
        }
        let body = authenticated.strip_prefix(Self::ENCODING).ok_or_else(DerivedReadToken::invalid)?;
        Self::decode_as(body, witness_encoding(), false)
    }

    fn decode_as(body: &[u8], encoding: impl Options, membership: bool) -> Result<Self> {
        let evidence: Self = encoding.with_limit(DerivedReadToken::MAX_BYTES as u64)
            .deserialize(body).map_err(|_| DerivedReadToken::invalid())?;
        if evidence.footprint.memberships().next().is_some() != membership { return Err(DerivedReadToken::invalid()); }
        Ok(evidence)
    }
}

pub fn witness_encoding() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn compact_witness_encoding() -> impl Options {
    bincode::DefaultOptions::new().with_varint_encoding().reject_trailing_bytes()
}

/// The places of one table that a read took rows from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadPlaces {
    /// Those that its predicate selects.
    Selected,
    /// These alone, whatever its predicate selects: a membership read takes only the places granted at its cut.
    Captured(BTreeSet<Vec<u8>>),
    /// A range of the witness names no place, so any place may be one of them.
    Unknown,
}

/// The signed-section dependencies of one read.
///
/// A place census is judged by its own rule and not by the signed matcher, so its premise is always the only projection
/// ([`census_alone`]). Every way to add a projection checks it, and so does a decode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedFootprint<A> {
    #[serde(deserialize_with = "decode_projections", bound(deserialize = "A: Deserialize<'de>"))]
    projections: Vec<ProjectionFootprint<A>>,
    total_time: Option<TotalTime>,
    /// The instant that a place selection judged expiry at, where it is later than the cut.
    /// It stands in the filter of the recorded answer, and whoever opens the answer for a live reader sets it here.
    #[serde(skip)]
    selection_live_at: Option<Timestamp>,
}

/// Whether no census premise stands beside another projection.
fn census_alone<A>(projections: &[ProjectionFootprint<A>]) -> bool {
    projections.len() <= 1 || !projections.iter().any(|projection| projection.sections.is_census())
}

fn decode_projections<'de, D: serde::Deserializer<'de>, A: Deserialize<'de>>(bytes: D) -> std::result::Result<Vec<ProjectionFootprint<A>>, D::Error> {
    let projections = Vec::deserialize(bytes)?;
    if !census_alone(&projections) {
        return Err(serde::de::Error::custom("a place census stands beside another dependency"));
    }
    Ok(projections)
}

/// The evaluation clock and first possible time-only change of a total over the captured cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TotalTime {
    pub frame: TotalFrame,
    pub recheck_at: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ProjectionFootprint<A> {
    sections: Arc<Sections<A>>,
    keys: Arc<Footprint>,
    epochs: Arc<TextEpochs>,
    /// The instant the read judged expiry at, where it is later than the cut.
    live_at: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Sections<A> {
    /// The ranges themselves delimit the selection of places.
    OrderedRanges(SectionKey),
    /// Each partition contributes only its own places to the combined statistics.
    Partitioned(BTreeMap<SectionKey, BTreeSet<Vec<u8>>>),
    /// The ranges and input projection are also the arithmetic domain of a summary answer.
    Summary(SectionKey, A),
    Membership(MembershipRange),
    /// The caller checks admitted row histories for these places.
    Rows { places: BTreeSet<Vec<u8>>, expiry: Option<Timestamp> },
    /// Publication premise over retained occupancy, with the erase state that keeps the interval judgeable.
    PlaceCensus(PlaceCensusPremise),
    /// The one range passed by a page of a census under a named hold.
    PlaceCensusRange(PlaceCensusRangePremise),
    /// Exact vector ranges whose answer never consults a learned router or calibration.
    ExactVector(SectionKey),
}

impl<A> Sections<A> {
    fn keys(&self) -> impl Iterator<Item = &SectionKey> {
        let (single, partitions) = match self {
            Self::OrderedRanges(key) | Self::ExactVector(key) | Self::Summary(key, _) => (Some(key), None),
            Self::Membership(membership) => (Some(&membership.section), None),
            Self::PlaceCensus(premise) => (Some(&premise.section), None),
            Self::PlaceCensusRange(premise) => (Some(&premise.census.section), None),
            Self::Partitioned(partitions) => (None, Some(partitions)),
            Self::Rows { .. } => (None, None),
        };
        single.into_iter().chain(partitions.into_iter().flat_map(BTreeMap::keys))
    }

    fn is_census(&self) -> bool { matches!(self, Self::PlaceCensus(_) | Self::PlaceCensusRange(_)) }

    fn allows_coalescing(&self) -> bool {
        matches!(self, Self::OrderedRanges(_) | Self::ExactVector(_) | Self::Partitioned(_) | Self::PlaceCensus(_) | Self::PlaceCensusRange(_))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaceCensusPremise {
    pub section: SectionKey,
    pub generation: u64,
    pub erasure: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaceCensusRangePremise {
    pub census: PlaceCensusPremise,
    pub range: KeyRange,
    pub hold: PlaceCensusHold,
}

/// A durable enrollment of one named feed hold. Renewals preserve this identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaceCensusHold {
    pub name: String,
    pub opened: Version,
    pub from: Version,
}

/// An ordered interval in a membership section of another table.
/// One declared ordered column names a logical member of the selected family.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipRange {
    pub section: SectionKey,
    pub range: KeyRange,
    pub place: Vec<u8>,
    pub family: Vec<u8>,
    pub arity: usize,
    pub member_column: usize,
    /// A fixed valid-time window for a bitemporal membership projection.
    pub valid: Option<ValidSlice>,
}

impl MembershipRange {
    fn keys_at<'section, 'read>(
        &'read self, read: &'read IndexRead<'section>, time: Timestamp,
    ) -> impl Iterator<Item = &'section [u8]> + use<'section, 'read> {
        let temporal = self.valid.map(|window| (window, time.0));
        rtdb_index::derive::ordered_keys(read, &self.range, ScanDirection::Forward, temporal)
    }

    /// The member ids nominated by already-admitted sections at one pin.
    /// Several visible tuples can name the same member when the selection spans valid instants.
    pub fn members_at<'section, 'read>(
        &'read self, read: &'read IndexRead<'section>, time: Timestamp,
    ) -> impl Iterator<Item = Vec<u8>> + use<'section, 'read> {
        self.keys_at(read, time).filter_map(|key| self.member(key))
    }

    /// Registry storage keys to hydrate for visibility admission, before routing the admitted destinations.
    pub fn registry_keys_at<'section, 'read>(
        &'read self, read: &'read IndexRead<'section>, time: Timestamp,
    ) -> impl Iterator<Item = Vec<u8>> + use<'section, 'read> {
        self.keys_at(read, time).filter(|key| self.member(key).is_some())
            .filter_map(|key| rtdb_index::derive::entry_row(key, self.arity))
    }

    pub fn member(&self, key: &[u8]) -> Option<Vec<u8>> {
        if key < self.range.0.as_slice() || key >= self.range.1.as_slice() { return None; }
        ordered_member(key, self.member_column, &self.family)
    }

    fn changed<'a>(&self, entries: impl Iterator<Item = &'a SignedEntry>) -> Effect {
        let mut delta = BTreeMap::<_, i128>::new();
        for entry in entries {
            if let Some(member) = self.member(&entry.key) {
                let width = match self.valid {
                    Some(window) => entry.temporal_bounds().map_or(0, |(slice, _)| slice.within(window)),
                    None => 1,
                };
                *delta.entry(member).or_default() += width * entry.signed_summary().rows;
            }
        }
        if delta.values().any(|rows| *rows != 0) { Effect::Recheck } else { Effect::Stable }
    }
}

/// Reads the destination from an ordered membership tuple, whose column is resolved against its index declaration.
pub fn ordered_member_value(key: &[u8], column: usize) -> Option<Vec<u8>> {
    let (_, mut rest) = split_ordered_place(key)?;
    for _ in 0..column { rest = skip_ordered_field(rest)?; }
    let (OrderedField::Binary(member) | OrderedField::Id(member), _) = split_ordered_field(rest)? else { return None; };
    (!member.is_empty() && u16::try_from(member.len()).is_ok()).then_some(member)
}

pub fn ordered_member(key: &[u8], column: usize, family: &[u8]) -> Option<Vec<u8>> {
    let member = ordered_member_value(key, column)?;
    (rtdb_value::place::family_of(&member) == family).then_some(member)
}

/// The answer semantics a consumer supplies for a signed summary.
pub trait SummaryMatch: Clone {
    fn receives_kept_counts(&self) -> bool;
    fn commit<'a>(&mut self, entries: impl Iterator<Item = &'a SignedEntry>, kept_rows: i128) -> Effect;
}

/// The observed sums of a total before the next commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TotalWitness {
    sums: Vec<[u8; 32]>,
    overflow: Overflow,
    contributors: ContributorDigest,
}

impl TotalWitness {
    pub fn new(total: &WideSummary, overflow: Overflow, contributors: ContributorDigest) -> Self {
        Self { sums: total.sums.iter().map(|sum| sum.to_le_bytes()).collect(), overflow, contributors }
    }
}

impl SummaryMatch for TotalWitness {
    fn receives_kept_counts(&self) -> bool { true }

    fn commit<'a>(&mut self, entries: impl Iterator<Item = &'a SignedEntry>, kept_rows: i128) -> Effect {
        let Self { sums, overflow, contributors } = self;
        use arrow_buffer::i256;
        let mut delta = WideSummary::zero(sums.len());
        let mut after_contributors = *contributors;
        for entry in entries {
            delta = delta.add(&entry.signed_summary());
            after_contributors = after_contributors.combine(ContributorDigest::signed(entry));
        }
        let mut changed = delta.rows + kept_rows != 0 || after_contributors != *contributors;
        for (sum, delta) in sums.iter_mut().zip(delta.sums) {
            let before = i256::from_le_bytes(*sum);
            let after = before + delta;
            changed |= rtdb_index::total::observed_sum(before, *overflow) != rtdb_index::total::observed_sum(after, *overflow);
            *sum = after.to_le_bytes();
        }
        if changed { Effect::Recheck } else { Effect::Stable }
    }
}

impl<A: Clone> DerivedFootprint<A> {
    pub fn place_census(table: TableRef, generation: u64, erasure: [u8; 32]) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::PlaceCensus(PlaceCensusPremise { section: rtdb_index::occupancy::key(table), generation, erasure })),
            keys: Arc::new(Footprint::keys(vec![rtdb_index::occupancy::after(None)])),
            epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    pub fn place_census_premise(&self) -> Option<&PlaceCensusPremise> {
        let [projection] = self.projections.as_slice() else { return None };
        match projection.sections.as_ref() {
            Sections::PlaceCensus(premise) => Some(premise),
            _ => None,
        }
    }

    pub fn place_census_range(
        table: TableRef, generation: u64, erasure: [u8; 32], range: KeyRange, hold: PlaceCensusHold,
    ) -> Self {
        let census = PlaceCensusPremise { section: rtdb_index::occupancy::key(table), generation, erasure };
        Self { projections: vec![ProjectionFootprint {
            keys: Arc::new(Footprint::keys(vec![range.clone()])),
            sections: Arc::new(Sections::PlaceCensusRange(PlaceCensusRangePremise { census, range, hold })),
            epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    pub fn place_census_range_premise(&self) -> Option<&PlaceCensusRangePremise> {
        let [projection] = self.projections.as_slice() else { return None };
        match projection.sections.as_ref() {
            Sections::PlaceCensusRange(premise) => Some(premise),
            _ => None,
        }
    }

    /// An answer evaluated from row histories instead of a signed section.
    pub fn place_selection() -> Self {
        Self { projections: Vec::new(), total_time: None, selection_live_at: None }
    }

    pub fn is_place_selection(&self) -> bool { self.projections.is_empty() }

    pub fn rows(places: BTreeSet<Vec<u8>>, expiry: Option<Timestamp>) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::Rows { places, expiry }),
            keys: Arc::new(Footprint::keys(Vec::new())),
            epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    pub fn row_scope(&self) -> Option<(&BTreeSet<Vec<u8>>, Option<Timestamp>)> {
        self.projections.iter().find_map(|projection| match projection.sections.as_ref() {
            Sections::Rows { places, expiry } => Some((places, *expiry)),
            _ => None,
        })
    }

    /// The places of `table`, the table of the read's own predicate, that the read took rows from. The ranges of a
    /// registry select grants and not rows of `table`.
    pub fn read_places(&self, table: &TableRef) -> ReadPlaces {
        if let Some((places, _)) = self.row_scope() { return ReadPlaces::Captured(places.clone()); }
        if self.memberships().next().is_none() { return ReadPlaces::Selected; }
        let mut places = BTreeSet::new();
        let mut unknown = false;
        self.visit_ranges(|section, (lo, _)| {
            if section.table != *table { return; }
            match split_ordered_place(lo) {
                Some((place, _)) => { places.insert(place); }
                None => unknown = true,
            }
        });
        if unknown { ReadPlaces::Unknown } else { ReadPlaces::Captured(places) }
    }

    /// The captured destinations of a membership read. Registry ranges select grants, not data rows.
    pub fn membership_destinations(&self) -> Option<BTreeSet<Vec<u8>>> {
        self.memberships().next()?;
        let mut places = BTreeSet::new();
        for projection in &self.projections {
            match projection.sections.as_ref() {
                Sections::OrderedRanges(_) | Sections::ExactVector(_) | Sections::Summary(..) => places.extend(
                    projection.keys.ranges().filter_map(|(lo, _)| split_ordered_place(lo).map(|(place, _)| place)),
                ),
                Sections::Rows { places: rows, .. } => places.extend(rows.iter().cloned()),
                Sections::Partitioned(partitions) => places.extend(partitions.values().flatten().cloned()),
                Sections::Membership(_) | Sections::PlaceCensus(_) | Sections::PlaceCensusRange(_) => {}
            }
        }
        Some(places)
    }

    pub fn merge_neighbours(&mut self) -> bool {
        self.projections.iter_mut().fold(false, |changed, projection| {
            if !projection.sections.allows_coalescing() { return changed; }
            Arc::make_mut(&mut projection.keys).merge_neighbours() || changed
        })
    }

    pub fn cover_places(&mut self) -> bool {
        self.projections.iter_mut().fold(false, |changed, projection| {
            if !projection.sections.allows_coalescing() { return changed; }
            Arc::make_mut(&mut projection.keys).cover_places() || changed
        })
    }

    pub fn new(places: BTreeMap<SectionKey, BTreeSet<Vec<u8>>>, keys: Footprint) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::Partitioned(places)), keys: Arc::new(keys), epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    pub fn ranges(section: SectionKey, ranges: Vec<rtdb_value::index_key::KeyRange>) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::OrderedRanges(section)), keys: Arc::new(Footprint::keys(ranges)),
            epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    /// Ranges of an exact vector read that never consults a learned router or calibration.
    pub fn exact_vector_ranges(section: SectionKey, ranges: Vec<rtdb_value::index_key::KeyRange>) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::ExactVector(section)), keys: Arc::new(Footprint::keys(ranges)),
            epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    pub fn summary(section: SectionKey, ranges: Vec<KeyRange>, summary: A) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::Summary(section, summary)), keys: Arc::new(Footprint::keys(ranges)),
            epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    pub fn with_membership(mut self, membership: MembershipRange) -> Self {
        self.add(ProjectionFootprint {
            keys: Arc::new(Footprint::keys(vec![membership.range.clone()])),
            sections: Arc::new(Sections::Membership(membership)), epochs: Arc::default(), live_at: None,
        });
        self
    }

    /// The one way a footprint gains a further projection.
    fn add(&mut self, projection: ProjectionFootprint<A>) {
        self.projections.push(projection);
        assert!(census_alone(&self.projections), "a place census takes no other dependency");
    }

    pub fn membership(&self) -> Option<&MembershipRange> {
        self.memberships().next()
    }

    pub fn memberships(&self) -> impl Iterator<Item = &MembershipRange> {
        self.projections.iter().filter_map(|projection| match projection.sections.as_ref() {
            Sections::Membership(membership) => Some(membership),
            _ => None,
        })
    }

    /// An answer guard compares a digest after a candidate change. It needs the ranges and clocks,
    /// while live summary inputs belong to the separate subscription witness.
    pub fn into_answer_ranges(mut self) -> Self {
        for projection in &mut self.projections {
            if let Sections::Summary(section, _) = projection.sections.as_ref() {
                projection.sections = Arc::new(Sections::OrderedRanges(section.clone()));
            }
        }
        self
    }

    pub fn with_total_time(mut self, total_time: TotalTime) -> Self {
        self.total_time = Some(total_time);
        self
    }

    pub fn total_time(&self) -> Option<TotalTime> { self.total_time }

    pub fn live_summary(&self) -> Option<(&SectionKey, &A)> {
        self.projections.iter().find_map(|projection| match projection.sections.as_ref() {
            Sections::Summary(section, summary) => Some((section, summary)),
            _ => None,
        })
    }

    /// Restore the value matcher on the exact ranges already authenticated by the held answer.
    pub fn restore_live_summary(&mut self, section: SectionKey, summary: A) -> Result<()> {
        let mut selected = self.projections.iter_mut().filter(|projection| {
            matches!(projection.sections.as_ref(), Sections::OrderedRanges(key) if key == &section)
        });
        let projection = selected.next().ok_or_else(DerivedReadToken::invalid)?;
        if selected.next().is_some() { return Err(DerivedReadToken::invalid()); }
        projection.sections = Arc::new(Sections::Summary(section, summary));
        Ok(())
    }

    pub fn summary_section(&self) -> Option<&SectionKey> {
        self.summary_projection().map(|(section, _)| section)
    }

    fn summary_projection(&self) -> Option<(&SectionKey, &Arc<Footprint>)> {
        self.projections.iter().find_map(|projection| match projection.sections.as_ref() {
            Sections::Summary(section, _) => Some((section, &projection.keys)),
            _ => None,
        })
    }

    /// The clock at which the summary over `section` was read at `cut`.
    pub fn summary_frame(&self, section: &SectionKey, cut: TimedCut) -> TotalFrame {
        self.total_time.map_or_else(
            || TotalFrame { live_at: self.live_at(section).unwrap_or(cut.system_time), moving_valid_time: false },
            |time| time.frame,
        )
    }

    pub fn summary_clock(
        &self, cut: TimedCut, valid: ValidSlice, slices: impl IntoIterator<Item = SignedEntry>,
        kept: impl IntoIterator<Item = KeptCount>,
    ) -> Option<SummaryClock> {
        let (section, keys) = self.summary_projection()?;
        let frame = self.summary_frame(section, cut);
        Some(SummaryClock::new(section.clone(), Arc::clone(keys), frame, valid, slices, kept))
    }

    /// Finds count transfers from the same commit as the admitted row retractions.
    pub fn kept_counts(
        &self, writes: &IndexDelta, valid: ValidSlice,
        mut kept_at: impl FnMut(&SectionKey, &[u8], Timestamp, u64) -> Option<u64>,
    ) -> Vec<KeptCount> where A: SummaryMatch {
        let Some((section, summary, keys)) = self.projections.iter().find_map(|projection| {
            match projection.sections.as_ref() {
                Sections::Summary(section, summary) => Some((section, summary, &projection.keys)),
                _ => None,
            }
        }) else { return Vec::new(); };
        if !summary.receives_kept_counts() { return Vec::new(); }
        let valid_until = self.total_time.filter(|time| time.frame.moving_valid_time).map_or(valid.to, |_| i64::MAX);
        let mut observed = BTreeSet::new();
        writes.get(section).into_iter().flatten().filter(|entry| entry.sign == Sign::Minus).filter_map(|entry| {
            let (place, _) = split_ordered_place(&entry.key)?;
            let key = ordered_place(&place);
            if entry.time >= valid_until || !keys.contains_candidate(&key)
                || !observed.insert((place.clone(), entry.time, entry.at))
            {
                return None;
            }
            let at = Timestamp(entry.time);
            let rows = kept_at(section, &place, at, entry.at)?;
            Some(KeptCount { key, at, rows })
        }).collect()
    }

    pub fn summary_places(&self) -> impl Iterator<Item = Vec<u8>> {
        self.summary_projection().into_iter().flat_map(|(_, keys)| keys.ranges())
            .filter_map(|(lo, _)| split_ordered_place(lo).map(|(place, _)| place))
    }

    /// This footprint recording the label epochs a read summed, per section and place (SHARD-v2 ix-guard, R26). A read
    /// across owners records each owner part's observation (`rtdb_writer`'s `observed_epochs`); the witness is judged
    /// against the owner of each place at the judging cut, so a change of any observed label epoch on any owner invalidates it.
    pub fn with_text_epochs(mut self, epochs: TextEpochs) -> Self {
        if let Some(projection) = self.projections.first_mut() {
            projection.epochs = Arc::new(epochs);
        } else {
            debug_assert!(epochs.is_empty(), "text epochs require a projection footprint");
        }
        self
    }

    /// This footprint of a read that judged expiry at `instant`, after its cut.
    pub fn with_live_at(mut self, instant: Timestamp) -> Self {
        self.set_live_at(instant);
        self
    }

    /// Records that the read judged the rows of its own table at `instant`, after its cut.
    /// It read the grants of a registry at the cut.
    pub fn set_live_at(&mut self, instant: Timestamp) {
        if self.is_place_selection() { self.selection_live_at = Some(instant); }
        for projection in &mut self.projections {
            if !matches!(projection.sections.as_ref(), Sections::Membership(_)) { projection.live_at = Some(instant); }
        }
    }

    /// The instant at which a read that took its rows from their histories judged expiry, where it is later than the cut.
    pub fn rows_live_at(&self) -> Option<Timestamp> {
        if self.is_place_selection() { return self.selection_live_at; }
        self.projections.iter().find(|projection| matches!(projection.sections.as_ref(), Sections::Rows { .. }))
            .and_then(|projection| projection.live_at)
    }

    /// The instant a read of `section` judged expiry at, where it is later than the cut. An entry that expired by then
    /// was never read, so neither its withdrawal nor its expiry changes the answer.
    pub fn live_at(&self, section: &SectionKey) -> Option<Timestamp> {
        let mut instants = self.projections.iter()
            .filter(|projection| projection.sections.keys().any(|key| key == section)).map(|projection| projection.live_at);
        let first = instants.next()??;
        instants.try_fold(first, |earliest, instant| Some(earliest.min(instant?)))
    }

    pub fn combine(mut self, other: Self) -> Self {
        debug_assert!(self.total_time.is_none() && other.total_time.is_none());
        for projection in other.projections {
            if let Sections::Membership(membership) = projection.sections.as_ref()
                && self.memberships().any(|existing| existing == membership)
            {
                continue;
            }
            self.add(projection);
        }
        self
    }

    /// Ordered data ranges of this section, excluding independently observed membership ranges.
    pub fn ordered_ranges<'a>(&'a self, section: &'a SectionKey) -> impl Iterator<Item = &'a KeyRange> + 'a {
        self.projections.iter().filter_map(move |projection| match projection.sections.as_ref() {
            Sections::OrderedRanges(key) | Sections::ExactVector(key) | Sections::Summary(key, _) if key == section => Some(projection.keys.ranges()),
            _ => None,
        }).flatten()
    }

    /// Coarse live postings before the signed matcher. A partition can contribute
    /// corpus statistics even when no candidate key intersects that partition.
    /// Registry ranges have their own logical address, independent of data keys.
    pub fn visit_watch_places(&self, mut visit: impl FnMut(&SectionKey, Option<&[u8]>)) {
        for projection in &self.projections {
            for (section, place) in projection.epochs.keys() {
                visit(section, Some(place));
            }
            match projection.sections.as_ref() {
                Sections::Membership(member) => visit(&member.section, Some(&member.place)),
                Sections::Partitioned(partitions) => {
                    for (section, places) in partitions {
                        if places.is_empty() { visit(section, None); }
                        for place in places { visit(section, Some(place)); }
                    }
                }
                Sections::OrderedRanges(section) | Sections::ExactVector(section) | Sections::Summary(section, _) => {
                    let mut ranges = projection.keys.ranges().peekable();
                    if ranges.peek().is_none() { visit(section, None); }
                    for (lo, hi) in ranges {
                        let place = split_ordered_place(lo).and_then(|(place, _)| {
                            let (_, end) = prefix_range(ordered_place(&place));
                            (!hi.is_empty() && *hi <= end).then_some(place)
                        });
                        visit(section, place.as_deref());
                    }
                }
                Sections::PlaceCensus(premise) => visit(&premise.section, None),
                Sections::PlaceCensusRange(premise) => visit(&premise.census.section, None),
                Sections::Rows { .. } => {} // The selection supplies the data table.
            }
        }
    }

    /// The selection ranges to index per projection and generation, including text statistics.
    pub fn visit_ranges(&self, mut visit: impl FnMut(&SectionKey, &KeyRange)) {
        for projection in &self.projections {
            match projection.sections.as_ref() {
                Sections::OrderedRanges(section) | Sections::ExactVector(section) | Sections::Summary(section, _) => {
                    for range in projection.keys.ranges() { visit(section, range); }
                }
                Sections::Membership(membership) => visit(&membership.section, &membership.range),
                Sections::PlaceCensus(premise) => visit(&premise.section, &rtdb_index::occupancy::after(None)),
                Sections::PlaceCensusRange(premise) => visit(&premise.census.section, &premise.range),
                Sections::Rows { .. } => {},
                Sections::Partitioned(partitions) => {
                    for (section, places) in partitions {
                        for place in places {
                            let range = prefix_range(ordered_place(place));
                            for held in projection.keys.ranges_in(&range) {
                                let shared = intersection(held.clone(), range.clone());
                                if KeySpan::of(&shared).is_open() { visit(section, &shared); }
                            }
                        }
                    }
                }
            }
        }
    }

    pub fn sections(&self) -> impl Iterator<Item = &SectionKey> {
        self.projections.iter().flat_map(|part| part.sections.keys())
    }

    /// Sections whose ranking can change on a learned router lifecycle transition or calibration.
    /// Exact vector reads (`exact_vector_ranges`) are excluded so router-only commits keep them quiet.
    pub fn router_sections(&self) -> impl Iterator<Item = &SectionKey> {
        // The vector planner emits OrderedRanges even for NoActiveRouter.
        // Partitioned text, registry, census and summary reads never consult routing.
        self.projections.iter().filter_map(|part| match part.sections.as_ref() {
            Sections::OrderedRanges(key) => Some(key),
            Sections::ExactVector(_) | Sections::Partitioned(_) | Sections::Rows { .. }
            | Sections::Membership(_) | Sections::PlaceCensus(_) | Sections::PlaceCensusRange(_)
            | Sections::Summary(..) => None,
        })
    }

    /// What each part of the footprint holds of `place`.
    pub fn parts_at(&self, place: &[u8]) -> Vec<Part> {
        let range = prefix_range(ordered_place(place));
        self.projections.iter().map(|part| match part.sections.as_ref() {
            Sections::OrderedRanges(_) | Sections::ExactVector(_) | Sections::Summary(..) | Sections::PlaceCensusRange(_) => {
                Part::Entries(part.keys.ranges_in(&range).next().is_some())
            }
            Sections::Membership(_) => Part::Registry,
            // A census reads every place.
            Sections::PlaceCensus(_) => Part::Entries(true),
            Sections::Rows { places, .. } => Part::Rows(places.contains(place)),
            Sections::Partitioned(partitions) => Part::Entries(partitions.values().any(|places| places.contains(place))),
        }).collect()
    }

    pub fn matcher(&self, use_as: Use) -> DerivedMatcher<A> where A: SummaryMatch {
        DerivedMatcher { projections: self.projections.iter()
            .map(|part| {
                let rule = match (part.sections.as_ref(), use_as) {
                    (Sections::Summary(_, summary), Use::Live) => MatchRule::Summary(Arc::clone(&part.keys), summary.clone()),
                    _ => MatchRule::Candidates(part.keys.matcher(use_as)),
                };
                MatchedProjection { sections: Arc::clone(&part.sections), rule, epochs: Arc::clone(&part.epochs) }
            }).collect() }
    }
}

pub struct DerivedMatcher<A> {
    projections: Vec<MatchedProjection<A>>,
}

struct MatchedProjection<A> {
    sections: Arc<Sections<A>>,
    rule: MatchRule<A>,
    epochs: Arc<TextEpochs>,
}

/// Passive clock fold for the live summary at one captured cut.
pub struct SummaryClock {
    section: SectionKey,
    keys: Arc<Footprint>,
    start: Timestamp,
    valid: SummaryWindow,
    pending: BTreeMap<Timestamp, Vec<SummaryBoundary>>,
}

/// A payload-free count admitted in one place from an erase or expiry boundary onward.
pub struct KeptCount {
    key: Vec<u8>,
    at: Timestamp,
    rows: u64,
}

impl KeptCount {
    pub fn new(place: &[u8], at: Timestamp, rows: u64) -> Self {
        Self { key: ordered_place(place), at, rows }
    }
}

enum SummaryBoundary {
    Row(SignedEntry),
    KeptCount(u64),
}

#[derive(Clone, Copy)]
enum SummaryWindow {
    Fixed(ValidSlice),
    Moving(i64),
}

impl SummaryClock {
    fn new(
        section: SectionKey, keys: Arc<Footprint>, frame: TotalFrame, valid: ValidSlice,
        slices: impl IntoIterator<Item = SignedEntry>, kept: impl IntoIterator<Item = KeptCount>,
    ) -> Self {
        let valid = if frame.moving_valid_time { SummaryWindow::Moving(valid.from) } else { SummaryWindow::Fixed(valid) };
        let mut clock = Self { section, keys, start: frame.live_at, valid, pending: BTreeMap::new() };
        for entry in slices {
            clock.schedule(&entry, clock.start);
        }
        for count in kept {
            clock.admit_kept(count, clock.start);
        }
        clock
    }

    /// Add the remaining temporal transitions of this signed contribution.
    /// At a commit the return value also says whether the contribution is visible immediately.
    fn schedule(&mut self, entry: &SignedEntry, time: Timestamp) -> bool {
        use rtdb_index::section::clock_at_valid_boundary;

        if !self.keys.contains_candidate(&entry.key) { return false; }
        let bounds = entry.temporal_bounds();
        let (admission, removal) = match self.valid {
            SummaryWindow::Fixed(window) => {
                if bounds.is_some_and(|(slice, _)| slice.within(window) == 0) { return false; }
                (None, bounds.and_then(|(_, expires)| (expires < i64::MAX).then_some(Timestamp(expires))))
            }
            SummaryWindow::Moving(valid_at) => {
                let (slice, expires) = bounds.unwrap_or((ValidSlice { from: entry.time, to: i64::MAX }, i64::MAX));
                if slice.to <= valid_at { return false; }
                let admission = clock_at_valid_boundary(self.start.0, valid_at, slice.from).map(Timestamp);
                if slice.from > valid_at && admission.is_none() { return false; }
                let valid_end = clock_at_valid_boundary(self.start.0, valid_at, slice.to).map(Timestamp);
                let expiry = (expires < i64::MAX).then_some(Timestamp(expires));
                (admission, valid_end.into_iter().chain(expiry).min())
            }
        };
        if removal.is_some_and(|end| end <= time || admission.is_some_and(|from| end <= from)) {
            return false;
        }
        let future = admission.filter(|at| *at > time);
        if let Some(at) = future {
            self.pending.entry(at).or_default().push(SummaryBoundary::Row(entry.clone()));
        }
        if let Some(at) = removal {
            let mut inverse = entry.clone();
            inverse.sign = match entry.sign { Sign::Plus => Sign::Minus, Sign::Minus => Sign::Plus };
            self.pending.entry(at).or_default().push(SummaryBoundary::Row(inverse));
        }
        future.is_none()
    }

    fn admit_kept(&mut self, count: KeptCount, time: Timestamp) -> i128 {
        if count.rows == 0 || !self.keys.contains_candidate(&count.key) { return 0; }
        if let SummaryWindow::Moving(valid_at) = self.valid && count.at.0 > valid_at {
            if let Some(admission) = rtdb_index::section::clock_at_valid_boundary(self.start.0, valid_at, count.at.0).map(Timestamp) {
                if admission <= time {
                    return i128::from(count.rows);
                }
                self.pending.entry(admission).or_default().push(SummaryBoundary::KeptCount(count.rows));
            }
            return 0;
        }
        i128::from(count.rows)
    }

    fn due(&mut self, time: Timestamp, entries: &mut Vec<SignedEntry>) -> i128 {
        let mut kept_rows = 0;
        for change in self.pending.remove(&time).into_iter().flatten() {
            match change {
                SummaryBoundary::Row(entry) => entries.push(entry),
                SummaryBoundary::KeptCount(rows) => kept_rows += i128::from(rows),
            }
        }
        kept_rows
    }

    pub fn next(&self) -> Option<Timestamp> { self.pending.first_key_value().map(|(when, _)| *when) }

    pub fn advance<A: SummaryMatch>(&mut self, through: Timestamp, matcher: &mut DerivedMatcher<A>) -> Effect {
        while let Some(time) = self.next().filter(|time| *time <= through) {
            let mut rows = Vec::new();
            let kept = self.due(time, &mut rows);
            let writes = IndexDelta::from([(self.section.clone(), rows)]);
            if matcher.commit_with_kept(&writes, Some((&self.section, kept)), |_, _| true, |_| true) == Effect::Recheck {
                return Effect::Recheck;
            }
        }
        Effect::Stable
    }

    /// Fold one ordered commit the owner's channels did not fire on, after the boundaries due before it.
    pub fn commit<A: SummaryMatch>(
        &mut self, time: Timestamp, mut writes: IndexDelta, kept: Vec<KeptCount>, matcher: &mut DerivedMatcher<A>,
    ) -> Effect {
        let time = time.max(self.start);
        if time.0.checked_sub(1).is_some_and(|before| self.advance(Timestamp(before), matcher) == Effect::Recheck) {
            return Effect::Recheck;
        }
        let entries = writes.entry(self.section.clone()).or_default();
        entries.retain(|entry| self.schedule(entry, time));
        let kept_rows = kept.into_iter().map(|count| self.admit_kept(count, time)).sum::<i128>() + self.due(time, entries);
        matcher.commit_with_kept(&writes, Some((&self.section, kept_rows)), |_, _| true, |_| true)
    }
}

enum MatchRule<A> {
    Candidates(Matcher),
    Summary(Arc<Footprint>, A),
}

impl<A: SummaryMatch> MatchRule<A> {
    fn commit<'a>(&mut self, entries: impl Iterator<Item = &'a SignedEntry>, kept_rows: i128, residual: &mut impl FnMut(&SignedEntry) -> bool) -> Effect {
        match self {
            Self::Candidates(matcher) => matcher.commit(entries, residual),
            Self::Summary(keys, summary) => summary.commit(entries.filter(|entry| keys.contains_candidate(&entry.key) && residual(entry)), kept_rows),
        }
    }
}

impl<A: SummaryMatch> DerivedMatcher<A> {
    /// The epoch channel of the same matcher is independent of its posting ranges.
    pub fn first_epoch_change(
        &self, mut changed: impl FnMut(&SectionKey, &[u8], &EpochSelection) -> Option<Version>,
    ) -> Option<Version> {
        self.projections.iter().flat_map(|projection| projection.epochs.iter())
            .filter_map(|((section, place), epochs)| changed(section, place, epochs)).min()
    }

    /// Match one ordered commit across its selected parts. The caller admits valid time, expiry and row authority
    /// independently of any candidate residual. The projection footprint excludes writes from every other generation.
    /// The caller judges its definition, erase, row-history and [`crate::touch::touches`] channels first and
    /// folds only a commit none of them fired on: this judges the signed questions alone.
    pub fn commit(
        &mut self,
        writes: &IndexDelta,
        admitted: impl FnMut(&SectionKey, &SignedEntry) -> bool,
        residual: impl FnMut(&SignedEntry) -> bool,
    ) -> Effect {
        self.commit_with_kept(writes, None, admitted, residual)
    }

    fn commit_with_kept(
        &mut self,
        writes: &IndexDelta,
        kept: Option<(&SectionKey, i128)>,
        mut admitted: impl FnMut(&SectionKey, &SignedEntry) -> bool,
        mut residual: impl FnMut(&SignedEntry) -> bool,
    ) -> Effect {
        let mut effect = Effect::Stable;
        for MatchedProjection { sections, rule: matcher, .. } in &mut self.projections {
            let result = match sections.as_ref() {
                Sections::OrderedRanges(section) | Sections::ExactVector(section) | Sections::Summary(section, _) => {
                    let entries = writes.get(section).into_iter().flatten().filter(|entry| admitted(section, entry));
                    let kept_rows = kept.filter(|(target, _)| *target == section).map_or(0, |(_, rows)| rows);
                    matcher.commit(entries, kept_rows, &mut residual)
                }
                Sections::Membership(membership) => {
                    let entries = writes.get(&membership.section).into_iter().flatten().filter(|entry| admitted(&membership.section, entry));
                    membership.changed(entries)
                }
                Sections::Rows { .. } => Effect::Stable,
                Sections::PlaceCensus(premise) => {
                    let entries = writes.get(&premise.section).into_iter().flatten().filter(|entry| admitted(&premise.section, entry));
                    matcher.commit(entries, 0, &mut residual)
                }
                // The ordered census judge resolves the first retained put across all admitted runs.
                Sections::PlaceCensusRange(_) => Effect::Recheck,
                Sections::Partitioned(places) => {
                    let entries = places.iter().filter_map(|(key, places)| Some((key, places, writes.get(key)?)))
                        .flat_map(|(key, places, entries)| entries.iter().filter(move |entry| {
                            split_ordered_place(&entry.key).is_some_and(|(place, _)| places.contains(&place))
                        }).map(move |entry| (key, entry)))
                        .filter_map(|(key, entry)| admitted(key, entry).then_some(entry));
                    matcher.commit(entries, 0, &mut residual)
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
    use rtdb_index::{projection::VersionId, section::Summary};

    #[test]
    fn answer_dependency_keeps_the_summary_ranges_without_the_summary_values() {
        let section = SectionKey { table: TableRef::new("app", "data"), identity: [8; 32], generation: 3 };
        let interval = prefix_range(ordered_place(b"data"));
        let clock = TotalTime { frame: TotalFrame { live_at: Timestamp(13), moving_valid_time: false }, recheck_at: Some(Timestamp(42)) };
        let original = DerivedFootprint::summary(section.clone(), vec![interval.clone()], b"private input".to_vec())
            .with_total_time(clock);
        let held = original.clone().into_answer_ranges();
        assert_eq!(held.total_time(), Some(clock));
        assert_eq!(original.summary_section(), Some(&section));
        assert!(held.summary_section().is_none());
        let mut ranges = Vec::new();
        held.visit_ranges(|section, range| ranges.push((section.clone(), range.clone())));
        assert_eq!(ranges, vec![(section, interval)]);
        let encoded = witness_encoding().serialize(&held).unwrap();
        assert!(!encoded.windows(b"private input".len()).any(|bytes| bytes == b"private input"));
    }

    #[test]
    fn membership_event_destinations_exclude_registry_and_deduplicate_data_ranges() {
        let data = SectionKey { table: TableRef::new("app", "data"), identity: [8; 32], generation: 3 };
        let registry = SectionKey { table: TableRef::new("app", "registry"), ..data.clone() };
        let membership = MembershipRange {
            section: registry,
            range: prefix_range(ordered_place(b"registry")),
            place: b"registry".to_vec(),
            family: b"scope".to_vec(),
            arity: 1,
            member_column: 0,
            valid: None,
        };
        let held = DerivedFootprint::<()>::rows(BTreeSet::from([b"scope\0one".to_vec()]), None)
            .combine(DerivedFootprint::ranges(data, vec![
                prefix_range(ordered_place(b"scope\0one")),
                prefix_range(ordered_place(b"exact")),
            ]))
            .with_membership(membership.clone());
        assert_eq!(held.membership_destinations().unwrap(), BTreeSet::from([b"exact".to_vec(), b"scope\0one".to_vec()]));
        assert_eq!(DerivedFootprint::<()>::rows(BTreeSet::new(), None)
            .with_membership(membership).membership_destinations(), Some(BTreeSet::new()));
    }

    #[test]
    fn a_membership_read_took_rows_only_from_the_places_that_it_captured() {
        let table = TableRef::new("app", "data");
        let data = SectionKey { table: table.clone(), identity: [8; 32], generation: 3 };
        let membership = MembershipRange {
            section: SectionKey { table: TableRef::new("app", "registry"), ..data.clone() },
            range: prefix_range(ordered_place(b"registry")),
            place: b"registry".to_vec(),
            family: b"scope".to_vec(),
            arity: 1,
            member_column: 0,
            valid: None,
        };
        let granted = BTreeSet::from([b"scope\0one".to_vec()]);
        let ranges = |range| DerivedFootprint::<()>::ranges(data.clone(), vec![range]);
        let range = prefix_range(ordered_place(b"scope\0one"));

        assert_eq!(ranges(range.clone()).read_places(&table), ReadPlaces::Selected);
        assert_eq!(ranges(range).with_membership(membership.clone()).read_places(&table), ReadPlaces::Captured(granted.clone()));
        assert_eq!(DerivedFootprint::<()>::rows(granted.clone(), None).with_membership(membership.clone()).read_places(&table),
            ReadPlaces::Captured(granted));
        assert_eq!(ranges((Vec::new(), Vec::new())).with_membership(membership).read_places(&table), ReadPlaces::Unknown);
    }

    #[test]
    fn a_place_census_stands_beside_no_other_dependency() {
        let table = TableRef::new("app", "data");
        let range = || prefix_range(ordered_place(b"place"));
        let hold = PlaceCensusHold { name: "held".into(), opened: Version(2), from: Version(1) };
        let census = DerivedFootprint::<()>::place_census_range(table.clone(), 1, [0; 32], range(), hold);
        let whole = DerivedFootprint::<()>::place_census(table.clone(), 1, [0; 32]);
        let other = DerivedFootprint::ranges(SectionKey { table, identity: [8; 32], generation: 1 }, vec![range()]);
        for census in [census, whole] {
            let alone = witness_encoding().serialize(&census).unwrap();
            assert_eq!(witness_encoding().deserialize::<DerivedFootprint<()>>(&alone).unwrap(), census);
            for (left, right) in [(&census, &other), (&other, &census)] {
                let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| left.clone().combine(right.clone())));
                assert!(built.is_err(), "no caller builds one");
                let forged = DerivedFootprint {
                    projections: left.projections.iter().chain(&right.projections).cloned().collect(), total_time: None,
                    selection_live_at: None,
                };
                let bytes = witness_encoding().serialize(&forged).unwrap();
                assert!(witness_encoding().deserialize::<DerivedFootprint<()>>(&bytes).is_err(), "no decode admits one");
            }
        }
        let pair = other.clone().combine(other);
        let bytes = witness_encoding().serialize(&pair).unwrap();
        assert_eq!(witness_encoding().deserialize::<DerivedFootprint<()>>(&bytes).unwrap(), pair);
    }

    #[test]
    fn membership_owner_discovery_uses_the_pinned_cut_valid_window_and_range() {
        use rtdb_index::section::{EraseMask, Section};
        use rtdb_value::index_key::{FieldValue, ordered_field};

        let place = b"registry";
        let bound = |rank| {
            let mut key = ordered_place(place);
            assert!(ordered_field(&FieldValue::Int64(rank), &mut key));
            key
        };
        let entry = |member: &[u8], rank, at: u8, valid: ValidSlice| {
            let mut key = bound(rank);
            assert!(ordered_field(&FieldValue::Binary(member), &mut key));
            assert!(ordered_field(&FieldValue::Bool(true), &mut key));
            key.extend(ordered_place(&[b'g', at]));
            let version = VersionId { iid: [at; 16], system_from: i64::from(at), version: 0, ordinal: 0 };
            version.encode(&mut key);
            valid.append(&mut key);
            SignedEntry {
                key, version, at: u64::from(at), time: i64::from(at), sign: Sign::Plus,
                payload: i64::MAX.to_be_bytes().to_vec(), summary: Summary { rows: 1, ..Summary::default() },
            }
        };
        let selected = ValidSlice { from: 0, to: 10 };
        let erased = entry(b"family\0erased", 3, 5, selected);
        let mask = EraseMask::new([erased.version]);
        let sections = [Section::new(vec![
            entry(b"family\0admitted", 2, 1, selected),
            entry(b"family\0upper", 4, 2, selected),
            entry(b"family\0later", 3, 3, ValidSlice { from: 10, to: 20 }),
            entry(b"another\0family", 3, 4, selected),
            erased,
            entry(b"family\0future", 3, 7, selected),
        ])];
        let membership = MembershipRange {
            section: SectionKey { table: TableRef::new("app", "registry"), identity: [2; 32], generation: 1 },
            range: (bound(2), bound(4)), place: place.to_vec(), family: b"family".to_vec(),
            arity: 3, member_column: 1, valid: Some(ValidSlice { from: 8, to: 9 }),
        };
        let read = IndexRead::new(&sections, 6, &mask);
        assert_eq!(membership.members_at(&read, Timestamp(6)).collect::<Vec<_>>(), vec![b"family\0admitted".to_vec()]);
        assert_eq!(membership.registry_keys_at(&read, Timestamp(6)).collect::<Vec<_>>(),
            vec![rtdb_value::place::row_key(place, b"g\x01")]);
    }

    #[test]
    fn a_clamped_total_folds_quiet_changes_before_it_leaves_the_clamp() {
        use arrow_buffer::i256;

        let max = i256::from_i128(i128::MAX);
        let mut held = TotalWitness::new(&WideSummary { rows: 1, length: 0, sums: vec![max] }, Overflow::Clamp, ContributorDigest::default());
        let signed = |sum| SignedEntry {
            key: Vec::new(), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 },
            at: 2, time: 2, sign: Sign::Plus, payload: vec![], summary: Summary { rows: 0, length: 0, sums: vec![sum] },
        };
        assert_eq!(held.commit([&signed(5)].into_iter(), 0), Effect::Stable);
        assert_eq!(held.commit([&signed(-3)].into_iter(), 0), Effect::Stable);
        assert_eq!(held.commit([&signed(-3)].into_iter(), 0), Effect::Recheck);
    }

    #[test]
    fn a_total_witness_compares_net_value_and_contributors() {
        let sum = 10_i128;
        let mut key = ordered_place(b"place");
        key.extend_from_slice(&ordered_place(b"row"));
        let asserted = SignedEntry {
            key, version: VersionId { iid: [1; 16], system_from: 1, version: 1, ordinal: 0 },
            at: 1, time: 1, sign: Sign::Plus, payload: vec![], summary: Summary { rows: 1, length: 0, sums: vec![sum] },
        };
        let mut retracted = asserted.clone();
        retracted.at = 2;
        retracted.sign = Sign::Minus;
        let mut held = TotalWitness::new(&asserted.signed_summary(), Overflow::Refuse, ContributorDigest::signed(&asserted));
        assert_eq!(held.commit([&retracted, &asserted].into_iter(), 0), Effect::Stable);
        let mut replacement = asserted.clone();
        replacement.version.system_from = 2;
        assert_eq!(held.commit([&retracted, &replacement].into_iter(), 0), Effect::Recheck);
        let mut changed_sum = asserted.clone();
        changed_sum.summary.sums[0] += sum;
        assert_eq!(held.commit([&retracted, &changed_sum].into_iter(), 0), Effect::Recheck);
    }

    #[test]
    fn a_kept_count_joins_its_retractions_once_and_only_in_the_admitted_window() {
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let key = ordered_place(b"selected");
        let footprint = DerivedFootprint::summary(section.clone(), vec![prefix_range(key.clone())],
            TotalWitness::new(&WideSummary::zero(0), Overflow::Refuse, ContributorDigest::default()));
        let minus = |ordinal| SignedEntry {
            key: key.clone(), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal },
            at: 2, time: 20, sign: Sign::Minus, payload: vec![], summary: Summary { rows: 1, ..Summary::default() },
        };
        let delta = IndexDelta::from([(section.clone(), vec![minus(0), minus(1)])]);
        let kept_at = |key: &SectionKey, place: &[u8], time, at| {
            (key == &section && place == b"selected" && time == Timestamp(20) && at == 2).then_some(2)
        };
        let all = ValidSlice { from: i64::MIN, to: i64::MAX };
        let kept = footprint.kept_counts(&delta, all, kept_at);
        assert_eq!(kept.iter().map(|count| count.rows).collect::<Vec<_>>(), [2]);
        assert!(footprint.kept_counts(&delta, ValidSlice { from: 19, to: 20 }, kept_at).is_empty());
        assert!(footprint.kept_counts(&delta, all, |_, _, _, _| None).is_empty());
        let mut matcher = footprint.matcher(Use::Live);
        assert_eq!(matcher.commit_with_kept(&delta, Some((&section, 2)), |_, _| true, |_| true), Effect::Recheck);
    }

    #[test]
    fn a_kept_count_can_cross_a_moving_window_without_a_source_row() {
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let held = TotalWitness::new(&WideSummary::zero(0), Overflow::Refuse, ContributorDigest::default());
        let footprint = DerivedFootprint::summary(section, vec![prefix_range(ordered_place(b"selected"))], held)
            .with_total_time(TotalTime { frame: TotalFrame { live_at: Timestamp(10), moving_valid_time: true }, recheck_at: None });
        let cut = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let mut clock = footprint.summary_clock(cut, ValidSlice { from: 4, to: 5 }, [], [
            KeptCount::new(b"other", Timestamp(5), 1),
            KeptCount::new(b"selected", Timestamp(7), u64::MAX),
        ]).unwrap();
        let mut matcher = footprint.matcher(Use::Live);
        assert_eq!(clock.next(), Some(Timestamp(13)));
        assert_eq!(clock.advance(Timestamp(12), &mut matcher), Effect::Stable);
        assert_eq!(clock.advance(Timestamp(13), &mut matcher), Effect::Recheck);
    }

    #[test]
    fn text_epochs_can_be_attached_to_an_empty_footprint() {
        let footprint = DerivedFootprint::<TotalWitness>::place_selection().with_text_epochs(TextEpochs::new());
        assert!(footprint.is_place_selection());
    }

    #[test]
    fn a_derived_witness_observes_only_its_place_generation_and_scope() {
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let replaced = SectionKey { generation: 2, ..key.clone() };
        let keep = b"keep".to_vec();
        let footprint = DerivedFootprint::<TotalWitness>::new(
            BTreeMap::from([(key.clone(), BTreeSet::from([keep.clone()]))]),
            Footprint::keys(vec![prefix_range(ordered_place(&keep))]),
        );
        let signed = |place: &[u8]| SignedEntry {
            key: ordered_place(place), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 },
            at: 2, time: 2, sign: Sign::Minus, payload: vec![], summary: Summary::default(),
        };
        let misses = BTreeMap::from([(key.clone(), vec![signed(b"other")]), (replaced, vec![signed(&keep)])]);
        let hits = BTreeMap::from([(key, vec![signed(&keep)])]);
        for use_as in [Use::Live, Use::Unchanged] {
            let mut matcher = footprint.matcher(use_as);
            assert_eq!(matcher.commit(&misses, |_, _| true, |_| true), Effect::Stable);
            assert_eq!(matcher.commit(&hits, |_, _| false, |_| true), Effect::Stable);
            assert_eq!(matcher.commit(&hits, |_, _| true, |_| true), Effect::Recheck);
        }
    }

    #[test]
    fn a_corpus_place_without_a_candidate_range_still_posts() {
        use rtdb_text_epochs::epochs::{CorpusDelta, PlaceEpochs};

        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let epoch = PlaceEpochs::from_corpora(Version(8), None, BTreeMap::from([(None, CorpusDelta::default())])).unwrap();
        let selected = epoch.select(Version(8), 0, Some([None]), &[], 1).unwrap().unwrap().epochs;
        let footprint = DerivedFootprint::<TotalWitness>::new(
            BTreeMap::from([(section.clone(), BTreeSet::from([b"hit".to_vec(), b"quiet".to_vec()]))]),
            Footprint::keys(vec![prefix_range(ordered_place(b"hit"))]),
        ).with_text_epochs(BTreeMap::from([((section.clone(), b"quiet".to_vec()), selected)]));
        assert!(footprint.router_sections().next().is_none());
        let mut posted = BTreeSet::new();
        footprint.visit_watch_places(|key, place| {
            assert_eq!(key, &section);
            posted.insert(place.unwrap().to_vec());
        });
        assert_eq!(posted, BTreeSet::from([b"hit".to_vec(), b"quiet".to_vec()]));
    }

    #[test]
    fn epoch_witness_rechecks_only_its_postings_or_a_published_epoch() {
        use rtdb_text_epochs::epochs::{CorpusDelta, PlaceEpochs};

        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let place = b"home".to_vec();
        let term = [ordered_place(&place), b"/posting/fox/".to_vec()].concat();
        let epoch = PlaceEpochs::from_corpora(Version(8), None, BTreeMap::from([(None, CorpusDelta::default())])).unwrap();
        let selected = epoch.select(Version(8), 0, Some([None]), &[], 1).unwrap().unwrap().epochs;
        let footprint = DerivedFootprint::<TotalWitness>::new(
            BTreeMap::from([(section.clone(), BTreeSet::from([place.clone()]))]),
            Footprint::keys(vec![prefix_range(term.clone())]),
        ).with_text_epochs(BTreeMap::from([((section.clone(), place.clone()), selected.clone())]));
        let writes = |suffix: &[u8]| BTreeMap::from([(section.clone(), vec![SignedEntry {
            key: [ordered_place(&place), suffix.to_vec()].concat(),
            version: VersionId { iid: [1; 16], system_from: 9, version: 0, ordinal: 0 },
            at: 9, time: 9, sign: Sign::Plus, payload: vec![], summary: Summary::default(),
        }])]);
        let unrelated = writes(b"/document/new");
        let posting = writes(b"/posting/fox/new");
        for use_as in [Use::Live, Use::Unchanged] {
            let mut matcher = footprint.matcher(use_as);
            assert_eq!(matcher.commit(&unrelated, |_, _| true, |_| true), Effect::Stable);
            assert_eq!(matcher.first_epoch_change(|_, _, _| None), None);
            assert_eq!(matcher.first_epoch_change(|key, logical_place, epochs| {
                assert_eq!(key, &section);
                assert_eq!(logical_place, place.as_slice());
                assert_eq!(epochs, &selected);
                Some(Version(10))
            }), Some(Version(10)));
            assert_eq!(matcher.commit(&posting, |_, _| true, |_| true), Effect::Recheck);
        }
    }

    #[test]
    fn a_fused_witness_keeps_each_projections_own_ranges() {
        let text = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let vector = SectionKey { identity: [2; 32], ..text.clone() };
        let text_range = prefix_range(ordered_place(b"text-place"));
        let vector_range = prefix_range(ordered_place(b"vector-place"));
        let footprint = DerivedFootprint::<TotalWitness>::ranges(text.clone(), vec![text_range])
            .combine(DerivedFootprint::<TotalWitness>::ranges(vector.clone(), vec![vector_range]));
        let entry = |place: &[u8]| SignedEntry {
            key: ordered_place(place), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 },
            at: 2, time: 2, sign: Sign::Plus, payload: vec![], summary: Summary::default(),
        };
        let crossed = BTreeMap::from([(text.clone(), vec![entry(b"vector-place")]), (vector.clone(), vec![entry(b"text-place")])]);
        let mut matcher = footprint.matcher(Use::Unchanged);
        assert_eq!(matcher.commit(&crossed, |_, _| true, |_| true), Effect::Stable);
        for (key, place) in [(text, b"text-place".as_slice()), (vector, b"vector-place".as_slice())] {
            let matching = BTreeMap::from([(key, vec![entry(place)])]);
            assert_eq!(matcher.commit(&matching, |_, _| true, |_| true), Effect::Recheck);
        }
    }

    #[test]
    fn a_witness_is_bounded_and_checks_the_read_scope_and_incarnation() {
        use rtdb_value::{coord::Cut, labels::LabelScope};
        let scope = |read, write| ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([vec![read]]), write: BTreeSet::from([vec![write]]),
        });
        let table = TableRef::new("app", "docs");
        let section = SectionKey { table: table.clone(), identity: [3; 32], generation: 7 };
        let cut = TimedCut { basis: Cut::new([1; 16], 42), system_time: Timestamp(45) };
        let make = |place: Vec<u8>| {
            let range = prefix_range(ordered_place(&place));
            let selection = place;
            WitnessEvidence::new(cut, 41, &scope(9, 8), selection, DerivedFootprint::<TotalWitness>::ranges(section.clone(), vec![range]), Timestamp(50))
        };
        let original = make(b"place".to_vec());
        let decoded = WitnessEvidence::<Vec<u8>, TotalWitness>::decode(&original.encode().unwrap().unwrap()).unwrap();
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
    fn a_wide_total_witness_can_keep_its_exact_ranges_in_the_compact_seal() {
        use rtdb_value::coord::Cut;

        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let ranges = (0..440).map(|member| prefix_range(ordered_place(format!("member{member:04}").as_bytes()))).collect();
        let total = TotalWitness::new(&WideSummary::zero(0), Overflow::Refuse, ContributorDigest::default());
        let cut = TimedCut { basis: Cut::new([1; 16], 42), system_time: Timestamp(45) };
        let witness = WitnessEvidence::new(cut, 41, &ReaderScope::Unrestricted, (),
            DerivedFootprint::summary(section, ranges, total), Timestamp(50));
        assert!(witness.try_encode_as(WitnessEvidence::<(), TotalWitness>::ENCODING, witness_encoding).unwrap().is_none());
        let compact = witness.encode().unwrap().unwrap();
        assert!(compact.starts_with(WitnessEvidence::<(), TotalWitness>::COMPACT_ENCODING));
        assert_eq!(WitnessEvidence::decode(&compact).unwrap(), witness);
    }

    #[test]
    fn an_oversized_witness_seals_an_intermediate_cover_with_the_same_scope() {
        use rtdb_value::coord::Cut;

        let selection = BTreeSet::from([b"home".to_vec()]);
        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 7 };
        let key = |number: u16| [ordered_place(b"home"), vec![b'x'; 84], number.to_be_bytes().to_vec()].concat();
        let ranges: Vec<_> = (0..120).map(|number| prefix_range(key(number * 4))).collect();
        let cut = TimedCut { basis: Cut::new([1; 16], 42), system_time: Timestamp(45) };
        let witness = WitnessEvidence::new(cut, 41, &ReaderScope::Unrestricted, selection.clone(),
            DerivedFootprint::<TotalWitness>::ranges(section.clone(), ranges.clone()), Timestamp(50));
        assert!(witness.try_encode().unwrap().is_none());

        let decoded: WitnessEvidence<BTreeSet<Vec<u8>>, TotalWitness> =
            WitnessEvidence::decode(&witness.encode().unwrap().unwrap()).unwrap();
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
        let footprint = DerivedFootprint::<TotalWitness>::new(
            BTreeMap::from([(left.clone(), place(b"left")), (right.clone(), place(b"right"))]),
            Footprint::keys(vec![(Vec::new(), Vec::new())]),
        );
        let mut routes = BTreeMap::new();
        footprint.visit_ranges(|key, range| { routes.insert(key.clone(), range.clone()); });
        assert_eq!(footprint.parts_at(b"left"), [Part::Entries(true)]);
        assert_eq!(footprint.parts_at(b"unseen"), [Part::Entries(false)]);
        assert_eq!(routes, BTreeMap::from([
            (left, prefix_range(ordered_place(b"left"))),
            (right, prefix_range(ordered_place(b"right"))),
        ]));
    }

    #[test]
    fn exact_vector_ranges_match_data_writes_and_omit_router_sections() {
        use rtdb_value::coord::Cut;

        let section = SectionKey { table: TableRef::new("app", "vectors"), identity: [5; 32], generation: 2 };
        let range = prefix_range(ordered_place(b"home"));
        let exact = DerivedFootprint::<TotalWitness>::exact_vector_ranges(section.clone(), vec![range.clone()]);
        let routed = DerivedFootprint::<TotalWitness>::ranges(section.clone(), vec![range.clone()]);

        assert_eq!(exact.sections().collect::<Vec<_>>(), vec![&section]);
        assert!(exact.router_sections().next().is_none());
        assert_eq!(routed.router_sections().collect::<Vec<_>>(), vec![&section]);
        assert_eq!(exact.parts_at(b"home"), [Part::Entries(true)]);
        assert_eq!(exact.parts_at(b"away"), [Part::Entries(false)]);

        let cut = TimedCut { basis: Cut::new([1; 16], 10), system_time: Timestamp(20) };
        let witness = WitnessEvidence::new(cut, 1, &ReaderScope::Unrestricted, b"home".to_vec(), exact, Timestamp(20));
        let encoded = witness.encode().unwrap().unwrap();
        let decoded: WitnessEvidence<Vec<u8>, TotalWitness> = WitnessEvidence::decode(&encoded).unwrap();
        assert_eq!(decoded, witness);
        assert!(decoded.footprint().router_sections().next().is_none());

        let mut writes = IndexDelta::default();
        let entry = SignedEntry {
            key: [ordered_place(b"home"), b"k".to_vec()].concat(),
            sign: Sign::Plus, at: 11, time: 21, payload: Vec::new(),
            version: VersionId { iid: [1; 16], system_from: 21, version: 11, ordinal: 0 },
            summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        };
        writes.insert(section, vec![entry]);
        assert_eq!(decoded.footprint().matcher(Use::Live).commit(&writes, |_, _| true, |_| true), Effect::Recheck);
    }
}
