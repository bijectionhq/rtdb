//! Generation and place admission for a typed read's derived-key witness.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bincode::Options;
use rtdb_storage_encoding::exact_sum::coefficient::{self, Coefficient};
use crate::{footprint::{Effect, Footprint, Matcher, Use}, touch::Part};
use rtdb_index::section::{ContributorDigest, IndexDelta, IndexRead, ScanDirection, SectionKey, Sign, SignedEntry, ValidSlice, WideSummary};
use rtdb_storage_encoding::index_key::{
    KeyRange, KeySpan, OrderedField, consumed, intersection, ordered_component, skip_ordered_component, skip_ordered_field,
    split_ordered_component, split_ordered_component_cow, split_ordered_field, successor,
};
use rtdb_storage_encoding::read_token::{DerivedReadToken, TokenPayload};
use {
    rtdb_storage_encoding::coord::{TimedCut, Version},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_domain::scope::ScopeFilter,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use rtdb_index::total::{Overflow, TotalFrame};
use rtdb_text_epochs::epochs::{EpochSelection, TextEpochs};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod parts;
pub use parts::DerivedFootprint;
use parts::{ProjectionFootprint, SectionLookup, Sections, earliest};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod summary_stay;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod place_range;
use place_range::place_key_range;
use summary_stay::{KeptBoundaryAction, SummaryWindow, kept_boundary_action, stay, summary_window};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_step;
use witness_step::{ReadPlacesDecision, WitnessEncodeMode};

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
        cut: TimedCut, incarnation: u64, scope: &ScopeFilter, selection: S,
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
    pub fn check_context(&self, database: [u8; 16], incarnation: u64, scope: &ScopeFilter) -> Result<()> {
        if !witness_step::witness_context_matches(
            self.cut.basis.database_id() == database,
            self.incarnation == incarnation,
            self.scope == scope.read_fingerprint(),
        ) {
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
        match witness_step::witness_encode_mode(self.footprint.memberships().next().is_some()) {
            WitnessEncodeMode::Membership => {
                if let Some(exact) = self.try_encode_as(Self::MEMBERSHIP_ENCODING, witness_encoding)? { return Ok(Some(exact)); }
                self.try_encode_as(Self::COMPACT_MEMBERSHIP_ENCODING, compact_witness_encoding)
            }
            WitnessEncodeMode::Plain => {
                if let Some(exact) = self.try_encode_as(Self::ENCODING, witness_encoding)? { return Ok(Some(exact)); }
                self.try_encode_as(Self::COMPACT_ENCODING, compact_witness_encoding)
            }
        }
    }

    fn try_encode_as<O: Options>(&self, prefix: &[u8], encoding: impl Fn() -> O) -> Result<Option<Vec<u8>>> {
        let size = encoding().serialized_size(self).map_err(|_| DerivedReadToken::invalid())?;
        if !witness_step::witness_payload_fits(size, prefix.len(), DerivedReadToken::MAX_BYTES) { return Ok(None); }
        let mut bytes = Vec::with_capacity(prefix.len() + size as usize);
        bytes.extend_from_slice(prefix);
        encoding().serialize_into(&mut bytes, self).map_err(|_| DerivedReadToken::invalid())?;
        Ok(Some(bytes))
    }

    pub fn decode(authenticated: &[u8]) -> Result<Self> {
        if !witness_step::witness_token_len_valid(authenticated.len(), DerivedReadToken::MAX_BYTES) {
            return Err(DerivedReadToken::invalid());
        }
        Self::decode_frame(authenticated)
    }

    fn decode_frame(authenticated: &[u8]) -> Result<Self> {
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
        if !witness_step::witness_membership_tag_matches(evidence.footprint.memberships().next().is_some(), membership) {
            return Err(DerivedReadToken::invalid());
        }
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

/// The evaluation clock and first possible time-only change of a total over the captured cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TotalTime {
    pub frame: TotalFrame,
    pub recheck_at: Option<Timestamp>,
}

impl<A> Sections<A> {
    fn contains_section(&self, section: &SectionKey) -> bool {
        match self.section_lookup(section) {
            SectionLookup::Matched(hit) => hit,
            SectionLookup::Registry(membership) => membership.section.same(section),
            SectionLookup::Partitions(partitions) => partitions.contains_key(section),
        }
    }

    fn keys(&self) -> impl Iterator<Item = &SectionKey> {
        let (single, partitions) = match self {
            Self::OrderedRanges(key) | Self::ExactVector(key) | Self::Summary(key, _) => (Some(key), None),
            Self::Membership(membership) => (Some(&membership.section), None),
            Self::Partitioned(partitions) => (None, Some(partitions)),
            Self::Rows { .. } => (None, None),
        };
        single.into_iter().chain(partitions.into_iter().flat_map(BTreeMap::keys))
    }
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
        if !crate::cover::in_member_range(&self.range, key) { return None; }
        ordered_member(key, self.member_column, &self.family)
    }

    fn member_width(&self, entry: &SignedEntry) -> i128 {
        match self.valid {
            Some(window) => entry.temporal_bounds().map_or(0, |(slice, _)| slice.within(window)),
            None => 1,
        }
    }

    fn changed<'a>(&self, entries: impl Iterator<Item = &'a SignedEntry>) -> Effect {
        let mut delta = BTreeMap::<_, i128>::new();
        for entry in entries {
            if let Some(member) = self.member(&entry.key) {
                let width = self.member_width(entry);
                *delta.entry(member).or_default() += width * entry.signed_summary().rows;
            }
        }
        if delta.values().copied().any(witness_step::member_changed) { Effect::Recheck } else { Effect::Stable }
    }
}

/// Reads the destination from an ordered membership tuple, whose column is resolved against its index declaration.
pub fn ordered_member_value(key: &[u8], column: usize) -> Option<Vec<u8>> {
    let mut rest = skip_ordered_component(key)?;
    for _ in 0..column { rest = skip_ordered_field(rest)?; }
    let (OrderedField::Binary(member) | OrderedField::Id(member), _) = split_ordered_field(rest)? else { return None; };
    witness_step::ordered_member_len_valid(member.len()).then_some(member)
}

pub fn ordered_member(key: &[u8], column: usize, prefix: &[u8]) -> Option<Vec<u8>> {
    let member = ordered_member_value(key, column)?;
    witness_step::prefixed_member(member, prefix)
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
        let mut delta = WideSummary::zero(sums.len());
        let mut after_contributors = *contributors;
        for entry in entries {
            delta = delta.add(&entry.signed_summary());
            after_contributors = after_contributors.combine(ContributorDigest::signed(entry));
        }
        let mut changed = witness_step::total_changed(delta.rows + kept_rows, after_contributors != *contributors);
        for (sum, delta) in sums.iter_mut().zip(delta.sums) {
            let before = Coefficient::from_le_bytes(*sum);
            let after = coefficient::add(before, delta);
            changed |= rtdb_index::total::observed_sum(before, *overflow) != rtdb_index::total::observed_sum(after, *overflow);
            *sum = after.to_le_bytes();
        }
        effect_of(changed)
    }
}

fn effect_of(changed: bool) -> Effect {
    if changed { Effect::Recheck } else { Effect::Stable }
}

fn refused() -> Anomaly { DerivedReadToken::invalid() }

impl<A: Clone> DerivedFootprint<A> {
    pub fn rows(places: BTreeSet<Vec<u8>>, expiry: Option<Timestamp>) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::Rows { places, expiry }),
            keys: Arc::new(Footprint::keys(Vec::new())),
            epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    /// The places of `table`, the table of the read's own predicate, that the read took rows from. The ranges of a
    /// registry select grants and not rows of `table`.
    pub fn read_places(&self, table: &TableRef) -> ReadPlaces {
        let row_scope = self.row_scope().map(|(places, _)| places);
        match witness_step::read_places_decision(row_scope, self.membership().is_some()) {
            ReadPlacesDecision::FromRowScope(places) => ReadPlaces::Captured(places.clone()),
            ReadPlacesDecision::Selected => ReadPlaces::Selected,
            ReadPlacesDecision::FromRanges => self.collect_table_places(table).map_or(ReadPlaces::Unknown, ReadPlaces::Captured),
        }
    }

    fn collect_table_places(&self, table: &TableRef) -> Option<BTreeSet<Vec<u8>>> {
        let mut places = BTreeSet::new();
        let mut unknown = false;
        self.visit_ranges(|section, (lo, _)| {
            if section.table != *table { return; }
            match split_ordered_component(lo) {
                Some((place, _)) => { places.insert(place); }
                None => unknown = true,
            }
        });
        witness_step::complete_places(places, unknown)
    }

    /// The captured destinations of a membership read. Registry ranges select grants, not data rows.
    pub fn membership_destinations(&self) -> Option<BTreeSet<Vec<u8>>> {
        self.memberships().next()?;
        let mut places = BTreeSet::new();
        for projection in &self.projections {
            Self::collect_destinations(projection, &mut places);
        }
        Some(places)
    }

    fn collect_destinations(projection: &ProjectionFootprint<A>, places: &mut BTreeSet<Vec<u8>>) {
        match projection.sections.as_ref() {
            Sections::OrderedRanges(_) | Sections::ExactVector(_) | Sections::Summary(..) => places.extend(Self::range_places(&projection.keys)),
            Sections::Rows { places: rows, .. } => places.extend(rows.iter().cloned()),
            Sections::Partitioned(partitions) => places.extend(partitions.values().flatten().cloned()),
            Sections::Membership(_) => {}
        }
    }

    fn range_places(keys: &Footprint) -> impl Iterator<Item = Vec<u8>> + '_ {
        keys.ranges().filter_map(|(lo, _)| split_ordered_component(lo).map(|(place, _)| place))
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

    pub fn ranges(section: SectionKey, ranges: Vec<rtdb_storage_encoding::index_key::KeyRange>) -> Self {
        Self { projections: vec![ProjectionFootprint {
            sections: Arc::new(Sections::OrderedRanges(section)), keys: Arc::new(Footprint::keys(ranges)),
            epochs: Arc::default(), live_at: None,
        }], total_time: None, selection_live_at: None }
    }

    /// Ranges of an exact vector read that never consults a learned router or calibration.
    pub fn exact_vector_ranges(section: SectionKey, ranges: Vec<rtdb_storage_encoding::index_key::KeyRange>) -> Self {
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

    /// The clock at which the summary over `section` was read at `cut`.
    pub fn summary_frame(&self, section: &SectionKey, cut: TimedCut) -> TotalFrame {
        self.evaluation_frame(cut.system_time, || self.live_at(section))
    }

    pub fn summary_clock(
        &self, cut: TimedCut, valid: ValidSlice, slices: impl IntoIterator<Item = SignedEntry>,
        kept: impl IntoIterator<Item = KeptCount>,
    ) -> Option<SummaryClock> {
        let (section, _, keys) = self.summary_projection()?;
        let frame = self.summary_frame(section, cut);
        Some(SummaryClock::new(section.clone(), Arc::clone(keys), frame, valid, slices, kept))
    }

    fn kept_count_for_entry(
        section: &SectionKey,
        keys: &Footprint,
        observed: &mut BTreeSet<(Vec<u8>, i64, u64)>,
        entry: &SignedEntry,
        kept_at: &mut impl FnMut(&SectionKey, &[u8], Timestamp, u64) -> Option<u64>,
    ) -> Option<KeptCount> {
        let (place, rest) = split_ordered_component(&entry.key)?;
        let key = consumed(&entry.key, rest)?.to_vec();
        if !keys.contains_candidate(&key) || !observed.insert((place.clone(), entry.time, entry.at)) {
            return None;
        }
        let at = Timestamp(entry.time);
        let rows = kept_at(section, &place, at, entry.at)?;
        Some(KeptCount { key, at, rows })
    }

    /// Finds count transfers from the same commit as the admitted row retractions.
    pub fn kept_counts(
        &self, writes: &IndexDelta, valid: ValidSlice,
        mut kept_at: impl FnMut(&SectionKey, &[u8], Timestamp, u64) -> Option<u64>,
    ) -> Vec<KeptCount> where A: SummaryMatch {
        let Some((section, summary, keys)) = self.summary_projection() else { return Vec::new(); };
        let moving_time = self.total_time.map(|time| time.frame.moving_valid_time);
        if !summary.receives_kept_counts() { return Vec::new(); }
        let moving = moving_time == Some(true);
        let mut observed = BTreeSet::new();
        writes.get(section).into_iter().flatten()
            .filter(|entry| witness_step::kept_retraction(entry.sign == Sign::Minus, entry.time, valid.to, moving))
            .filter_map(|entry| Self::kept_count_for_entry(section, keys, &mut observed, entry, &mut kept_at))
            .collect()
    }

    pub fn summary_places(&self) -> impl Iterator<Item = Vec<u8>> {
        self.summary_projection().into_iter().flat_map(|(_, _, keys)| keys.ranges())
            .filter_map(|(lo, _)| split_ordered_component(lo).map(|(place, _)| place))
    }

    /// This footprint recording the label epochs a read summed, per section and place (SHARD-v2 ix-guard, R26). A read
    /// across owners records each owner part's observation (`rtdb_writer`'s `observed_versions`); the witness is judged
    /// against the owner of each place at the judging cut, so a change of any observed label epoch on any owner invalidates it.
    pub fn with_text_epochs(mut self, epochs: TextEpochs) -> Self {
        if let Some(projection) = self.projections.first_mut() {
            projection.epochs = Arc::new(epochs);
        } else {
            debug_assert!(epochs.is_empty(), "text epochs require a projection footprint");
        }
        self
    }

    /// The instant a read of `section` judged expiry at, where it is later than the cut. An entry that expired by then
    /// was never read, so neither its withdrawal nor its expiry changes the answer.
    pub fn live_at(&self, section: &SectionKey) -> Option<Timestamp> {
        let mut instants = self.projections.iter()
            .filter(|projection| projection.sections.contains_section(section)).map(|projection| projection.live_at);
        let first = instants.next()??;
        instants.try_fold(first, |held, next| earliest(&[Some(held), next]))
    }

    pub fn combine(mut self, other: Self) -> Self {
        debug_assert!(self.total_time.is_none());
        debug_assert!(other.total_time.is_none());
        for projection in other.projections {
            if self.contains_membership(&projection) { continue; }
            self.add(projection);
        }
        self
    }

    fn contains_membership(&self, projection: &ProjectionFootprint<A>) -> bool {
        let Sections::Membership(member) = projection.sections.as_ref() else { return false };
        self.memberships().any(|existing| existing == member)
    }

    /// Coarse live postings before the signed matcher. A partition can contribute
    /// corpus statistics even when no candidate key intersects that partition.
    /// Registry ranges have their own logical address, independent of data keys.
    pub fn visit_watch_places(&self, mut visit: impl FnMut(&SectionKey, Option<&[u8]>)) {
        for projection in &self.projections {
            for (section, place) in projection.epochs.keys() {
                visit(section, Some(place));
            }
            Self::visit_watch_projection(projection, &mut visit);
        }
    }

    fn visit_watch_projection(
        projection: &ProjectionFootprint<A>,
        visit: &mut impl FnMut(&SectionKey, Option<&[u8]>),
    ) {
        match projection.sections.as_ref() {
            Sections::Membership(member) => visit(&member.section, Some(&member.place)),
            Sections::Partitioned(partitions) => Self::visit_watch_partitions(partitions, visit),
            Sections::OrderedRanges(section) | Sections::ExactVector(section) | Sections::Summary(section, _) => {
                Self::visit_ranged_watch_places(section, &projection.keys, visit);
            }
            Sections::Rows { .. } => {}
        }
    }

    fn visit_watch_partitions(
        partitions: &BTreeMap<SectionKey, BTreeSet<Vec<u8>>>,
        visit: &mut impl FnMut(&SectionKey, Option<&[u8]>),
    ) {
        for (section, places) in partitions {
            if witness_step::watch_whole_section(places.len()) { visit(section, None); }
            for place in places { visit(section, Some(place)); }
        }
    }

    fn visit_ranged_watch_places(
        section: &SectionKey,
        keys: &Footprint,
        visit: &mut impl FnMut(&SectionKey, Option<&[u8]>),
    ) {
        let mut ranges = keys.ranges().peekable();
        if ranges.peek().is_none() { visit(section, None); }
        for (lo, hi) in ranges {
            let place = split_ordered_component_cow(lo).and_then(|(place, rest)| {
                let prefix = consumed(lo, rest)?;
                let bounded = hi.starts_with(prefix) || *hi <= successor(prefix);
                witness_step::watch_place_range_bounded(!hi.is_empty(), bounded).then_some(place)
            });
            visit(section, place.as_deref());
        }
    }

    fn visit_partitioned_ranges(
        partitions: &BTreeMap<SectionKey, BTreeSet<Vec<u8>>>,
        keys: &Footprint,
        visit: &mut impl FnMut(&SectionKey, &KeyRange),
    ) {
        for (section, places) in partitions {
            for place in places {
                let range = place_key_range(place);
                for held in keys.ranges_in(&range) {
                    if crate::cover::encloses(&range, held) {
                        visit(section, held);
                    } else if crate::cover::encloses(held, &range) {
                        visit(section, &range);
                    } else {
                        let shared = intersection(held.clone(), range.clone());
                        if KeySpan::of(&shared).is_open() { visit(section, &shared); }
                    }
                }
            }
        }
    }

    /// The selection ranges to index per projection and generation, including text statistics.
    pub fn visit_ranges(&self, mut visit: impl FnMut(&SectionKey, &KeyRange)) {
        for projection in &self.projections {
            Self::visit_projection_ranges(projection, &mut visit);
        }
    }

    fn visit_projection_ranges(projection: &ProjectionFootprint<A>, visit: &mut impl FnMut(&SectionKey, &KeyRange)) {
        match projection.sections.as_ref() {
            Sections::OrderedRanges(section) | Sections::ExactVector(section) | Sections::Summary(section, _) => {
                for range in projection.keys.ranges() { visit(section, range); }
            }
            Sections::Membership(membership) => visit(&membership.section, &membership.range),
            Sections::Rows { .. } => {},
            Sections::Partitioned(partitions) => Self::visit_partitioned_ranges(partitions, &projection.keys, visit),
        }
    }

    pub fn sections(&self) -> impl Iterator<Item = &SectionKey> {
        self.projections.iter().flat_map(|part| part.sections.keys())
    }

    /// Sections whose ranking can change on a learned router lifecycle transition or calibration.
    /// Exact vector reads (`exact_vector_ranges`) are excluded so router-only commits keep them quiet.
    pub fn router_sections(&self) -> impl Iterator<Item = &SectionKey> {
        self.projections.iter().filter_map(|part| part.sections.router_section())
    }

    /// What each part of the footprint holds of `place`.
    pub fn parts_at(&self, place: &[u8]) -> Vec<Part> {
        let mut range = None;
        self.projections.iter().map(|part| match part.sections.as_ref() {
            Sections::OrderedRanges(_) | Sections::ExactVector(_) | Sections::Summary(..) => {
                let range = range.get_or_insert_with(|| place_key_range(place));
                Part::Entries(part.keys.ranges_in(range).next().is_some())
            }
            Sections::Membership(_) => Part::Registry,
            Sections::Rows { places, .. } => Part::Rows(places.contains(place)),
            Sections::Partitioned(partitions) => Part::Entries(partitions.values().any(|places| places.contains(place))),
        }).collect()
    }

    pub fn matcher(&self, use_as: Use) -> DerivedMatcher<A> where A: SummaryMatch {
        DerivedMatcher { projections: self.projections.iter()
            .map(|part| {
                let rule = match part.sections.folded(use_as == Use::Live) {
                    Some(summary) => MatchRule::Summary(Arc::clone(&part.keys), summary.clone()),
                    None => MatchRule::Candidates(part.keys.matcher(use_as)),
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
        Self { key: ordered_component(place), at, rows }
    }
}

enum SummaryBoundary {
    Row(SignedEntry),
    KeptCount(u64),
}

impl SummaryClock {
    fn new(
        section: SectionKey, keys: Arc<Footprint>, frame: TotalFrame, valid: ValidSlice,
        slices: impl IntoIterator<Item = SignedEntry>, kept: impl IntoIterator<Item = KeptCount>,
    ) -> Self {
        let valid = summary_window(valid, frame.moving_valid_time);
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
        if !self.keys.contains_candidate(&entry.key) { return false; }
        let Some(stay) = stay(self.valid, self.start.0, entry.temporal_bounds(), entry.time, time.0) else { return false; };
        self.enqueue_stay(entry, stay);
        stay.from.is_none()
    }

    fn enqueue_stay(&mut self, entry: &SignedEntry, stay: summary_stay::Stay) {
        if let Some(at) = stay.from {
            self.pending.entry(Timestamp(at)).or_default().push(SummaryBoundary::Row(entry.clone()));
        }
        if let Some(at) = stay.until {
            let mut inverse = entry.clone();
            inverse.sign = match entry.sign { Sign::Plus => Sign::Minus, Sign::Minus => Sign::Plus };
            self.pending.entry(Timestamp(at)).or_default().push(SummaryBoundary::Row(inverse));
        }
    }

    /// The rows of `count` that count already. The others follow at the clock that admits them, and none of them leaves.
    fn admit_kept(&mut self, count: KeptCount, time: Timestamp) -> i128 {
        let in_keys = self.keys.contains_candidate(&count.key);
        match kept_boundary_action(self.valid, self.start.0, count.at.0, time.0, count.rows, in_keys) {
            KeptBoundaryAction::Ignore => 0,
            KeptBoundaryAction::AdmitNow(rows) => i128::from(rows),
            KeptBoundaryAction::ScheduleFuture(at, rows) => {
                self.pending.entry(Timestamp(at)).or_default().push(SummaryBoundary::KeptCount(rows));
                0
            }
        }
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
        while let Some(time) = self.next().filter(|time| witness_step::clock_boundary_due(time.0, through.0)) {
            let mut rows = Vec::new();
            let kept = self.due(time, &mut rows);
            let writes = IndexDelta::from([(self.section.clone(), rows)]);
            if matcher.commit_with_kept(&writes, Some((&self.section, kept)), |_, _| true) == Effect::Recheck {
                return Effect::Recheck;
            }
        }
        Effect::Stable
    }

    /// Fold one ordered commit the owner's channels did not fire on, after the boundaries due before it.
    pub fn commit<A: SummaryMatch>(
        &mut self, time: Timestamp, mut writes: IndexDelta, kept: Vec<KeptCount>, matcher: &mut DerivedMatcher<A>,
    ) -> Effect {
        let time = Timestamp(witness_step::clock_effective_time(time.0, self.start.0));
        if witness_step::clock_before_commit(time.0).is_some_and(|before| self.advance(Timestamp(before), matcher) == Effect::Recheck) {
            return Effect::Recheck;
        }
        let entries = writes.entry(self.section.clone()).or_default();
        entries.retain(|entry| self.schedule(entry, time));
        let kept_rows = kept.into_iter().map(|count| self.admit_kept(count, time)).sum::<i128>() + self.due(time, entries);
        matcher.commit_with_kept(&writes, Some((&self.section, kept_rows)), |_, _| true)
    }
}

enum MatchRule<A> {
    Candidates(Matcher),
    Summary(Arc<Footprint>, A),
}

impl<A: SummaryMatch> MatchRule<A> {
    fn commit<'a>(&mut self, entries: impl Iterator<Item = &'a SignedEntry>, kept_rows: i128) -> Effect {
        match self {
            Self::Candidates(matcher) => matcher.commit(entries),
            Self::Summary(keys, summary) => summary.commit(entries.filter(|entry| keys.contains_candidate(&entry.key)), kept_rows),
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

    /// Match one ordered commit across its selected parts. The caller admits valid time, expiry and row authority. The projection footprint excludes writes from every other generation.
    /// The caller judges its definition, erase, row-history and [`crate::touch::touches`] channels first and
    /// folds only a commit none of them fired on: this judges the signed questions alone.
    pub fn commit(
        &mut self,
        writes: &IndexDelta,
        admitted: impl FnMut(&SectionKey, &SignedEntry) -> bool,
    ) -> Effect {
        self.commit_with_kept(writes, None, admitted)
    }

    fn commit_section_writes(
        matcher: &mut MatchRule<A>,
        writes: &IndexDelta,
        section: &SectionKey,
        kept_rows: i128,
        admitted: &mut impl FnMut(&SectionKey, &SignedEntry) -> bool,
    ) -> Effect {
        let entries = writes.get(section).into_iter().flatten().filter(|entry| admitted(section, entry));
        matcher.commit(entries, kept_rows)
    }

    fn in_partition(entry: &SignedEntry, places: &BTreeSet<Vec<u8>>) -> bool {
        split_ordered_component_cow(&entry.key).is_some_and(|(place, _)| places.contains(place.as_ref()))
    }

    fn commit_partitioned_writes(
        matcher: &mut MatchRule<A>,
        writes: &IndexDelta,
        places: &BTreeMap<SectionKey, BTreeSet<Vec<u8>>>,
        admitted: &mut impl FnMut(&SectionKey, &SignedEntry) -> bool,
    ) -> Effect {
        // Both maps follow SectionKey order. Keep the witness's key and fold the intersection as one commit.
        if writes.len() < places.len() {
            let sections = writes.iter().filter_map(|(key, entries)| {
                let (section, held) = places.get_key_value(key)?;
                Some((section, held, entries.as_slice()))
            });
            Self::commit_selected_partitions(matcher, sections, admitted)
        } else {
            let sections = places.iter().filter_map(|(key, held)| Some((key, held, writes.get(key)?.as_slice())));
            Self::commit_selected_partitions(matcher, sections, admitted)
        }
    }

    fn commit_selected_partitions<'a>(
        matcher: &mut MatchRule<A>,
        sections: impl Iterator<Item = (&'a SectionKey, &'a BTreeSet<Vec<u8>>, &'a [SignedEntry])>,
        admitted: &mut impl FnMut(&SectionKey, &SignedEntry) -> bool,
    ) -> Effect {
        let entries = sections
            .flat_map(|(key, places, entries)| entries.iter().filter(move |entry| {
                Self::in_partition(entry, places)
            }).map(move |entry| (key, entry)))
            .filter_map(|(key, entry)| admitted(key, entry).then_some(entry));
        matcher.commit(entries, 0)
    }

    fn commit_non_membership(
        sections: &Sections<A>,
        matcher: &mut MatchRule<A>,
        writes: &IndexDelta,
        kept: Option<(&SectionKey, i128)>,
        admitted: &mut impl FnMut(&SectionKey, &SignedEntry) -> bool,
    ) -> Effect {
        match sections {
            Sections::OrderedRanges(section) | Sections::ExactVector(section) | Sections::Summary(section, _) => {
                Self::commit_section_writes(matcher, writes, section, sections.kept_rows(kept), admitted)
            }
            Sections::Rows { .. } | Sections::Membership(_) => Effect::Stable,
            Sections::Partitioned(places) => Self::commit_partitioned_writes(matcher, writes, places, admitted),
        }
    }

    fn commit_with_kept(
        &mut self,
        writes: &IndexDelta,
        kept: Option<(&SectionKey, i128)>,
        mut admitted: impl FnMut(&SectionKey, &SignedEntry) -> bool,
    ) -> Effect {
        let mut recheck = false;
        for MatchedProjection { sections, rule: matcher, .. } in &mut self.projections {
            let result = match sections.as_ref() {
                Sections::Membership(membership) => {
                    let entries = writes.get(&membership.section).into_iter().flatten().filter(|entry| admitted(&membership.section, entry));
                    membership.changed(entries)
                }
                other => Self::commit_non_membership(other, matcher, writes, kept, &mut admitted),
            };
            recheck |= result == Effect::Recheck;
        }
        effect_of(recheck)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::{projection::VersionId, section::Summary};
    use rtdb_storage_encoding::index_key::prefix_range;

    #[test]
    fn a_place_witness_keeps_every_receipt_suffix_and_excludes_its_neighbours() {
        use rtdb_storage_encoding::row_key::row_key;
        let range = place_key_range(b"a\0");
        let span = KeySpan::of(&range);
        assert!(span.holds(&row_key(b"a\0", b"")));
        assert!(span.holds(&row_key(b"a\0", b"\xff\0")));
        assert!(!span.holds(&row_key(b"a", b"\xff")));
        assert!(!span.holds(&row_key(b"a\0\0", b"")));
        assert!(!span.holds(&range.1));

        let key = row_key(b"a\0", b"receipt");
        let entry = crate::written::Written { key: &key, new: true, rows: 1, length: 64 };
        let redacted = crate::written::Written { length: 0, ..entry };
        let ranges = [range];
        assert!(crate::written::meets(&ranges, &[entry]));
        assert!(crate::written::meets(&ranges, &[redacted]));
    }

    #[test]
    fn answer_dependency_keeps_the_summary_ranges_without_the_summary_values() {
        let section = SectionKey { table: TableRef::new("app", "data"), identity: [8; 32], generation: 3 };
        let interval = prefix_range(ordered_component(b"data"));
        let clock = TotalTime { frame: TotalFrame { live_at: Timestamp(13), moving_valid_time: false }, recheck_at: Some(Timestamp(42)) };
        let original = DerivedFootprint::summary(section.clone(), vec![interval.clone()], b"private input".to_vec())
            .with_total_time(clock)
            .with_live_at(Timestamp(17));
        let held = original.clone().into_answer_ranges();
        assert_eq!(held.total_time(), Some(clock));
        assert_eq!(held.live_at(&section), Some(Timestamp(17)));
        assert_eq!(original.summary_section(), Some(&section));
        assert!(held.summary_section().is_none());
        let mut ranges = Vec::new();
        held.visit_ranges(|section, range| ranges.push((section.clone(), range.clone())));
        assert_eq!(ranges, vec![(section, interval)]);
        let encoded = witness_encoding().serialize(&held).unwrap();
        assert!(!encoded.windows(b"private input".len()).any(|bytes| bytes == b"private input"));
    }

    #[test]
    fn a_summary_without_a_captured_frame_uses_only_its_sections_instant_or_the_cut() {
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let other = SectionKey { generation: 2, ..section.clone() };
        let cut = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let footprint = DerivedFootprint::summary(section.clone(), Vec::new(), ()).with_live_at(Timestamp(17));
        assert_eq!(footprint.summary_frame(&section, cut), TotalFrame { live_at: Timestamp(17), moving_valid_time: false });
        assert_eq!(footprint.summary_frame(&other, cut), TotalFrame { live_at: cut.system_time, moving_valid_time: false });
    }

    #[test]
    fn section_clocks_fold_only_matching_generations_and_any_untimed_part_wins() {
        let key = |generation| SectionKey { table: TableRef::new("app", "events"), identity: [7; 32], generation };
        let partitions = (1..=128).map(|generation| (key(generation), BTreeSet::new())).collect();
        let footprint = DerivedFootprint::new(partitions, Footprint::keys(Vec::new())).with_live_at(Timestamp(33))
            .combine(DerivedFootprint::ranges(key(1), Vec::new()).with_live_at(Timestamp(11)))
            .combine(DerivedFootprint::exact_vector_ranges(key(1), Vec::new()).with_live_at(Timestamp(22)))
            .combine(DerivedFootprint::summary(key(128), Vec::new(), ()).with_live_at(Timestamp(44)))
            .combine(DerivedFootprint::rows(BTreeSet::new(), None))
            .combine(DerivedFootprint::ranges(key(64), Vec::new()))
            .with_membership(MembershipRange {
                section: key(63), range: place_key_range(b"registry"), place: b"registry".to_vec(),
                family: Vec::new(), arity: 1, member_column: 0, valid: None,
            });
        for generation in 0..=129 {
            let section = key(generation);
            let expected = match generation {
                0 | 63 | 64 | 129 => None,
                1 => Some(Timestamp(11)),
                _ => Some(Timestamp(33)),
            };
            assert_eq!(footprint.live_at(&section), expected);
        }
        assert_eq!(footprint.live_at(&SectionKey { identity: [8; 32], ..key(1) }), None);
        assert_eq!(footprint.live_at(&SectionKey { table: TableRef::new("app", "other"), ..key(1) }), None);
    }

    #[test]
    fn a_restored_total_uses_its_captured_frame_and_deadline() {
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let cut = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let valid = ValidSlice { from: 4, to: 8 };
        for moving_valid_time in [false, true] {
            let time = TotalTime {
                frame: TotalFrame { live_at: Timestamp(13), moving_valid_time },
                recheck_at: Some(Timestamp(42)),
            };
            let mut held = DerivedFootprint::summary(section.clone(), Vec::new(), ())
                .with_total_time(time).with_live_at(Timestamp(17)).into_answer_ranges();
            held.restore_live_summary(section.clone(), ()).unwrap();
            assert_eq!(held.total_time(), Some(time));
            let clock = held.summary_clock(cut, valid, [], []).unwrap();
            assert_eq!(clock.start, time.frame.live_at);
            match clock.valid {
                SummaryWindow::Moving(at) => assert_eq!((moving_valid_time, at), (true, valid.from)),
                SummaryWindow::Fixed(slice) => assert_eq!((moving_valid_time, slice), (false, valid)),
            }
        }
    }

    #[test]
    fn the_first_summary_supplies_its_own_section_value_and_places() {
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let other = SectionKey { generation: 2, ..section.clone() };
        let footprint = DerivedFootprint::ranges(other.clone(), vec![prefix_range(ordered_component(b"ordinary"))])
            .combine(DerivedFootprint::summary(section.clone(), vec![prefix_range(ordered_component(b"first"))], 11))
            .combine(DerivedFootprint::summary(other, vec![prefix_range(ordered_component(b"last"))], 22));
        assert_eq!(footprint.live_summary(), Some((&section, &11)));
        assert_eq!(footprint.summary_section(), Some(&section));
        assert_eq!(footprint.summary_places().collect::<Vec<_>>(), [b"first".to_vec()]);
        let held = footprint.into_answer_ranges();
        assert!(held.live_summary().is_none());
        assert!(held.summary_places().next().is_none());
    }

    #[test]
    fn membership_event_destinations_exclude_registry_and_deduplicate_data_ranges() {
        let data = SectionKey { table: TableRef::new("app", "data"), identity: [8; 32], generation: 3 };
        let registry = SectionKey { table: TableRef::new("app", "registry"), ..data.clone() };
        let membership = MembershipRange {
            section: registry,
            range: prefix_range(ordered_component(b"registry")),
            place: b"registry".to_vec(),
            family: b"scope".to_vec(),
            arity: 1,
            member_column: 0,
            valid: None,
        };
        let held = DerivedFootprint::<()>::rows(BTreeSet::from([b"scope\0one".to_vec()]), None)
            .combine(DerivedFootprint::ranges(data, vec![
                prefix_range(ordered_component(b"scope\0one")),
                prefix_range(ordered_component(b"exact")),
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
            range: prefix_range(ordered_component(b"registry")),
            place: b"registry".to_vec(),
            family: b"scope".to_vec(),
            arity: 1,
            member_column: 0,
            valid: None,
        };
        let granted = BTreeSet::from([b"scope\0one".to_vec()]);
        let ranges = |range| DerivedFootprint::<()>::ranges(data.clone(), vec![range]);
        let range = prefix_range(ordered_component(b"scope\0one"));

        assert_eq!(ranges(range.clone()).read_places(&table), ReadPlaces::Selected);
        assert_eq!(ranges(range).with_membership(membership.clone()).read_places(&table), ReadPlaces::Captured(granted.clone()));
        assert_eq!(DerivedFootprint::<()>::rows(granted.clone(), None).with_membership(membership.clone()).read_places(&table),
            ReadPlaces::Captured(granted.clone()));
        let partial = ranges(prefix_range(ordered_component(b"known"))).combine(ranges((Vec::new(), Vec::new())))
            .with_membership(membership);
        assert_eq!(partial.read_places(&table), ReadPlaces::Unknown);
        let scoped = partial.combine(DerivedFootprint::rows(granted.clone(), None));
        assert_eq!(scoped.read_places(&table), ReadPlaces::Captured(granted));
    }

    #[test]
    fn projected_keys_match_arbitrary_binary_prefixes() {
        use rtdb_storage_encoding::index_key::{FieldValue, ordered_field};

        let mut key = ordered_component(b"registry");
        let value = b"abc\0d\xff";
        assert!(ordered_field(&FieldValue::Binary(value), &mut key));
        for prefix in [b"".as_slice(), b"a", b"abc\0d", value] {
            assert_eq!(super::ordered_member(&key, 0, prefix), Some(value.to_vec()));
        }
        assert_eq!(super::ordered_member(&key, 0, b"abc\0e"), None);
        assert_eq!(super::ordered_member(&key, 0, b"abc\0d\xff\0"), None);
    }

    #[test]
    fn membership_skips_the_complete_escaped_place_before_selecting_a_column() {
        use rtdb_storage_encoding::index_key::{FieldValue, ordered_field};

        let mut fields = Vec::new();
        assert!(ordered_field(&FieldValue::Binary(b"first\0column"), &mut fields));
        assert!(ordered_field(&FieldValue::Id(b"target"), &mut fields));
        for place in [b"".as_slice(), b"ordinary", b"a\0\xff\0"] {
            let key = [ordered_component(place), fields.clone()].concat();
            assert_eq!(ordered_member_value(&key, 1), Some(b"target".to_vec()));
            assert_eq!(ordered_member_value(&key, 2), None);
        }
        for malformed in [b"\0\0".as_slice(), b"x\0\x02"] {
            assert_eq!(ordered_member_value(&[malformed, fields.as_slice()].concat(), 1), None);
        }
    }

    #[test]
    fn registry_bounds_include_only_the_lower_endpoint() {
        use crate::cover::in_member_range;

        let range = (vec![0, 255], vec![1]);
        assert!(!in_member_range(&range, &[0]));
        assert!(in_member_range(&range, &[0, 255]));
        assert!(in_member_range(&range, &[0, 255, 0]));
        assert!(!in_member_range(&range, &[1]));
        assert!(!in_member_range(&(vec![], vec![]), &[1]));
    }

    #[test]
    fn membership_owner_discovery_uses_the_pinned_cut_valid_window_and_range() {
        use rtdb_index::section::{EraseMask, Section};
        use rtdb_storage_encoding::index_key::{FieldValue, ordered_field};

        let place = b"registry";
        let bound = |rank| {
            let mut key = ordered_component(place);
            assert!(ordered_field(&FieldValue::Int64(rank), &mut key));
            key
        };
        let entry = |member: &[u8], rank, at: u8, valid: ValidSlice| {
            let mut key = bound(rank);
            assert!(ordered_field(&FieldValue::Binary(member), &mut key));
            assert!(ordered_field(&FieldValue::Bool(true), &mut key));
            key.extend(ordered_component(&[b'g', at]));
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
            vec![rtdb_storage_encoding::row_key::row_key(place, b"g\x01")]);
    }

    #[test]
    fn a_clamped_total_folds_quiet_changes_before_it_leaves_the_clamp() {
        let max = coefficient::widen(i128::MAX);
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
        let mut key = ordered_component(b"place");
        key.extend_from_slice(&ordered_component(b"row"));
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
        let key = ordered_component(b"selected");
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
        assert_eq!(matcher.commit_with_kept(&delta, Some((&section, 2)), |_, _| true), Effect::Recheck);
    }

    #[test]
    fn partition_and_kept_count_lookups_use_only_the_leading_place() {
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let places = BTreeSet::from([b"a".to_vec(), b"a\0\xff".to_vec()]);
        let keys = Footprint::keys(places.iter().map(|place| place_key_range(place)).collect());
        let mut observed = BTreeSet::new();
        for place in &places {
            let mut entry = SignedEntry {
                key: ordered_component(place), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 },
                at: 2, time: 20, sign: Sign::Minus, payload: vec![], summary: Summary::default(),
            };
            let mut count = |_: &SectionKey, found: &[u8], at: Timestamp, position: u64| {
                assert_eq!((found, at, position), (place.as_slice(), Timestamp(20), 2));
                Some(4)
            };
            entry.key.extend_from_slice(b"one");
            assert!(DerivedMatcher::<TotalWitness>::in_partition(&entry, &places));
            let kept = DerivedFootprint::<TotalWitness>::kept_count_for_entry(&section, &keys, &mut observed, &entry, &mut count).unwrap();
            assert_eq!(kept.key, ordered_component(place));
            entry.key.extend_from_slice(b"more");
            assert!(DerivedFootprint::<TotalWitness>::kept_count_for_entry(&section, &keys, &mut observed, &entry, &mut count).is_none());
            for other in [ordered_component(b"a\0"), b"a\0\x02".to_vec(), b"a\0".to_vec()] {
                entry.key = other;
                assert!(!DerivedMatcher::<TotalWitness>::in_partition(&entry, &places));
                assert!(DerivedFootprint::<TotalWitness>::kept_count_for_entry(&section, &keys, &mut observed, &entry, &mut count).is_none());
            }
        }
    }

    #[test]
    fn only_a_moving_total_admits_retractions_at_the_fixed_end() {
        assert!(witness_step::kept_retraction(true, 19, 20, false));
        assert!(!witness_step::kept_retraction(true, 20, 20, false));
        assert!(witness_step::kept_retraction(true, 20, 20, true));
        assert!(!witness_step::kept_retraction(false, 19, 20, true));
        assert!(!witness_step::kept_retraction(true, i64::MAX, 20, true));
    }

    #[test]
    fn a_kept_count_can_cross_a_moving_window_without_a_source_row() {
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let held = TotalWitness::new(&WideSummary::zero(0), Overflow::Refuse, ContributorDigest::default());
        let footprint = DerivedFootprint::summary(section, vec![prefix_range(ordered_component(b"selected"))], held)
            .with_total_time(TotalTime { frame: TotalFrame { live_at: Timestamp(10), moving_valid_time: true }, recheck_at: None });
        let cut = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let mut clock = footprint.summary_clock(cut, ValidSlice { from: 4, to: 5 }, [], [
            KeptCount::new(b"other", Timestamp(5), 1),
            KeptCount::new(b"selected", Timestamp(6), 0),
            KeptCount::new(b"selected", Timestamp(7), u64::MAX),
        ]).unwrap();
        let mut matcher = footprint.matcher(Use::Live);
        assert_eq!(clock.next(), Some(Timestamp(13)));
        assert_eq!(clock.advance(Timestamp(12), &mut matcher), Effect::Stable);
        assert_eq!(clock.advance(Timestamp(13), &mut matcher), Effect::Recheck);
        assert_eq!(clock.next(), None);
        assert_eq!(clock.admit_kept(KeptCount::new(b"selected", Timestamp(7), u64::MAX), Timestamp(13)), i128::from(u64::MAX));
        assert_eq!(clock.next(), None);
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
            Footprint::keys(vec![prefix_range(ordered_component(&keep))]),
        );
        let signed = |place: &[u8]| SignedEntry {
            key: ordered_component(place), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 },
            at: 2, time: 2, sign: Sign::Minus, payload: vec![], summary: Summary::default(),
        };
        let misses = BTreeMap::from([(key.clone(), vec![signed(b"other")]), (replaced, vec![signed(&keep)])]);
        let hits = BTreeMap::from([(key, vec![signed(&keep)])]);
        for use_as in [Use::Live, Use::Unchanged] {
            let mut matcher = footprint.matcher(use_as);
            assert_eq!(matcher.commit(&misses, |_, _| true), Effect::Stable);
            assert_eq!(matcher.commit(&hits, |_, _| false), Effect::Stable);
            assert_eq!(matcher.commit(&hits, |_, _| true), Effect::Recheck);
        }
    }

    #[test]
    fn partition_intersection_preserves_admission_order_and_nets_the_whole_commit() {
        use rtdb_text::score::stability::{TextStability, TextStatistics};

        let section = |generation| SectionKey { table: TableRef::new("app", "docs"), identity: [7; 32], generation };
        let place = b"a\0";
        let entry = |prefix: &[u8], sign| SignedEntry {
            key: ordered_component(prefix), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 },
            at: 2, time: 2, sign, payload: vec![], summary: Summary { rows: 1, length: 5, sums: vec![] },
        };
        for (watched, written) in [(128, 0), (128, 5), (5, 5), (5, 128)] {
            let partitions = (1..=watched).map(|i| (section(i), BTreeSet::from([place.to_vec()]))).collect();
            let center = TextStatistics { documents: 10, length: 50, frequencies: vec![] };
            let keys = Footprint::text(vec![place_key_range(place)], vec![], &[], false, TextStability::centered(center, &[], 0));
            let footprint = DerivedFootprint::<TotalWitness>::new(partitions, keys);
            let mut matcher = footprint.matcher(Use::Unchanged);
            let mut writes = IndexDelta::new();
            for i in (0..written).rev() {
                let entries = match i {
                    0 | 6 => vec![entry(place, Sign::Plus)],
                    1 => vec![entry(place, Sign::Minus), entry(b"a", Sign::Plus), entry(place, Sign::Plus)],
                    2 => vec![entry(place, Sign::Minus)],
                    4 => vec![entry(place, Sign::Plus)],
                    _ => Vec::new(),
                };
                writes.insert(section(i), entries);
            }
            let mut seen = Vec::new();
            let effect = matcher.commit(&writes, |key, entry| {
                seen.push((key.generation, entry.sign));
                true
            });
            assert_eq!(effect, Effect::Stable);
            if written == 0 { assert!(seen.is_empty()); continue; }
            assert_eq!(seen, [(1, Sign::Minus), (1, Sign::Plus), (2, Sign::Minus), (4, Sign::Plus)]);
            assert_eq!(matcher.commit(&writes, |key, _| key.generation != 4), Effect::Recheck);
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
            Footprint::keys(vec![prefix_range(ordered_component(b"hit"))]),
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
        let term = [ordered_component(&place), b"/posting/fox/".to_vec()].concat();
        let epoch = PlaceEpochs::from_corpora(Version(8), None, BTreeMap::from([(None, CorpusDelta::default())])).unwrap();
        let selected = epoch.select(Version(8), 0, Some([None]), &[], 1).unwrap().unwrap().epochs;
        let footprint = DerivedFootprint::<TotalWitness>::new(
            BTreeMap::from([(section.clone(), BTreeSet::from([place.clone()]))]),
            Footprint::keys(vec![prefix_range(term.clone())]),
        ).with_text_epochs(BTreeMap::from([((section.clone(), place.clone()), selected.clone())]));
        let writes = |suffix: &[u8]| BTreeMap::from([(section.clone(), vec![SignedEntry {
            key: [ordered_component(&place), suffix.to_vec()].concat(),
            version: VersionId { iid: [1; 16], system_from: 9, version: 0, ordinal: 0 },
            at: 9, time: 9, sign: Sign::Plus, payload: vec![], summary: Summary::default(),
        }])]);
        let unrelated = writes(b"/document/new");
        let posting = writes(b"/posting/fox/new");
        for use_as in [Use::Live, Use::Unchanged] {
            let mut matcher = footprint.matcher(use_as);
            assert_eq!(matcher.commit(&unrelated, |_, _| true), Effect::Stable);
            assert_eq!(matcher.first_epoch_change(|_, _, _| None), None);
            assert_eq!(matcher.first_epoch_change(|key, logical_place, epochs| {
                assert_eq!(key, &section);
                assert_eq!(logical_place, place.as_slice());
                assert_eq!(epochs, &selected);
                Some(Version(10))
            }), Some(Version(10)));
            assert_eq!(matcher.commit(&posting, |_, _| true), Effect::Recheck);
        }
    }

    #[test]
    fn a_fused_witness_keeps_each_projections_own_ranges() {
        let text = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let vector = SectionKey { identity: [2; 32], ..text.clone() };
        let text_range = prefix_range(ordered_component(b"text-place"));
        let vector_range = prefix_range(ordered_component(b"vector-place"));
        let footprint = DerivedFootprint::<TotalWitness>::ranges(text.clone(), vec![text_range])
            .combine(DerivedFootprint::<TotalWitness>::ranges(vector.clone(), vec![vector_range]));
        let entry = |place: &[u8]| SignedEntry {
            key: ordered_component(place), version: VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 },
            at: 2, time: 2, sign: Sign::Plus, payload: vec![], summary: Summary::default(),
        };
        let crossed = BTreeMap::from([(text.clone(), vec![entry(b"vector-place")]), (vector.clone(), vec![entry(b"text-place")])]);
        let mut matcher = footprint.matcher(Use::Unchanged);
        assert_eq!(matcher.commit(&crossed, |_, _| true), Effect::Stable);
        for (key, place) in [(text, b"text-place".as_slice()), (vector, b"vector-place".as_slice())] {
            let matching = BTreeMap::from([(key, vec![entry(place)])]);
            assert_eq!(matcher.commit(&matching, |_, _| true), Effect::Recheck);
        }
    }


    #[test]
    fn a_wide_total_witness_can_keep_its_exact_ranges_in_the_compact_seal() {
        use rtdb_storage_encoding::coord::Cut;

        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let ranges = (0..440).map(|member| prefix_range(ordered_component(format!("member{member:04}").as_bytes()))).collect();
        let total = TotalWitness::new(&WideSummary::zero(0), Overflow::Refuse, ContributorDigest::default());
        let cut = TimedCut { basis: Cut::new([1; 16], 42), system_time: Timestamp(45) };
        let witness = WitnessEvidence::new(cut, 41, &ScopeFilter::Database, (),
            DerivedFootprint::summary(section, ranges, total), Timestamp(50));
        assert!(witness.try_encode_as(WitnessEvidence::<(), TotalWitness>::ENCODING, witness_encoding).unwrap().is_none());
        let compact = witness.encode().unwrap().unwrap();
        assert!(compact.starts_with(WitnessEvidence::<(), TotalWitness>::COMPACT_ENCODING));
        assert_eq!(WitnessEvidence::decode(&compact).unwrap(), witness);
    }

    #[test]
    fn an_oversized_witness_seals_an_intermediate_cover_with_the_same_scope() {
        use rtdb_storage_encoding::coord::Cut;

        let selection = BTreeSet::from([b"home".to_vec()]);
        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 7 };
        let key = |number: u16| [ordered_component(b"home"), vec![b'x'; 84], number.to_be_bytes().to_vec()].concat();
        let ranges: Vec<_> = (0..120).map(|number| prefix_range(key(number * 4))).collect();
        let cut = TimedCut { basis: Cut::new([1; 16], 42), system_time: Timestamp(45) };
        let witness = WitnessEvidence::new(cut, 41, &ScopeFilter::Database, selection.clone(),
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
    fn watch_places_borrow_plain_prefixes_and_reject_crossing_or_unbounded_ranges() {
        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        for place in [b"plain".as_slice(), b"escaped\0\xff"] {
            let (prefix, end) = place_key_range(place);
            for (hi, local) in [
                ([prefix.as_slice(), b"b"].concat(), true), (end.clone(), true),
                ([end.as_slice(), b"a"].concat(), false), (Vec::new(), false),
            ] {
                let lo = [prefix.as_slice(), b"a"].concat();
                let original = lo.as_ptr();
                let keys = Footprint::keys(vec![(lo, hi)]);
                let mut visits = 0;
                DerivedFootprint::<()>::visit_ranged_watch_places(&section, &keys, &mut |key, found| {
                    visits += 1;
                    assert_eq!(key, &section);
                    assert_eq!(found, local.then_some(place));
                    if local && place == b"plain" { assert_eq!(found.unwrap().as_ptr(), original); }
                });
                assert_eq!(visits, 1);
            }
        }
    }

    #[test]
    fn row_history_adds_no_section_to_a_range_watch() {
        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [1; 32], generation: 1 };
        let footprint = DerivedFootprint::<()>::rows(BTreeSet::from([b"row".to_vec()]), None)
            .combine(DerivedFootprint::ranges(section.clone(), vec![prefix_range(ordered_component(b"range"))]));
        let mut postings = Vec::new();
        footprint.visit_watch_places(|key, place| postings.push((key.clone(), place.map(<[u8]>::to_vec))));
        assert_eq!(postings, [(section, Some(b"range".to_vec()))]);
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
            (left, prefix_range(ordered_component(b"left"))),
            (right, prefix_range(ordered_component(b"right"))),
        ]));
    }

    #[test]
    fn mixed_parts_use_the_same_place_across_rows_partitions_and_ranges() {
        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [5; 32], generation: 1 };
        let places = BTreeSet::from([b"a\0".to_vec()]);
        let footprint = DerivedFootprint::rows(places.clone(), None)
            .combine(DerivedFootprint::new(BTreeMap::from([(section.clone(), places)]), Footprint::keys(Vec::new())))
            .combine(DerivedFootprint::ranges(section.clone(), vec![place_key_range(b"a")]))
            .combine(DerivedFootprint::summary(section, vec![place_key_range(b"a\0")], ()));
        for place in [b"a".as_slice(), b"a\0", b"a\0\0"] {
            let here = place == b"a\0";
            assert_eq!(footprint.parts_at(place), [
                Part::Rows(here), Part::Entries(here), Part::Entries(place == b"a"), Part::Entries(here),
            ]);
        }
    }

    #[test]
    fn partition_visits_borrow_contained_intervals_and_clip_crossing_ones() {
        let section = SectionKey { table: TableRef::new("app", "docs"), identity: [2; 32], generation: 1 };
        let place = b"a\0\xff".to_vec();
        let partitions = BTreeMap::from([(section.clone(), BTreeSet::from([place.clone()]))]);
        let range = place_key_range(&place);
        let suffix = |n: u8| [range.0.as_slice(), &[n]].concat();
        let ends = [Vec::new(), range.0.clone(), suffix(0), suffix(1), range.1.clone(), ordered_component(b"b")];
        for lo in &ends {
            for hi in &ends {
                let held = (lo.clone(), hi.clone());
                let shared = intersection(held.clone(), range.clone());
                let keys = Footprint::keys(vec![held]);
                let mut visits = 0;
                DerivedFootprint::<()>::visit_partitioned_ranges(&partitions, &keys, &mut |key, actual| {
                    visits += 1;
                    assert_eq!(key, &section);
                    assert_eq!(actual, &shared);
                    let original = keys.ranges().next().unwrap();
                    if original == &shared { assert!(std::ptr::eq(original, actual)); }
                });
                assert_eq!(visits, usize::from(KeySpan::of(&shared).is_open()));
            }
        }
    }

    #[test]
    fn router_watches_keep_ordered_generations_across_mixed_projections() {
        let first = SectionKey { table: TableRef::new("app", "vectors"), identity: [5; 32], generation: 1 };
        let second = SectionKey { generation: 2, ..first.clone() };
        let footprint = DerivedFootprint::ranges(first.clone(), Vec::new())
            .combine(DerivedFootprint::exact_vector_ranges(second.clone(), Vec::new()))
            .combine(DerivedFootprint::summary(first.clone(), Vec::new(), ()))
            .combine(DerivedFootprint::ranges(second.clone(), Vec::new()));
        assert_eq!(footprint.router_sections().collect::<Vec<_>>(), [&first, &second]);
    }

    #[test]
    fn exact_vector_ranges_match_data_writes_and_omit_router_sections() {
        use rtdb_storage_encoding::coord::Cut;

        let section = SectionKey { table: TableRef::new("app", "vectors"), identity: [5; 32], generation: 2 };
        let range = prefix_range(ordered_component(b"home"));
        let exact = DerivedFootprint::<TotalWitness>::exact_vector_ranges(section.clone(), vec![range.clone()]);
        let routed = DerivedFootprint::<TotalWitness>::ranges(section.clone(), vec![range.clone()]);

        assert_eq!(exact.sections().collect::<Vec<_>>(), vec![&section]);
        assert!(exact.router_sections().next().is_none());
        assert_eq!(routed.router_sections().collect::<Vec<_>>(), vec![&section]);
        assert_eq!(exact.parts_at(b"home"), [Part::Entries(true)]);
        assert_eq!(exact.parts_at(b"away"), [Part::Entries(false)]);

        let cut = TimedCut { basis: Cut::new([1; 16], 10), system_time: Timestamp(20) };
        let witness = WitnessEvidence::new(cut, 1, &ScopeFilter::Database, b"home".to_vec(), exact, Timestamp(20));
        let encoded = witness.encode().unwrap().unwrap();
        let decoded: WitnessEvidence<Vec<u8>, TotalWitness> = WitnessEvidence::decode(&encoded).unwrap();
        assert_eq!(decoded, witness);
        assert!(decoded.footprint().router_sections().next().is_none());

        let mut writes = IndexDelta::default();
        let entry = SignedEntry {
            key: [ordered_component(b"home"), b"k".to_vec()].concat(),
            sign: Sign::Plus, at: 11, time: 21, payload: Vec::new(),
            version: VersionId { iid: [1; 16], system_from: 21, version: 11, ordinal: 0 },
            summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        };
        writes.insert(section, vec![entry]);
        assert_eq!(decoded.footprint().matcher(Use::Live).commit(&writes, |_, _| true), Effect::Recheck);
    }
}
