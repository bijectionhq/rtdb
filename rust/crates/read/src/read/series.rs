//! One passive selection for delivery and validation. Every recorded page witnesses the
//! entire answer, including an unseen successor and currently vacant ids.
use std::{cmp::Ordering, collections::BTreeMap};
use {rtdb_storage_encoding::{coord::Version, key_id::KeyId}, rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_domain::scope::RowAccess};
use sha2::{Digest, Sha256};
use rtdb_schema::instant::Sample;
use crate::{filter::{Keyset, ValidSelect}, query::{Answer, Group, Query, Shape, effective_limit}, query_witness::AnswerErasure};
use rtdb_series::{instant::Reduction, pending::Pending};
use rtdb_schema::model::Value;
use rtdb_storage_encoding::key_span::after_row;
use super::{AdapterOrigin, AdapterRow, Admission, SectionPageCut, invalid_predicate};

use crate::query::{series_admission::selects_address, series_step};

pub mod range;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pages;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verdict;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_w50_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;

use pages::{Named, Pick, Reading, Then};

pub type Timeline = BTreeMap<i64, (Version, Sample)>;
pub type Address = (Vec<u8>, Vec<u8>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Purpose {
    Page,
    Record,
    Replay,
}

/// A passive cursor lends one candidate until the next seek.
/// The account reserves the largest decoded block once across the walk.
pub trait Seek {
    /// Only a view of the exact resolved committed timeline may offer evidence.
    fn index(&self) -> Option<&range::Index> { None }

    fn seek<'a>(&'a mut self, overlay: &'a Reduction<&Sample>, lo: i64, hi: i64, reverse: bool, scratch: &mut u64, budget: &mut impl Admission)
        -> Result<Option<(Version, &'a Sample)>>;
}

impl Seek for &Timeline {
    fn seek<'a>(&'a mut self, overlay: &'a Reduction<&Sample>, lo: i64, hi: i64, reverse: bool, _: &mut u64, _: &mut impl Admission)
        -> Result<Option<(Version, &'a Sample)>>
    {
        Ok(overlay.unmasked(*self, lo, hi, reverse).next().map(|(_, (v, s))| (*v, s)))
    }
}

/// A memory cut owns both the resolved starts and their evidence.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexedTimeline {
    rows: Timeline,
    index: range::Index,
}

impl IndexedTimeline {
    /// Build range evidence directly from the resolved sample starts at a retained cut.
    pub fn from_timeline(rows: Timeline) -> Self {
        let mut index = range::Index::default();
        for (version, sample) in rows.values() { index.put(*version, sample); }
        Self { rows, index }
    }

    pub fn apply(&mut self, version: Version, reduction: &Reduction) {
        for (lo, hi) in reduction.displaced() { self.index.remove(lo, hi); }
        reduction.overlay(&mut self.rows, |sample| {
            self.index.put(version, sample);
            (version, sample.clone())
        });
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&Sample) -> bool) {
        self.rows.retain(|&at, (_, sample)| {
            if keep(sample) { return true; }
            self.index.remove(at, at);
            false
        });
    }
}

impl std::ops::Deref for IndexedTimeline {
    type Target = Timeline;
    fn deref(&self) -> &Timeline { &self.rows }
}

impl Seek for &IndexedTimeline {
    fn index(&self) -> Option<&range::Index> { Some(&self.index) }

    fn seek<'a>(&'a mut self, overlay: &'a Reduction<&Sample>, lo: i64, hi: i64, reverse: bool, _: &mut u64, _: &mut impl Admission)
        -> Result<Option<(Version, &'a Sample)>>
    {
        Ok(overlay.unmasked(&self.rows, lo, hi, reverse).next().map(|(_, (v, s))| (*v, s)))
    }
}

pub fn selects(query: &Query, place: &[u8], id: &[u8]) -> bool {
    let Shape::InstantSeries { ids, prefix, .. } = &query.shape else { return false };
    selects_address(&query.predicate, ids, prefix.as_deref(), place, id)
}

#[derive(Debug, PartialEq, Eq)]
pub struct Selection {
    rows: Vec<AdapterRow>,
    groups: Option<Vec<crate::query::Group>>,
    pub digest: Option<[u8; 32]>,
    pub erasure: AnswerErasure,
    boundaries: BTreeMap<Address, Vec<i64>>,
    more: bool,
}

fn cursor_error() -> rtdb_value::error::Anomaly {
    invalid_predicate("The series cursor must continue the same visible selection and cut")
}

/// Merge two ordered sources, selecting the staged row on equality.
/// A staged mask also suppresses the committed row when the replacement is invisible.
fn candidate<'a, S: Seek>(
    source: Option<&'a mut S>, overlay: &'a Reduction<&Sample>, lo: i64, hi: i64, reverse: bool,
    scratch: &mut u64, budget: &mut impl Admission,
) -> Result<Option<(Version, &'a Sample)>> {
    let mut staged = overlay.append.range(lo..=hi);
    let staged = if reverse { staged.next_back() } else { staged.next() }.map(|(_, &s)| (Version(0), s));
    // Probe only the strict gap before the next staged candidate.
    let gap = step::gap(staged.map(|(_, row)| row.at_micros), lo, hi, reverse);
    if let (Some(source), Some((start, end))) = (source, gap) {
        return Ok(source.seek(overlay, start, end, reverse, scratch, budget)?.or(staged));
    }
    Ok(staged)
}

fn visible(sample: &Sample, time: Timestamp, access: RowAccess, closed: impl Fn(&KeyId) -> bool) -> bool {
    let admitted = access.is_allowed();
    verdict::sees(verdict::Held {
        admitted,
        // The units of a withheld sample do not matter.
        closed: series_step::withheld_units(admitted.then(|| sample.is_erased(closed))),
        deadline: verdict::ends_at(sample.expires_micros, sample.expires_after_micros),
    }, time.0)
}

fn push_evidence(stream: &mut range::Stream, reference: Option<([u8; 32], u64)>, version: Version, sample: &Sample) {
    match reference {
        Some((id, _)) => stream.push_value(version, sample, &id),
        None => stream.push(version, sample),
    }
}

fn named((place, id): &Address) -> Named<'_> { (place, id) }

/// A stored value has an authenticated content name before delivery.
/// At ordering only that name participates, so replay never issues I/O.
pub trait Values: Sync {
    fn reference(&self, origin: Version, sample: &Sample) -> Result<Option<([u8; 32], u64)>>;
    fn load_scratch(&self, length: u64) -> u64;
    fn load(&self, digest: [u8; 32], length: u64) -> impl Future<Output = Result<bytes::Bytes>> + Send;
    /// Authenticate the entire value, retaining only the extent requested from its first page.
    /// The caller drops the scratch account with the returned prefix.
    fn load_prefix(
        &self, digest: [u8; 32], length: u64, scratch: &mut impl Admission,
        keep: impl FnOnce(&[u8]) -> Result<usize> + Send,
    ) -> impl Future<Output = Result<bytes::Bytes>> + Send;
}

struct Local;

impl Values for Local {
    fn reference(&self, _: Version, _: &Sample) -> Result<Option<([u8; 32], u64)>> { Ok(None) }
    fn load_scratch(&self, _: u64) -> u64 { 0 }
    async fn load(&self, _: [u8; 32], _: u64) -> Result<bytes::Bytes> { Err(crate::query::other_shape()) }
    async fn load_prefix(
        &self, _: [u8; 32], _: u64, _: &mut impl Admission, _: impl FnOnce(&[u8]) -> Result<usize> + Send,
    ) -> Result<bytes::Bytes> { Err(crate::query::other_shape()) }
}

/// Only for a scan with no asynchronous input (memory or evidence replay).
pub fn resident<T>(scan: impl Future<Output = Result<T>>) -> Result<T> {
    use std::task::{Context, Poll, Waker};
    match std::pin::pin!(scan).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => Err(invalid_predicate("Series delivery requires a page source")),
    }
}

pub fn select<S: Seek, A: Admission>(
    query: &Query, lower_bound: impl FnMut(&Address) -> Option<(Address, S)>,
    time: Timestamp, access: RowAccess, visibility: Option<&str>,
    closed: impl Fn(&KeyId) -> bool, budget: &mut A, purpose: Purpose,
) -> Result<Selection> {
    resident(select_with(&Local, query, lower_bound, time, access, visibility, closed, budget, purpose))
}

pub async fn select_with<S: Seek, A: Admission>(
    values: &impl Values,
    query: &Query, lower_bound: impl FnMut(&Address) -> Option<(Address, S)>,
    time: Timestamp, access: RowAccess, _visibility: Option<&str>,
    closed: impl Fn(&KeyId) -> bool, budget: &mut A, purpose: Purpose,
) -> Result<Selection> {
    let mut pending = Pending::new(budget);
    let selected = scan(values, query, lower_bound, time, access, closed, &mut pending, purpose).await?;
    pending.retain();
    Ok(selected)
}

type Overlays<'a> = BTreeMap<Address, Reduction<&'a Sample>>;
type Cursor = (Address, i64);
type ValueRef = ([u8; 32], u64);

struct SeriesRead<'a, V, C> {
    values: &'a V,
    time: Timestamp,
    access: RowAccess,
    closed: C,
    purpose: Purpose,
    erasure: AnswerErasure,
    boundaries: BTreeMap<Address, Vec<i64>>,
    scratch: u64,
}

struct FoldWalk<'a> {
    plan: &'a rtdb_series::series_query::Reduction,
    fold: Option<rtdb_series::series_query::Accumulator<'a>>,
    stream: range::Stream,
}

struct PageWalk {
    reading: Reading,
    turn: pages::Turn,
    descending: bool,
    cursor: Option<Cursor>,
    digest: Option<Sha256>,
    rows: Vec<AdapterRow>,
}

enum Visit<'a, 'b> {
    Fold(&'a mut FoldWalk<'b>),
    Page(&'a mut PageWalk, &'a mut Option<range::Stream>),
}

async fn scan<S: Seek, A: Admission>(
    values: &impl Values,
    query: &Query, lower_bound: impl FnMut(&Address) -> Option<(Address, S)>,
    time: Timestamp, access: RowAccess,
    closed: impl Fn(&KeyId) -> bool, budget: &mut A, purpose: Purpose,
) -> Result<Selection> {
    let Shape::InstantSeries { ids, prefix, limit, after, direction, reduction } = &query.shape else { return Err(crate::query::other_shape()) };
    // The capture and every replay share this instant, so a sample expired there is in neither. One that expires later
    // still changes the replay at the commit that passes its deadline.
    let time = query.predicate.expiry_instant(time);
    let cursor = series_cursor(query, after.as_ref(), purpose)?;
    let mut read = SeriesRead {
        values, time, access, closed, purpose, erasure: AnswerErasure::default(),
        boundaries: BTreeMap::new(), scratch: 0,
    };
    let overlays = read.overlays(query, budget)?;
    if let Some(plan) = reduction {
        return read.reduce(query, plan, ids, lower_bound, &overlays, budget).await;
    }
    let keys = SeriesKeys { query, ids, prefix: prefix.as_ref() };
    let page = PageWalk::begin(query, purpose, cursor, *limit, direction);
    read.scan_page(keys, lower_bound, &overlays, page, budget).await
}

fn series_cursor(query: &Query, after: Option<&Keyset>, purpose: Purpose) -> Result<Option<Cursor>> {
    let Some(key) = after.filter(|_| purpose != Purpose::Replay) else { return Ok(None) };
    let (_, (place, id, at)) = crate::query::series_admission::position(key).ok_or_else(cursor_error)?;
    if !selects(query, place, id) { return Err(cursor_error()); }
    Ok(Some(((place.to_vec(), id.to_vec()), at)))
}

impl<V: Values, C: Fn(&KeyId) -> bool> SeriesRead<'_, V, C> {
    fn overlays<'q>(&mut self, query: &'q Query, budget: &mut impl Admission) -> Result<Overlays<'q>> {
        let mut overlays = BTreeMap::<_, Reduction<&Sample>>::new();
        for edit in &query.staged.instant_series {
            self.retain_edit(query, edit, budget)?;
            if selects(query, &edit.place, &edit.series_id) {
                use rtdb_value::model::entry_bytes;
                // The query owns staged samples. Only the address, mask and survivor reference are copied.
                let held = entry_bytes::<Address, Reduction<&Sample>>() + edit.place.len() + edit.series_id.len()
                    + entry_bytes::<i64, i64>() + entry_bytes::<i64, &Sample>();
                budget.charge(held as u64)?;
                overlays.entry((edit.place.clone(), edit.series_id.clone())).or_default().push_borrowed(&edit.op);
            }
        }
        Ok(overlays)
    }

    fn retain_edit(
        &mut self, query: &Query, edit: &rtdb_series::instant::Edit, budget: &mut impl Admission,
    ) -> Result<()> {
        let same = edit.table == query.predicate.table;
        let place = same && query.predicate.admits_place(&edit.place);
        let sample = match &edit.op {
            rtdb_series::instant::Op::Put(sample) => Some(sample),
            rtdb_series::instant::Op::Point(_) | rtdb_series::instant::Op::Span { .. } => None,
        };
        let erased = sample.filter(|_| place).map(|row| row.is_erased(&self.closed));
        pages::keep_overlay(same, place, erased).map_err(overlay_error)?;
        sample.map_or(Ok(()), |row| self.erasure.add_unit_refs(&row.units, budget))
    }

    fn boundary(&mut self, key: &Address, at: i64, budget: &mut impl Admission) -> Result<()> {
        if !self.boundaries.contains_key(key) { budget.charge((160 + key.0.len() + key.1.len()) as u64)?; }
        self.boundaries.entry(key.clone()).or_default().push(at);
        Ok(())
    }

    async fn reduce<S: Seek>(
        mut self, query: &Query, plan: &rtdb_series::series_query::Reduction, ids: &std::collections::BTreeSet<Vec<u8>>,
        mut lower_bound: impl FnMut(&Address) -> Option<(Address, S)>, overlays: &Overlays<'_>, budget: &mut impl Admission,
    ) -> Result<Selection> {
        let support = query.check_series_reduction(plan)?;
        let key = reduction_address(query, ids)?;
        let mut source = exact_source(lower_bound(&key), &key);
        let empty = Reduction::default();
        let overlay = overlays.get(&key).unwrap_or(&empty);
        let mut grid = None;
        let fold = if self.purpose == Purpose::Replay { None } else { Some(plan.begin(&mut grid, support, budget)?) };
        let (prior, main) = fold_probes(plan, support);
        let mut walk = FoldWalk { plan, fold, stream: range::Stream::default() };
        self.fold_inputs(&mut walk, &mut source, overlay, &key, prior, main, budget).await?;
        self.finish_fold(walk, key, budget)
    }

    async fn fold_inputs<S: Seek>(
        &mut self, walk: &mut FoldWalk<'_>, source: &mut Option<S>, overlay: &Reduction<&Sample>,
        key: &Address, prior: Option<window::Probe>, main: window::Probe, budget: &mut impl Admission,
    ) -> Result<()> {
        let replay = self.purpose == Purpose::Replay;
        if let Some(index) = pages::cover_fold(replay, source.as_ref()).and_then(Seek::index) {
            walk.stream = self.fold_cover(index, overlay, key, prior, main, budget)?;
        } else {
            for probe in [prior, Some(main)].into_iter().flatten() {
                self.probe(source, overlay, key, probe, Visit::Fold(walk), budget).await?;
            }
        }
        Ok(())
    }

    fn finish_fold(self, walk: FoldWalk<'_>, key: Address, budget: &mut impl Admission) -> Result<Selection> {
        let groups = walk.fold.map(|fold| {
            fold.finish(budget).map(|groups| groups.into_iter().map(|g| Group { key: g.key, measures: g.measures }).collect())
        }).transpose()?;
        budget.release(self.scratch);
        let digest = (self.purpose != Purpose::Page).then(|| {
            let mut hash = Sha256::new_with_prefix(b"rtdb.instant.reduction/v1\0");
            walk.stream.commit(&mut hash, &key);
            hash.finalize().into()
        });
        Ok(Selection { rows: Vec::new(), groups, digest, erasure: self.erasure, boundaries: self.boundaries, more: false })
    }

    fn fold_cover(
        &mut self, index: &range::Index, overlay: &Reduction<&Sample>, key: &Address, prior: Option<window::Probe>,
        (from, last, _): window::Probe, budget: &mut impl Admission,
    ) -> Result<range::Stream> {
        let predecessor = prior.and_then(|(lo, hi, _)|
            index.predecessor(overlay, lo, hi, self.time, self.access, &self.closed));
        if let Some(at) = predecessor { self.boundary(key, at, budget)?; }
        index.cover(overlay, predecessor.unwrap_or(from), last, self.time, self.access,
            &self.closed, &mut self.erasure, budget)
    }

    async fn fold_sample(
        &mut self, walk: &mut FoldWalk<'_>, key: &Address, version: Version, sample: &Sample,
        reverse: bool, budget: &mut impl Admission,
    ) -> Result<Then> {
        let reference = self.values.reference(version, sample)?;
        if let Some(accumulator) = &mut walk.fold {
            accumulator.visit(reference.map_or(sample.value.len() as u64, |(_, len)| len))?;
        }
        self.erasure.add_unit_refs(&sample.units, budget)?;
        self.fold_evidence(walk, key, version, sample, reference, reverse, budget)?;
        walk.push(self.values, sample, reference, budget).await?;
        Ok(pages::fold_turn(reverse))
    }

    fn fold_evidence(
        &mut self, walk: &mut FoldWalk<'_>, key: &Address, version: Version, sample: &Sample,
        reference: Option<ValueRef>, reverse: bool, budget: &mut impl Admission,
    ) -> Result<()> {
        let (record, boundary) = pages::fold_evidence(self.purpose != Purpose::Page, reverse);
        if record { push_evidence(&mut walk.stream, reference, version, sample); }
        if boundary { self.boundary(key, sample.at_micros, budget)?; }
        Ok(())
    }

    async fn visit_sample(
        &mut self, visit: &mut Visit<'_, '_>, key: &Address, version: Version, sample: &Sample,
        reverse: bool, budget: &mut impl Admission,
    ) -> Result<Then> {
        match visit {
            Visit::Fold(walk) => self.fold_sample(walk, key, version, sample, reverse, budget).await,
            Visit::Page(page, stream) => self.page_sample(page, stream, key, version, sample, budget).await,
        }
    }

    async fn probe<S: Seek>(
        &mut self, source: &mut Option<S>, overlay: &Reduction<&Sample>, key: &Address,
        (mut lo, mut hi, reverse): window::Probe, mut visit: Visit<'_, '_>, budget: &mut impl Admission,
    ) -> Result<bool> {
        while lo <= hi {
            let Some((at, then)) = self.next_sample(source, overlay, key, (lo, hi, reverse), &mut visit, budget).await? else { break };
            if let Some(done) = pages::probe_stop(then).map_err(|()| cursor_error())? { return Ok(done); }
            let Some(rest) = step::rest(lo, hi, at, reverse) else { break };
            (lo, hi) = rest;
        }
        Ok(false)
    }

    async fn next_sample<S: Seek>(
        &mut self, source: &mut Option<S>, overlay: &Reduction<&Sample>, key: &Address,
        (lo, hi, reverse): window::Probe, visit: &mut Visit<'_, '_>, budget: &mut impl Admission,
    ) -> Result<Option<(i64, Then)>> {
        let Some((version, sample)) = candidate(source.as_mut(), overlay, lo, hi, reverse, &mut self.scratch, budget)?
            else { return Ok(None); };
        let then = if visible(sample, self.time, self.access, &self.closed) {
            self.visit_sample(visit, key, version, sample, reverse, budget).await?
        } else { Then::NextStart };
        Ok(Some((sample.at_micros, then)))
    }

    async fn scan_page<S: Seek>(
        mut self, keys: SeriesKeys<'_>, mut lower_bound: impl FnMut(&Address) -> Option<(Address, S)>,
        overlays: &Overlays<'_>, mut page: PageWalk, budget: &mut impl Admission,
    ) -> Result<Selection> {
        let first = keys.first_id()?;
        let mut lower = keys.start(first, &page.cursor, self.purpose);
        while let Some((key, mut source)) = keys.next_selected(&mut lower_bound, overlays, &lower, first) {
            lower = (key.0.clone(), after_row(&key.1));
            let empty = Reduction::default();
            let overlay = overlays.get(&key).unwrap_or(&empty);
            if self.address(&mut page, &key, &mut source, overlay, keys.query.predicate.valid, budget).await? { break; }
        }
        self.finish_page(page, budget)
    }

    fn finish_page(self, page: PageWalk, budget: &mut impl Admission) -> Result<Selection> {
        budget.release(self.scratch);
        let more = pages::finish_page(page.turn).ok_or_else(cursor_error)?;
        Ok(Selection {
            rows: page.rows, groups: None, digest: page.digest.map(|hash| hash.finalize().into()),
            erasure: self.erasure, boundaries: self.boundaries, more,
        })
    }

    // A cover can finish the evidence even when the page still needs samples for delivery.
    fn range_evidence<S: Seek>(
        &mut self, page: &mut PageWalk, key: &Address, source: Option<&S>, overlay: &Reduction<&Sample>,
        lo: i64, hi: i64, budget: &mut impl Admission,
    ) -> Result<std::ops::ControlFlow<(), Option<range::Stream>>> {
        use std::ops::ControlFlow::{Break, Continue};
        if let Some(hash) = pages::record_range(page.reading.point, page.digest.as_mut()) {
            let Some(index) = source.and_then(Seek::index) else {
                return Ok(Continue(Some(range::Stream::ordered(page.descending))));
            };
            let cover = index.cover(overlay, lo, hi, self.time, self.access,
                &self.closed, &mut self.erasure, budget)?;
            cover.commit(hash, key);
            if series_w50_step::covered(page.reading.replay, page.turn.more) { return Ok(Break(())); }
        }
        Ok(Continue(None))
    }

    async fn address<S: Seek>(
        &mut self, page: &mut PageWalk, key: &Address, source: &mut Option<S>, overlay: &Reduction<&Sample>,
        valid: ValidSelect, budget: &mut impl Admission,
    ) -> Result<bool> {
        let (first, second) = window::probes(valid);
        for probe in [first, second].into_iter().flatten() {
            if self.page_probe(page, key, source, overlay, probe, budget).await? { return Ok(true); }
        }
        Ok(false)
    }

    async fn page_probe<S: Seek>(
        &mut self, page: &mut PageWalk, key: &Address, source: &mut Option<S>, overlay: &Reduction<&Sample>,
        bounds: window::Probe, budget: &mut impl Admission,
    ) -> Result<bool> {
        let std::ops::ControlFlow::Continue(mut stream) =
            self.range_evidence(page, key, source.as_ref(), overlay, bounds.0, bounds.1, budget)? else { return Ok(false); };
        let Some(probe) = page.resume(key, bounds, stream.is_some()) else { return Ok(false); };
        if self.probe(source, overlay, key, probe, Visit::Page(page, &mut stream), budget).await? { return Ok(true); }
        if let (Some(stream), Some(hash)) = (stream, &mut page.digest) { stream.commit(hash, key); }
        Ok(false)
    }

    async fn page_sample(
        &mut self, page: &mut PageWalk, stream: &mut Option<range::Stream>, key: &Address,
        version: Version, sample: &Sample, budget: &mut impl Admission,
    ) -> Result<Then> {
        let at = sample.at_micros;
        let stood = page.stood(key, at);
        let (next, deliver, then) = pages::met(page.reading, page.turn, stood, stream.is_some());
        page.turn = next;
        if !pages::retain_sample(then, page.reading.point) { return Ok(then); }
        self.page_evidence(page.reading, stream, key, version, sample, budget)?;
        if series_w50_step::materialize(deliver, page.reading.point, page.reading.recorded) {
            self.row(page, key, version, sample, deliver, budget).await?;
        }
        Ok(then)
    }

    fn page_evidence(
        &mut self, reading: Reading, stream: &mut Option<range::Stream>, key: &Address,
        version: Version, sample: &Sample, budget: &mut impl Admission,
    ) -> Result<()> {
        if pages::point_boundary(reading) { self.boundary(key, sample.at_micros, budget)?; }
        if let Some(stream) = stream {
            push_evidence(stream, self.values.reference(version, sample)?, version, sample);
            self.erasure.add_unit_refs(&sample.units, budget)?;
        }
        Ok(())
    }

    async fn row(
        &mut self, page: &mut PageWalk, (place, id): &Address, version: Version, sample: &Sample,
        deliver: bool, budget: &mut impl Admission,
    ) -> Result<()> {
        let bytes = (512 + place.len() + id.len() + sample.label.len() + sample.value.len()
            + sample.units.iter().map(|unit| unit.len() + 64).sum::<usize>()) as u64;
        budget.charge(bytes)?;
        let reference = self.values.reference(version, sample)?;
        let mut row = sample.clone().into_row(place.clone(), id.clone());
        self.erasure.add_units(&row, budget)?;
        if let Some(hash) = page.digest.as_mut().filter(|_| page.reading.point) {
            hash_point(hash, version, sample, reference, &mut row, bytes, budget)?;
        }
        self.deliver_row(page, version, row, reference, bytes, deliver, budget).await
    }

    async fn deliver_row(
        &mut self, page: &mut PageWalk, version: Version, mut row: rtdb_schema::model::Row, reference: Option<ValueRef>,
        bytes: u64, deliver: bool, budget: &mut impl Admission,
    ) -> Result<()> {
        if deliver {
            if let Some((id, len)) = reference {
                load_value(self.values, &mut row, id, len, budget).await?;
            }
            let origin = series_w40_step::committed_at(version.0)
                .map_or(AdapterOrigin::Staged, |position| AdapterOrigin::Committed { database: None, position });
            page.rows.push((row, origin));
        } else {
            drop(row);
            budget.release(bytes);
        }
        Ok(())
    }
}

fn overlay_error(fault: pages::OverlayFault) -> rtdb_value::error::Anomaly {
    match fault {
        pages::OverlayFault::Address => invalid_predicate("Series edits must belong to the selected table and places"),
        pages::OverlayFault::Closed => invalid_predicate("A staged series unit is closed"),
    }
}

fn exact_source<S>(next: Option<(Address, S)>, key: &Address) -> Option<S> {
    next.filter(|(address, _)| address == key).map(|(_, source)| source)
}

fn reduction_address(query: &Query, ids: &std::collections::BTreeSet<Vec<u8>>) -> Result<Address> {
    let place = query.predicate.partition_in.first().ok_or_else(cursor_error)?;
    let id = ids.first().ok_or_else(cursor_error)?;
    Ok((place.clone(), id.clone()))
}

fn fold_probes(plan: &rtdb_series::series_query::Reduction, (from, to): (i64, i64)) -> (Option<window::Probe>, window::Probe) {
    // Only the nearest visible frame before the support can cross its left edge.
    let prior_lo = plan.prior_lo(from);
    let prior = series_w40_step::prior_end(plan.input == rtdb_series::series_query::Input::Frames, prior_lo, from)
        .map(|hi| (prior_lo, hi, true));
    (prior, series_w50_step::support_probe(from, to))
}

fn hash_point(
    hash: &mut Sha256, version: Version, sample: &Sample, reference: Option<ValueRef>, row: &mut rtdb_schema::model::Row,
    bytes: u64, budget: &mut impl Admission,
) -> Result<()> {
    budget.charge(bytes)?;
    let id = reference.map_or_else(|| <[u8; 32]>::from(Sha256::digest(&sample.value)), |(id, _)| id);
    let original = row.columns.insert("value".into(), Value::Binary(id.to_vec()));
    bincode::serialize_into(hash, &(version.0, &*row)).map_err(|_| invalid_predicate("Invalid series row"))?;
    if let Some(original) = original { row.columns.insert("value".into(), original); }
    budget.release(bytes);
    Ok(())
}

async fn load_value(
    values: &impl Values, row: &mut rtdb_schema::model::Row, id: [u8; 32], len: u64, budget: &mut impl Admission,
) -> Result<()> {
    let extra = values.load_scratch(len);
    budget.charge(len.saturating_mul(2).saturating_add(extra))?;
    let payload = values.load(id, len).await?;
    budget.release(extra);
    row.columns.insert("value".into(), Value::Binary(payload.to_vec()));
    drop(payload);
    budget.release(len);
    Ok(())
}

impl FoldWalk<'_> {
    async fn push(
        &mut self, values: &impl Values, sample: &Sample, reference: Option<ValueRef>, budget: &mut impl Admission,
    ) -> Result<()> {
        let at = sample.at_micros;
        if let Some(accumulator) = &mut self.fold {
            if let Some((id, len)) = reference {
                let mut input = Pending::new(budget);
                let prefix = values.load_prefix(id, len, &mut input, |first| self.plan.input.prefix_len(first, len)).await?;
                accumulator.push(at, &prefix, &mut *input.parent)?;
            } else {
                accumulator.push(at, &sample.value, budget)?;
            }
        }
        Ok(())
    }
}

impl PageWalk {
    fn begin(
        query: &Query, purpose: Purpose, cursor: Option<Cursor>, limit: u32, direction: &crate::query::SeriesDirection,
    ) -> Self {
        let point = matches!(query.predicate.valid, ValidSelect::At(_) | ValidSelect::Present(_));
        let domain = if point { b"rtdb.instant.selection/v1\0" } else { b"rtdb.instant.selection/v2\0" };
        let digest = (purpose != Purpose::Page).then(|| Sha256::new_with_prefix(domain));
        let reading = Reading { recorded: purpose != Purpose::Page, replay: purpose == Purpose::Replay, point, room: effective_limit(limit) };
        let turn = pages::begun(cursor.is_some());
        let descending = pages::reverse_page(point, matches!(direction, crate::query::SeriesDirection::Descending));
        Self { reading, turn, descending, cursor, digest, rows: Vec::new() }
    }

    fn stood(&self, key: &Address, at: i64) -> Ordering {
        match &self.cursor {
            Some((address, instant)) if !self.turn.found =>
                pages::beside(named(key), named(address)).then(if self.descending { instant.cmp(&at) } else { at.cmp(instant) }),
            _ => Ordering::Equal,
        }
    }

    // A streaming witness must include even the starts before the cursor.
    fn resume(&self, key: &Address, (mut lo, mut hi, reverse): window::Probe, streaming: bool) -> Option<window::Probe> {
        if series_w50_step::seek_cursor(self.reading.point, streaming) && let Some((address, at)) = &self.cursor {
            let stood = pages::beside(named(key), named(address));
            if self.descending {
                hi = !pages::from_cursor(stood, !*at, !hi)?;
            } else {
                lo = pages::from_cursor(stood, *at, lo)?;
            }
        }
        Some((lo, hi, reverse || self.descending))
    }
}

struct SeriesKeys<'a> {
    query: &'a Query,
    ids: &'a std::collections::BTreeSet<Vec<u8>>,
    prefix: Option<&'a Vec<u8>>,
}

impl SeriesKeys<'_> {
    fn first_id(&self) -> Result<&Vec<u8>> {
        self.prefix.or_else(|| self.ids.first()).ok_or_else(cursor_error)
    }

    fn start(&self, first: &[u8], cursor: &Option<Cursor>, purpose: Purpose) -> Address {
        if purpose == Purpose::Page && let Some((key, _)) = cursor { return key.clone(); }
        let places = self.query.predicate.closed_partitions();
        (places.and_then(|p| p.first()).cloned().unwrap_or_default(), first.to_vec())
    }

    fn pick<S>(&self, native: Option<(Address, S)>, overlays: &Overlays<'_>, lower: &Address) -> Option<(Address, Option<S>)> {
        let staged = overlays.range(lower.clone()..).next().map(|(key, _)| key);
        match (pages::picked(native.as_ref().map(|(key, _)| named(key)), staged.map(named)), native, staged) {
            (Pick::Stored, Some((key, source)), _) => Some((key, Some(source))),
            (Pick::Staged, _, Some(key)) => Some((key.clone(), None)),
            _ => None,
        }
    }

    fn next_selected<S>(
        &self, lower_bound: &mut impl FnMut(&Address) -> Option<(Address, S)>, overlays: &Overlays<'_>,
        lower: &Address, first: &[u8],
    ) -> Option<(Address, Option<S>)> {
        let mut candidate = self.pick(lower_bound(lower), overlays, lower);
        while let Some((key, source)) = candidate {
            if selects(self.query, &key.0, &key.1) { return Some((key, source)); }
            let next = self.skip(&key, first)?;
            drop(source);
            candidate = self.pick(lower_bound(&next), overlays, &next);
        }
        None
    }

    fn skip(&self, (place, id): &Address, first: &[u8]) -> Option<Address> {
        if self.query.predicate.admits_place(place)
            && let Some(next) = self.prefix.filter(|prefix| pages::waits(id, prefix)).or_else(|| self.ids.range(id.clone()..).next())
        {
            return Some((place.clone(), next.clone()));
        }
        self.next_place(place, first)
    }

    fn next_place(&self, place: &[u8], first: &[u8]) -> Option<Address> {
        let mut next = after_row(place);
        if let Some(places) = self.query.predicate.closed_partitions() {
            next = places.range(next..).next()?.clone();
        }
        Some((next, first.to_vec()))
    }
}

/// The reduction and the window of a read that folds frames.
fn framed(query: &Query) -> Option<(&rtdb_series::series_query::Reduction, rtdb_schema::model::ValidTime)> {
    match (&query.shape, query.predicate.valid) {
        (Shape::InstantSeries { reduction: Some(plan), .. }, ValidSelect::Overlaps(window)) if plan.input == rtdb_series::series_query::Input::Frames =>
            Some((plan, window)),
        _ => None,
    }
}

/// Whether an edit of `extent` reaches the answer over a series that met samples at `times`.
/// The dependency is contiguous before subtracting staged masks.
fn depends(valid: ValidSelect, times: Option<&Vec<i64>>, extent: (i64, i64)) -> bool {
    let (back, ahead) = match valid {
        ValidSelect::All | ValidSelect::Overlaps(_) => (None, None),
        ValidSelect::At(t) | ValidSelect::Present(t) => times.map_or((None, None), |times| window::around(times, t)),
    };
    window::dependency(valid, back, ahead).is_some_and(|depends| window::touches(depends, extent))
}

fn cursor_context(binding: &impl serde::Serialize, after: Option<&Keyset>) -> Result<Vec<u8>> {
    let mut writer = rtdb_storage_encoding::digest::Sha256Writer::new(Sha256::new());
    bincode::serialize_into(&mut writer, binding).map_err(|_| cursor_error())?;
    let context = writer.finalize().to_vec();
    let matches = after.map(|key| key.0.first() == Some(&Value::Binary(context.clone())));
    series_step::cursor_matches(matches).then_some(context).ok_or_else(cursor_error)
}

impl Selection {
    pub fn holds_at(&self, valid: ValidSelect, commit: Timestamp) -> bool {
        let ValidSelect::Present(t) = valid else { return true; };
        let before = valid.before_present(commit.0);
        series_step::holds(before, !before && self.boundaries.values().all(|times| {
            window::holds_until(t, window::around(times, t).1, commit.0)
        }))
    }

    /// On disagreement retain the first candidate for the refusal diagnostic.
    /// After equality, spans cannot add a transient winner and removing a
    /// committed winner cannot restore its version. Points may be purged puts.
    pub fn intersects(&self, query: &Query, edit: &rtdb_series::instant::Edit, agrees: bool) -> bool {
        use rtdb_series::instant::Op;
        let address = series_step::edit_address(edit.table == query.predicate.table, selects(query, &edit.place, &edit.series_id));
        let span = matches!(&edit.op, Op::Span { .. });
        let Some((first, last)) = series_step::affected_extent(address, span, agrees, edit.op.extent()) else { return false; };
        let relevant = self.touches(query, edit, (first, last));
        let masked = series_step::needs_mask(relevant, first, last)
            && rtdb_series::instant::Edit::deciding(&query.staged.instant_series, &edit.table, &edit.place, &edit.series_id, first).is_some();
        series_step::disturbs(relevant, first, last, masked)
    }

    fn touches(&self, query: &Query, edit: &rtdb_series::instant::Edit, extent: (i64, i64)) -> bool {
        let times = self.boundaries.get(&(edit.place.clone(), edit.series_id.clone()));
        let Some((plan, window)) = framed(query) else { return depends(query.predicate.valid, times, extent) };
        let first = times.and_then(|times| times.first()).copied().unwrap_or_else(|| plan.prior_lo(window.from));
        series_w40_step::meets_window(first, window.to, extent)
    }

    pub fn page(self, query: &Query, cut: &SectionPageCut) -> Result<(Answer<AdapterRow>, AnswerErasure)> {
        let Shape::InstantSeries { ids, prefix, after, direction, .. } = &query.shape else { return Err(crate::query::other_shape()) };
        if let Some(groups) = self.groups { return Ok((Answer::Groups(groups), self.erasure)); }
        let binding = ("rtdb.instant.cursor/v3", direction, &query.predicate, ids, prefix, &query.staged, cut.cut.basis.database_id(),
            cut.cut.basis.position(), cut.cut.system_time.0, cut.scope, cut.erasures, cut.incarnation);
        let context = cursor_context(&binding, after.as_ref())?;
        let resume = series_step::resume_row(self.rows.last(), self.more).map(|(row, _)| Keyset(vec![
            Value::Binary(context), Value::Binary(row.key.prefix.clone()), Value::Binary(row.key.suffix.clone()), Value::Timestamp(row.valid.from),
        ]));
        Ok((Answer::Rows { rows: self.rows, resume }, self.erasure))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::Predicate;
    use rtdb_budget::workspace::Workspace;
    use rtdb_schema::model::{TableName, ValidTime};
    use rtdb_series::{instant::{Edit, Op}, series_query::{Input, Operator, Reduction as Plan, encode_fields_with_attachment, encode_frame},
        series_buckets::SeriesMeasure, series_frames::Spacing, series_resample::Method};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_value::error::LimitKind;

    #[test]
    fn a_resident_scan_releases_its_borrow_after_one_poll_even_if_the_next_would_succeed() {
        use std::task::Poll;

        assert_eq!(resident(std::future::ready(Ok(7))).unwrap(), 7);
        let polls = std::cell::RefCell::new(0);
        let mut held = polls.borrow_mut();
        let scan = std::future::poll_fn(move |cx| {
            *held += 1;
            if *held == 1 {
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(Ok(7))
            }
        });
        let error = resident(scan).unwrap_err();
        assert_eq!(*polls.try_borrow().expect("the pending scan must be dropped before returning"), 1);
        assert_eq!(error.code, rtdb_schema::errors::INVALID_PREDICATE);
    }

    fn sample(at: i64) -> Sample {
        Sample { at_micros: at, value: vec![1], label: vec![1], units: Default::default(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None }
    }

    fn query(valid: ValidSelect) -> Query {
        Query {
            predicate: Predicate { table: TableName::new("app", "ticks").unwrap(), partition_in: [vec![1], vec![2]].into(),
                partition_prefixes: Default::default(), valid, filter: None },
            shape: Shape::InstantSeries { reduction: None, direction: crate::query::SeriesDirection::Ascending, ids: Default::default(), prefix: Some(vec![3]), limit: 1, after: None },
            staged: Default::default(), section_after: None,
        }
    }

    type Series = BTreeMap<Address, Timeline>;

    fn select_fixture(query: &Query, series: Series, time: Timestamp, access: RowAccess, label: Option<&str>,
        closed: impl Fn(&KeyId) -> bool, budget: &mut impl Admission) -> Result<Selection> {
        select(query, |lower| series.range(lower.clone()..).next().map(|(key, live)| (key.clone(), live)),
            time, access, label, closed, budget, Purpose::Record)
    }

    fn select_at(query: &Query, times: &[i64]) -> Selection {
        let live = times.iter().map(|&at| (at, (Version(1), sample(at)))).collect();
        select_fixture(query, Series::from([((vec![1], vec![3]), live)]), Timestamp(0),
            RowAccess::All, None, |_| false, &mut Workspace::default()).unwrap()
    }

    fn count_plan(input: Input) -> Plan {
        Plan {
            input, operator: Operator::Buckets { edges: vec![10, 20], span: 1, measures: vec![SeriesMeasure::Count] },
            max_frame_span: None, max_records: None, max_samples: None, max_bytes: None,
        }
    }

    fn reduction_query(plan: Plan) -> Query {
        let (from, to) = plan.support().unwrap();
        let mut q = query(ValidSelect::Overlaps(ValidTime { from, to: Some(to) }));
        q.predicate.partition_in = [vec![1]].into();
        q.shape = Shape::InstantSeries {
            reduction: Some(plan), direction: crate::query::SeriesDirection::Ascending,
            ids: [vec![3]].into(), prefix: None, limit: 0, after: None,
        };
        q
    }

    #[test]
    fn empty_lookback_excludes_older_values_and_limits_conflicts_even_on_indexed_replay() {
        let live = Timeline::from([
            (6, (Version(1), sample(6))),
            (9, (Version(1), Sample { expires_micros: Some(0), ..sample(9) })),
        ]);
        let indexed = IndexedTimeline::from_timeline(live.clone());
        let mut plan = count_plan(Input::Frames);
        assert_eq!(plan.prior_lo(10), i64::MIN);
        for span in [0, 3] {
            plan.max_frame_span = Some(span);
            assert_eq!(plan.prior_lo(i64::MIN), i64::MIN);
            let mut q = reduction_query(plan.clone());
            let edit = |at| Edit { table: TableName::new("app", "ticks").unwrap(), place: vec![1],
                series_id: vec![3], op: Op::Put(sample(at)), key_payload: vec![1], label: vec![1] };
            q.staged.instant_series.push(edit(5));
            let recorded = select(&q, |key| Some((key.clone(), &live)), Timestamp(0),
                RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Record).unwrap();
            assert!(recorded.groups.as_ref().unwrap().is_empty());
            assert!(recorded.boundaries.is_empty());
            let replay = select(&q, |key| Some((key.clone(), &live)), Timestamp(0),
                RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Replay).unwrap();
            let covered = select(&q, |key| Some((key.clone(), &indexed)), Timestamp(0),
                RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Replay).unwrap();
            assert_eq!(covered, replay);
            assert_eq!(recorded.digest, covered.digest);
            assert_eq!(recorded.boundaries, covered.boundaries);
            for selection in [&recorded, &covered] {
                assert!(!selection.intersects(&q, &edit(9 - span), true));
                assert!(selection.intersects(&q, &edit(10 - span), true));
                assert!(selection.intersects(&q, &edit(19), true));
                assert!(!selection.intersects(&q, &edit(20), true));
            }
        }
    }

    #[test]
    fn frame_limits_include_the_predecessor_and_samples_clipped_by_the_window_and_next_start() {
        let frame = |at, n| {
            let value = encode_frame(at, n, Spacing::Step(1), BTreeMap::new()).unwrap();
            (at, (Version(1), Sample { value, ..sample(at) }))
        };
        let live = Timeline::from([frame(8, 5), frame(11, 1)]);
        let read = |plan, memory: &mut Workspace| {
            select(&reduction_query(plan), |key| Some((key.clone(), &live)), Timestamp(0),
                RowAccess::All, None, |_| false, memory, Purpose::Record)
        };
        let mut plan = count_plan(Input::Frames);
        plan.max_frame_span = Some(2);
        plan.max_records = Some(2);
        plan.max_samples = Some(6);
        let mut memory = Workspace::default();
        let result = read(plan.clone(), &mut memory).unwrap();
        assert_eq!(result.groups.unwrap()[0].measures, [Value::Int64(2)]);
        let held = memory.charged();
        plan.max_samples = Some(5);
        let error = read(plan.clone(), &mut memory).unwrap_err();
        assert_eq!(error.limit(), Some(LimitKind::RowCount));
        assert_eq!(error.context["limit"].as_u64(), Some(5));
        assert_eq!(memory.charged(), held);
        plan.max_samples = None;
        plan.max_records = Some(1);
        let error = read(plan, &mut memory).unwrap_err();
        assert_eq!(error.limit(), Some(LimitKind::RowCount));
        assert_eq!(error.context["limit"].as_u64(), Some(1));
        assert_eq!(memory.charged(), held);
    }

    #[test]
    fn fields_count_only_visible_records_and_charge_the_complete_stored_value_to_work() {
        let value = encode_fields_with_attachment(&BTreeMap::new(), &[0xff; 65536]).unwrap();
        let total = 2 * value.len() as u64;
        let live = Timeline::from([
            (10, (Version(1), Sample { value: value.clone(), ..sample(10) })),
            (11, (Version(1), Sample { expires_micros: Some(0), ..sample(11) })),
            (12, (Version(1), Sample { value, ..sample(12) })),
        ]);
        let read = |plan| {
            select(&reduction_query(plan), |key| Some((key.clone(), &live)), Timestamp(0),
                RowAccess::All, None, |_| false, &mut Workspace::new(32 << 10), Purpose::Page)
        };
        let mut plan = count_plan(Input::Fields);
        plan.max_records = Some(2);
        plan.max_samples = Some(2);
        plan.max_bytes = Some(total);
        assert_eq!(read(plan.clone()).unwrap().groups.unwrap()[0].measures, [Value::Int64(2)]);
        plan.max_bytes = Some(total - 1);
        let error = read(plan.clone()).unwrap_err();
        assert_eq!(error.limit(), Some(LimitKind::SeriesBytes));
        assert_eq!(error.context["limit"].as_u64(), Some(total - 1));
        plan.max_bytes = None;
        plan.max_samples = Some(1);
        assert_eq!(read(plan).unwrap_err().limit(), Some(LimitKind::RowCount));
    }

    #[test]
    fn a_staged_winner_borrows_its_attachment_and_still_spends_the_full_byte_limit() {
        let value = encode_fields_with_attachment(&BTreeMap::new(), &[7; 65536]).unwrap();
        let length = value.len() as u64;
        let mut plan = count_plan(Input::Fields);
        plan.max_bytes = Some(length);
        let mut q = reduction_query(plan);
        q.staged.instant_series.push(Edit {
            table: q.predicate.table.clone(), place: vec![1], series_id: vec![3],
            op: Op::Put(Sample { value, ..sample(10) }), key_payload: vec![], label: vec![1],
        });
        let live = IndexedTimeline::from_timeline(Timeline::from([(10, (Version(1), sample(10)))]));
        let read = |q: &Query, purpose| select(q, |key| Some((key.clone(), &live)), Timestamp(0),
            RowAccess::All, None, |_| false, &mut Workspace::new(32 << 10), purpose);
        let recorded = read(&q, Purpose::Record).unwrap();
        assert_eq!(recorded.groups.unwrap()[0].measures, [Value::Int64(1)]);
        assert_eq!(recorded.digest, read(&q, Purpose::Replay).unwrap().digest);
        let Shape::InstantSeries { reduction: Some(plan), .. } = &mut q.shape else { panic!() };
        plan.max_bytes = Some(length - 1);
        assert_eq!(read(&q, Purpose::Page).unwrap_err().limit(), Some(LimitKind::SeriesBytes));
    }

    #[test]
    fn referenced_value_length_refuses_before_loading_or_reserving_scratch() {
        struct TooLarge;
        impl Values for TooLarge {
            fn reference(&self, _: Version, _: &Sample) -> Result<Option<([u8; 32], u64)>> {
                Ok(Some(([7; 32], 1024)))
            }
            fn load_scratch(&self, _: u64) -> u64 { panic!("oversized value") }
            async fn load(&self, _: [u8; 32], _: u64) -> Result<bytes::Bytes> { panic!("oversized value") }
            async fn load_prefix(
                &self, _: [u8; 32], _: u64, _: &mut impl Admission, _: impl FnOnce(&[u8]) -> Result<usize> + Send,
            ) -> Result<bytes::Bytes> { panic!("oversized value") }
        }
        let live = Timeline::from([(10, (Version(1), sample(10)))]);
        let mut plan = count_plan(Input::Fields);
        plan.max_bytes = Some(1023);
        let mut memory = Workspace::default();
        let error = resident(select_with(&TooLarge, &reduction_query(plan), |key| Some((key.clone(), &live)),
            Timestamp(0), RowAccess::All, None, |_| false, &mut memory, Purpose::Record)).unwrap_err();
        assert_eq!(error.limit(), Some(LimitKind::SeriesBytes));
        assert_eq!(memory.charged(), 0);
    }

    #[test]
    fn folds_visible_frames_across_the_left_edge_and_replays_the_same_origin() {
        let frame = |at, values: Vec<f64>, expires| {
            let value = encode_frame(at, values.len(), Spacing::Step(1), [("x".into(), values)].into()).unwrap();
            (at, (Version(1), Sample { value, expires_micros: expires, ..sample(at) }))
        };
        let live = Timeline::from([
            frame(-3, vec![1., 2., 3., 4.], None), frame(-1, vec![90.], Some(10)), frame(0, vec![7., 8.], None),
        ]);
        let mut q = query(ValidSelect::Overlaps(ValidTime { from: -2, to: Some(2) }));
        q.predicate.partition_in = [vec![1]].into();
        q.predicate = q.predicate.and(crate::filter::Filter::live_at(10));
        let shape = |operator| Shape::InstantSeries {
            reduction: Some(Plan {
                input: Input::Frames, operator, max_frame_span: Some(1),
                max_records: Some(2), max_samples: Some(6), max_bytes: None,
            }),
            direction: crate::query::SeriesDirection::Ascending,
            ids: [vec![3]].into(), prefix: None, limit: 0, after: None,
        };
        let read = |q: &Query, purpose| {
            let key = (vec![1], vec![3]);
            select(q, |lower| (lower <= &key).then(|| (key.clone(), &live)), Timestamp(0),
                RowAccess::All, None, |_| false, &mut Workspace::default(), purpose).unwrap()
        };
        q.shape = shape(Operator::Buckets { edges: vec![-2, 0, 2], span: 1, measures: vec![SeriesMeasure::Sum("x".into())] });
        let result = read(&q, Purpose::Record);
        assert_eq!(result.digest, read(&q, Purpose::Replay).digest);
        let indexed = IndexedTimeline::from_timeline(live.clone());
        struct EvidenceOnly<'a>(&'a range::Index);
        impl Seek for EvidenceOnly<'_> {
            fn index(&self) -> Option<&range::Index> { Some(self.0) }
            fn seek<'a>(&'a mut self, _: &'a Reduction<&Sample>, _: i64, _: i64, _: bool, _: &mut u64,
                _: &mut impl Admission) -> Result<Option<(Version, &'a Sample)>> { panic!("decoded during replay") }
        }
        let replay = select(&q, |key| Some((key.clone(), EvidenceOnly(&indexed.index))), Timestamp(0),
            RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Replay).unwrap();
        assert_eq!(replay.digest, result.digest);
        assert_eq!(replay.erasure, result.erasure);
        assert_eq!(replay.boundaries, result.boundaries);
        let groups = result.groups.unwrap();
        assert_eq!(groups[0].measures, [Value::Float64(rtdb_schema::model::F64(5.))]);
        assert_eq!(groups[1].measures, [Value::Float64(rtdb_schema::model::F64(15.))]);
        q.shape = shape(Operator::Resample { instants: vec![-2, 1], field: "x".into(), method: Method::Previous, max_gap: 1 });
        let groups = read(&q, Purpose::Page).groups.unwrap();
        assert_eq!(groups[0].measures[0], Value::Float64(rtdb_schema::model::F64(2.)));
        assert_eq!(groups[1].measures[0], Value::Float64(rtdb_schema::model::F64(8.)));
    }

    #[test]
    fn descending_resumes_before_negative_instants_and_preserves_full_evidence() {
        let times = [i64::MIN, -9, -1, 0, 7, i64::MAX];
        let mut q = query(ValidSelect::Overlaps(ValidTime { from: i64::MIN, to: Some(0) }));
        let digest = select_at(&q, &times).digest;
        let cut = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 7), system_time: Timestamp(0) },
            scope: [0; 32], erasures: [0; 32], incarnation: 1 };
        let Shape::InstantSeries { direction, .. } = &mut q.shape else { panic!() };
        *direction = crate::query::SeriesDirection::Descending;
        for expected in [-1, -9, i64::MIN] {
            let selected = select_at(&q, &times);
            assert_eq!(selected.digest, digest);
            let (Answer::Rows { rows, resume }, _) = selected.page(&q, &cut).unwrap() else { panic!() };
            assert_eq!(rows[0].0.valid.from, expected);
            assert_eq!(resume.is_some(), expected != i64::MIN);
            let Shape::InstantSeries { after, .. } = &mut q.shape else { panic!() };
            *after = resume;
        }
    }

    #[test]
    fn horizon_and_negative_space_are_witnessed_before_paging() {
        let mut query = query(ValidSelect::Present(10));
        let cut = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 7), system_time: Timestamp(0) },
            scope: [0; 32], erasures: [0; 32], incarnation: 1 };
        let observed = select_at(&query, &[5, 20]);
        assert!(!observed.holds_at(query.predicate.valid, Timestamp(9)));
        assert!(observed.holds_at(query.predicate.valid, Timestamp(19)));
        assert!(!observed.holds_at(query.predicate.valid, Timestamp(20)));
        assert_ne!(observed.digest, select_at(&query, &[5, 15, 20]).digest);
        assert_ne!(observed.digest, select_at(&query, &[5]).digest);
        assert_ne!(observed.digest, select_at(&query, &[20]).digest);
        assert_ne!(select_at(&query, &[]).digest, select_at(&query, &[20]).digest);
        assert_eq!(observed.digest, select_at(&query, &[4, 5, 20, 21]).digest);
        let (Answer::Rows { rows, resume: Some(key) }, _) = observed.page(&query, &cut).unwrap() else { panic!() };
        assert_eq!(rows[0].0.valid.from, 5);
        let Shape::InstantSeries { after, .. } = &mut query.shape else { panic!() };
        *after = Some(key);
        let (Answer::Rows { rows, resume: None }, _) = select_at(&query, &[5, 20]).page(&query, &cut).unwrap() else { panic!() };
        assert_eq!(rows[0].0.valid.from, 20);
        let later = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 8), system_time: Timestamp(0) }, ..cut };
        assert!(select_at(&query, &[5, 20]).page(&query, &later).is_err());
    }

    /// Sample 9 expires at 20 and sample 5 at 30. A read at cut time 10 for a reader at 20 is the read at 20, and stays it
    /// until a commit at 30.
    #[test]
    fn a_read_for_a_later_instant_holds_no_sample_expired_there() {
        let live: Timeline = [(5, 30), (9, 20)].into_iter()
            .map(|(at, end)| (at, (Version(1), Sample { expires_micros: Some(end), ..sample(at) }))).collect();
        let mut index = Reduction::default();
        for (_, row) in live.values() { index.push(&Op::Put(row.clone())); }
        let mut indexed = IndexedTimeline::default();
        indexed.apply(Version(1), &index);
        let key = (vec![1], vec![3]);
        for valid in [ValidSelect::At(10), ValidSelect::Present(10), ValidSelect::All, ValidSelect::Overlaps(ValidTime { from: 0, to: Some(10) })] {
            let plain = query(valid);
            let mut later = plain.clone();
            later.predicate = later.predicate.and(crate::filter::Filter::live_at(20));
            let read = |query: &Query, time| {
                let scan = select(query, |lower| (lower <= &key).then(|| (key.clone(), &live)), Timestamp(time),
                    RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Record).unwrap();
                let cover = select(query, |lower| (lower <= &key).then(|| (key.clone(), &indexed)), Timestamp(time),
                    RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Replay).unwrap();
                assert_eq!(scan.digest, cover.digest);
                scan
            };
            let held = read(&later, 10);
            assert_eq!(held.rows.iter().map(|(row, _)| row.valid.from).collect::<Vec<_>>(), [5]);
            assert_eq!(held, read(&plain, 20));
            assert_ne!(held.digest, read(&plain, 10).digest);
            assert_eq!(held.digest, read(&later, 29).digest);
            assert_ne!(held.digest, read(&later, 30).digest);
        }
    }

    #[test]
    fn a_series_read_takes_no_filter_but_the_instant_its_samples_are_live_at() {
        use crate::filter::{Column, Compare, Filter};
        use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, ValidMode};

        let def = TableDef {
            table: TableName::new("app", "ticks").unwrap(), valid_mode: ValidMode::Instant, indexes: vec![],
            primary_key: vec!["_id".into()], partition_by: None, expires: false,
            columns: ["value", "label"].map(|name| ColumnDef {
                name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
            }).into(),
        };
        let check = |filter| {
            let mut query = query(ValidSelect::All);
            query.predicate.filter = filter;
            query.check(&def)
        };
        assert_eq!(check(None), Ok(()));
        assert_eq!(check(Some(Filter::live_at(7))), Ok(()));
        let bound = Filter::Compare { column: Column::ValidFrom, op: Compare::Gt, value: Value::Timestamp(1) };
        for refused in [bound.clone(), Filter::IsNull(Column::Expires), Filter::And(vec![Filter::live_at(7), bound])] {
            assert!(check(Some(refused)).is_err());
        }
    }

    #[test]
    fn closing_a_replacement_preserves_its_point_and_the_unseen_dependency() {
        let query = query(ValidSelect::Present(10));
        let answer = select_at(&query, &[5, 20]);
        let mut replacement = sample(20);
        replacement.units.insert(b"unit/closed".to_vec());
        let mut edit = Edit { table: query.predicate.table.clone(), place: vec![1], series_id: vec![3],
            op: Op::Put(replacement), key_payload: vec![1], label: vec![1] };
        if let Op::Put(sample) = &edit.op && sample.is_erased(|unit| *unit == KeyId::of(b"unit/closed")) {
            edit.forget_key();
        }
        assert_eq!(edit.op, Op::Point(20));
        assert!(answer.intersects(&query, &edit, true));
        edit.op = Op::Span { from: -10, to: Some(5) };
        assert!(!answer.intersects(&query, &edit, true));
        edit.op = Op::Point(21);
        assert!(!answer.intersects(&query, &edit, true));
        edit.place = vec![2];
        assert!(answer.intersects(&query, &edit, true));
        edit.series_id = vec![4];
        assert!(!answer.intersects(&query, &edit, true));
    }

    #[test]
    fn only_unmasked_insertions_can_disturb_an_equal_answer() {
        let mut query = query(ValidSelect::Present(10));
        let edit = |op| Edit { table: TableName::new("app", "ticks").unwrap(), place: vec![1],
            series_id: vec![3], op, key_payload: vec![1], label: vec![1] };
        query.staged.instant_series = vec![edit(Op::Put(sample(8))),
            edit(Op::Span { from: 6, to: Some(9) }), edit(Op::Put(sample(7)))];
        let answer = select_at(&query, &[5, 20]);
        for (at, hit) in [(5, false), (7, false), (8, false), (9, true), (10, true),
                          (11, true), (20, true), (21, false)] {
            assert_eq!(answer.intersects(&query, &edit(Op::Put(sample(at))), true), hit);
        }
        assert!(!answer.intersects(&query, &edit(Op::Span { from: 9, to: Some(20) }), true));
        assert!(answer.intersects(&query, &edit(Op::Point(15)), true));
        query.predicate.valid = ValidSelect::At(10);
        assert!(!select_at(&query, &[]).intersects(&query, &edit(Op::Put(sample(11))), true));
        query.predicate.valid = ValidSelect::Overlaps(ValidTime { from: 10, to: Some(12) });
        let empty = select_at(&query, &[]);
        assert!(empty.intersects(&query, &edit(Op::Put(sample(10))), true));
        assert!(!empty.intersects(&query, &edit(Op::Put(sample(12))), true));
    }

    #[test]
    fn replacing_an_identical_predecessor_changes_its_origin_and_witness() {
        let query = query(ValidSelect::At(10));
        let first = select_at(&query, &[5, 20]);
        let live = Timeline::from([(5, (Version(2), sample(5)))]);
        let second = select_fixture(&query, Series::from([((vec![1], vec![3]), live)]), Timestamp(0),
            RowAccess::All, None, |_| false, &mut Workspace::default()).unwrap();
        assert_eq!(first.rows[0].0, second.rows[0].0);
        assert_ne!(first.digest, second.digest);
    }

    #[test]
    fn immediately_expired_staged_replacement_still_retracts_the_previous_value() {
        let mut query = query(ValidSelect::At(10));
        let mut replacement = sample(10);
        replacement.expires_after_micros = Some(0);
        query.staged.instant_series.push(Edit {
            table: query.predicate.table.clone(), place: vec![1], series_id: vec![3],
            op: Op::Put(replacement), key_payload: vec![], label: vec![1],
        });
        assert_eq!(select_at(&query, &[5, 10]).rows[0].0.valid.from, 5);
    }

    #[test]
    fn visibility_and_ordered_overlay_precede_predecessor_selection() {
        let mut query = query(ValidSelect::At(10));
        let mut hidden = sample(10);
        hidden.label = vec![2];
        let live = Timeline::from([(5, (Version(1), sample(5))), (10, (Version(2), hidden))]);
        let scoped = select_fixture(&query, Series::from([((vec![1], vec![3]), live)]), Timestamp(0),
            RowAccess::All, Some("label"), |_| false, &mut Workspace::default()).unwrap();
        assert_eq!(scoped.rows[0].0.valid.from, 10);
        for op in [Op::Put(sample(9)), Op::Span { from: 6, to: Some(11) }, Op::Put(sample(8))] {
            query.staged.instant_series.push(Edit { table: query.predicate.table.clone(), place: vec![1],
                series_id: vec![3], op, key_payload: vec![], label: vec![1] });
        }
        let answer = select_at(&query, &[5, 10]);
        assert_eq!(answer.rows[0].0.valid.from, 8);
        assert_eq!(answer.rows[0].1, AdapterOrigin::Staged);
        query.predicate.valid = ValidSelect::Overlaps(ValidTime { from: 5, to: Some(8) });
        assert_eq!(select_at(&query, &[5, 10]).rows.len(), 1);
    }

    #[test]
    fn one_row_page_seeks_to_anchor_and_recording_keeps_distant_custody() -> Result<()> {
        let mut query = query(ValidSelect::All);
        let cut = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 7), system_time: Timestamp(0) },
            scope: [0; 32], erasures: [0; 32], incarnation: 1 };
        let mut live: Timeline = (-512..512).map(|t| (t, (Version(1), sample(t)))).collect();
        live.get_mut(&511).unwrap().1.units.insert(vec![7]);
        let key = (vec![1], vec![3]);
        let read = |q: &Query, purpose| {
            let mut workspace = Workspace::new(4096);
            let selected = select(q, |lower| (lower <= &key).then(|| (key.clone(), &live)),
                Timestamp(0), RowAccess::All, None, |_| false, &mut workspace, purpose)?;
            Ok::<_, rtdb_value::error::Anomaly>(selected)
        };
        let recorded = read(&query, Purpose::Record)?;
        assert!(recorded.erasure.intersects(|u| *u == KeyId::of(&[7]), |_, _| false));
        assert_eq!(recorded.rows.len(), 1);
        let page = read(&query, Purpose::Page)?;
        assert!(page.digest.is_none());
        assert_eq!(page.rows, recorded.rows);
        let (Answer::Rows { resume: Some(anchor), .. }, _) = page.page(&query, &cut)? else { panic!() };
        let Shape::InstantSeries { after, .. } = &mut query.shape else { panic!() };
        *after = Some(anchor);
        let continued = read(&query, Purpose::Page)?;
        assert_eq!(continued.rows[0].0.valid.from, -511);
        let later = SectionPageCut { cut: TimedCut { system_time: Timestamp(1), ..cut.cut }, ..cut };
        assert!(continued.page(&query, &later).is_err());
        assert_eq!(recorded.digest, read(&query, Purpose::Replay)?.digest);
        Ok(())
    }

    #[test]
    fn recorded_deep_page_visits_anchor_row_and_lookahead_but_replay_only_checks_custody() -> Result<()> {
        use std::cell::Cell;
        struct Counted<'a> {
            live: &'a IndexedTimeline,
            visits: &'a Cell<(usize, usize)>,
        }
        impl Seek for Counted<'_> {
            fn index(&self) -> Option<&range::Index> { self.live.index() }

            fn seek<'a>(&'a mut self, overlay: &'a Reduction<&Sample>, lo: i64, hi: i64, reverse: bool,
                scratch: &mut u64, budget: &mut impl Admission) -> Result<Option<(Version, &'a Sample)>>
            {
                let found = self.live.seek(overlay, lo, hi, reverse, scratch, budget)?;
                if let Some((_, row)) = found {
                    let (count, bytes) = self.visits.get();
                    self.visits.set((count + 1, bytes + row.value.len()));
                }
                Ok(found)
            }
        }
        let visits = Cell::new((0, 0));
        let mut reduction = Reduction::default();
        for at in 0..1024 {
            let mut row = sample(at);
            row.value = vec![1; 64];
            row.units.insert(vec![7; 8]);
            reduction.push(&Op::Put(row));
        }
        let mut live = IndexedTimeline::default();
        live.apply(Version(1), &reduction);
        let key = (vec![1], vec![3]);
        let cut = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 7), system_time: Timestamp(0) },
            scope: [0; 32], erasures: [0; 32], incarnation: 1 };
        let calls = Cell::new(0);
        let read = |q: &Query, purpose, budget: &mut Workspace| {
            calls.set(0);
            visits.set((0, 0));
            select(q, |lower| (lower <= &key).then(|| (key.clone(), Counted { live: &live, visits: &visits })),
                Timestamp(0), RowAccess::All, None, |_| { calls.set(calls.get() + 1); false }, budget, purpose)
        };
        let mut q = query(ValidSelect::All);
        let Shape::InstantSeries { limit, .. } = &mut q.shape else { panic!() };
        *limit = 900;
        let first = read(&q, Purpose::Record, &mut Workspace::default())?;
        let expected = first.digest;
        let (Answer::Rows { resume: Some(anchor), .. }, _) = first.page(&q, &cut)? else { panic!() };
        let Shape::InstantSeries { after, limit, .. } = &mut q.shape else { panic!() };
        *after = Some(anchor);
        *limit = 1;
        let mut budget = Workspace::new(1024);
        let next = read(&q, Purpose::Record, &mut budget)?;
        assert_eq!(next.rows[0].0.valid.from, 900);
        assert_eq!(next.digest, expected);
        assert_eq!(calls.get(), 4);
        assert_eq!(visits.get(), (3, 3 * 64));
        assert_eq!(budget.peak(), 32 + 512 + 2 + 65 + 72);
        let mut custody = Workspace::new(32);
        assert_eq!(read(&q, Purpose::Replay, &mut custody)?.digest, expected);
        assert_eq!(calls.get(), 1);
        assert_eq!(visits.get(), (0, 0));
        assert_eq!(custody.peak(), 32);
        assert!(read(&q, Purpose::Replay, &mut Workspace::new(31)).is_err());

        q.predicate.valid = ValidSelect::Overlaps(ValidTime { from: 100, to: Some(950) });
        let indexed = read(&q, Purpose::Replay, &mut Workspace::default())?;
        let scanned = select(&q, |lower| (lower <= &key).then(|| (key.clone(), &live.rows)),
            Timestamp(0), RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Replay)?;
        assert_eq!(indexed.digest, scanned.digest);
        assert_eq!(indexed.erasure, scanned.erasure);
        assert_ne!(indexed.digest, expected);
        assert!(read(&q, Purpose::Record, &mut Workspace::default())?.page(&q, &cut).is_err());
        q.staged.instant_series.push(Edit {
            table: q.predicate.table.clone(), place: key.0.clone(), series_id: key.1.clone(),
            op: Op::Point(999), key_payload: vec![3], label: vec![1],
        });
        let outside = read(&q, Purpose::Replay, &mut Workspace::default())?;
        assert_eq!(outside.digest, indexed.digest);
        assert_eq!(outside.erasure, indexed.erasure);
        assert_eq!(visits.get(), (0, 0));
        assert_eq!(calls.get(), 1);

        let mut staged = sample(905);
        staged.units.insert(vec![8; 8]);
        for op in [Op::Span { from: 903, to: Some(910) }, Op::Put(staged)] {
            q.staged.instant_series.push(Edit { op, ..q.staged.instant_series[0].clone() });
        }
        let Shape::InstantSeries { after, limit, .. } = &mut q.shape else { panic!() };
        *after = None;
        *limit = 800;
        let first = read(&q, Purpose::Record, &mut Workspace::default())?;
        let (Answer::Rows { resume: Some(anchor), .. }, _) = first.page(&q, &cut)? else { panic!() };
        let Shape::InstantSeries { after, limit, .. } = &mut q.shape else { panic!() };
        *after = Some(anchor);
        *limit = 1;
        let page = read(&q, Purpose::Record, &mut Workspace::default())?;
        assert_eq!(visits.get(), (3, 3 * 64));
        assert_eq!(page.rows[0].0.valid.from, 900);
        assert_ne!(page.digest, indexed.digest);
        assert!(page.erasure.intersects(|u| *u == KeyId::of(&[8; 8]), |_, _| false));
        let replay = read(&q, Purpose::Replay, &mut Workspace::default())?;
        assert_eq!(visits.get(), (0, 0));
        assert_eq!(page.digest, replay.digest);
        assert_eq!(page.erasure, replay.erasure);
        let scanned = select(&q, |lower| (lower <= &key).then(|| (key.clone(), &live.rows)),
            Timestamp(0), RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Replay)?;
        assert_eq!(replay.digest, scanned.digest);
        assert_eq!(replay.erasure, scanned.erasure);

        // A single bad minimum or mixed label must not force a payload scan.
        let mut mixed = live.clone();
        let mut changes = Reduction::default();
        for at in [811, 913, 920] {
            let mut row = sample(at);
            row.units.insert(vec![7; 8]);
            if at == 811 { row.label = vec![2]; }
            if at == 913 { row.expires_micros = Some(5); }
            if at == 920 { row.expires_after_micros = Some(0); }
            changes.push(&Op::Put(row));
        }
        mixed.apply(Version(2), &changes);
        let mut plain = query(ValidSelect::All);
        plain.staged.instant_series.push(Edit { op: Op::Point(32), ..q.staged.instant_series[0].clone() });
        let mut account = Workspace::default();
        visits.set((0, 0));
        calls.set(0);
        let refined = select(&plain, |lower| (lower <= &key).then(|| (key.clone(), Counted { live: &mixed, visits: &visits })),
            Timestamp(5), RowAccess::All, Some("label"), |_| { calls.set(calls.get() + 1); false },
            &mut account, Purpose::Replay)?;
        assert_eq!(visits.get(), (0, 0));
        assert_eq!(calls.get(), 1);
        let scanned = select(&plain, |lower| (lower <= &key).then(|| (key.clone(), &mixed.rows)),
            Timestamp(5), RowAccess::All, Some("label"), |_| false, &mut Workspace::default(), Purpose::Replay)?;
        assert_eq!(refined.digest, scanned.digest);
        assert_eq!(refined.erasure, scanned.erasure);
        Ok(())
    }

    #[test]
    fn overlay_seams_match_ordered_scan_including_vacancies_and_withheld_winners() -> Result<()> {
        let key = (vec![1], vec![3]);
        let mut live = IndexedTimeline::default();
        let mut base = Reduction::default();
        for at in [i64::MIN, -3, -1, 0, 2, i64::MAX] {
            let mut row = sample(at);
            row.units.insert(vec![if at == 2 { 0 } else { at as u8 }; 8]);
            base.push(&Op::Put(row));
        }
        live.apply(Version(7), &base);
        let mut q = query(ValidSelect::All);
        let mut hidden = sample(2);
        hidden.label = vec![2];
        hidden.units.insert(vec![42; 8]);
        let mut expired = sample(-1);
        expired.expires_after_micros = Some(0);
        for op in [
            Op::Put(sample(3)), Op::Put(sample(-4)), Op::Put(hidden), Op::Put(expired),
            Op::Span { from: i64::MIN, to: Some(2) }, Op::Put(sample(0)), Op::Point(0),
            Op::Put(sample(i64::MIN)), Op::Span { from: 2, to: None }, Op::Put(sample(i64::MAX)),
        ] {
            q.staged.instant_series.push(Edit {
                table: q.predicate.table.clone(), place: key.0.clone(), series_id: key.1.clone(),
                op, key_payload: vec![3], label: vec![1],
            });
            for valid in [ValidSelect::All,
                ValidSelect::Overlaps(ValidTime { from: -3, to: Some(3) }),
                ValidSelect::Overlaps(ValidTime { from: i64::MIN, to: Some(i64::MIN) }),
                ValidSelect::Overlaps(ValidTime { from: 4, to: Some(7) }),
                ValidSelect::Overlaps(ValidTime { from: i64::MAX, to: None }),
            ] {
                q.predicate.valid = valid;
                for purpose in [Purpose::Record, Purpose::Replay] {
                    let indexed = select(&q, |lower| (lower <= &key).then(|| (key.clone(), &live)),
                        Timestamp(0), RowAccess::All, Some("label"), |_| false,
                        &mut Workspace::default(), purpose)?;
                    let scanned = select(&q, |lower| (lower <= &key).then(|| (key.clone(), &live.rows)),
                        Timestamp(0), RowAccess::All, Some("label"), |_| false,
                        &mut Workspace::default(), purpose)?;
                    assert_eq!(indexed.digest, scanned.digest);
                    assert_eq!(indexed.erasure, scanned.erasure);
                    assert_eq!(indexed.rows, scanned.rows);
                    assert_eq!(indexed.more, scanned.more);
                }
            }
        }
        assert!(select(&q, |lower| (lower <= &key).then(|| (key.clone(), &live)),
            Timestamp(0), RowAccess::All, None, |u| *u == KeyId::of(&[42; 8]),
            &mut Workspace::default(), Purpose::Replay).is_err());
        Ok(())
    }

    #[test]
    fn hidden_replacement_expiry_and_late_closure_force_exact_recording() -> Result<()> {
        let q = query(ValidSelect::All);
        let key = (vec![1], vec![3]);
        let mut live = IndexedTimeline::default();
        let mut edits = Reduction::default();
        for at in [1, 2, 3] { edits.push(&Op::Put(sample(at))); }
        live.apply(Version(1), &edits);
        let read = |live: &IndexedTimeline, time, closed: bool| {
            select(&q, |lower| (lower <= &key).then(|| (key.clone(), live)),
                Timestamp(time), RowAccess::All, Some("label"),
                |unit| closed && *unit == KeyId::of(&[9]), &mut Workspace::default(), Purpose::Record)
        };
        let initial = read(&live, 0, false)?;
        let mut replace = Reduction::default();
        replace.push(&Op::Put(sample(3)));
        live.apply(Version(2), &replace);
        let changed = read(&live, 0, false)?;
        assert_eq!(initial.rows, changed.rows);
        assert_ne!(initial.digest, changed.digest);
        replace.push(&Op::Point(3));
        let mut late = sample(2);
        late.expires_micros = Some(5);
        late.units.insert(vec![9]);
        replace.push(&Op::Put(late));
        live.apply(Version(3), &replace);
        let open = read(&live, 4, false)?;
        let expired = read(&live, 5, false)?;
        let closed = read(&live, 4, true)?;
        assert!(open.more && !expired.more && !closed.more);
        assert_eq!(open.rows, closed.rows);
        assert_ne!(open.digest, closed.digest);
        assert_eq!(expired.digest, closed.digest);
        assert_eq!(closed.digest, select_at(&q, &[1]).digest);
        assert!(open.erasure.intersects(|u| *u == KeyId::of(&[9]), |_, _| false));
        assert_eq!(closed.erasure, AnswerErasure::default());
        Ok(())
    }

    #[test]
    fn covered_addresses_before_and_beyond_the_page_keep_their_units() -> Result<()> {
        let mut q = query(ValidSelect::All);
        let cut = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 7), system_time: Timestamp(0) },
            scope: [0; 32], erasures: [0; 32], incarnation: 1 };
        let mut series = BTreeMap::new();
        for n in 0..5u8 {
            let mut row = sample(10);
            row.units.insert(vec![n]);
            let mut edits = Reduction::default();
            edits.push(&Op::Put(row));
            let mut live = IndexedTimeline::default();
            live.apply(Version(1), &edits);
            series.insert((vec![1], vec![3, n]), live);
        }
        let read = |q: &Query| select(q, |lower| series.range(lower.clone()..).next().map(|(k, v)| (k.clone(), v)),
            Timestamp(0), RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Record);
        let first = read(&q)?;
        let digest = first.digest;
        let (Answer::Rows { resume: Some(anchor), .. }, _) = first.page(&q, &cut)? else { panic!() };
        let Shape::InstantSeries { after, .. } = &mut q.shape else { panic!() };
        *after = Some(anchor);
        let second = read(&q)?;
        let (Answer::Rows { resume: Some(anchor), .. }, _) = second.page(&q, &cut)? else { panic!() };
        let Shape::InstantSeries { after, .. } = &mut q.shape else { panic!() };
        *after = Some(anchor);
        let third = read(&q)?;
        assert_eq!(third.rows[0].0.key.suffix, vec![3, 2]);
        assert_eq!(third.digest, digest);
        for n in 0..5u8 {
            assert!(third.erasure.intersects(|u| *u == KeyId::of(&[n]), |_, _| false));
        }
        Ok(())
    }

    #[test]
    fn a_held_sample_after_lookahead_changes_custody_without_changing_the_page() {
        let q = query(ValidSelect::All);
        let read = |closed: bool| {
            let mut last = sample(3);
            last.units.insert(b"tail".to_vec());
            let live = Timeline::from([(1, (Version(1), sample(1))), (2, (Version(2), sample(2))), (3, (Version(3), last))]);
            select_fixture(&q, Series::from([((vec![1], vec![3]), live)]), Timestamp(0),
                RowAccess::All, None, |unit| closed && *unit == KeyId::of(b"tail"), &mut Workspace::default()).unwrap()
        };
        let open = read(false);
        let closed = read(true);
        assert_eq!(open.rows, closed.rows);
        assert!(open.more && closed.more);
        assert_ne!(open.digest, closed.digest);
        assert!(open.erasure.intersects(|u| *u == KeyId::of(b"tail"), |_, _| false));
        assert!(!closed.erasure.intersects(|u| *u == KeyId::of(b"tail"), |_, _| false));
    }

    #[test]
    fn unrecorded_page_stops_after_visible_lookahead_and_skips_prior_keys() -> Result<()> {
        let mut query = query(ValidSelect::All);
        let live = Timeline::from([(i64::MAX, (Version(1), sample(i64::MAX)))]);
        let cut = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 7), system_time: Timestamp(0) },
            scope: [0; 32], erasures: [0; 32], incarnation: 1 };
        let keys = [(vec![1], vec![3]), (vec![1], vec![3, 0]), (vec![2], vec![3]), (vec![2], vec![3, 1])];
        for i in 0usize..3 {
            let mut probes = Vec::new();
            let page = select(&query, |lower| {
                let key = keys.iter().find(|key| *key >= lower)?;
                probes.push(key.clone());
                Some((key.clone(), &live))
            }, Timestamp(0), RowAccess::All, None, |_| false, &mut Workspace::default(), Purpose::Page)?;
            assert_eq!(probes, keys[i.saturating_sub(1)..=i + 1]);
            assert_eq!(page.rows[0].0.key.suffix, keys[i].1);
            let (Answer::Rows { resume: Some(anchor), .. }, _) = page.page(&query, &cut)? else { panic!() };
            let Shape::InstantSeries { after, .. } = &mut query.shape else { panic!() };
            *after = Some(anchor);
        }
        Ok(())
    }
}
