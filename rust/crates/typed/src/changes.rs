//! Typed row events and the projection shared by hosted and embedded feeds.

use std::{borrow::Borrow, collections::{BTreeMap, BTreeSet}, num::NonZeroU64, ops::Bound, sync::Arc};

use rtdb_value::{coord::{Cut, TimedCut, Version}, timestamp::Timestamp};

use rtdb_value::error::{Anomaly, Kind, NotFoundKind, Result};
use rtdb_index::derive::ValidCoverage;
use crate::{filter::ValidSelect, interest::{ChangeProjection, Selection}, model::{Row, TableDef, TableName, ValidTime, Value}};

mod transition;
pub use transition::{ChangeTransition, transition_binding, transition_columns, transition_image};
mod hash_range;
pub use hash_range::KeyedSelection;
mod after_erase;
mod declared_key;
pub use declared_key::DeclaredReactionKey;
pub mod events;
pub mod lanes;

pub const CHANGE_WINDOW: u64 = 1 << 16;
const MAX_GROUPS: usize = 1024;
const MAX_EVENTS: usize = 4096;
const MAX_BYTES: usize = 64 * 1024 * 1024;

/// A reaction's immutable hash input within one logical place.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
pub enum KeySelector {
    RowId,
    DeclaredColumn(String),
}

pub fn group_limit(requested: u32) -> usize {
    std::num::NonZeroUsize::new(requested as usize).map_or(MAX_GROUPS, |limit| limit.get().min(MAX_GROUPS))
}

/// An exclusive cursor. An ordinal is assigned before selection and erase masking.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ChangeCursor {
    Commit(Version),
    Event { version: Version, ordinal: NonZeroU64 },
}

impl ChangeCursor {
    pub fn version(self) -> Version {
        match self {
            Self::Commit(version) | Self::Event { version, .. } => version,
        }
    }

    pub fn ordinal(self) -> Option<NonZeroU64> {
        match self {
            Self::Commit(_) => None,
            Self::Event { ordinal, .. } => Some(ordinal),
        }
    }

    /// Includes every event consumed by `earlier`.
    pub fn covers(self, earlier: Self) -> bool {
        self >= earlier
    }
}

impl Ord for ChangeCursor {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.version().cmp(&other.version()).then_with(|| match (self.ordinal(), other.ordinal()) {
            (Some(left), Some(right)) => left.cmp(&right),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        })
    }
}

impl PartialOrd for ChangeCursor {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

/// A hosted lane's exclusive cursor in the writer's signed receipt order.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
pub struct WriterChangeCursor {
    version: Version,
    end: WriterCommitEnd,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
enum WriterCommitEnd {
    Receipt([u8; 32]),
    Complete,
}

impl WriterChangeCursor {
    pub fn commit(version: Version) -> Self { Self { version, end: WriterCommitEnd::Complete } }

    pub fn event(version: Version, receipt: [u8; 32]) -> Self {
        Self { version, end: WriterCommitEnd::Receipt(receipt) }
    }

    pub fn version(self) -> Version { self.version }

    pub fn receipt(self) -> Option<[u8; 32]> {
        match self.end {
            WriterCommitEnd::Receipt(receipt) => Some(receipt),
            WriterCommitEnd::Complete => None,
        }
    }

    pub fn unconsumed(self) -> Bound<(Version, [u8; 32])> {
        Bound::Excluded((self.version, self.receipt().unwrap_or([u8::MAX; 32])))
    }
}

/// The committing writer's database and version, and this event's position in that commit.
/// A consumer can store the receipt alongside its effects using an ordinary atomic submit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChangeReceipt {
    pub commit: Cut,
    pub ordinal: NonZeroU64,
}

impl ChangeReceipt {
    pub fn cursor(self) -> ChangeCursor {
        ChangeCursor::Event { version: self.commit.version(), ordinal: self.ordinal }
    }
}

/// Zero requests the server maximum for each independent limit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ChangeLimits {
    pub groups: u32,
    pub events: u32,
    pub bytes: u32,
}

impl ChangeLimits {
    pub fn event_limit(self) -> usize { bounded(self.events, MAX_EVENTS) }
    pub fn byte_limit(self) -> usize { bounded(self.bytes, MAX_BYTES) }
}

fn bounded(requested: u32, max: usize) -> usize {
    if requested == 0 { max } else { (requested as usize).min(max) }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Changes {
    Page {
        through: TimedCut,
        cursor: ChangeCursor,
        groups: Vec<ChangeGroup<ReceiptedChange>>,
        range_completeness: Vec<RangeCompleteness>,
    },
    Restored { cap: Version, at: Version, cap_time: Option<Timestamp> },
}

/// A storage-key range covered by the admitted selection through a whole version.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RangeCompleteness {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
    pub complete_through: Version,
}

/// The delivery cursor caps each named range, even when its source finished reading further.
pub fn range_completeness(
    selection: &Selection, through: Version, partial: bool,
) -> impl Iterator<Item = RangeCompleteness> + '_ {
    let complete = through.0.checked_sub(u64::from(partial)).map(Version);
    selection.places.iter().filter_map(move |place| {
        let complete_through = complete?;
        let (start, end) = rtdb_value::place::place_key_range(place)?;
        Some(RangeCompleteness { start, end, complete_through })
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptedChange {
    pub receipt: ChangeReceipt,
    pub transition: Option<ChangeTransition>,
    pub change: RowChange,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorPinLapsing {
    pub cursor: ChangeCursor,
    pub expires: Timestamp,
}

/// A feed read under a retained cursor. The warning can accompany an empty page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PinnedChanges {
    pub changes: Changes,
    pub pin_lapsing: Option<CursorPinLapsing>,
}

pub enum FeedWindow<T> {
    Restored(T),
    Through(u64),
}

/// The next page stops at the first cap ahead of it. A cursor at or inside an undone span gets a marker.
/// The newest span containing a cursor outranks a span with the cursor exactly at its cap.
pub fn feed_window<T>(
    after: u64, mut upper: u64, newest_first: impl IntoIterator<Item = T>, positions: impl Fn(&T) -> (u64, u64),
) -> FeedWindow<T> {
    let mut at_cap = None;
    for restore in newest_first {
        let (cap, marker) = positions(&restore);
        if (rtdb_history::basis::UndoneSpan { cap, marker }).contains(after) { return FeedWindow::Restored(restore); }
        if cap == after && after < marker && at_cap.is_none() { at_cap = Some(restore); }
        if cap > after { upper = upper.min(cap); }
    }
    at_cap.map_or(FeedWindow::Through(upper), FeedWindow::Restored)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangeGroup<T = RowChange> {
    pub at: Version,
    pub events: Vec<T>,
}

/// Collapse an already bounded, ordered page, preserving its original coverage.
/// A point keeps one key in the working set, and an event with no key survives unchanged.
pub fn retain_latest_rows<T, K: Ord>(groups: &mut Vec<ChangeGroup<T>>, mut key: impl FnMut(&mut T) -> Option<K>) {
    let mut seen = BTreeSet::new();
    for group in groups.iter_mut().rev() {
        group.events.reverse();
        group.events.retain_mut(|event| key(event).is_none_or(|key| seen.insert(key)));
        group.events.reverse();
    }
    groups.retain(|group| !group.events.is_empty());
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RowChange<Image = Row> {
    pub table: TableName,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    /// Readable prior images over the valid-time slices replaced by this event.
    pub before: Vec<Image>,
    pub action: ChangeAction<Image>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ChangeAction<Image = Row> {
    InstantSeries(crate::instant::Edit),
    Put(Image),
    Touched,
    Delete,
    Erased,
    /// An admitted receipt whose removed image is masked. The selected change has no row address.
    ErasedAddress,
    Schema,
}

pub fn series_event_bytes(edit: &crate::instant::Edit) -> usize {
    let payload = match &edit.op {
        crate::instant::Op::Put(sample) => sample.value.len() + sample.label.len()
            + sample.units.iter().map(|unit| unit.len() + 32).sum::<usize>(),
        crate::instant::Op::Point(_) | crate::instant::Op::Span { .. } => 0,
    };
    128 + edit.table.schema.len() + edit.table.name.len() + edit.place.len() + edit.series_id.len()
        + edit.key_payload.len() + edit.label.len() + payload
}

/// A put retracts the previous sample and then appends. Closing the appended
/// sample removes only its image. The original point and ordinal still apply.
pub fn purge_series_event(edit: &mut crate::instant::Edit, closed: impl Fn(&rtdb_value::unit_digest::UnitDigest) -> bool) {
    if let crate::instant::Op::Put(sample) = &edit.op && sample.is_erased(closed) {
        edit.op = crate::instant::Op::Point(sample.at_micros);
    }
}

pub fn admits_series_event(edit: &crate::instant::Edit, scope: &rtdb_value::labels::ReaderScope,
    visibility: Option<&rtdb_value::labels::Visibility>,
) -> bool {
    let label = visibility.map(|v| if v.column == crate::model::PLACE { edit.place.as_slice() } else { edit.label.as_slice() });
    scope.for_table(visibility.is_some()).admits(label)
}

impl<Image> RowChange<Image> {
    /// Point changes can be applied as a whole-row replacement or removal.
    pub fn coalescing_key(&mut self) -> Option<Vec<u8>> {
        self.before.clear();
        match self.action {
            ChangeAction::Put(_) | ChangeAction::Touched | ChangeAction::Delete | ChangeAction::Erased =>
                Some(rtdb_value::place::row_key(&self.place, &self.id)),
            ChangeAction::InstantSeries(_) | ChangeAction::ErasedAddress | ChangeAction::Schema => None,
        }
    }

    /// Match only the admitted, masked images. Projection follows both predicate evaluations.
    fn matching(
        mut self, selection: &Selection, valid: ValidSelect, visible: bool, at: i64,
        row: impl Fn(&Image) -> &Row,
    ) -> Option<Self> {
        if selection.table != self.table
            || (!matches!(self.action, ChangeAction::Schema) && !selection.admits_place(&self.place))
        {
            return None;
        }
        if matches!(self.action, ChangeAction::ErasedAddress) {
            self.place.clear();
            self.id.clear();
            self.before.clear();
            return visible.then_some(self);
        }
        if selection.projection == ChangeProjection::Ids && matches!(self.action, ChangeAction::Delete)
            && selection.filter.as_ref().is_some_and(|filter| !filter.may_match_id(&self.id))
        {
            return None;
        }
        let matches = |image: &Image| {
            let row = row(image);
            valid.admits(&row.valid) && row.live_at(at) && selection.matches(row)
        };
        self.before.retain(matches);
        if let ChangeAction::Put(after) = &self.action {
            if visible && matches(after) {
                if selection.projection == ChangeProjection::Ids { self.action = ChangeAction::Touched; }
            } else if !self.before.is_empty() {
                self.action = ChangeAction::Delete;
            } else {
                return None;
            }
        } else if self.before.is_empty()
            && (!visible || (valid != ValidSelect::All && matches!(self.action, ChangeAction::Delete)))
        {
            return None;
        }
        if selection.projection == ChangeProjection::Ids || matches!(self.action, ChangeAction::Erased | ChangeAction::Schema) {
            self.before.clear();
        }
        Some(self)
    }

    /// Borrow retained images so that matching a narrow feed never clones the original payload.
    pub fn as_ref(&self) -> RowChange<&Image> {
        RowChange {
            table: self.table.clone(), place: self.place.clone(), id: self.id.clone(),
            before: self.before.iter().collect(),
            action: match &self.action {
                ChangeAction::InstantSeries(edit) => ChangeAction::InstantSeries(edit.clone()),
                ChangeAction::Put(row) => ChangeAction::Put(row),
                ChangeAction::Touched => ChangeAction::Touched,
                ChangeAction::Delete => ChangeAction::Delete,
                ChangeAction::Erased => ChangeAction::Erased,
                ChangeAction::ErasedAddress => ChangeAction::ErasedAddress,
                ChangeAction::Schema => ChangeAction::Schema,
            },
        }
    }
}

type ProjectedImages<'a, Image> = BTreeMap<(&'a ChangeProjection, *const Row), Image>;

impl<Image: Borrow<Row>> RowChange<Image> {
    /// Apply identical admission and image semantics to owned and shared changes.
    pub fn select_valid<Output: From<Row> + Clone>(
        self, selection: &Selection, valid: ValidSelect, visible: bool, at: i64,
        def: Option<&TableDef>, masked_before: bool, full: impl Fn(Image) -> Output,
    ) -> Result<Option<RowChange<Output>>> {
        self.select_valid_with(selection, valid, visible, at, def, masked_before, full, None)
    }

    fn select_valid_with<'a, Output: From<Row> + Clone>(
        self, selection: &'a Selection, valid: ValidSelect, visible: bool, at: i64,
        def: Option<&TableDef>, masked_before: bool, full: impl Fn(Image) -> Output,
        mut images: Option<&mut ProjectedImages<'a, Output>>,
    ) -> Result<Option<RowChange<Output>>> {
        let incomplete = || Anomaly::from_code(Kind::NotFound(NotFoundKind::IncompleteHistory).code(),
            "A projected change lacks required image evidence");
        if matches!(self.action, ChangeAction::InstantSeries(_)) && (valid != ValidSelect::All
            || selection.filter.is_some() || matches!(selection.projection, ChangeProjection::Columns(_)))
        {
            return Err(incomplete());
        }
        if masked_before && matches!(selection.projection, ChangeProjection::Columns(_))
            && selection.table == self.table && selection.admits_place(&self.place)
        {
            return Err(incomplete());
        }
        let Some(change) = self.matching(selection, valid, visible, at, |image| image.borrow()) else { return Ok(None) };
        let mut project = |image: Image| {
            let row: &Row = image.borrow();
            let key = (&selection.projection, std::ptr::from_ref(row));
            if let Some(shared) = images.as_ref().and_then(|images| images.get(&key)) {
                return Ok(shared.clone());
            }
            let columns = match &selection.projection {
                ChangeProjection::Ids => return Err(incomplete()),
                ChangeProjection::Full if row.units.is_empty() => return Ok(full(image)),
                ChangeProjection::Full => row.columns.clone(),
                ChangeProjection::Columns(names) => {
                    let def = def.filter(|def| def.table == selection.table).ok_or_else(incomplete)?;
                    names.iter().map(|name| {
                        let column = def.column(name).ok_or_else(incomplete)?;
                        let value = row.columns.get(name).unwrap_or(&Value::Null);
                        if !((column.nullable && value.is_null()) || column.ty.admits(value)) {
                            return Err(incomplete());
                        }
                        Ok((name.clone(), value.clone()))
                    }).collect::<Result<_>>()?
                }
            };
            let projected = Output::from(Row {
                id: row.id.clone(), place: row.place.clone(), valid: row.valid, expires: row.expires,
                units: BTreeSet::new(), columns,
            });
            if let Some(images) = &mut images { images.insert(key, projected.clone()); }
            Ok(projected)
        };
        Ok(Some(RowChange {
            table: change.table, place: change.place, id: change.id,
            before: change.before.into_iter().map(&mut project).collect::<Result<_>>()?,
            action: match change.action {
                ChangeAction::InstantSeries(_) if selection.projection == ChangeProjection::Ids => ChangeAction::Touched,
                ChangeAction::InstantSeries(mut edit) => {
                    if let crate::instant::Op::Put(sample) = &mut edit.op { sample.units.clear(); }
                    ChangeAction::InstantSeries(edit)
                }
                ChangeAction::Put(row) => ChangeAction::Put(project(row)?),
                ChangeAction::Touched => ChangeAction::Touched,
                ChangeAction::Delete => ChangeAction::Delete,
                ChangeAction::Erased => ChangeAction::Erased,
                ChangeAction::ErasedAddress => ChangeAction::ErasedAddress,
                ChangeAction::Schema => ChangeAction::Schema,
            },
        }))
    }
}

impl RowChange<Arc<Row>> {
    /// Share the projected payload across interests on one admitted touch.
    /// Keep the originals alive for the lifetime of the cache and match each selection on them.
    pub fn shared_selection<'a>(
        &'a self, visible: bool, at: i64, def: &'a TableDef, masked_before: bool,
    ) -> impl FnMut(&'a Selection, ValidSelect) -> Result<Option<Self>> + 'a {
        let mut images = BTreeMap::new();
        move |selection, valid| {
            self.clone().select_valid_with(selection, valid, visible, at, Some(def), masked_before,
                std::convert::identity, Some(&mut images))
        }
    }
}

/// Visible predecessor images, newest edit first, clipped to the interval being replaced.
/// An edit with no image still covers its valid interval.
pub fn prior_images<T>(
    edits: impl IntoIterator<Item = (ValidTime, Option<T>)>,
    replaced: ValidTime,
) -> Vec<(ValidTime, T)>
where
    T: Clone,
{
    let replaced_end = replaced.to.unwrap_or(i64::MAX);
    let mut covered = ValidCoverage::default();
    let mut images = Vec::new();
    for (valid, image) in edits {
        let lo = valid.from.max(replaced.from);
        let hi = valid.to.unwrap_or(i64::MAX).min(replaced_end);
        if lo >= hi { continue; }
        if let Some(image) = image {
            images.extend(covered.uncovered(lo, hi).into_iter().map(|(from, to)| {
                (ValidTime { from, to: (to != i64::MAX).then_some(to) }, image.clone())
            }));
        }
        covered.cover(lo, hi);
        if covered.covers(replaced.from, replaced_end) { break; }
    }
    images
}

/// One version of a key's history as an erase leaves it.
pub struct ErasedEdit<T> {
    pub valid: ValidTime,
    /// The erase of the whole key covers this version, so it no longer covers anything itself.
    pub gone: bool,
    /// The version alone is erased. It still covers the older versions of its slice.
    pub masked: bool,
    /// The version is a put.
    pub put: bool,
    pub image: T,
}

/// Every slice of valid time a key still holds after an erase, over its history newest first. An erase marker clears the
/// key over all valid time, so a follower holds the key's rows again only once each of these is put after the marker
/// (`RTDB.Read.EraseRepair`).
pub fn surviving_slices<T: Clone>(edits: impl IntoIterator<Item = ErasedEdit<T>>) -> Vec<(ValidTime, T)> {
    prior_images(edits.into_iter().filter_map(|edit| {
        after_erase::after_erase(edit.gone, edit.masked, edit.put).map(|stands| (edit.valid, stands.then_some(edit.image)))
    }), ValidTime::ALWAYS)
}

/// The stop rule of a row read: how much of one row's history, newest first, a read over `window` needs.
///
/// A row's history is a fold of its versions newest first, each version defining the instants of its valid time that no
/// newer one defines (`Logkeeper.Fold`, the instance `RTDB.Read.VisibleWindow`). A read over `window` reads that fold
/// restricted to `window`. Once the newest-first prefix read so far defines every instant of `window`, the fold of the
/// remaining, older versions is the unit for `window`: it changes no instant of it, so the read stops there and never
/// decodes or charges them. An erase of the whole row ends the history at that version.
///
/// Every newer version is kept, even one outside `window`: it still bounds the valid time a kept version shows.
#[derive(Clone, Debug)]
pub struct HistoryWindow {
    from: i64,
    to: i64,
    covered: ValidCoverage,
}

impl HistoryWindow {
    /// The window a read selecting `valid` asks for.
    pub fn of(valid: ValidSelect) -> Self {
        let slice = valid.section_window();
        Self::between(slice.from, slice.to)
    }

    /// The window `[from, to)`; an empty one is settled at once.
    pub fn between(from: i64, to: i64) -> Self {
        Self { from, to, covered: ValidCoverage::default() }
    }

    /// Every valid instant.
    pub fn always() -> Self { Self::between(i64::MIN, i64::MAX) }

    /// Takes the next older version of the row, valid over `valid`, or an erase of the whole row, and answers whether
    /// the history is now settled for the window.
    pub fn take(&mut self, valid: ValidTime, erases: bool) -> bool {
        if erases {
            self.covered.cover(self.from, self.to);
        } else {
            let lo = valid.from.max(self.from);
            let hi = valid.to.unwrap_or(i64::MAX).min(self.to);
            self.covered.cover(lo, hi);
        }
        self.settled()
    }

    pub fn settled(&self) -> bool { self.covered.covers(self.from, self.to) }

    /// The window `[from, to)`.
    pub fn bounds(&self) -> (i64, i64) { (self.from, self.to) }

    /// Whether `edits`, newest first, settle the window.
    pub fn settles(window: Self, edits: impl IntoIterator<Item = (ValidTime, bool)>) -> bool {
        let mut window = window;
        edits.into_iter().any(|(valid, erases)| window.take(valid, erases))
    }

    /// The length of the newest-first prefix of `edits` the window needs: through the version that settles it, or
    /// all of them.
    pub fn needed(window: Self, edits: impl IntoIterator<Item = (ValidTime, bool)>) -> usize {
        let mut window = window;
        let mut count = 0;
        for (valid, erases) in edits {
            count += 1;
            if window.take(valid, erases) { break; }
        }
        count
    }
}

/// Counts the newest-first prefix of `edits` a read over `window` needs ([`HistoryWindow`]), stopping early once
/// `limit` edits have been examined without settling.
pub fn visible_history_len(
    edits: impl IntoIterator<Item = ValidTime>,
    window: HistoryWindow,
    limit: usize,
) -> usize {
    HistoryWindow::needed(window, edits.into_iter().take(limit.max(1)).map(|valid| (valid, false)))
}

/// One row's versions by valid time, newest first by position (position 0 is the newest). A store answers these three
/// questions from an index over valid time, without examining the versions that do not meet them
/// ([`window_closure`]).
pub trait ValidTimeIndex {
    /// The valid time of the version at `position`.
    fn valid(&self, position: usize) -> ValidTime;
    /// Every version whose valid time meets `[from, to)`, newest first.
    fn meeting(&self, from: i64, to: i64) -> Vec<usize>;
    /// Among the versions newer than `than` that meet `[from, to)`, one whose start, raised to `from`, is least.
    fn earliest_newer_start(&self, than: usize, from: i64, to: i64) -> Option<usize>;
    /// Among the versions newer than `than` that meet `[from, to)`, one whose end, lowered to `to`, is greatest.
    fn latest_newer_end(&self, than: usize, from: i64, to: i64) -> Option<usize>;
}

/// The versions a read over `[from, to)` examines: the closure of the window (`RTDB.Read.VisibleWindow.closure_sound`).
///
/// The read reports each slice that meets the window, with its whole extent. The newest definer of every instant of the
/// window meets it; a slice that crosses an edge of the window extends past it until a newer version, or its own end, stops
/// it, and that newer version is the one with the nearest end or start ([`ValidTimeIndex`]). Those versions, and no others,
/// decide what the read reports, so a read charges only them, however long the row's history.
pub fn window_closure(index: &impl ValidTimeIndex, from: i64, to: i64) -> BTreeSet<usize> {
    let (meeting, edges) = window_edges(index, from, to);
    let mut kept: BTreeSet<usize> = meeting.into_iter().collect();
    kept.extend(edges.iter().filter_map(|edge| edge.bound(index)));
    kept
}

/// Which edge of the window a slice crosses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeSide {
    /// The slice extends before the window: the newer version with the latest end in `[from, to)` bounds it.
    Before,
    /// The slice extends after the window: the newer version with the earliest start in `[from, to)` bounds it.
    After,
}

/// A slice of the version at `position` that crosses an edge of the window, and the range where a newer version
/// would bound it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowEdge {
    pub position: usize,
    pub side: EdgeSide,
    pub from: i64,
    pub to: i64,
}

impl WindowEdge {
    /// The newer version that bounds the slice, as `index` answers it.
    pub fn bound(&self, index: &impl ValidTimeIndex) -> Option<usize> {
        match self.side {
            EdgeSide::Before => index.latest_newer_end(self.position, self.from, self.to),
            EdgeSide::After => index.earliest_newer_start(self.position, self.from, self.to),
        }
    }

    /// Where the bounding version found so far stops the slice: its end, or its start, clipped to the range.
    pub fn reach(&self, valid: ValidTime) -> i64 {
        match self.side {
            EdgeSide::Before => valid.to.unwrap_or(i64::MAX).min(self.to),
            EdgeSide::After => valid.from.max(self.from),
        }
    }

    /// Whether a version within `[lower, upper)` could stop the slice nearer than `found`: a store reads a page of
    /// versions only while one could.
    pub fn may_improve(&self, lower: i64, upper: i64, found: Option<i64>) -> bool {
        if lower >= self.to || upper <= self.from { return false; }
        match (self.side, found) {
            (_, None) => true,
            (EdgeSide::Before, Some(found)) => upper.min(self.to) > found,
            (EdgeSide::After, Some(found)) => lower.max(self.from) < found,
        }
    }
}

/// The versions meeting `[from, to)`, newest first, and the edges their slices cross ([`window_closure`]). Every
/// version meeting the window must be in `index` for the edges to be exact.
pub fn window_edges(index: &impl ValidTimeIndex, from: i64, to: i64) -> (Vec<usize>, Vec<WindowEdge>) {
    let meeting = index.meeting(from, to);
    let mut edges = Vec::new();
    let mut covered = ValidCoverage::default();
    for &position in &meeting {
        let valid = index.valid(position);
        let lo = valid.from.max(from);
        let hi = valid.to.unwrap_or(i64::MAX).min(to);
        if lo >= hi { continue; }
        for (piece_from, piece_to) in covered.uncovered(lo, hi) {
            if piece_from == from && valid.from < from {
                edges.push(WindowEdge { position, side: EdgeSide::Before, from: valid.from, to: from });
            }
            if piece_to == to && valid.to.is_none_or(|end| end > to) {
                edges.push(WindowEdge { position, side: EdgeSide::After, from: to, to: valid.to.unwrap_or(i64::MAX) });
            }
        }
        covered.cover(lo, hi);
    }
    (meeting, edges)
}

/// A row's versions newest first, answered by examining each: the reference a store's index must agree with.
pub struct ScannedVersions<'v>(pub &'v [ValidTime]);

impl ScannedVersions<'_> {
    pub fn meets(valid: ValidTime, from: i64, to: i64) -> bool {
        valid.from < to && valid.to.is_none_or(|end| end > from) && from < to
    }
}

impl ValidTimeIndex for ScannedVersions<'_> {
    fn valid(&self, position: usize) -> ValidTime { self.0[position] }
    fn meeting(&self, from: i64, to: i64) -> Vec<usize> {
        (0..self.0.len()).filter(|&at| Self::meets(self.0[at], from, to)).collect()
    }
    fn earliest_newer_start(&self, than: usize, from: i64, to: i64) -> Option<usize> {
        (0..than.min(self.0.len())).filter(|&at| Self::meets(self.0[at], from, to)).min_by_key(|&at| self.0[at].from.max(from))
    }
    fn latest_newer_end(&self, than: usize, from: i64, to: i64) -> Option<usize> {
        (0..than.min(self.0.len())).filter(|&at| Self::meets(self.0[at], from, to))
            .max_by_key(|&at| self.0[at].to.unwrap_or(i64::MAX).min(to))
    }
}

#[derive(Clone, Copy)]
pub enum PriorImage<T> {
    Readable(T),
    Masked,
}

/// A masked slice covers older edits but cannot establish that an upsert was an insertion.
pub struct BeforeImages<T> {
    pub readable: Vec<(ValidTime, T)>,
    pub masked: bool,
}

pub fn change_before_images<T: Clone>(
    edits: impl IntoIterator<Item = (ValidTime, Option<PriorImage<T>>)>, replaced: ValidTime,
) -> BeforeImages<T> {
    let mut before = BeforeImages { readable: Vec::new(), masked: false };
    for (valid, image) in prior_images(edits, replaced) {
        match image {
            PriorImage::Readable(image) => before.readable.push((valid, image)),
            PriorImage::Masked => before.masked = true,
        }
    }
    before
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::{Column, Compare, Filter}, model::Value};

    /// A follower that clears a key at its erase marker and applies the puts after it holds what the history shows.
    #[test]
    fn an_erase_marker_and_the_surviving_slices_rebuild_what_the_history_shows() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |bound: u64| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed % bound };
        for _ in 0..4_000 {
            let history: Vec<_> = (0..1 + next(8)).map(|at| {
                let from = next(20) as i64;
                let valid = if next(4) == 0 { ValidTime::ALWAYS } else { ValidTime { from, to: Some(from + 1 + next(10) as i64) } };
                (valid, next(8) == 0, next(3) == 0, next(4) != 0, at)
            }).collect();
            let sent = surviving_slices(history.iter().map(|&(valid, gone, masked, put, image)| ErasedEdit { valid, gone, masked, put, image }));
            for t in -1..32 {
                let shown = history.iter().find(|(valid, gone, ..)| !gone && valid.contains(t))
                    .and_then(|&(_, _, masked, put, image)| (put && !masked).then_some(image));
                let followed = sent.iter().rev().find(|(valid, _)| valid.contains(t)).map(|(_, image)| *image);
                assert_eq!(followed, shown, "history {history:?} at {t}");
            }
        }
    }

    #[test]
    fn keys_only_deletes_keep_unknown_images_but_skip_disjoint_addresses() {
        let table = TableName::new("app", "offers").unwrap();
        let lower = Filter::Compare { column: Column::Id, op: Compare::Ge, value: Value::Id(b"m".to_vec()) };
        let field = Filter::IsNull(Column::Field("price".into()));
        let mut selection = Selection {
            table: table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), projection: ChangeProjection::Ids,
            filter: Some(Filter::And(vec![lower.clone(), Filter::Not(Box::new(field.clone()))])),
        };
        let delete = |id: &[u8]| RowChange::<Row> {
            table: table.clone(), place: b"shop".to_vec(), id: id.to_vec(),
            before: Vec::new(), action: ChangeAction::Delete,
        };
        assert!(delete(b"a").matching(&selection, ValidSelect::All, true, 0, |row| row).is_none());
        assert!(delete(b"m").matching(&selection, ValidSelect::All, true, 0, |row| row).is_some());
        assert!(delete(b"m").matching(&selection, ValidSelect::All, false, 0, |row| row).is_none());
        let erased = RowChange { action: ChangeAction::ErasedAddress, ..delete(b"a") };
        assert!(erased.matching(&selection, ValidSelect::All, true, 0, |row| row).unwrap().id.is_empty());
        selection.filter = Some(Filter::Or(vec![lower, field]));
        assert!(delete(b"a").matching(&selection, ValidSelect::All, true, 0, |row| row).is_some());
        selection.filter = Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"m".to_vec()) });
        assert!(delete(b"a").matching(&selection, ValidSelect::All, true, 0, |row| row).is_none());
        assert!(delete(b"m").matching(&selection, ValidSelect::All, true, 0, |row| row).is_some());
    }

    #[test]
    fn missing_required_cells_refuse_but_a_declared_null_keeps_its_slice() {
        use crate::model::{ColumnDef, ColumnType};

        let table = TableName::new("app", "products").unwrap();
        let mut def = TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "title".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: Vec::new(), valid_mode: true.into(), expires: true, place_by: None, domain: None,
        };
        let selection = Selection {
            table: table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None,
            projection: ChangeProjection::Columns(["title".into()].into()),
        };
        let before = Row {
            id: vec![1], place: b"shop".to_vec(), valid: ValidTime { from: 4, to: Some(8) }, expires: Some(9),
            units: [b"private".to_vec()].into(), columns: Default::default(),
        };
        let change = RowChange {
            table, place: before.place.clone(), id: before.id.clone(), before: vec![before.clone()], action: ChangeAction::Delete,
        };
        let select = |def: &TableDef| change.clone().select_valid(
            &selection, ValidSelect::At(5), true, 6, Some(def), false, std::convert::identity,
        );
        assert!(select(&def).is_err());
        def.columns[0].nullable = true;
        let delete = select(&def).unwrap().unwrap();
        assert_eq!(delete.action, ChangeAction::Delete);
        assert_eq!(delete.before[0].columns["title"], Value::Null);
        assert_ne!(transition_image(&delete.before[0]), transition_image(&before));
        assert!(!change.clear_point(&def, &selection.projection));
        assert!(delete.transition(&selection, ValidSelect::All, Cut::new([1; 16], 1), 0, &[1; 8]).is_none());
        assert_eq!(delete.before[0].valid, before.valid);
        assert_eq!(delete.before[0].expires, before.expires);
        assert!(delete.before[0].units.is_empty());
    }

    #[test]
    fn one_touch_shares_each_selected_slice_only_after_matching_each_interest() {
        use crate::model::{ColumnDef, ColumnType};

        let table = TableName::new("app", "products").unwrap();
        let def = TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "title".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None,
        };
        let selection = Selection {
            table: table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None,
            projection: ChangeProjection::Columns(["title".into()].into()),
        };
        let full = Selection { projection: ChangeProjection::Full, ..selection.clone() };
        let leaving = Selection {
            filter: Some(Filter::Compare {
                column: Column::Field("title".into()), op: Compare::Eq, value: Value::Utf8("old".into()),
            }),
            ..selection.clone()
        };
        let row = |title: &str| Arc::new(Row {
            id: vec![1], place: b"shop".to_vec(), valid: ValidTime::ALWAYS, expires: None,
            units: [b"private".to_vec()].into(), columns: [("title".into(), Value::Utf8(title.into()))].into(),
        });
        let change = RowChange {
            table, place: b"shop".to_vec(), id: vec![1], before: vec![row("old")], action: ChangeAction::Put(row("new")),
        };
        assert!(!change.clear_point(&def, &selection.projection));
        let mut select = change.shared_selection(true, 0, &def, false);
        let first = select(&selection, ValidSelect::All).unwrap().unwrap();
        let second = select(&selection, ValidSelect::All).unwrap().unwrap();
        let exit = select(&leaving, ValidSelect::All).unwrap().unwrap();
        let all = select(&full, ValidSelect::All).unwrap().unwrap();
        let (ChangeAction::Put(left), ChangeAction::Put(right)) = (first.action, second.action) else { panic!() };
        assert!(Arc::ptr_eq(&left, &right));
        assert!(Arc::ptr_eq(&first.before[0], &exit.before[0]));
        assert!(!Arc::ptr_eq(&first.before[0], &all.before[0]));
        assert!(left.units.is_empty() && all.before[0].units.is_empty());
        assert_eq!(exit.action, ChangeAction::Delete);
    }

    #[test]
    fn visible_history_len_stops_at_settling_suffix_or_limit() {
        assert_eq!(visible_history_len(std::iter::empty(), HistoryWindow::always(), 10), 0);

        let overwrites = std::iter::repeat_n(ValidTime::ALWAYS, 2_000);
        assert_eq!(visible_history_len(overwrites, HistoryWindow::always(), 1_025), 1);
        assert_eq!(visible_history_len([ValidTime::ALWAYS], HistoryWindow::always(), 0), 1);

        let partial = |from, to| ValidTime { from, to: Some(to) };
        let mut with_base = vec![partial(10, 20), partial(20, 30), partial(30, 40), ValidTime::ALWAYS];
        with_base.extend((0..2_000).map(|i| partial(i * 10, i * 10 + 5)));
        assert_eq!(visible_history_len(with_base, HistoryWindow::always(), 1_025), 4);

        let mut split_cover = vec![
            ValidTime { from: i64::MIN, to: Some(100) },
            ValidTime { from: 100, to: None },
        ];
        split_cover.extend((0..2_000).map(|i| partial(i * 10, i * 10 + 5)));
        assert_eq!(visible_history_len(split_cover, HistoryWindow::always(), 1_025), 2);

        let unbounded = (0..1_500).map(|i| partial(i * 10, i * 10 + 5));
        assert_eq!(visible_history_len(unbounded, HistoryWindow::always(), 514), 514);
    }
    #[test]
    fn a_read_at_an_instant_stops_at_the_newest_version_defining_it() {
        let open = |from| ValidTime { from, to: None };
        // An hourly price asserted from each hour on, oldest hour first: the newest version holds the present.
        let hourly: Vec<_> = (0..50_000).rev().map(|hour| open(hour * 3_600)).collect();
        let at = |t: i64| HistoryWindow::of(ValidSelect::At(t));
        assert_eq!(visible_history_len(hourly.iter().copied(), at(49_999 * 3_600 + 10), usize::MAX), 1);
        assert_eq!(visible_history_len(hourly.iter().copied(), at(49_990 * 3_600), usize::MAX), 10);
        assert_eq!(visible_history_len(hourly.iter().copied(), HistoryWindow::always(), usize::MAX), 50_000);
        let erase = [(open(100), false), (ValidTime::ALWAYS, true), (open(0), false)];
        assert_eq!(HistoryWindow::needed(at(5), erase), 2, "an erase ends the history");
        assert_eq!(HistoryWindow::needed(HistoryWindow::between(5, 5), [(open(0), false)]), 1, "an empty window needs nothing older");
    }

    /// The test oracle of the stop rule (`RTDB.Read.VisibleWindow.stop_sound`): on random histories and windows, the
    /// images the needed prefix shows within the window are those the whole history shows there.
    #[test]
    fn the_needed_prefix_shows_what_the_whole_history_shows_in_the_window() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |bound: u64| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed % bound };
        let clip = |images: Vec<(ValidTime, usize)>, window: &ValidTime| -> Vec<(i64, i64, usize)> {
            let mut clipped: Vec<_> = images.into_iter().filter_map(|(valid, image)| {
                let lo = valid.from.max(window.from);
                let hi = valid.to.unwrap_or(i64::MAX).min(window.to.unwrap_or(i64::MAX));
                (lo < hi).then_some((lo, hi, image))
            }).collect();
            clipped.sort_unstable();
            clipped
        };
        for _ in 0..4_000 {
            let length = 1 + next(40) as usize;
            let history: Vec<ValidTime> = (0..length).map(|_| {
                let from = next(100) as i64 - 50;
                match next(4) {
                    0 => ValidTime::ALWAYS,
                    1 => ValidTime { from, to: None },
                    _ => ValidTime { from, to: Some(from + 1 + next(30) as i64) },
                }
            }).collect();
            let select = match next(3) {
                0 => ValidSelect::All,
                1 => ValidSelect::At(next(120) as i64 - 60),
                _ => { let from = next(120) as i64 - 60; ValidSelect::Overlaps(ValidTime { from, to: Some(from + 1 + next(20) as i64) }) }
            };
            let slice = select.section_window();
            let window = ValidTime { from: slice.from, to: (slice.to != i64::MAX).then_some(slice.to) };
            let needed = visible_history_len(history.iter().copied(), HistoryWindow::of(select), usize::MAX);
            let images = |edits: &[ValidTime]| prior_images(edits.iter().enumerate().map(|(at, valid)| (*valid, Some(at))), ValidTime::ALWAYS);
            assert_eq!(clip(images(&history[..needed]), &window), clip(images(&history), &window),
                "history {history:?} read over {select:?}");
        }
    }

    /// The test oracle of the closure law (`RTDB.Read.VisibleWindow.closure_sound`): on random histories and windows, the
    /// slices meeting the window, with their whole extent, are the same from the window's closure as from the whole
    /// history, and the closure of a long append-style timeline stays small.
    #[test]
    fn the_window_closure_reports_what_the_whole_history_reports() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = |bound: u64| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed % bound };
        let meeting = |images: Vec<(ValidTime, usize)>, from: i64, to: i64| -> Vec<(i64, Option<i64>, usize)> {
            let mut met: Vec<_> = images.into_iter()
                .filter(|(valid, _)| ScannedVersions::meets(*valid, from, to))
                .map(|(valid, image)| (valid.from, valid.to, image)).collect();
            met.sort_unstable();
            met
        };
        let images = |history: &[ValidTime], kept: &dyn Fn(usize) -> bool| prior_images(
            history.iter().enumerate().filter(|(at, _)| kept(*at)).map(|(at, valid)| (*valid, Some(at))), ValidTime::ALWAYS,
        );
        for _ in 0..8_000 {
            let length = 1 + next(40) as usize;
            let history: Vec<ValidTime> = (0..length).map(|_| {
                let from = next(100) as i64 - 50;
                match next(5) {
                    0 => ValidTime::ALWAYS,
                    1 => ValidTime { from, to: None },
                    2 => ValidTime { from: i64::MIN, to: Some(from) },
                    _ => ValidTime { from, to: Some(from + 1 + next(30) as i64) },
                }
            }).collect();
            let select = match next(3) {
                0 => ValidSelect::All,
                1 => ValidSelect::At(next(120) as i64 - 60),
                _ => { let from = next(120) as i64 - 60; ValidSelect::Overlaps(ValidTime { from, to: Some(from + 1 + next(20) as i64) }) }
            };
            let slice = select.section_window();
            let kept = window_closure(&ScannedVersions(&history), slice.from, slice.to);
            assert_eq!(
                meeting(images(&history, &|at| kept.contains(&at)), slice.from, slice.to),
                meeting(images(&history, &|_| true), slice.from, slice.to),
                "history {history:?} read over {select:?} kept {kept:?}",
            );
        }

        // An hourly timeline over a base, newest first: a read at any hour examines a few versions.
        let mut timeline: Vec<_> = (0..50_000i64).rev().map(|hour| ValidTime { from: hour * 10, to: Some(hour * 10 + 5) }).collect();
        timeline.push(ValidTime::ALWAYS);
        for at in [7, 12_345, 499_993, 499_990, 600_000] {
            let kept = window_closure(&ScannedVersions(&timeline), at, at + 1);
            assert!(kept.len() <= 3, "a read at {at} examines {kept:?}");
        }
    }

}
