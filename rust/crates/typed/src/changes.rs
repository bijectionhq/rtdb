//! Typed row events and the projection shared by hosted and embedded feeds.

use std::{borrow::Borrow, collections::{BTreeMap, BTreeSet}, num::NonZeroU64, ops::Bound, sync::Arc};

use rtdb_value::{coord::{Cut, TimedCut, Version}, timestamp::Timestamp};

use rtdb_value::error::{Anomaly, ConflictKind, Kind, NotFoundKind, Result};
use rtdb_history::row_deadline::{Slots, restored_wake::settles};
use rtdb_index::derive::{Edit, Timeline};
use crate::{filter::ValidSelect, request_limit::request_limit, interest::{ChangeProjection, Selection}, model::{Row, TableDef, TableName, ValidTime, Value}, submit::wakeup_lane::WakeupLaneAddress};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod changes_step;
use changes_step::{ChangeActionTag, EraseReaderTag, RemainsTag, RowAccessTag};
mod transition;
pub use transition::{ChangeTransition, transition_binding, transition_columns, transition_image};
mod hash_range;
pub use hash_range::KeyedSelection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lane_birth;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lane_split;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lanes_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_cursor;
pub use writer_cursor::WriterChangeCursor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod after_erase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor_order;
mod prior_slices;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_step;
pub use window_step::{EdgeSide, WindowEdge};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod envelope;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_notice;
pub use erase_notice::{EraseNotice, ErasedRow, Reader, Remains, erase_notice, reaches_table, read_erased};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_end;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_page;
use feed_page::{Gap, Side, last_of_each, standing};
pub use feed_end::{FeedEnd, WhyEnded, feed_end, holds_nothing_of};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_marks;
pub use erase_marks::{EraseMarks, EraseSpan, MAX_ERASE_SPANS};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod past_restore;
pub use past_restore::{IntervalErase, IntervalErases, PastRestore};
mod declared_key;
pub use declared_key::DeclaredWakeupKey;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coverage;
pub use coverage::{Coverage, Interval, Reach};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scoped_number;
pub use scoped_number::scoped_number;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod delivery;
pub use delivery::{Keep, examined, expired, expired_by_version, floor_after, keep, owed, within};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replaced;
pub use replaced::{PutOrigin, Replaced};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod told;
pub use told::{EditKeeps, EditSeen, RemovalSeen, edit_keeps, names_series};
use prior_slices::PriorSlices;
use told::{PutSeen, PutTold, told_of_end, told_of_put};
pub mod events;
pub mod page;
pub mod whole;
pub mod assembly;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod feed_hold_step;
pub mod lanes;

pub const CHANGE_WINDOW: u64 = 1 << 16;
const MAX_GROUPS: usize = 1024;
const MAX_EVENTS: usize = 4096;
const MAX_BYTES: usize = 64 * 1024 * 1024;

/// A wakeup's immutable hash input within one logical place.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
pub enum KeySelector {
    RowId,
    DeclaredColumn(String),
}

pub fn group_limit(requested: u32) -> usize { request_limit(requested, MAX_GROUPS) }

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
        let at = |cursor: &Self| (cursor.version().0, cursor.ordinal().map(NonZeroU64::get));
        cursor_order::cursor_order(at(self), at(other))
    }
}

impl PartialOrd for ChangeCursor {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

/// The changes at the start of its range that a firing gives up, because the writer cannot name them. Whoever states it
/// never consumed them, and the record of the firing keeps the statement.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct LostHistory {
    /// The last version given up.
    pub through: Version,
    /// Why the writer cannot name the changes of that version.
    pub reason: LossReason,
}

/// Why something is lost. A version whose changes a writer cannot name has one reason, the first of these that holds.
/// [`Self::Erased`] is no reason of a version.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum LossReason {
    /// It is below the raised history floor, or below the oldest edits that the head retains of the instant series.
    BelowFloor,
    /// The database inherits it from the parent it was forked from, whose line signed it.
    Inherited,
    /// It was committed before this line began to sign its row addresses.
    Unsigned,
    /// An erase took something of the table that nobody can name any more. The loss says neither how much nor of which place.
    /// It is told to a whole enrollment, whose handler rebuilds at a cut no earlier than `through`.
    Erased,
}

/// A loss, and whoever it is told to.
///
/// One wake holds it. A later loss joins the one that is still owed, and the larger `through` stands. It is settled once, by a
/// firing that names exactly that `through`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lost {
    pub what: LostHistory,
    pub to: LostTo,
}

/// Whoever a loss is told to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LostTo {
    /// One place of a wakeup, or one lane of it.
    Lane(WakeupLaneAddress),
    /// Every place of one enrollment, because no place can be named.
    Enrollment(uuid::Uuid),
}

impl LossReason {
    const ALL: [Self; 4] = [Self::BelowFloor, Self::Inherited, Self::Unsigned, Self::Erased];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BelowFloor => "below-floor",
            Self::Inherited => "inherited",
            Self::Unsigned => "unsigned",
            Self::Erased => "erased",
        }
    }
}

impl LostHistory {
    /// What the wake of a whole enrollment holds in `slots`.
    pub fn owed_by_enrollment(slots: &Slots) -> Option<Self> {
        slots.wake_observed_through().map(|through| Self { through: Version(through), reason: LossReason::Erased })
    }

    /// Refuses a firing that does not name exactly this loss of its enrollment, and names it.
    pub fn require_settled_by(self, through: Version) -> Result<()> {
        if settles(self.through.0, through.0) { return Ok(()); }
        Err(self.named_in(Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(),
            "The firing does not name what its enrollment lost")))
    }

    /// Names in a refusal what the caller has to give up to get past it.
    pub fn named_in(self, refusal: Anomaly) -> Anomaly {
        refusal.with_context("lost-through", self.through.0.into()).with_context("lost-reason", self.reason.as_str().into())
    }

    pub fn of_anomaly(refusal: &Anomaly) -> Option<Self> {
        let reason = refusal.context.get("lost-reason")?.as_str()?;
        Some(Self {
            through: Version(refusal.context.get("lost-through")?.as_u64()?),
            reason: LossReason::ALL.into_iter().find(|known| known.as_str() == reason)?,
        })
    }
}

/// What the start of a feed page leaves out of its range. A page always says one of the three, and a reader never takes
/// silence for the first.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeftOut {
    /// The page holds every change that its interests select.
    Nothing,
    /// Nobody can name the changes through this version. The reader rebuilds through it, and the page holds what follows.
    Lost(LostHistory),
    /// The page leaves changes out, and no version is recorded from which one could name them all. The page names none.
    /// The reader rebuilds at a cut of its own that is no earlier than the page's end.
    Unrecorded,
}

impl LeftOut {
    /// The statement of a page that two scans made: it leaves out what either of them does.
    pub fn with(self, other: Self) -> Self {
        match standing(self.gap(), other.gap()) {
            Side::Left => self,
            Side::Right => other,
        }
    }

    fn gap(self) -> Gap {
        match self {
            Self::Nothing => Gap::Nothing,
            Self::Lost(lost) => Gap::Through(lost.through.0),
            Self::Unrecorded => Gap::Unrecorded,
        }
    }
}

impl WriterChangeCursor {
    pub fn unconsumed(self) -> Bound<(Version, [u8; 32])> {
        Bound::Excluded((self.version(), self.last_receipt()))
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
    pub fn event_limit(self) -> usize { request_limit(self.events, MAX_EVENTS) }
    pub fn byte_limit(self) -> usize { request_limit(self.bytes, MAX_BYTES) }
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
    Expired(ExpiredFeed),
}

/// No page can follow the cursor. A reader of every row is told why, and a reader of labels only that it reads anew
/// ([`FeedEnd`]). A restore that it missed stands beside each of them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExpiredFeed {
    pub end: FeedEnd,
    /// The time of the commit that `end` names. `None` if that commit keeps none, and for a reader of labels.
    pub time: Option<Timestamp>,
    /// The newest restore whose marker lies at or below that commit.
    pub last_restore: Option<LastRestore>,
}

/// A restore to `cap` whose marker is the commit `at`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LastRestore {
    pub cap: Version,
    pub at: Version,
    pub cap_time: Option<Timestamp>,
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
    let complete = cursor_order::complete_through(through.0, partial).map(Version);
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
    /// Not stated for anything but a put.
    pub replaced: Replaced,
    pub change: RowChange,
}

/// A change as one interest is given it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selected<Image = Row> {
    pub change: RowChange<Image>,
    pub replaced: Replaced,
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

/// What an embedded feed answers under a cursor pin. A consumer goes on from each without reading an error code.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HeldFeed {
    Read(PinnedChanges),
    /// The pin expired, was released, or another enrollment took its name. That says nothing of the cursor, so the consumer
    /// enrolls again there.
    Lapsed,
    /// The cursor lies before `floor`, where the pin or the retained history starts. The consumer reads the table again.
    Before { floor: Version },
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
        let inside = rtdb_history::basis::UndoneSpan { cap, marker }.contains(after);
        match delivery::restore_step(after, upper, cap, marker, inside) {
            delivery::RestoreStep::Inside => return FeedWindow::Restored(restore),
            delivery::RestoreStep::AtCap => { at_cap.get_or_insert(restore); }
            delivery::RestoreStep::Through(end) => upper = end,
        }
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
    let mut numbers = BTreeMap::new();
    let rows: Vec<_> = groups.iter_mut().flat_map(|group| group.events.iter_mut()).map(|event| key(event).map(|key| {
        let next = numbers.len();
        *numbers.entry(key).or_insert(next)
    })).collect();
    let mut keep = last_of_each(&rows).into_iter();
    for group in groups.iter_mut() { group.events.retain(|_| keep.next().unwrap_or(true)); }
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
    /// An event that names no row. A feed answers it and stores none. A snapshot stores an action by its place in this list, so it stays.
    ErasedAddress,
    Schema,
}

pub fn series_event_bytes(edit: &crate::instant::Edit) -> usize {
    let payload = match &edit.op {
        crate::instant::Op::Put(sample) => sample.value.len() + sample.label.len()
            + sample.units.iter().map(|unit| changes_step::series_unit_entry_bytes(unit.len())).sum::<usize>(),
        crate::instant::Op::Point(_) | crate::instant::Op::Span { .. } => 0,
    };
    changes_step::series_event_total_bytes(
        edit.table.schema.len(),
        edit.table.name.len(),
        edit.place.len(),
        edit.series_id.len(),
        edit.key_payload.len(),
        edit.label.len(),
        payload,
    )
}

/// A put retracts the previous sample and then appends. Closing the appended
/// sample removes only its image. The original point and ordinal still apply.
pub fn purge_series_event(edit: &mut crate::instant::Edit, closed: impl Fn(&rtdb_value::key_id::KeyId) -> bool) {
    if let crate::instant::Op::Put(sample) = &edit.op && sample.is_erased(closed) { edit.forget_key(); }
}

pub fn admits_series_event(edit: &crate::instant::Edit, scope: &rtdb_value::scope::ScopeFilter,
    visibility: Option<&rtdb_value::scope::ScopeTagColumn>,
) -> bool {
    scope.for_table(visibility.is_some()).admits(series_label(edit, visibility))
}

/// The label that a series edit is read under, `None` for a table without a visibility.
pub fn series_label<'a>(edit: &'a crate::instant::Edit, visibility: Option<&rtdb_value::scope::ScopeTagColumn>) -> Option<&'a [u8]> {
    visibility.map(|v| if v.column == crate::model::PLACE { edit.place.as_slice() } else { edit.label.as_slice() })
}

/// The rows that `scope` reads of a table that a label governs or not.
pub fn erase_reader(scope: &rtdb_value::scope::ScopeFilter, governed: bool) -> Reader {
    use rtdb_value::scope::RowAccess;

    let (tag, empty) = match scope.for_table(governed) {
        RowAccess::All => (RowAccessTag::All, false),
        RowAccess::Hidden => (RowAccessTag::Hidden, false),
        RowAccess::Labels(labels) => (RowAccessTag::Labels, labels.is_empty()),
    };
    match changes_step::erase_reader_tag(tag, empty) {
        EraseReaderTag::Every => Reader::Every,
        EraseReaderTag::Nothing => Reader::Nothing,
        EraseReaderTag::Labels => Reader::Labels,
    }
}

/// Whether the reader reads an erased row of `place`, and whether it may have read it. `recorded` says whether a label that
/// the erase left behind is one that the reader reads, and is `None` where the erase left none.
pub fn reads_erased_row(
    scope: &rtdb_value::scope::ScopeFilter, visibility: Option<&rtdb_value::scope::ScopeTagColumn>, place: &[u8], recorded: Option<bool>,
) -> (bool, bool) {
    let by_place = visibility.is_some_and(|label| label.column == crate::model::PLACE);
    let place_admitted = by_place && scope.for_table(true).admits(Some(place));
    let remains = match changes_step::erased_row_remains_tag(by_place, place_admitted, recorded) {
        RemainsTag::Place(ok) => Remains::Place(ok),
        RemainsTag::Recorded(names) => Remains::Recorded(names),
        RemainsTag::Unknown => Remains::Unknown,
    };
    read_erased(erase_reader(scope, visibility.is_some()), remains)
}

/// The same of an erased sample. The erase leaves its table alone, because its place and its label can name a person. So any
/// reader of labels may hold the sample.
pub fn reads_erased_sample(
    scope: &rtdb_value::scope::ScopeFilter, visibility: Option<&rtdb_value::scope::ScopeTagColumn>,
) -> (bool, bool) {
    read_erased(erase_reader(scope, visibility.is_some()), Remains::Unknown)
}

/// Whether an answer ends because an erase removed a row of `place`: its reader may hold the row. Another reader is told
/// nothing.
pub fn may_hold_erased(
    scope: &rtdb_value::scope::ScopeFilter, visibility: Option<&rtdb_value::scope::ScopeTagColumn>, place: &[u8], recorded: Option<bool>,
) -> bool {
    let (reads, may_read) = reads_erased_row(scope, visibility, place, recorded);
    erase_notice(ErasedRow { reads, may_read, starts_empty: false, named: false }) == EraseNotice::End
}

impl<Image> ChangeAction<Image> {
    fn tag(&self) -> ChangeActionTag {
        match self {
            Self::InstantSeries(_) => ChangeActionTag::InstantSeries,
            Self::Put(_) => ChangeActionTag::Put,
            Self::Touched => ChangeActionTag::Touched,
            Self::Delete => ChangeActionTag::Delete,
            Self::Erased => ChangeActionTag::Erased,
            Self::ErasedAddress => ChangeActionTag::ErasedAddress,
            Self::Schema => ChangeActionTag::Schema,
        }
    }
}

enum MatchingPrecheck<Image> {
    Skip,
    Emit(Selected<Image>),
    Continue(RowChange<Image>),
}

fn put_masked_for_id(origin: PutOrigin, selection: &Selection, id: &[u8]) -> bool {
    origin.masked() && selection.filter.as_ref().is_none_or(|filter| filter.may_match_id(id))
}

impl<Image> RowChange<Image> {
    /// Point changes can be applied as a whole-row replacement or removal.
    pub fn coalescing_key(&mut self) -> Option<Vec<u8>> {
        self.before.clear();
        changes_step::coalescing_key_applicable(self.action.tag())
            .then(|| rtdb_value::place::row_key(&self.place, &self.id))
    }

    fn matching_erased_address(mut self, visible: bool) -> MatchingPrecheck<Image> {
        self.place.clear();
        self.id.clear();
        self.before.clear();
        if visible {
            MatchingPrecheck::Emit(Selected { change: self, replaced: Replaced::NotStated })
        } else {
            MatchingPrecheck::Skip
        }
    }

    fn matching_precheck(self, selection: &Selection, visible: bool) -> MatchingPrecheck<Image> {
        // An erased address that has lost its place can lie in any place that the selection takes.
        let tag = self.action.tag();
        let anywhere = changes_step::matching_is_anywhere(tag, self.place.is_empty());
        if !changes_step::matching_table_and_place_admitted(
            selection.table == self.table,
            anywhere,
            selection.admits_place(&self.place),
        ) {
            return MatchingPrecheck::Skip;
        }
        if matches!(tag, ChangeActionTag::ErasedAddress) {
            return self.matching_erased_address(visible);
        }
        let excludes = selection.filter.as_ref().is_some_and(|filter| !filter.may_match_id(&self.id));
        if changes_step::matching_ids_delete_skipped(
            selection.projection == ChangeProjection::Ids,
            matches!(tag, ChangeActionTag::Delete),
            excludes,
        ) {
            return MatchingPrecheck::Skip;
        }
        MatchingPrecheck::Continue(self)
    }

    fn check_end_admitted(&self, visible: bool, ended: bool, valid: ValidSelect) -> Option<()> {
        let non_del = changes_step::end_action_is_unfiltered_non_delete(
            valid == ValidSelect::All,
            matches!(self.action, ChangeAction::Delete),
        );
        told_of_end(visible, ended, non_del).then_some(())
    }

    fn finalize_matched(mut self, selection: &Selection, replaced: Replaced) -> Selected<Image> {
        if changes_step::matching_clears_before(selection.projection == ChangeProjection::Ids, self.action.tag()) {
            self.before.clear();
        }
        Selected { change: self, replaced }
    }

    /// Match only the admitted, masked images. Projection follows both predicate evaluations.
    ///
    /// A put that no longer matches still ends what it replaced (`RTDB.Read.FeedTold`). A row that expired unswept before
    /// `at` ends as a delete that shows no image of it. Where an erase hides a replaced image from a reader of every row
    /// (`PutOrigin::masked`), the image may have matched, so the row ends as erased, by its name and without an image. The same
    /// reader hears the name from the marker of that erase, which also puts again each slice that the row still holds.
    fn matching(
        self, selection: &Selection, valid: ValidSelect, visible: bool, at: i64, origin: PutOrigin,
        row: impl Fn(&Image) -> &Row,
    ) -> Option<Selected<Image>> {
        let this = match self.matching_precheck(selection, visible) {
            MatchingPrecheck::Skip => return None,
            MatchingPrecheck::Emit(selected) => return Some(selected),
            MatchingPrecheck::Continue(this) => this,
        };
        this.matching_body(selection, valid, visible, at, origin, row)
    }

    fn matching_body(
        mut self, selection: &Selection, valid: ValidSelect, visible: bool, at: i64, origin: PutOrigin,
        row: impl Fn(&Image) -> &Row,
    ) -> Option<Selected<Image>> {
        let selects = |image: &Image| {
            let row = row(image);
            valid.admits(&row.valid) && selection.matches(row)
        };
        let held = self.before.len();
        self.before.retain(selects);
        let ended = !self.before.is_empty();
        let selected = self.before.len();
        self.before.retain(|image| row(image).live_at(at));
        let replaced = if let ChangeAction::Put(after) = &self.action {
            let shown = visible && selects(after) && row(after).live_at(at);
            let masked = put_masked_for_id(origin, selection, &self.id);
            let told = told_of_put(PutSeen { shown, ended, masked });
            self.apply_put_told(told, selection, origin, held, selected)?
        } else {
            self.check_end_admitted(visible, ended, valid)?;
            Replaced::NotStated
        };
        Some(self.finalize_matched(selection, replaced))
    }

    fn apply_put_told(
        &mut self,
        told: PutTold,
        selection: &Selection,
        origin: PutOrigin,
        held: usize,
        selected: usize,
    ) -> Option<Replaced> {
        let mut replaced = Replaced::NotStated;
        match told {
            PutTold::Put if selection.projection == ChangeProjection::Ids => self.action = ChangeAction::Touched,
            PutTold::Put => replaced = replaced::replaced(origin, held, selected, self.before.len()),
            PutTold::Delete => self.action = ChangeAction::Delete,
            PutTold::Erased => self.action = ChangeAction::Erased,
            PutTold::Nothing => return None,
        }
        Some(replaced)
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

fn incomplete_history_error() -> Anomaly {
    Anomaly::from_code(
        Kind::NotFound(NotFoundKind::IncompleteHistory).code(),
        "A projected change lacks required image evidence",
    )
}

fn project_selected_columns(
    row: &Row,
    names: &BTreeSet<String>,
    selection: &Selection,
    def: Option<&TableDef>,
) -> Result<BTreeMap<String, Value>> {
    let def = def.filter(|def| def.table == selection.table).ok_or_else(incomplete_history_error)?;
    names.iter().map(|name| {
        let column = def.column(name).ok_or_else(incomplete_history_error)?;
        let value = match row.columns.get(name) { Some(v) => v, None => &Value::Null };
        if !changes_step::projected_cell_valid(column.nullable, value.is_null(), column.ty.holds(value)) {
            return Err(incomplete_history_error());
        }
        Ok((name.clone(), value.clone()))
    }).collect()
}

fn project_one_image<'a, Image: Borrow<Row>, Output: From<Row> + Clone>(
    image: Image,
    selection: &'a Selection,
    def: Option<&TableDef>,
    full: &impl Fn(Image) -> Output,
    images: &mut Option<&mut ProjectedImages<'a, Output>>,
) -> Result<Output> {
    let row: &Row = image.borrow();
    let key = (&selection.projection, std::ptr::from_ref(row));
    if let Some(shared) = images.as_ref().and_then(|images| images.get(&key)) {
        return Ok(shared.clone());
    }
    let columns = match &selection.projection {
        ChangeProjection::Ids => return Err(incomplete_history_error()),
        ChangeProjection::Full if row.units.is_empty() => return Ok(full(image)),
        ChangeProjection::Full => row.columns.clone(),
        ChangeProjection::Columns(names) => project_selected_columns(row, names, selection, def)?,
    };
    let projected = Output::from(Row {
        id: row.id.clone(), place: row.place.clone(), valid: row.valid, expires: row.expires,
        units: BTreeSet::new(), columns,
    });
    if let Some(images) = images { images.insert(key, projected.clone()); }
    Ok(projected)
}

fn project_series_action<Output>(mut edit: crate::instant::Edit, projection: &ChangeProjection) -> ChangeAction<Output> {
    if *projection == ChangeProjection::Ids { return ChangeAction::Touched; }
    if let crate::instant::Op::Put(sample) = &mut edit.op { sample.units.clear(); }
    ChangeAction::InstantSeries(edit)
}

fn project_change_action<'a, Image: Borrow<Row>, Output: From<Row> + Clone>(
    action: ChangeAction<Image>,
    selection: &'a Selection,
    def: Option<&TableDef>,
    full: &impl Fn(Image) -> Output,
    images: &mut Option<&mut ProjectedImages<'a, Output>>,
) -> Result<ChangeAction<Output>> {
    match action {
        ChangeAction::InstantSeries(edit) => Ok(project_series_action(edit, &selection.projection)),
        ChangeAction::Put(row) => Ok(ChangeAction::Put(project_one_image(row, selection, def, full, images)?)),
        ChangeAction::Touched => Ok(ChangeAction::Touched),
        ChangeAction::Delete => Ok(ChangeAction::Delete),
        ChangeAction::Erased => Ok(ChangeAction::Erased),
        ChangeAction::ErasedAddress => Ok(ChangeAction::ErasedAddress),
        ChangeAction::Schema => Ok(ChangeAction::Schema),
    }
}

impl<Image: Borrow<Row>> RowChange<Image> {
    /// Apply identical admission and image semantics to owned and shared changes.
    pub fn select_valid<Output: From<Row> + Clone>(
        self, selection: &Selection, valid: ValidSelect, visible: bool, at: i64,
        def: Option<&TableDef>, origin: PutOrigin, full: impl Fn(Image) -> Output,
    ) -> Result<Option<Selected<Output>>> {
        self.select_valid_with(selection, valid, visible, at, def, origin, full, None)
    }

    fn check_select_complete(&self, selection: &Selection, valid: ValidSelect, origin: PutOrigin) -> Result<()> {
        let is_columns = matches!(selection.projection, ChangeProjection::Columns(_));
        if changes_step::series_projection_incomplete(
            matches!(self.action, ChangeAction::InstantSeries(_)),
            valid == ValidSelect::All,
            selection.filter.is_some(),
            is_columns,
        ) {
            return Err(incomplete_history_error());
        }
        if changes_step::masked_columns_incomplete(
            origin.masked(),
            is_columns,
            selection.table == self.table,
            selection.admits_place(&self.place),
        ) {
            return Err(incomplete_history_error());
        }
        Ok(())
    }

    fn select_valid_with<'a, Output: From<Row> + Clone>(
        self, selection: &'a Selection, valid: ValidSelect, visible: bool, at: i64,
        def: Option<&TableDef>, origin: PutOrigin, full: impl Fn(Image) -> Output,
        mut images: Option<&mut ProjectedImages<'a, Output>>,
    ) -> Result<Option<Selected<Output>>> {
        self.check_select_complete(selection, valid, origin)?;
        let Some(Selected { change, replaced }) = self.matching(selection, valid, visible, at, origin, |image| image.borrow()) else {
            return Ok(None);
        };
        let before = change.before.into_iter()
            .map(|img| project_one_image(img, selection, def, &full, &mut images))
            .collect::<Result<_>>()?;
        let action = project_change_action(change.action, selection, def, &full, &mut images)?;
        Ok(Some(Selected {
            replaced,
            change: RowChange { table: change.table, place: change.place, id: change.id, before, action },
        }))
    }
}

impl RowChange<Arc<Row>> {
    /// Share the projected payload across interests on one admitted touch.
    /// Keep the originals alive for the lifetime of the cache and match each selection on them.
    pub fn shared_selection<'a>(
        &'a self, visible: bool, at: i64, def: Option<&'a TableDef>, origin: PutOrigin,
    ) -> impl FnMut(&'a Selection, ValidSelect) -> Result<Option<Selected<Arc<Row>>>> + 'a {
        let mut images = BTreeMap::new();
        move |selection, valid| {
            self.clone().select_valid_with(selection, valid, visible, at, def, origin,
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
    let mut prior = PriorSlices::new((replaced.from, changes_step::valid_end_bound(replaced.to)));
    let mut images = Vec::new();
    for (valid, image) in edits {
        let shown = prior.take((valid.from, changes_step::valid_end_bound(valid.to)), image.is_some());
        if let Some(image) = image {
            images.extend(shown.into_iter().map(|(from, to)| {
                (ValidTime::stored(from, to), image.clone())
            }));
        }
        if prior.settled() { break; }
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

impl<T> ErasedEdit<T> {
    /// Whether this version still holds its slice of valid time, and there whether it shows its image. None where the erase
    /// removed it with everything below it.
    pub fn holds(&self) -> Option<bool> { after_erase::after_erase(self.gone, self.masked, self.put) }
}

/// Every slice of valid time a key still holds after an erase, over its history newest first. An erase marker clears the
/// key over all valid time, so a follower holds the key's rows again only once each of these is put after the marker
/// (`RTDB.Read.EraseRepair`).
pub fn surviving_slices<T: Clone>(edits: impl IntoIterator<Item = ErasedEdit<T>>) -> Vec<(ValidTime, T)> {
    prior_images(edits.into_iter().filter_map(|edit| {
        edit.holds().map(|stands| (edit.valid, stands.then_some(edit.image)))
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
    timeline: Timeline,
}

impl HistoryWindow {
    /// The window a read selecting `valid` asks for.
    pub fn of(valid: ValidSelect) -> Self {
        let slice = valid.section_window();
        Self::between(slice.from, slice.to)
    }

    /// The window `[from, to)`; an empty one is settled at once.
    pub fn between(from: i64, to: i64) -> Self {
        Self { from, to, timeline: Timeline::new() }
    }

    /// Every valid instant.
    pub fn always() -> Self { Self::between(i64::MIN, i64::MAX) }

    /// Takes the next older version of the row, valid over `valid`, or an erase of the whole row, and answers whether
    /// the history is now settled for the window.
    pub fn take(&mut self, valid: ValidTime, erases: bool) -> bool {
        self.timeline.take(Edit { lo: valid.from, hi: changes_step::valid_end_bound(valid.to), shows: false, erases });
        self.settled()
    }

    pub fn settled(&self) -> bool { self.timeline.settled(self.from, self.to) }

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
    let cap = changes_step::visible_history_effective_limit(limit);
    HistoryWindow::needed(window, edits.into_iter().take(cap).map(|valid| (valid, false)))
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
///
/// `window_step` decides which versions those are, given the index's answers.
pub fn window_closure(index: &impl ValidTimeIndex, from: i64, to: i64) -> BTreeSet<usize> {
    let meeting = meeting_spans(index, from, to);
    let (before, after) = window_step::edges(&meeting, from, to);
    let bound = |edge: Option<WindowEdge>| edge.and_then(|edge| edge.bound(index));
    window_step::kept(&meeting, bound(before), bound(after), from, to).into_iter().collect()
}

fn meeting_spans(index: &impl ValidTimeIndex, from: i64, to: i64) -> Vec<(usize, (i64, i64))> {
    index.meeting(from, to).into_iter().map(|position| (position, span(index.valid(position)))).collect()
}

/// A valid time as `(start, end)`: one without an end ends at `i64::MAX`.
pub fn span(valid: ValidTime) -> (i64, i64) { (valid.from, changes_step::valid_end_bound(valid.to)) }

impl WindowEdge {
    /// The newer version that bounds the slice, as `index` answers it.
    pub fn bound(&self, index: &impl ValidTimeIndex) -> Option<usize> {
        match self.side {
            EdgeSide::Before => index.latest_newer_end(self.position, self.from, self.to),
            EdgeSide::After => index.earliest_newer_start(self.position, self.from, self.to),
        }
    }
}

/// The edges of the window that the slices showing at it cross ([`window_closure`]), the earlier first. Every version
/// meeting the window must be in `index` for the edges to be exact.
pub fn window_edges<I: ValidTimeIndex>(index: &I, from: i64, to: i64) -> impl Iterator<Item = WindowEdge> + use<I> {
    let (before, after) = window_step::edges(&meeting_spans(index, from, to), from, to);
    before.into_iter().chain(after)
}

/// A row's versions newest first, answered by examining each: a store that holds them all in memory reads them so, and
/// an index of one must agree with it.
pub struct ScannedVersions(Vec<(i64, i64)>);

impl FromIterator<ValidTime> for ScannedVersions {
    fn from_iter<I: IntoIterator<Item = ValidTime>>(versions: I) -> Self { Self(versions.into_iter().map(span).collect()) }
}

impl ScannedVersions {
    pub fn meets(valid: ValidTime, from: i64, to: i64) -> bool { window_step::within(span(valid), from, to) }
    /// The valid time of the version at `position`, as `(start, end)`.
    #[allow(clippy::indexing_slicing, reason = "A position comes from `meeting` over these same versions.")]
    pub fn span(&self, position: usize) -> (i64, i64) { self.0[position] }
}

impl ValidTimeIndex for ScannedVersions {
    fn valid(&self, position: usize) -> ValidTime {
        let (from, to) = self.span(position);
        ValidTime::stored(from, to)
    }
    fn meeting(&self, from: i64, to: i64) -> Vec<usize> {
        window_step::meeting(&self.0, from, to).into_iter().map(|(position, _)| position).collect()
    }
    fn earliest_newer_start(&self, than: usize, from: i64, to: i64) -> Option<usize> {
        window_step::earliest_start(&self.0, than, from, to)
    }
    fn latest_newer_end(&self, than: usize, from: i64, to: i64) -> Option<usize> {
        window_step::latest_end(&self.0, than, from, to)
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
        assert!(delete(b"a").matching(&selection, ValidSelect::All, true, 0, PutOrigin::Unstated, |row| row).is_none());
        assert!(delete(b"m").matching(&selection, ValidSelect::All, true, 0, PutOrigin::Unstated, |row| row).is_some());
        assert!(delete(b"m").matching(&selection, ValidSelect::All, false, 0, PutOrigin::Unstated, |row| row).is_none());
        let erased = RowChange { action: ChangeAction::ErasedAddress, ..delete(b"a") };
        assert!(erased.matching(&selection, ValidSelect::All, true, 0, PutOrigin::Unstated, |row| row).unwrap().change.id.is_empty());
        selection.filter = Some(Filter::Or(vec![lower, field]));
        assert!(delete(b"a").matching(&selection, ValidSelect::All, true, 0, PutOrigin::Unstated, |row| row).is_some());
        selection.filter = Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"m".to_vec()) });
        assert!(delete(b"a").matching(&selection, ValidSelect::All, true, 0, PutOrigin::Unstated, |row| row).is_none());
        assert!(delete(b"m").matching(&selection, ValidSelect::All, true, 0, PutOrigin::Unstated, |row| row).is_some());
    }

    #[test]
    fn a_put_that_leaves_the_selection_ends_an_expired_or_masked_predecessor() {
        let table = TableName::new("app", "offers").unwrap();
        let row = |title: &str, expires| Row {
            id: b"m".to_vec(), place: b"shop".to_vec(), valid: ValidTime::ALWAYS, expires,
            units: BTreeSet::new(), columns: [("title".into(), Value::Utf8(title.into()))].into(),
        };
        let put = |before: Vec<Row>| RowChange {
            table: table.clone(), place: b"shop".to_vec(), id: b"m".to_vec(), before, action: ChangeAction::Put(row("new", None)),
        };
        let selection = |projection, column, value| Selection {
            table: table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), projection,
            filter: Some(Filter::Compare { column, op: Compare::Eq, value }),
        };
        for projection in [ChangeProjection::Full, ChangeProjection::Ids] {
            let left = selection(projection.clone(), Column::Field("title".into()), Value::Utf8("old".into()));
            let select = |change: RowChange, masked| {
                change.matching(&left, ValidSelect::All, true, 10, PutOrigin::Written { masked }, |row| row).map(|selected| selected.change)
            };

            let expired = select(put(vec![row("old", Some(5))]), false).unwrap();
            assert_eq!((expired.action, expired.id, expired.before), (ChangeAction::Delete, b"m".to_vec(), Vec::new()));
            assert!(select(put(vec![row("other", Some(5))]), false).is_none());

            let masked = select(put(Vec::new()), true).unwrap();
            assert_eq!(masked.action, ChangeAction::Erased);
            assert_eq!((masked.place, masked.id, masked.before), (b"shop".to_vec(), b"m".to_vec(), Vec::new()));
            assert!(select(put(Vec::new()), false).is_none());

            let elsewhere = selection(projection, Column::Id, Value::Id(b"a".to_vec()));
            assert!(put(Vec::new()).matching(&elsewhere, ValidSelect::All, true, 10, PutOrigin::Written { masked: true }, |row| row).is_none());
        }
    }

    #[test]
    fn a_put_says_what_became_of_the_images_it_replaces() {
        let table = TableName::new("app", "offers").unwrap();
        let row = |title: &str, expires| Row {
            id: b"m".to_vec(), place: b"shop".to_vec(), valid: ValidTime::ALWAYS, expires,
            units: BTreeSet::new(), columns: [("title".into(), Value::Utf8(title.into()))].into(),
        };
        let mut selection = Selection {
            table: table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), projection: ChangeProjection::Full,
            filter: Some(Filter::Compare { column: Column::Field("title".into()), op: Compare::Eq, value: Value::Utf8("lamp".into()) }),
        };
        let put = |before: Vec<Row>| RowChange {
            table: table.clone(), place: b"shop".to_vec(), id: b"m".to_vec(), before, action: ChangeAction::Put(row("lamp", None)),
        };
        let says = |selection: &Selection, before, origin| {
            put(before).matching(selection, ValidSelect::All, true, 10, origin, |row| row).unwrap().replaced
        };
        let written = PutOrigin::Written { masked: false };
        let (lamp, late, desk) = (row("lamp", None), row("lamp", Some(5)), row("desk", None));
        for (before, told) in [
            (vec![], Replaced::Nothing),
            (vec![lamp.clone()], Replaced::Shown),
            (vec![lamp.clone(), late.clone(), desk.clone()], Replaced::Expired),
            (vec![lamp.clone(), desk], Replaced::Unselected),
        ] {
            assert_eq!(says(&selection, before.clone(), written), told);
            assert_eq!(says(&selection, before.clone(), PutOrigin::Written { masked: true }), Replaced::Masked);
            assert_eq!(says(&selection, before, PutOrigin::Unstated), Replaced::NotStated);
        }
        assert_eq!(says(&selection, vec![], PutOrigin::Again), Replaced::PutAgain);
        selection.projection = ChangeProjection::Ids;
        assert_eq!(says(&selection, vec![lamp], written), Replaced::NotStated, "a keys-only change is no put");
    }

    #[test]
    fn missing_required_cells_refuse_but_a_declared_null_keeps_its_slice() {
        use crate::model::{ColumnDef, ColumnType};

        let table = TableName::new("app", "products").unwrap();
        let mut def = TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "title".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: Vec::new(), valid_mode: true.into(), expires: true, place_by: None, domain: None, rewind_exempt: false,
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
            &selection, ValidSelect::At(5), true, 6, Some(def), PutOrigin::Unstated, std::convert::identity,
        );
        assert!(select(&def).is_err());
        def.columns[0].nullable = true;
        let delete = select(&def).unwrap().unwrap().change;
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
            indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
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
        let mut select = change.shared_selection(true, 0, Some(&def), PutOrigin::Written { masked: false });
        let first = select(&selection, ValidSelect::All).unwrap().unwrap().change;
        let second = select(&selection, ValidSelect::All).unwrap().unwrap().change;
        let exit = select(&leaving, ValidSelect::All).unwrap().unwrap().change;
        let all = select(&full, ValidSelect::All).unwrap().unwrap().change;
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
            let window = ValidTime::stored(slice.from, slice.to);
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
            let kept = window_closure(&history.iter().copied().collect::<ScannedVersions>(), slice.from, slice.to);
            assert_eq!(
                meeting(images(&history, &|at| kept.contains(&at)), slice.from, slice.to),
                meeting(images(&history, &|_| true), slice.from, slice.to),
                "history {history:?} read over {select:?} kept {kept:?}",
            );
        }

        // An hourly timeline over a base, newest first: a read at any hour examines a few versions.
        let mut timeline: Vec<_> = (0..50_000i64).rev().map(|hour| ValidTime { from: hour * 10, to: Some(hour * 10 + 5) }).collect();
        timeline.push(ValidTime::ALWAYS);
        let timeline: ScannedVersions = timeline.into_iter().collect();
        for at in [7, 12_345, 499_993, 499_990, 600_000] {
            let kept = window_closure(&timeline, at, at + 1);
            assert!(kept.len() <= 3, "a read at {at} examines {kept:?}");
        }
    }

}
