//! Typed row events and the projection shared by hosted and embedded feeds.

use std::{borrow::Borrow, collections::{BTreeMap, BTreeSet}, num::NonZeroU64, ops::Bound, sync::Arc};

use rtdb_value::{coord::{Cut, TimedCut, Version}, timestamp::Timestamp};

use rtdb_value::error::{Anomaly, Kind, NotFoundKind, Result};
use rtdb_index::derive::{cover, uncovered};
use crate::{filter::ValidSelect, interest::{ChangeProjection, Selection}, model::{Row, TableDef, TableName, ValidTime, Value}};

mod transition;
pub use transition::{ChangeTransition, transition_binding, transition_columns, transition_image};
mod hash_range;
pub use hash_range::KeyedSelection;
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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
        if cap < after && after < marker { return FeedWindow::Restored(restore); }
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowChange<Image = Row> {
    pub table: TableName,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    /// Readable prior images over the valid-time slices replaced by this event.
    pub before: Vec<Image>,
    pub action: ChangeAction<Image>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChangeAction<Image = Row> {
    Put(Image),
    Touched,
    Delete,
    Erased,
    /// An admitted receipt whose removed image is masked. The selected change has no row address.
    ErasedAddress,
    Schema,
}

impl<Image> RowChange<Image> {
    /// Point changes can be applied as a whole-row replacement or removal.
    pub fn coalescing_key(&mut self) -> Option<Vec<u8>> {
        self.before.clear();
        match self.action {
            ChangeAction::Put(_) | ChangeAction::Touched | ChangeAction::Delete | ChangeAction::Erased =>
                Some(rtdb_value::place::row_key(&self.place, &self.id)),
            ChangeAction::ErasedAddress | ChangeAction::Schema => None,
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
    let mut covered = Vec::new();
    let mut images = Vec::new();
    for (valid, image) in edits {
        let lo = valid.from.max(replaced.from);
        let hi = valid.to.unwrap_or(i64::MAX).min(replaced_end);
        if lo >= hi { continue; }
        if let Some(image) = image {
            images.extend(uncovered(&covered, lo, hi).into_iter().map(|(from, to)| {
                (ValidTime { from, to: (to != i64::MAX).then_some(to) }, image.clone())
            }));
        }
        cover(&mut covered, lo, hi);
        if covered.as_slice() == [(replaced.from, replaced_end)] { break; }
    }
    images
}

/// Counts the newest-first prefix of `edits` needed to cover `ValidTime::ALWAYS`,
/// stopping early once `limit` edits have been examined without settling.
/// Any older edit beyond the returned count is completely superseded in every valid
/// instant and cannot affect `prior_images(..., ValidTime::ALWAYS)`.
pub fn visible_history_len(
    edits: impl IntoIterator<Item = ValidTime>,
    limit: usize,
) -> usize {
    let mut iter = edits.into_iter();
    let Some(first) = iter.next() else { return 0; };
    if first == ValidTime::ALWAYS || limit <= 1 {
        return 1;
    }
    let mut covered = Vec::new();
    let mut count = 1usize;
    let lo = first.from;
    let hi = first.to.unwrap_or(i64::MAX);
    if lo < hi {
        cover(&mut covered, lo, hi);
        if covered.as_slice() == [(i64::MIN, i64::MAX)] {
            return 1;
        }
    }
    for valid in iter {
        count += 1;
        let lo = valid.from;
        let hi = valid.to.unwrap_or(i64::MAX);
        if lo < hi {
            cover(&mut covered, lo, hi);
            if covered.as_slice() == [(i64::MIN, i64::MAX)] {
                break;
            }
        }
        if count >= limit {
            break;
        }
    }
    count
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
            indexes: Vec::new(), valid_time: true, expires: true, place_by: None, domain: None,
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
            indexes: Vec::new(), valid_time: false, expires: false, place_by: None, domain: None,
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
        assert_eq!(visible_history_len(std::iter::empty(), 10), 0);

        let overwrites = std::iter::repeat_n(ValidTime::ALWAYS, 2_000);
        assert_eq!(visible_history_len(overwrites, 1_025), 1);
        assert_eq!(visible_history_len([ValidTime::ALWAYS], 0), 1);

        let partial = |from, to| ValidTime { from, to: Some(to) };
        let mut with_base = vec![partial(10, 20), partial(20, 30), partial(30, 40), ValidTime::ALWAYS];
        with_base.extend((0..2_000).map(|i| partial(i * 10, i * 10 + 5)));
        assert_eq!(visible_history_len(with_base, 1_025), 4);

        let mut split_cover = vec![
            ValidTime { from: i64::MIN, to: Some(100) },
            ValidTime { from: 100, to: None },
        ];
        split_cover.extend((0..2_000).map(|i| partial(i * 10, i * 10 + 5)));
        assert_eq!(visible_history_len(split_cover, 1_025), 2);

        let unbounded = (0..1_500).map(|i| partial(i * 10, i * 10 + 5));
        assert_eq!(visible_history_len(unbounded, 514), 514);
    }
}
