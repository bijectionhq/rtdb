//! Typed row events and the projection shared by hosted and embedded feeds.

use rtdb_value::{coord::{TimedCut, Version}, timestamp::Timestamp};

use crate::{derive::{cover, uncovered}, interest::Selection, model::{Row, TableName, ValidTime}};

pub const CHANGE_WINDOW: u64 = 1 << 16;
const MAX_GROUPS: usize = 1024;

pub fn group_limit(requested: u32) -> usize {
    std::num::NonZeroUsize::new(requested as usize).map_or(MAX_GROUPS, |limit| limit.get().min(MAX_GROUPS))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Changes {
    Page { through: TimedCut, groups: Vec<ChangeGroup> },
    Restored { cap: Version, at: Version, cap_time: Option<Timestamp> },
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowChange {
    pub table: TableName,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    /// Readable prior images over the valid-time slices replaced by this event.
    pub before: Vec<Row>,
    pub action: ChangeAction,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChangeAction {
    Put(Row),
    Touched,
    Delete,
    Erased,
    Schema,
}

impl RowChange {
    /// Match the interest after storage has masked erased rows and determined which images its authority reads.
    pub fn select(mut self, selection: &Selection, visible: bool, at: i64) -> Option<Self> {
        if selection.table != self.table
            || (!matches!(self.action, ChangeAction::Schema) && !selection.admits_place(&self.place))
        {
            return None;
        }
        self.before.retain(|row| row.live_at(at) && selection.matches(row));
        if let ChangeAction::Put(after) = &self.action {
            if visible && after.live_at(at) && selection.matches(after) {
                if selection.ids_only { self.action = ChangeAction::Touched; }
            } else if !self.before.is_empty() {
                self.action = ChangeAction::Delete;
            } else {
                return None;
            }
        } else if !visible && self.before.is_empty() {
            return None;
        }
        if selection.ids_only || matches!(self.action, ChangeAction::Erased | ChangeAction::Schema) {
            self.before.clear();
        }
        for row in &mut self.before { row.units.clear(); }
        if let ChangeAction::Put(after) = &mut self.action { after.units.clear(); }
        Some(self)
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
    let mut covered = Vec::new();
    let mut images = Vec::new();
    for (valid, image) in edits {
        let lo = valid.from.max(replaced.from);
        let hi = valid.to.unwrap_or(i64::MAX).min(replaced.to.unwrap_or(i64::MAX));
        if lo >= hi { continue; }
        if let Some(image) = image {
            images.extend(uncovered(&covered, lo, hi).into_iter().map(|(from, to)| {
                (ValidTime { from, to: (to != i64::MAX).then_some(to) }, image.clone())
            }));
        }
        cover(&mut covered, lo, hi);
    }
    images
}
