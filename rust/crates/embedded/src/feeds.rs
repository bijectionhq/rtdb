//! Convert the core change stream to native receipts at the embedded API boundary.
use std::num::NonZeroU64;

use rtdb_adapter_feeds::{
    feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterTouch, MissedRestores,
        read_adapter_changes_from_floor, read_feed_definition},
    read_files::DatabaseFiles,
};
use rtdb_domain::scope::ScopeFilter;
use rtdb_storage_encoding::coord::{Cut, Version};
use rtdb_typed_model::{
    changes::{ChangeAction, ChangeCursor, ChangeGroup, ChangeLimits, ChangeReceipt, Changes, ExpiredFeed, LastRestore,
        ReceiptedChange, RowChange, Selected, page::{NativeBudget, change_bytes}, range_completeness},
    filter::ValidSelect, interest::Selection, model::{Defined, Row},
};
use rtdb_value::error::{Anomaly, Result};
use crate::engine::{Engine, inline, invalid};

fn project(
    touch: &AdapterTouch, selection: &Selection, defined: Option<&Defined>, at: i64,
) -> Result<Option<Selected>> {
    if touch.withheld || (!touch.visible && touch.before.is_empty()) { return Ok(None); }
    if defined.is_none() && matches!(touch.change,
        AdapterChange::Put { .. } | AdapterChange::InstantSeries(_) | AdapterChange::Delete | AdapterChange::ErasedSample
    ) {
        return Ok(None);
    }
    let row = |valid, cells| rtdb_tx::typed::cells::row(defined.ok_or_else(invalid)?, &touch.key, valid, cells);
    let before = if defined.is_some() {
        touch.before.iter().map(|(valid, cells)| row(*valid, cells)).collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let action = match &touch.change {
        AdapterChange::InstantSeries(edit) => ChangeAction::InstantSeries(edit.clone()),
        AdapterChange::Put { cells, valid } => ChangeAction::Put(row(*valid, cells)?),
        AdapterChange::Delete => ChangeAction::Delete,
        AdapterChange::Schema => ChangeAction::Schema,
        AdapterChange::ErasedSample | AdapterChange::ErasedUnnamed => ChangeAction::ErasedAddress,
        AdapterChange::Erase { .. } | AdapterChange::ErasedImage | AdapterChange::ErasedRemoval => ChangeAction::Erased,
    };
    let (place, id) = if touch.key.is_empty() || matches!(touch.change, AdapterChange::Schema) {
        (Vec::new(), Vec::new())
    } else {
        let (place, id) = rtdb_storage_encoding::row_key::split_key(&touch.key).ok_or_else(invalid)?;
        (place, id.to_vec())
    };
    let change = RowChange { table: selection.table.clone(), place, id, action, before };
    change.select_valid(selection, ValidSelect::All, touch.visible, at, defined.map(|d| &d.def), touch.origin, std::convert::identity::<Row>)
}

impl Engine {
    pub(crate) fn changes(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, selection: &Selection, scope: &ScopeFilter,
    ) -> Result<Changes> {
        inline(self.change_page(cursor, through, limits, selection, scope))
    }

    async fn change_page(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, selection: &Selection, scope: &ScopeFilter,
    ) -> Result<Changes> {
        let head = self.capture(self.cut())?;
        let files = DatabaseFiles::from(self.buffers().clone());
        let inside = cursor.ordinal().is_some();
        let start = cursor.version().0;
        let ceiling = through.unwrap_or(u64::MAX).min(self.cut().basis.position());
        let definition = read_feed_definition(&head, &files, &selection.table, (start, inside), ceiling).await?;
        if let Some(defined) = &definition.defined { selection.check_projection(&defined.def)?; }
        let request = AdapterChangesRequest {
            columns: None, table: selection.table.table_ref(), ranges: vec![(Vec::new(), None)], pinned_rows: Default::default(),
            after: start.saturating_sub(u64::from(inside)), after_event: None, scan_events: None,
            through: Some(definition.through), scope: scope.clone(),
        };
        let page = read_adapter_changes_from_floor(&head, &files, &request, self.retained_floor().0).await?;
        let (through, touches, times, _memory) = match page {
            AdapterChanges::Restored { past, cap_time } => return Ok(Changes::Restored {
                cap: Version(past.cap()), at: Version(past.at()), cap_time,
            }),
            AdapterChanges::Expired { end, time, restores } => {
                let last_restore = match restores {
                    MissedRestores::Last(last) => Some(LastRestore { cap: Version(last.cap), at: Version(last.at), cap_time: last.cap_time }),
                    MissedRestores::Never | MissedRestores::Unread => None,
                };
                return Ok(Changes::Expired(ExpiredFeed { end, time, last_restore }));
            }
            AdapterChanges::Touches { through, touches, times, memory, through_event, .. } => {
                if through_event.is_some() { return Err(invalid()); }
                (through, touches, times, memory)
            }
        };
        let mut next = ChangeCursor::Commit(Version(through));
        let mut groups: Vec<ChangeGroup<ReceiptedChange>> = Vec::new();
        let mut budget = NativeBudget::new(limits);
        let mut previous = None;
        let mut index = 0;
        for touch in touches {
            if previous != Some(touch.at) { previous = Some(touch.at); index = 0; }
            index += 1;
            let ordinal = NonZeroU64::new(index).ok_or_else(invalid)?;
            let receipt = ChangeReceipt { commit: Cut::new(self.id().0, touch.at), ordinal };
            if cursor.covers(receipt.cursor()) { continue; }
            let time = times.get(&touch.at).ok_or_else(invalid)?;
            let Some(Selected { change, replaced }) = project(&touch, selection, definition.defined.as_ref(), time.0)? else { continue };
            let new_group = groups.last().is_none_or(|last| last.at.0 != touch.at);
            if !budget.reserve(groups.len() + usize::from(new_group), change_bytes(&change)) {
                let last = groups.last_mut().ok_or_else(|| Anomaly::overloaded(
                    rtdb_value::error::Overload::ChangeFeedBytes, "A change exceeds the native page byte limit",
                ))?;
                next = if new_group {
                    ChangeCursor::Commit(last.at)
                } else {
                    for event in &mut last.events { event.transition = None; }
                    last.events.last().ok_or_else(invalid)?.receipt.cursor()
                };
                break;
            }
            if new_group { groups.push(ChangeGroup { at: Version(touch.at), events: vec![] }); }
            let transition = touch.transition_cut.filter(|cut| {
                *cut == receipt.commit && touch.visible && !touch.origin.masked() && !(inside && touch.at == start)
            }).and_then(|_| {
                change.transition(selection, ValidSelect::All, receipt.commit, 0, &ordinal.get().to_be_bytes())
            });
            groups.last_mut().ok_or_else(invalid)?.events.push(ReceiptedChange { receipt, transition, replaced, change });
        }
        let ranges = range_completeness(selection, next.version(), next.ordinal().is_some()).collect();
        Ok(Changes::Page { through: self.stamp(next.version()).await?, cursor: next, groups, range_completeness: ranges })
    }
}
