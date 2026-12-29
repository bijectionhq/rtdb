//! Convert the core change stream to native receipts at the embedded API boundary.
use std::{collections::BTreeMap, num::NonZeroU64};
use crate::fold_step::{self, GroupBoundary};

use rtdb_adapter_feeds::{
    feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterTouch, MissedRestores,
        read_adapter_changes_from_floor, read_feed_definition},
    read_files::DatabaseFiles,
};
use rtdb_domain::scope::ScopeFilter;
use rtdb_storage_encoding::coord::{Cut, Version};
use rtdb_changes::{
    changes::{ChangeAction, ChangeCursor, ChangeGroup, ChangeLimits, ChangeReceipt, Changes, ExpiredFeed, LastRestore,
        ReceiptedChange, RowChange, Selected, page::{NativeBudget, change_bytes}, range_completeness},
    interest::Selection,
};
use rtdb_read::filter::ValidSelect;
use rtdb_schema::model::{Defined, Row};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use crate::engine::{Engine, inline, invalid};

fn project(
    touch: &AdapterTouch, selection: &Selection, defined: Option<&Defined>, at: i64,
) -> Result<Option<Selected>> {
    let needs_schema = matches!(touch.change,
        AdapterChange::Put { .. } | AdapterChange::InstantSeries(_) | AdapterChange::Delete | AdapterChange::ErasedSample
    );
    if !fold_step::project_touch(touch.withheld, touch.visible, !touch.before.is_empty(), needs_schema, defined.is_some()) {
        return Ok(None);
    }
    let row = |valid, cells| rtdb_tx::typed::cells::row(defined.ok_or_else(invalid)?, &touch.key, valid, cells);
    let before = if defined.is_some() {
        touch.before.iter().map(|(valid, cells)| row(*valid, cells)).collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let action = action(touch, defined)?;
    let (place, id) = if !fold_step::named_touch(touch.key.is_empty(), matches!(touch.change, AdapterChange::Schema)) {
        (Vec::new(), Vec::new())
    } else {
        let (place, id) = rtdb_storage_encoding::row_key::split_key(&touch.key).ok_or_else(invalid)?;
        (place, id.to_vec())
    };
    let change = RowChange { table: selection.table.clone(), place, id, action, before };
    change.select_valid(selection, ValidSelect::All, touch.visible, at, defined.map(|d| &d.def), touch.origin, std::convert::identity::<Row>)
}

fn action(touch: &AdapterTouch, defined: Option<&Defined>) -> Result<ChangeAction> {
    Ok(match &touch.change {
        AdapterChange::InstantSeries(edit) => ChangeAction::InstantSeries(edit.clone()),
        AdapterChange::Put { cells, valid } => ChangeAction::Put(rtdb_tx::typed::cells::row(defined.ok_or_else(invalid)?, &touch.key, *valid, cells)?),
        AdapterChange::Delete => ChangeAction::Delete,
        AdapterChange::Schema => ChangeAction::Schema,
        AdapterChange::ErasedSample | AdapterChange::ErasedUnnamed => ChangeAction::ErasedAddress,
        AdapterChange::Erase { .. } | AdapterChange::ErasedImage | AdapterChange::ErasedRemoval => ChangeAction::Erased,
    })
}

fn last_restore(restores: MissedRestores) -> Option<LastRestore> {
    match restores {
        MissedRestores::Last(last) => Some(LastRestore { cap: Version(last.cap), at: Version(last.at), cap_time: last.cap_time }),
        MissedRestores::Never | MissedRestores::Unread => None,
    }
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
        // A union of literal keys selects those places. Any other indexed IN needs its registry, which no change page reads.
        let literal = selection.literal_union();
        let selection = fold_step::page_selection(selection, literal.as_ref());
        let head = self.capture(self.cut())?;
        let files = DatabaseFiles::from(self.buffers().clone());
        let inside = cursor.ordinal().is_some();
        let start = cursor.version().0;
        let (after, ceiling) = fold_step::scan_window(start, inside, through, self.cut().basis.position());
        let definition = read_feed_definition(&head, &files, &selection.table, (start, inside), ceiling).await?;
        if let Some(defined) = &definition.defined { selection.check_projection(&defined.def)?; }
        let request = AdapterChangesRequest {
            columns: None, table: selection.table.table_ref(), ranges: vec![(Vec::new(), None)], pinned_rows: Default::default(),
            after, after_event: None, scan_events: None,
            through: Some(definition.through), scope: scope.clone(),
        };
        let page = read_adapter_changes_from_floor(&head, &files, &request, self.retained_floor().0).await?;
        let (through, touches, times, _memory) = match page {
            AdapterChanges::Restored { past, cap_time } => return Ok(Changes::Restored {
                cap: Version(past.cap()), at: Version(past.at()), cap_time,
            }),
            AdapterChanges::Expired { end, time, restores } => {
                let last_restore = last_restore(restores);
                return Ok(Changes::Expired(ExpiredFeed { end, time, last_restore }));
            }
            AdapterChanges::Touches { through, touches, times, memory, through_event, .. } => {
                if through_event.is_some() { return Err(invalid()); }
                (through, touches, times, memory)
            }
        };
        let mut page = PageBuilder {
            cursor, selection, defined: definition.defined.as_ref(), next: ChangeCursor::Commit(Version(through)),
            groups: Vec::new(), budget: NativeBudget::new(limits),
        };
        page.collect(self.id().0, touches, &times)?;
        let next = page.next;
        let ranges = range_completeness(selection, next.version(), next.ordinal().is_some()).collect();
        Ok(Changes::Page { through: self.stamp(next.version()).await?, cursor: next, groups: page.groups, range_completeness: ranges })
    }
}

struct PageBuilder<'a> {
    cursor: ChangeCursor,
    selection: &'a Selection,
    defined: Option<&'a Defined>,
    next: ChangeCursor,
    groups: Vec<ChangeGroup<ReceiptedChange>>,
    budget: NativeBudget,
}

impl PageBuilder<'_> {
    fn collect(&mut self, database: [u8; 16], touches: Vec<AdapterTouch>, times: &BTreeMap<u64, Timestamp>) -> Result<()> {
        let mut previous = None;
        let mut index = 0;
        for touch in touches {
            index = fold_step::receipt_index(previous, touch.at, index).ok_or_else(invalid)?;
            previous = Some(touch.at);
            let ordinal = NonZeroU64::new(index).ok_or_else(invalid)?;
            let receipt = ChangeReceipt { commit: Cut::new(database, touch.at), ordinal };
            if self.cursor.covers(receipt.cursor()) { continue; }
            let time = times.get(&touch.at).ok_or_else(invalid)?;
            let Some(selected) = project(&touch, self.selection, self.defined, time.0)? else { continue };
            if !self.push(&touch, receipt, selected)? { break; }
        }
        Ok(())
    }

    fn push(&mut self, touch: &AdapterTouch, receipt: ChangeReceipt, selected: Selected) -> Result<bool> {
        let Selected { change, replaced } = selected;
        let boundary = fold_step::group_boundary(self.groups.last().map(|last| last.at.0), touch.at);
        let new_group = !matches!(boundary, GroupBoundary::Partial);
        if !self.budget.reserve(self.groups.len() + usize::from(new_group), change_bytes(&change)) {
            self.stop_before(boundary)?;
            return Ok(false);
        }
        if new_group { self.groups.push(ChangeGroup { at: Version(touch.at), events: vec![] }); }
        let transition = touch.transition_cut.filter(|cut| fold_step::transition_allowed(
            *cut == receipt.commit, touch.visible, touch.origin.masked(), touch.at,
            self.cursor.version().0, self.cursor.ordinal().map_or(0, NonZeroU64::get),
        )).and_then(|_| {
            change.transition(self.selection, ValidSelect::All, receipt.commit, 0, &receipt.ordinal.get().to_be_bytes())
        });
        self.groups.last_mut().ok_or_else(invalid)?.events.push(ReceiptedChange { receipt, transition, replaced, change });
        Ok(true)
    }

    fn stop_before(&mut self, boundary: GroupBoundary) -> Result<()> {
        self.next = match boundary {
            GroupBoundary::Empty => return Err(Anomaly::overloaded(
                rtdb_value::error::Overload::ChangeFeedBytes, "A change exceeds the native page byte limit",
            )),
            GroupBoundary::Complete(last) => ChangeCursor::Commit(Version(last)),
            GroupBoundary::Partial => {
                let last = self.groups.last_mut().ok_or_else(invalid)?;
                for event in &mut last.events { event.transition = None; }
                last.events.last().ok_or_else(invalid)?.receipt.cursor()
            }
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{GroupBoundary, fold_step};

    #[test]
    fn a_full_page_can_release_only_a_completed_group() {
        assert!(matches!(fold_step::group_boundary(None, 5), GroupBoundary::Empty));
        assert!(matches!(fold_step::group_boundary(Some(5), 5), GroupBoundary::Partial));
        assert!(matches!(fold_step::group_boundary(Some(5), 9), GroupBoundary::Complete(5)));
    }

    #[test]
    fn a_partial_commit_restarts_the_scan_without_reissuing_transitions() {
        assert_eq!(fold_step::scan_window(5, true, Some(9), 7), (4, 7));
        assert_eq!(fold_step::scan_window(0, true, None, 7), (0, 7));
        assert_eq!(fold_step::receipt_index(Some(5), 5, 1), Some(2));
        assert_eq!(fold_step::receipt_index(Some(5), 6, 2), Some(1));
        assert!(!fold_step::transition_allowed(true, true, false, 5, 5, 1));
        assert!(fold_step::transition_allowed(true, true, false, 6, 5, 1));
        assert!(!fold_step::project_touch(true, true, true, false, true));
        assert!(!fold_step::project_touch(false, true, false, true, false));
        assert!(!fold_step::named_touch(false, true));
    }
}
