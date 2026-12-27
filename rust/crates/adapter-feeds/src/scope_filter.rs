use {
    rtdb_domain::scope::ScopeTagColumn,
    rtdb_fold_persisted::{
        history::scoped_publication_version, persisted::visible_to_labels,
        read::ReadCut, scoped_hold::ScopedHold,
    },
};
use rtdb_format::event::{StoredEvent, StoredOperation};
use {
    rtdb_domain::scope::{ScopeGrant, ScopeFilter}, rtdb_value::{error::{ConflictKind, Kind, Result}, id::TableRef, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_value::coord::TimedCut as Cut,
};

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;

use super::{
    read_capture::{self, CapturedHead},
    read_files::DatabaseFiles,
};
use rtdb_attachment::read_selector::{ReadPoint, ReadSelector};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scope_filter_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod image_step;
use image_step::Image;
use crate::{feeds::{BatchOrder, CHANGE_IMAGE_READ_BYTES, ChangeRow, ChangeSource, Changes, append_change_rows, table_images}, retained_batches::AppliedBatch};
use scope_filter_step::RowRule;

/// The images before a write as the reader saw them, and whether it saw one. An image outside the scope reads as deleted.
fn readable_images<'e>(
    images: impl Iterator<Item = &'e StoredEvent>, visible: impl Fn(&StoredEvent) -> bool,
) -> (Vec<StoredEvent>, bool) {
    let mut visible_before: Vec<_> = images.cloned().collect();
    let mut has_readable_predecessor = false;
    for event in &mut visible_before {
        has_readable_predecessor = image_step::project_predecessor(
            has_readable_predecessor, visible(event), &mut event.operation, &mut event.admission, StoredOperation::DELETE,
        );
    }
    (visible_before, has_readable_predecessor)
}

/// The changes of one batch that the scope can see.
pub async fn scoped_batch_rows(labels: &ScopeGrant, source: &ChangeSource<'_>, request: &Changes, batch: &AppliedBatch) -> Result<Vec<ChangeRow>> {
    let head = source.head;
    let scope = ScopeFilter::scoped(labels.clone());
    let writes = &batch.writes;
    let before = source.storage.standing_rows(
        head, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)),
        CHANGE_IMAGE_READ_BYTES, &scope,
    ).await?;
    let mut rows = Vec::new();
    let order = BatchOrder::of(writes);
    for write in writes {
        let visible = |event: &StoredEvent| {
            event_visible(head, &write.table, batch.cut.basis, event, labels)
        };
        let before = before.of(&write.table, write.event.iid)?;
        let (visible_before, has_readable_predecessor) =
            readable_images(table_images(head, &write.table, batch.cut.basis, before), visible);
        let mut written = write.event.clone();
        project_event_at_cut(head, &write.table, batch.cut.basis, &mut written, &scope);
        match image_step::image(&written.operation, visible(&written), has_readable_predecessor) {
            Image::Omit => continue,
            Image::Mask => {
                written.operation = StoredOperation::DELETE;
                written.admission = None;
            }
            Image::Keep => {}
        }
        append_change_rows(&mut rows, &write.table, &write.id, &written, order.after(write), &visible_before, request.images)?;
    }
    Ok(rows)
}

/// Refuses a floor in projected coordinates that the head does not hold. One that a restore undid is refused with that restore.
async fn scoped_floor(
    head: &CapturedHead, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, labels: &ScopeGrant, floor: Basis,
) -> Result<()> {
    storage.source_cut(head, memory, labels, floor).await.map(drop).map_err(|refusal| {
        match scope_filter_step::undone_floor(refusal.is(&Kind::Conflict(ConflictKind::CutUndone)), floor.position()) {
            Some(position) => refusal.with_context("floor", position.into()),
            None => refusal,
        }
    })
}

fn refuse_before_floor(cut: Basis, floor: Option<Basis>) -> Result<()> {
    match scope_filter_step::missed_floor(cut.position(), floor.map(|floor| (floor.position(), floor))) {
        Some(floor) => Err(read_capture::snapshot_before_floor(cut, floor)),
        None => Ok(()),
    }
}

/// The raw selector of a read in projected coordinates. Its floor is checked here, so the selector carries none.
async fn scoped_selector(
    head: &CapturedHead, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, labels: &ScopeGrant, at: ReadSelector,
) -> Result<ReadSelector> {
    if let Some(floor) = at.floor { scoped_floor(head, storage, memory, labels, floor).await?; }
    let ReadPoint::Exact(projected) = at.point else { return Ok(at.with_floor(None)) };
    refuse_before_floor(projected, at.floor)?;
    Ok(ReadSelector::exact(storage.source_cut(head, memory, labels, projected).await?.basis))
}

/// A label-filtered read admitted at the raw cut that `at`, in projected coordinates, selects (Pass J §3.2: the
/// projected position is translated to a raw point before admission), with the hold `hold` names checked at it.
/// Returns the admitted read, the projected cut its reply names, and the raw basis it reads.
#[allow(clippy::too_many_arguments)]
pub async fn admit_scoped(
    head: &CapturedHead, storage: &DatabaseFiles, memory: &Arc<MemoryBudget>, labels: &ScopeGrant,
    receipt_namespace: [u8; 32], hold: Option<[u8; 16]>, at: ReadSelector, now: Timestamp,
) -> Result<(rtdb_fold_persisted::read::AdmittedCut, ReadCut, Basis)> {
    let admitted = read_capture::admit(head, storage, scoped_selector(head, storage, memory, labels, at).await?).await?;
    let raw = admitted.cut();
    let projected = match raw.timed() {
        Some(cut) => Some(storage.projected(head, memory, labels, cut).await?),
        None => None,
    };
    let basis = scope_filter_step::reply_basis(projected, Basis::new(raw.basis.database_id(), 0));
    // The head covers the floor, so only a time that the caller asked for lies before it.
    refuse_before_floor(basis, at.floor)?;
    if let Some(id) = hold {
        check_hold(head, storage, labels, receipt_namespace, id, now, raw, basis).await?;
    }
    Ok((admitted, raw.projected_at(basis), raw.basis))
}

pub async fn check_hold(
    head: &CapturedHead, storage: &DatabaseFiles, labels: &ScopeGrant, receipt_namespace: [u8; 32],
    id: [u8; 16], now: Timestamp, raw: ReadCut, basis: Basis,
) -> Result<()> {
    let publication = match scope_filter_step::sought_publication(head.fold().meta.scoped_hold(id, receipt_namespace), raw.timed()) {
        Some((hold, cut)) => scoped_hold_publication(head, storage, hold, cut, labels).await?,
        None => None,
    };
    head.fold().meta.check_scoped_hold_view(id, receipt_namespace, now, basis, publication.as_ref())
}

/// What governs the rows of `table` at `at`.
fn declared_rule<'a>(head: &'a CapturedHead, table: &TableRef, at: Basis) -> RowRule<&'a ScopeTagColumn> {
    let definition = head.fold().meta.definition_at_version(table, at.version());
    scope_filter_step::row_rule(
        ScopeTagColumn::builtin(table), definition.map(|definition| (definition.dropped, definition.visibility.as_ref())),
    )
}

pub fn event_visible(head: &CapturedHead, table: &TableRef, at: Basis, event: &StoredEvent, labels: &ScopeGrant) -> bool {
    visible_to_labels(scope_filter_step::governing(declared_rule(head, table, at)), event, labels)
}

pub fn scope_column_at<'a>(head: &'a CapturedHead, table: &TableRef, at: Timestamp) -> Option<&'a ScopeTagColumn> {
    head.fold().meta.scope_column_at(table, at)
}

pub fn scope_column_at_cut<'a>(head: &'a CapturedHead, table: &TableRef, basis: Basis) -> Option<&'a ScopeTagColumn> {
    scope_filter_step::cut_column(ScopeTagColumn::builtin(table), || {
        head.fold().meta.definition_at_version(table, basis.version())?.visibility.as_ref()
    })
}

pub fn project_event_at_cut(head: &CapturedHead, table: &TableRef, at: Basis, event: &mut StoredEvent, scope: &ScopeFilter) {
    let access = scope.for_table(scope_column_at_cut(head, table, at).is_some());
    rtdb_fold_persisted::erasure::project_read_event(event, access);
}

/// Authorizes a winning row image using the declaration at the admitted cut.
pub fn readable_row_image(head: &CapturedHead, table: &TableRef, event: &StoredEvent, scope: &rtdb_domain::scope::ScopeFilter) -> bool {
    let rule = declared_rule(head, table, head.cut().basis);
    let put = match &event.operation {
        StoredOperation::Put(cells) => Some(cells),
        StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => None,
    };
    let Some((cells, visibility)) = scope_filter_step::image_candidate(rule, put) else { return false };
    readable_cells(cells, scope, visibility)
}

pub(crate) fn readable_cells(
    cells: &rtdb_value::ordered::StructFields<rtdb_value::value::Value>,
    scope: &rtdb_domain::scope::ScopeFilter,
    visibility: Option<&ScopeTagColumn>,
) -> bool {
    if scope_filter_step::hides_unlabelled(visibility.is_some(), matches!(scope, rtdb_domain::scope::ScopeFilter::Scoped { .. })) {
        return false;
    }
    scope.for_table(visibility.is_some()).admits(visibility.and_then(|column| column.label(cells)))
}

/// The bytes reading a hold's publication row may take.
const PUBLICATION_READ_BYTES: u64 = 1 << 20;

/// `hold`'s publication row as `labels` reads it at `at`, the raw cut its basis selects: the hold names the row by its
/// table's oid and keyed iid, and the table's name comes from the catalog's sealed schema.
async fn scoped_hold_publication(
    head: &CapturedHead, storage: &DatabaseFiles, hold: &ScopedHold, at: Cut, labels: &ScopeGrant,
) -> Result<Option<StoredEvent>> {
    let Some(table) = head.fold().snapshot().table_catalog().table_of(hold.publication.table) else { return Ok(None) };
    let Some(visibility) = scope_column_at_cut(head, table, at.basis) else {
        return Ok(None);
    };
    let scope = ScopeFilter::scoped(labels.clone());
    let reads = storage.point_histories(head, at, [(table.clone(), hold.publication.iid)], PUBLICATION_READ_BYTES, &scope).await?;
    Ok(scoped_publication_version(hold, reads.point(table, hold.publication.iid)?, at.system_time, visibility, labels).cloned())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_format::event::StoredOperation;
    use rtdb_value::{id::Iid, time::Interval, ordered::StructFields, value::Value};

    use super::*;

    #[test]
    fn a_builtin_column_preempts_lookup_and_a_projected_floor_includes_equality() {
        assert_eq!(scope_filter_step::cut_column(Some(7), || unreachable!()), Some(7));
        assert_eq!(scope_filter_step::cut_column(None, || Some(8)), Some(8));
        assert_eq!(scope_filter_step::missed_floor(6, Some((7, 42))), Some(42));
        assert_eq!(scope_filter_step::missed_floor(7, Some((7, 42))), None);
        assert_eq!(scope_filter_step::sought_publication(Some(1), None::<u8>), None);
        assert_eq!(scope_filter_step::sought_publication(Some(1), Some(2)), Some((1, 2)));
    }

    #[test]
    fn the_builtin_held_table_is_governed_by_its_hold_at_an_empty_cut() {
        let head = CapturedHead::empty_in_memory([1; 16]);
        let table = TableRef::new("rtdb", "held");
        let visibility = scope_column_at(&head, &table, Timestamp::MIN).unwrap();
        assert_eq!(visibility.column, "hold");
        let scope = rtdb_domain::scope::ScopeFilter::PublicOnly;
        assert_eq!(scope.for_table(scope_column_at(&head, &table, Timestamp::MIN).is_some()), rtdb_domain::scope::RowAccess::Hidden);
    }

    #[test]
    fn row_images_require_a_declared_put_and_scoped_images_require_a_label_column() {
        let head = CapturedHead::empty_in_memory([1; 16]);
        let held = TableRef::new("rtdb", "held");
        let scoped = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![1]]), ..Default::default() });
        let cells = StructFields::from([("hold".into(), Value::Binary(vec![1]))]);
        assert!(!readable_cells(&cells, &scoped, None));
        assert!(readable_cells(&cells, &ScopeFilter::Unrestricted, None));
        let mut event = StoredEvent {
            admission: None,
            position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: Timestamp(1),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(cells),
        };
        assert!(readable_row_image(&head, &held, &event, &scoped));
        assert!(!readable_row_image(&head, &held, &event, &ScopeFilter::PublicOnly));
        assert!(!readable_row_image(&head, &TableRef::new("public", "missing"), &event, &ScopeFilter::Unrestricted));
        for operation in [StoredOperation::Erase, StoredOperation::Redacted] {
            event.operation = operation;
            assert!(!readable_row_image(&head, &held, &event, &ScopeFilter::Unrestricted));
        }
    }

    #[test]
    fn only_a_declared_label_in_the_read_scope_is_visible() {
        let labels = ScopeGrant { read: BTreeSet::from([vec![1]]), ..Default::default() };
        let event = |label: u8| StoredEvent {
            admission: None,
            position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: Timestamp(1),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![label]))])),
        };
        let declared = ScopeTagColumn { column: "label".into() };
        assert!(!visible_to_labels(None, &event(1), &labels));
        assert!(visible_to_labels(Some(&declared), &event(1), &labels));
        assert!(!visible_to_labels(Some(&declared), &event(2), &labels));
    }

    #[test]
    fn a_scoped_sql_feed_uses_the_batch_declaration_at_a_tied_time() -> Result<()> {
        use rtdb_fold_persisted::meta::BranchTable;

        let empty = CapturedHead::empty_in_memory([1; 16]);
        let table = TableRef::new("public", "docs");
        let cut = |version| Cut { basis: Basis::new([1; 16], version), system_time: Timestamp(10) };
        let declaration = |column: &str| BranchTable {
            visibility: Some(ScopeTagColumn { column: column.into() }), ..BranchTable::default()
        };
        let meta = empty.fold().meta.advance(cut(1))?.define(table.clone(), declaration("earlier"), Timestamp::MIN)?
            .advance(cut(2))?.define(table.clone(), declaration("later"), Timestamp::MIN)?;
        let head = CapturedHead::from(empty.fold().clone().with_meta(Arc::new(meta)));
        let event = StoredEvent {
            admission: None,
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: cut(1).system_time,
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("earlier".into(), Value::Binary(vec![1])), ("later".into(), Value::Binary(vec![2])),
            ])),
        };
        let labels = ScopeGrant { read: BTreeSet::from([vec![1]]), ..Default::default() };
        assert!(event_visible(&head, &table, cut(1).basis, &event, &labels));
        assert!(!event_visible(&head, &table, cut(2).basis, &event, &labels));
        Ok(())
    }

    #[tokio::test]
    async fn a_tied_cut_keeps_its_visibility_declaration_and_index_generation() -> Result<()> {
        use rtdb_fold_persisted::meta::BranchTable;
        use rtdb_unit_store::cache::BufferPool;

        let empty = CapturedHead::empty_in_memory([1; 16]);
        let table = TableRef::new("public", "docs");
        let at = |version| Cut { basis: Basis::new([1; 16], version), system_time: Timestamp(10) };
        let meta = empty.fold().meta.advance(at(1))?.define(table.clone(), BranchTable {
            visibility: Some(ScopeTagColumn { column: "label".into() }), generation: 1, ..BranchTable::default()
        }, Timestamp::MIN)?.advance(at(2))?.define(table.clone(), BranchTable {
            generation: 2, ..BranchTable::default()
        }, Timestamp::MIN)?;
        let head = CapturedHead::from(empty.fold().clone().with_meta(Arc::new(meta)));
        let scope = rtdb_domain::scope::ScopeFilter::PublicOnly;
        assert_eq!(scope.for_table(scope_column_at_cut(&head, &table, at(1).basis).is_some()), rtdb_domain::scope::RowAccess::Hidden);
        assert_eq!(scope.for_table(scope_column_at_cut(&head, &table, at(2).basis).is_some()), rtdb_domain::scope::RowAccess::All);
        let storage = DatabaseFiles::from(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())));
        for version in [1, 2] {
            let ranges = crate::ordered_reads::OrderedRanges::open(&head, &storage, at(version), &BTreeSet::new()).await?;
            assert_eq!(ranges.generation(&table), version);
        }
        Ok(())
    }
}
