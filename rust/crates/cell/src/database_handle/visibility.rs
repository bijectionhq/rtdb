use rtdb_fold_persisted::{meta::{FoldMetaView, Visibility, scoped_publication_version}, persisted::visible_to_labels};
use rtdb_format::data::StoredEvent;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, timestamp::Timestamp, position::WireBasis as Basis},
    rtdb_log::applied_cut::Cut,
    rtdb_budget::kernel::LabelScope,
    rtdb_fold_persisted::scoped_hold::ScopedHold,
};

use super::{read_capture::CapturedHead, read_files::DatabaseFiles};

pub async fn open_hold(
    captured: &CapturedHead, storage: &DatabaseFiles, labels: &LabelScope, receipt_namespace: [u8; 32],
    id: [u8; 16], now: impl FnOnce() -> Timestamp,
) -> Result<ScopedHold> {
    let head = captured.fold();
    let held = head.meta.scoped_hold(id, receipt_namespace).ok_or_else(|| {
        Anomaly::new(AnomalyCategory::NotFound, "rtdb/scoped-hold", "The projected hold is unavailable")
    })?;
    let at = captured.exact(storage, held.basis).await?;
    let publication = scoped_hold_publication(captured, storage, held, at, labels).await?;
    head.meta.open_scoped_hold(id, receipt_namespace, now(), publication.as_ref()).cloned()
}

pub async fn check_hold(
    head: &CapturedHead, storage: &DatabaseFiles, labels: &LabelScope, receipt_namespace: [u8; 32],
    id: [u8; 16], now: Timestamp, raw: Cut, basis: Basis,
) -> Result<()> {
    let publication = match head.fold().meta.scoped_hold(id, receipt_namespace) {
        Some(hold) => scoped_hold_publication(head, storage, hold, raw, labels).await?,
        None => None,
    };
    head.fold().meta.check_scoped_hold_view(id, receipt_namespace, now, basis, publication.as_ref())
}

pub fn label_columns(head: &CapturedHead, at: Timestamp) -> Vec<(TableRef, String)> {
    head.fold().meta.tables_at(at)
        .filter_map(|(table, definition)| {
            definition.visibility.as_ref().map(|visibility| (table.clone(), visibility.column.clone()))
        })
        .collect()
}

pub fn event_visible(head: &CapturedHead, table: &TableRef, at: Timestamp, event: &StoredEvent, labels: &LabelScope) -> bool {
    visible_to_labels(visibility_at(head, table, at), event, labels)
}

fn visibility_at<'a>(head: &'a CapturedHead, table: &TableRef, at: Timestamp) -> Option<&'a Visibility> {
    head.fold().meta.definition_at(table, at)
        .filter(|definition| !definition.dropped).and_then(|definition| definition.visibility.as_ref())
}

pub fn require_custody(head: &CapturedHead, evidence: bool) -> Result<()> {
    if head.has_custody_groups() && !evidence {
        return Err(protected_read_required());
    }
    Ok(())
}

/// The bytes reading a hold's publication row may take.
const PUBLICATION_READ_BYTES: u64 = 1 << 20;

/// `hold`'s publication row as `labels` reads it at `at`, the raw cut its basis selects: the hold names the row by its
/// table's oid and keyed iid, and the table's name comes from the catalog's sealed schema.
async fn scoped_hold_publication(
    head: &CapturedHead, storage: &DatabaseFiles, hold: &ScopedHold, at: Cut, labels: &LabelScope,
) -> Result<Option<StoredEvent>> {
    let Some(table) = head.fold().snapshot.table_catalog().table_of(hold.publication.table) else { return Ok(None) };
    let Some(visibility) = visibility_at(head, table, at.system_time) else {
        return Ok(None);
    };
    let reads = storage.point_histories(head, at, [(table.clone(), hold.publication.iid)], PUBLICATION_READ_BYTES).await?;
    Ok(scoped_publication_version(hold, reads.point(table, hold.publication.iid)?, at.system_time, visibility, labels).cloned())
}

fn protected_read_required() -> Anomaly {
    Anomaly::new(rtdb_value::error::AnomalyCategory::Forbidden, "rtdb/scoped-custody", "Protected scoped reads require custody evidence")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_format::data::StoredOperation;
    use rtdb_value::{id::Iid, time::Interval, ordered::StructFields, value::Value};

    use super::*;

    #[test]
    fn only_a_declared_label_in_the_read_scope_is_visible() {
        let labels = LabelScope { read: BTreeSet::from([vec![1]]), ..Default::default() };
        let event = |label: u8| StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: Timestamp(1),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(vec![label]))])),
        };
        let declared = Visibility { column: "label".into() };
        assert!(!visible_to_labels(None, &event(1), &labels));
        assert!(visible_to_labels(Some(&declared), &event(1), &labels));
        assert!(!visible_to_labels(Some(&declared), &event(2), &labels));
    }
}
