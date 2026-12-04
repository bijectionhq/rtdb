use std::sync::Arc;

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::head::HeadState;
use rtdb_index_meta::store_rows::StoreReads;
use rtdb_index_meta::{ScopedHold, Visibility, Cut};
use rtdb_query::LabelFilter;
use rtdb_storage::cache::BufferPool;
use rtdb_tx::transact::ScopedTransact;
use rtdb_types::{Anomaly, MemoryBudget, TableRef, rtdb_v1::LabelScope};

use super::reads::{projected, source_cut};

use super::*;

pub const ROW_VISIBILITY: &str = "row-visibility";

/// The scope a read was opened under and the label column of each table it governs at the read's cut.
#[derive(Clone, Debug)]
pub struct ScopedLabels {
    pub scope: LabelScope,
    pub governed: Vec<(TableRef, Visibility)>,
}

impl ScopedLabels {
    pub fn filter(&self, database: impl Into<String>) -> LabelFilter {
        LabelFilter::new(database, &self.scope, self.governed.iter().cloned())
    }
}

#[derive(Clone)]
pub struct ServingScope {
    pub labels: LabelScope,
    pub receipt_namespace: [u8; 32],
    pub custody_evidence: bool,
    pub hold: Option<[u8; 16]>,
}

impl ServingScope {
    pub fn transaction_scope(&self) -> ScopedTransact<'_> {
        ScopedTransact { labels: &self.labels, receipt_namespace: self.receipt_namespace }
    }

    pub async fn open_hold(
        &self, head: &HeadState, storage: &Arc<BufferPool>, id: [u8; 16], now: impl FnOnce() -> Timestamp,
    ) -> Result<ScopedHold> {
        let held = head.meta.retention().scoped_hold(id, self.receipt_namespace).ok_or_else(|| {
            Anomaly::new(AnomalyCategory::NotFound, "rtdb/scoped-hold", "The projected hold is unavailable")
        })?;
        let at = super::cut::exact(head, storage, held.basis).await?;
        let publication = scoped_hold_publication(head, storage, held, at, &self.labels).await?;
        head.meta.open_scoped_hold(id, self.receipt_namespace, now(), publication.as_ref()).cloned()
    }

    /// A label-filtered read at the raw cut that `source`, in projected coordinates, selects.
    /// Returns the view, whose cut is projected, and the raw basis it reads.
    pub async fn query(
        &self, head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, source: QuerySource, now: Timestamp,
    ) -> Result<(QueryView, Basis)> {
        if head.meta.custody().has_groups() && !self.custody_evidence {
            return Err(protected_read_required());
        }
        let raw = match source.at {
            At::Latest | At::Linearizable => head.cut(),
            At::AtLeast(projected) => {
                source_cut(head, storage, memory, &self.labels, projected).await?;
                head.cut()
            }
            At::Exactly(projected) => source_cut(head, storage, memory, &self.labels, projected).await?,
            At::AsOf(_) => super::cut::resolve(head, storage, source.at).await?,
        };
        let basis = projected(head, storage, memory, &self.labels, raw).await?;
        if let Some(id) = self.hold {
            let publication = match head.meta.retention().scoped_hold(id, self.receipt_namespace) {
                Some(hold) => scoped_hold_publication(head, storage, hold, raw, &self.labels).await?,
                None => None,
            };
            head.meta.check_scoped_hold_view(id, self.receipt_namespace, now, basis, publication.as_ref())?;
        }
        let governed = head.meta.definitions().tables_at(raw.system_time)
            .filter_map(|(table, definition)| definition.visibility.clone().map(|visibility| (table.clone(), visibility)))
            .collect();
        let view = QueryView {
            snapshot: super::cut::read(head, raw, &source.reads).await?, cut: Cut { basis, system_time: raw.system_time }, claim: None,
            custody_groups: BTreeSet::new(), custody_contributors: Some(BTreeSet::new()),
            scoped_source_basis: Some(raw.basis),
            label_filter: Some(ScopedLabels { scope: self.labels.clone(), governed }), custody_scan: None, key_generation: None,
        };
        Ok((view, raw.basis))
    }

    /// The change page in projected coordinates: only batches with a row visible to the scope count,
    /// and a row whose label leaves the scope closes its last visible image.
    pub(crate) async fn changes(&self, source: ChangeSource<'_>, request: &Changes) -> Result<ChangePage> {
        if request.limit == 0 {
            return Err(Anomaly::incorrect("rtdb/change-limit", "Changes requires a positive group limit"));
        }
        let (head, storage, memory) = (source.head, source.storage, source.memory);
        let projected_head = projected(head, storage, memory, &self.labels, head.cut()).await?;
        let position = |basis: Basis| {
            if basis.database_id() != projected_head.database_id() {
                return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another read scope"));
            }
            Ok(basis.position())
        };
        let after = request.after.map(position).transpose()?.unwrap_or(0);
        let until = request.until.map(position).transpose()?;
        if until.is_some_and(|until| until < after) {
            return Err(Anomaly::incorrect("rtdb/change-range", "The change interval is inverted"));
        }
        let upper = until.unwrap_or(u64::MAX).min(projected_head.position());
        let raw_after = match request.after {
            Some(basis) if after > projected_head.position() => Basis::new(basis.database_id(), head.cut().basis.position()),
            Some(basis) => {
                // The scope sees no batch a restore undid, so the last raw position of a cursor at a cap can lie inside
                // the undone interval: the cursor stands at the cap, where it gets the marker.
                let last = source_cut(head, storage, memory, &self.labels, basis).await?.basis;
                let cap = head.meta.lineage().restores().iter().rev()
                    .find(|restore| restore.position < last.position() && last.position() < restore.at)
                    .map(|restore| restore.position);
                Basis::new(last.database_id(), cap.unwrap_or(last.position()))
            }
            _ => Basis::new(projected_head.database_id(), 0),
        };
        let raw_head = head.cut().basis;
        let bound = head.meta.lineage().feed_bound(raw_after.position(), raw_head.position())?;
        let upper = match bound.stop {
            Some(stop) => {
                let cap = Cut { basis: Basis::new(raw_head.database_id(), stop.position), system_time: stop.cap };
                upper.min(projected(head, storage, memory, &self.labels, cap).await?.position())
            }
            // The page carries the marker of a restore whose record lies past the head, so it reads no batch: it
            // advances the reader to the cap, never past it into the undone interval.
            None if bound.through < raw_head.position() => match bound.restored {
                Some(mark) => {
                    let cap = Cut { basis: Basis::new(raw_head.database_id(), mark.position), system_time: mark.cap };
                    upper.min(projected(head, storage, memory, &self.labels, cap).await?.position()).max(after)
                }
                None => upper.min(after),
            },
            None => upper,
        };
        let descending = request.order == ChangeOrder::Descending;
        let applied = source.batches(&request.tables, raw_after.position(), bound.through).await?;
        let mut groups = Vec::new();
        let mut more = false;
        let ordered: Box<dyn Iterator<Item = _> + Send> = if descending {
            Box::new(applied.iter().rev())
        } else {
            Box::new(applied.iter())
        };
        for batch in ordered {
            let projected = projected(head, storage, memory, &self.labels, batch.cut).await?;
            if batch.cut.basis.position() <= source.floor || projected.position() <= after || projected.position() > upper { continue; }
            let writes = &batch.writes;
            let before = super::point_histories(
                head, storage, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)),
                CHANGE_IMAGE_READ_BYTES,
            ).await?;
            let mut rows = Vec::new();
            for write in writes {
                let visibility = head.meta.definitions().definition_at(&write.table, batch.cut.system_time)
                    .filter(|table| !table.dropped).and_then(|table| table.visibility.as_ref());
                let visible_before = before.point(&write.table, write.event.iid)?.iter()
                    .filter(|event| visible(visibility, event, &self.labels)).cloned().collect::<Vec<_>>();
                let written = if visible(visibility, &write.event, &self.labels) || is_erasure(&write.event) {
                    write.event.clone()
                } else {
                    StoredEvent { operation: StoredOperation::Delete, ..write.event.clone() }
                };
                if matches!(written.operation, StoredOperation::Delete) && visible_before.is_empty() { continue; }
                if is_erasure(&written) && visible_before.is_empty() { continue; }
                append_change_rows(&mut rows, &write.table, &write.id, &written, &visible_before, request.images)?;
            }
            if rows.is_empty() { continue; }
            if groups.len() == request.limit {
                more = true;
                break;
            }
            groups.push(ChangeGroup { cut: Cut { basis: projected, system_time: batch.cut.system_time }, rows });
        }
        let through = match (descending, more, groups.last()) {
            (true, true, Some(group)) => group.cut.basis.position().saturating_sub(1),
            (false, true, Some(group)) => group.cut.basis.position(),
            (true, _, _) => after,
            _ => upper.max(after),
        };
        Ok(ChangePage {
            restored: bound.restored,
            scoped_custody: Some((head.cut().basis, BTreeSet::new())),
            groups,
            through: Basis::new(projected_head.database_id(), through),
            complete: !more && until.is_none_or(|until| until <= projected_head.position()),
            custody_groups: BTreeSet::new(),
            key_generation: source.generation,
        })
    }
}

/// The bytes reading a hold's publication row may take.
const PUBLICATION_READ_BYTES: u64 = 1 << 20;

/// `hold`'s publication row as `labels` reads it at `at`, the raw cut its basis selects: the hold names the row by its
/// table's oid and keyed iid, and the table's name comes from the catalog's sealed schema.
async fn scoped_hold_publication(
    head: &HeadState, storage: &Arc<BufferPool>, hold: &ScopedHold, at: Cut, labels: &LabelScope,
) -> Result<Option<StoredEvent>> {
    let Some(table) = head.snapshot.table_catalog().table_of(hold.publication.table) else { return Ok(None) };
    let Some(visibility) = head.meta.definitions().definition_at(table, at.system_time)
        .filter(|definition| !definition.dropped).and_then(|definition| definition.visibility.as_ref()) else {
        return Ok(None);
    };
    let reads = super::point_histories(head, storage, at, [(table.clone(), hold.publication.iid)], PUBLICATION_READ_BYTES).await?;
    Ok(hold.publication_version(reads.point(table, hold.publication.iid)?, at.system_time, visibility, labels).cloned())
}

/// A version is visible iff its table declares a label column and the label is in the read scope.
pub(super) fn visible(visibility: Option<&Visibility>, event: &StoredEvent, labels: &LabelScope) -> bool {
    let StoredOperation::Put(cells) = &event.operation else { return false };
    visibility.and_then(|visibility| visibility.label(cells)).is_some_and(|label| labels.read.contains(label))
}

fn is_erasure(event: &StoredEvent) -> bool {
    matches!(event.operation, StoredOperation::Erase | StoredOperation::Redacted)
}

fn protected_read_required() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::Forbidden, "rtdb/scoped-custody", "Protected scoped reads require custody evidence")
}

#[cfg(test)]
mod tests {
    use rtdb_types::{Iid, Interval, StructFields, Value};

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
        assert!(!visible(None, &event(1), &labels));
        assert!(visible(Some(&declared), &event(1), &labels));
        assert!(!visible(Some(&declared), &event(2), &labels));
    }
}
