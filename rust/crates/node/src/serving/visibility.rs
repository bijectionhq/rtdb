use std::sync::Arc;

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::{fold_meta::Visibility, head::{Cut, HeadState}};
use rtdb_query::visibility::{projected_basis, source_cut};
use rtdb_tx::transact::ScopedTransact;
use rtdb_types::{Anomaly, MemoryBudget, rtdb_v1::LabelScope};

use super::*;

pub const ROW_VISIBILITY: &str = "row-visibility";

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

    /// A label-filtered read at the raw cut that `source`, in projected coordinates, selects.
    /// Returns the view, whose cut is projected, and the raw basis it reads.
    pub async fn query(&self, head: &HeadState, source: QuerySource, now: Timestamp) -> Result<(QueryView, Basis)> {
        if head.meta.has_custody_groups() {
            return Err(if self.custody_evidence { super::custody::protected_scan_pending() } else { protected_read_required() });
        }
        let raw = match source.at {
            At::Latest | At::Linearizable => head.cut(),
            At::AtLeast(projected) => {
                source_cut(head, &self.labels, projected).await?;
                head.cut()
            }
            At::Exactly(projected) => source_cut(head, &self.labels, projected).await?,
            At::AsOf(_) => super::cut::resolve(head, source.at).await?,
        };
        let projected = projected_basis(head, &self.labels, raw).await?;
        if let Some(hold) = self.hold {
            head.meta.check_scoped_hold_view(hold, self.receipt_namespace, now, projected)?;
        }
        let snapshot = super::cut::snapshot(head, raw)?.with_label_scope(self.labels.clone());
        let view = QueryView {
            snapshot, cut: Cut { basis: projected, system_time: raw.system_time }, claim: None,
            custody_groups: BTreeSet::new(), custody_contributors: Some(BTreeSet::new()),
            scoped_source_basis: Some(raw.basis), key_generation: None,
        };
        Ok((view, raw.basis))
    }

    /// The change page in projected coordinates: only batches with a row visible to the scope count,
    /// and a row whose label leaves the scope closes its last visible image.
    pub(crate) async fn changes(&self, source: ChangeSource<'_>, request: &Changes, memory: &Arc<MemoryBudget>) -> Result<ChangePage> {
        if request.limit == 0 {
            return Err(Anomaly::incorrect("rtdb/change-limit", "Changes requires a positive group limit"));
        }
        let head = source.head;
        let projected_head = projected_basis(head, &self.labels, head.cut()).await?;
        let position = |basis: Basis| {
            if basis.incarnation() != projected_head.incarnation() {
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
        let descending = request.order == ChangeOrder::Descending;
        let mut groups = Vec::new();
        let mut more = false;
        let ordered: Box<dyn Iterator<Item = _> + Send> = if descending {
            Box::new(source.batches.iter().rev())
        } else {
            Box::new(source.batches.iter())
        };
        for batch in ordered {
            let projected = projected_basis(head, &self.labels, batch.cut).await?;
            if batch.cut.basis.position() <= source.floor || projected.position() <= after || projected.position() > upper { continue; }
            let writes = batch.writes.iter()
                .filter(|write| request.tables.is_empty() || request.tables.contains(&write.table))
                .collect::<Vec<_>>();
            if writes.is_empty() { continue; }
            let before = super::point_histories(
                head, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)),
                CHANGE_IMAGE_READ_BYTES, memory,
            ).await?;
            let mut rows = Vec::new();
            for write in writes {
                let visibility = head.meta.visibility(&write.table);
                let visible_before = before.point(&write.table, write.event.iid).iter()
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
            read_custody: None,
            scoped_custody: Some((head.cut().basis, BTreeSet::new())),
            groups,
            through: Basis::new(projected_head.incarnation(), through),
            complete: !more && until.is_none_or(|until| until <= projected_head.position()),
            custody_groups: BTreeSet::new(),
            key_generation: source.generation,
        })
    }
}

/// A version is visible iff its table declares a label column and the label is in the read scope.
fn visible(visibility: Option<&Visibility>, event: &StoredEvent, labels: &LabelScope) -> bool {
    let StoredOperation::Put(cells) = &event.operation else { return false };
    visibility.and_then(|visibility| visibility.label(cells)).is_some_and(|label| labels.read.contains(label))
}

fn is_erasure(event: &StoredEvent) -> bool {
    matches!(event.operation, StoredOperation::Erase | StoredOperation::Redacted)
}

fn protected_read_required() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::Forbidden, "rtdb/scoped-custody", "Protected scoped reads require custody evidence")
}

pub(super) fn unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb/feature-required", "Required feature row-visibility is unavailable")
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
