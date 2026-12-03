use super::*;
use rtdb_fold::{Readiness, readiness};
use rtdb_types::CatalogCheckpoint;

impl ReplicationDriver {
    pub(super) fn update_installed_prefix(&mut self) -> Result<()> {
        if !self.recognized_prefix {
            return Ok(());
        }
        let through = self.applied_position;
        let cut = crate::open::kernel_prefix(through, &self.logs)?.0;
        let root_published = self.fold.root_published();
        let head = crate::open::kernel_prefix(self.read_position, &self.logs)?.0;
        let required = root_published.map_or(self.read_position, |root| root.at.max(self.read_position));
        let target = crate::open::kernel_prefix(required, &self.logs)?.0;
        if !matches!(readiness(cut, head, false, None, target, false), Readiness::AtCut(at) if at == target)
        {
            return Ok(());
        }
        let progress = self.progress.current();
        if self.track_catalog_cut {
            let catalog = CatalogCut {
                storage_version: self.logs.storage_version,
                storage_epoch: self.logs.storage_epoch,
                replica_epoch: self.logs.replica_epoch,
                through,
            };
            let checkpoint = match root_published {
                Some(root_published) => CatalogCheckpoint {
                    boundary: self.logs.replica_position(root_published.root_publish.through)?,
                    root: root_published.root_publish.root,
                },
                None => CatalogCheckpoint { boundary: self.logs.replica_floor()?, root: [0; 32] },
            };
            self.partition.publish_catalog_cut(catalog, checkpoint)?;
        }
        let source = progress.source_position;
        self.logs.record_source_applied(source);
        self.installed = Some(InstalledPrefix {
            replica: through,
            source,
        });
        Ok(())
    }

    pub(super) fn own_pending_tx_at(
        &self,
        term: Term,
        sequence: Option<TermSequence>,
    ) -> Option<&PendingWrite> {
        let leader = self
            .leader
            .as_ref()
            .filter(|leader| own_readback_term(Some(leader.term.0), term.0))?;
        leader
            .pending_tx_at(sequence)
            .map(|(pending, _)| pending.as_ref())
    }
    pub(super) fn validate_own_readback(&self, record: &ReplicaRecord) -> Result<()> {
        let Some(leader) = self
            .leader
            .as_ref()
            .filter(|leader| own_readback_term(Some(leader.term.0), record.envelope.term.0))
        else {
            return Ok(());
        };
        if let Some(expected) = record.envelope.term_sequence.and_then(|sequence| leader.pending_at(sequence)) {
            if matches!(&expected.body, WriteBody::Kernel(_)) {
                return Err(invalid("Read-back changed the writer's kernel record"));
            }
            let at = crate::open::kernel_position(record.metadata.position, &self.logs)?;
            if expected.append_stamp().is_none_or(|stamp| stamp.position != at) {
                return Err(invalid("Read-back changed the writer's reserved position"));
            }
        }
        let expected_serving = leader.pending_serving_at(record.envelope.term_sequence);
        let observed_serving = match &record.envelope.message {
            ReplicaBody::NoOp(message) if message.serving_record.is_some() => Some(message),
            _ => None,
        };
        if expected_serving != observed_serving {
            return Err(invalid("Read-back changed the writer's serving decision"));
        }
        let resolved = matches!(&record.envelope.message, ReplicaBody::ResolvedTx(_));
        let Some((pending, _)) = leader.pending_tx_at(record.envelope.term_sequence) else {
            return if resolved {
                Err(readback_mismatch(replica_tx_id(record)))
            } else {
                Ok(())
            };
        };
        let appended = pending
            .append_stamp()
            .filter(|stamp| stamp.chained == record.link.is_some())
            .and_then(|stamp| stamp.fingerprint.as_ref());
        if readback_matches_transaction(resolved, appended, record.fingerprint.as_ref()) {
            return Ok(());
        }
        let error = readback_mismatch(replica_tx_id(record));
        pending.finish_readback_failure(error.clone());
        Err(error)
    }

    pub(super) fn complete_control(&mut self, record: &ReplicaRecord) {
        if let Some(leader) = &mut self.leader {
            if leader.term == record.envelope.term {
                complete_record(
                    &mut leader.pending,
                    record.envelope.term_sequence,
                    Ok(Applied::Control),
                );
            }
        }
    }
}

fn replica_tx_id(record: &ReplicaRecord) -> Option<i64> {
    match &record.envelope.message {
        ReplicaBody::ResolvedTx(message) => message.tx_id,
        _ => None,
    }
}

pub(super) fn readback_mismatch(tx_id: Option<i64>) -> Anomaly {
    let error = Anomaly::fault(
        "xtdb.indexer/leader-read-back-mismatch",
        "Replica transaction does not match the oldest staged transaction",
    );
    if let Some(tx_id) = tx_id {
        error.with_context("replica-tx-id", tx_id.into())
    } else {
        error
    }
}
