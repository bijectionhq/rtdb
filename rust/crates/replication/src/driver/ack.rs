use super::*;

impl ReplicationDriver {
    pub(super) fn update_installed_prefix(&mut self) -> Result<()> {
        let apply_deferred = self
            .leader
            .as_ref()
            .is_some_and(|leader| !leader.held.is_empty());
        let completed = crate::catalog_cut::completed_prefix(
            self.read_position.0,
            self.recognized_prefix,
            self.holds_replica_records(),
            apply_deferred,
        );
        let prefix_applied = self.applied_prefix.is_complete_at(self.read_position.0);
        if let Some(through) =
            publish_installed_prefix(self.recognized_prefix, completed, prefix_applied)
        {
            let through = ReplicaPosition(through);
            let checkpoint = self.partition.value();
            let progress = self.progress.current();
            if self.logs.fences_writer_terms()
                && checkpoint.live().latest_completed_tx() != progress.tx_key
            {
                return Err(invalid(
                    "Installed replica state and transaction progress disagree",
                ));
            }
            if self.track_catalog_cut
                && checkpoint.table_catalog().block().is_none_or(|block| {
                    block.boundary_replica_position().is_some_and(|boundary| {
                        boundary.after_offset(self.logs.replica_epoch) >= 0 && boundary <= through
                    })
                })
            {
                let catalog = CatalogCut {
                    storage_version: self.logs.storage_version,
                    storage_epoch: self.logs.storage_epoch,
                    replica_epoch: self.logs.replica_epoch,
                    through,
                };
                self.partition.publish_catalog_cut(catalog)?;
                if let Some(serving) = &self.serving {
                    serving.publish_ranked_catalog(catalog);
                }
            }
            let source = progress.source_position;
            self.logs.record_source_applied(source);
            self.installed = Some(InstalledPrefix {
                replica: through,
                source,
            });
            if let Some(leader) = &mut self.leader
                && let Some(reset) = leader.compactor_reset.as_ref()
                && self.partition.value().table_catalog().block_index() == Some(reset.block)
            {
                leader
                    .compactor_reset
                    .take()
                    .expect("matched reset block")
                    .complete();
            }
        }
        self.activate_installed_writer();
        self.complete_trie_removals();
        Ok(())
    }

    fn complete_trie_removals(&mut self) {
        let Some(leader) = &mut self.leader else {
            return;
        };
        if leader.trie_removals.is_empty() {
            return;
        }
        let view = self.partition.value();
        let recognized = self.recognized_prefix;
        let installed = self.installed.map(|prefix| prefix.replica);
        let pending = &mut leader.pending;
        leader.trie_removals.retain(|receipt| {
            if recognized && installed.is_none_or(|through| through < receipt.position) {
                return true;
            }
            let required = receipt
                .deletions
                .iter()
                .any(|(table, keys)| keys.iter().any(|key| view.retains_trie(table, key)));
            let confirmed = crate::retirement_receipt::confirms_removal(
                recognized,
                installed.map_or(i64::MIN, |through| through.0),
                receipt.position.0,
                required,
            );
            let outcome = if confirmed {
                Ok(Applied::TrieRemoval(receipt.position))
            } else {
                Err(trie_removal_unconfirmed())
            };
            complete_record(pending, Some(receipt.sequence), outcome);
            false
        });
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
