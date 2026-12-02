use super::*;

use rtdb_format::catalog::TableBlock;

impl ReplicationDriver {
    pub(super) fn apply_tries_added(
        &mut self,
        record: &AdmittedReplica,
        message: &proto::TriesAdded,
    ) -> Result<()> {
        if self.placed_slot.is_some() && message.source_msg_id.is_some() {
            return Err(invalid(
                "Source progress bypassed an open placed receiver slot",
            ));
        }
        if self
            .compaction_replay_cutoff
            .is_none_or(|cutoff| record.metadata.position > cutoff)
            && message.storage_version == Some(self.logs.storage_version.0)
            && message.storage_epoch.unwrap_or_default() == self.logs.storage_epoch.0
        {
            self.partition
                .add_tries(&additions(&message.tries)?, record.metadata.timestamp)?;
        }
        self.record_applied(record.metadata.position)?;
        self.progress
            .applied(message.source_msg_id.map(SourcePosition), None, None)?;
        self.complete_control(record);
        Ok(())
    }

    pub(super) fn apply_artefacts_added(
        &mut self,
        record: &AdmittedReplica,
        message: &proto::ArtefactsAdded,
    ) -> Result<()> {
        if self.placed_slot.is_some() && message.source_msg_id.is_some() {
            return Err(invalid(
                "Source progress bypassed an open placed receiver slot",
            ));
        }
        if message.storage_version == Some(self.logs.storage_version.0)
            && message.storage_epoch.unwrap_or_default() == self.logs.storage_epoch.0
        {
            if let Ok(table) = legacy_table_ref(message.table_name.as_deref().unwrap_or_default()) {
                self.partition.add_artefacts_at(
                    &table,
                    artefact_entries(&message.entries),
                    record.metadata.timestamp,
                );
            }
        }
        self.record_applied(record.metadata.position)?;
        self.progress
            .applied(message.source_msg_id.map(SourcePosition), None, None)?;
        self.complete_control(record);
        Ok(())
    }

    pub(super) async fn apply_artefacts_removed(
        &mut self,
        record: &AdmittedReplica,
        message: &proto::ArtefactsRemoved,
    ) -> Result<()> {
        if self.placed_slot.is_some() && message.source_msg_id.is_some() {
            return Err(invalid(
                "Source progress bypassed an open placed receiver slot",
            ));
        }
        if message.storage_version == Some(self.logs.storage_version.0)
            && message.storage_epoch.unwrap_or_default() == self.logs.storage_epoch.0
        {
            if let Ok(table) = legacy_table_ref(message.table_name.as_deref().unwrap_or_default()) {
                let entries = artefact_entries(&message.entries);
                let slug = self
                    .partition
                    .value()
                    .table_catalog()
                    .entry(&table)
                    .map(|entry| entry.slug.clone());
                self.partition.remove_artefacts_at(
                    &table,
                    entries.clone(),
                    Some(record.metadata.position),
                );
                // The lane deletes the objects from the store next; this node's cached copies are its own to drop.
                let keys = slug.iter().flat_map(|slug| {
                    entries.iter().filter_map(move |(trie, record)| {
                        if record.kind() == rtdb_format::entity_directory::RECORD_KIND {
                            return None;
                        }
                        slug.recorded_artefact_key(trie, record).ok()
                    })
                });
                let keys = keys
                    .filter_map(|key| rtdb_storage::ObjectKey::new(key).ok())
                    .collect::<BTreeSet<_>>();
                self.forget_cached(keys).await;
            }
        }
        self.record_applied(record.metadata.position)?;
        self.progress
            .applied(message.source_msg_id.map(SourcePosition), None, None)?;
        self.complete_control(record);
        Ok(())
    }

    pub(super) async fn apply_tries_deleted(&mut self, record: AdmittedReplica) -> Result<()> {
        let ReplicaBody::TriesDeleted(message) = &record.envelope.message else {
            return Err(invalid("Expected an admitted trie deletion"));
        };
        let position = record.metadata.position;
        if self
            .compaction_replay_cutoff
            .is_none_or(|cutoff| record.metadata.position > cutoff)
        {
            let table = legacy_table_ref(message.table_name.as_deref().unwrap_or_default())?;
            let keys = message
                .trie_keys
                .iter()
                .map(|key| key.parse())
                .collect::<Result<BTreeSet<_>>>()?;
            let cached = cached_objects(&self.partition.value(), &table, &keys);
            let deletions = BTreeMap::from([(table, keys)]);
            self.partition.delete_tries(&deletions);
            // Every node holds its own cached copies, and the leader's delete reached only the remote store.
            self.forget_cached(cached).await;
            if let Some(leader) = &mut self.leader
                && leader.term == record.envelope.term
                && let Some(sequence) = record.envelope.term_sequence
                && let Some(write) = leader
                    .pending
                    .iter()
                    .find(|write| write.sequence() == Some(sequence))
            {
                if matches!(&write.body, WriteBody::Message(ReplicaBody::TriesDeleted(expected)) if expected == message)
                {
                    leader.trie_removals.push(AppliedTrieRemoval {
                        sequence,
                        position: record.metadata.position,
                        deletions,
                        _record: record,
                    });
                } else {
                    complete_record(
                        &mut leader.pending,
                        Some(sequence),
                        Err(trie_removal_unconfirmed()),
                    );
                }
            }
        } else if let Some(leader) = &mut self.leader
            && leader.term == record.envelope.term
        {
            complete_record(
                &mut leader.pending,
                record.envelope.term_sequence,
                Err(trie_removal_unconfirmed()),
            );
        }
        self.record_applied(position)?;
        Ok(())
    }

    pub(super) fn apply_tables_retired(
        &mut self,
        record: &AdmittedReplica,
        message: &proto::TablesRetired,
    ) -> Result<()> {
        let tables = message
            .table_names
            .iter()
            .map(|name| legacy_table_ref(name))
            .collect::<Result<Vec<_>>>()?;
        self.partition
            .retire_tables(tables, Timestamp(message.as_of_micros.unwrap_or_default()));
        self.record_applied(record.metadata.position)?;
        self.complete_control(record);
        Ok(())
    }

    pub(super) async fn adopt_catalog_block(
        &mut self,
        catalog: BlockCatalog,
        table_blocks: &BTreeMap<TableRef, TableBlock>,
        tries: &BTreeMap<TableRef, Vec<CatalogTrie>>,
        record: &AdmittedReplica,
        deferred: bool,
    ) -> Result<()> {
        let pending = self
            .pending_block
            .as_ref()
            .ok_or_else(|| invalid("Matching upload has no pending block"))?;
        let selected = self
            .verify_default_erasure_upload(&catalog, &pending.boundary, record)
            .await?;
        if let Some(selected) = selected {
            let serving = self.serving.as_ref().ok_or_else(serving::unavailable)?;
            self.partition.adopt_rewritten_block(
                pending.prepared.clone(),
                catalog,
                table_blocks,
                record.metadata.timestamp,
            )?;
            serving.adopt_erasure_generation(selected.generation);
            self.default_erasure = Some(DefaultErasure::Selected(selected));
        } else if deferred {
            self.partition.adopt_sealed_block(
                pending.prepared.clone(),
                catalog,
                table_blocks,
                tries,
                record.metadata.timestamp,
            )?;
        } else {
            self.partition.adopt_block(
                pending.prepared.clone(),
                catalog,
                table_blocks,
                tries,
                record.metadata.timestamp,
            )?;
        }
        Ok(())
    }

    /// Drops this node's cached copies of objects the log records as deleted.
    /// XTDB keeps no such copies to drop; a copy left behind costs only local disk, so a failure is reported rather than raised.
    pub(super) fn forget_cached(
        &self,
        keys: impl IntoIterator<Item = rtdb_storage::ObjectKey>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let storage = std::sync::Arc::clone(&self.resolve.storage);
        let keys: Vec<_> = keys.into_iter().collect();
        async move {
            for key in keys {
                if let Err(error) = storage.invalidate(&key).await {
                    tracing::warn!(%key, %error, "Could not drop this node's cached copy of a deleted object");
                }
            }
        }
    }
}

pub(crate) fn additions(
    details: &[proto::TrieDetails],
) -> Result<BTreeMap<TableRef, Vec<CatalogTrie>>> {
    let mut result = BTreeMap::new();
    for detail in details {
        let table = legacy_table_ref(detail.table_name.as_deref().unwrap_or_default())?;
        result
            .entry(table)
            .or_insert_with(Vec::new)
            .push(CatalogTrie::from_proto(detail)?);
    }
    Ok(result)
}
/// Keeps the entries whose trie is live in the durable catalog under this node's storage version and epoch, and returns the object keys of refused entries to delete.
/// Artefacts are advisory, so an entry that does not parse is dropped rather than faulting the log.
/// An entry under another storage version or epoch is dropped without deleting: its key is computed here, under this node's storage root, and may name another builder's file.
/// A group's object is deleted only when the catalog holds none of its members, since a member it still holds may take the same object later or be collected with it.
pub(super) fn accept_artefacts(
    message: &mut proto::ArtefactsAdded,
    durable: &rtdb_index::Snapshot,
    version: i32,
    epoch: i32,
    requires_search_publication: bool,
) -> Vec<rtdb_storage::ObjectKey> {
    let entries = std::mem::take(&mut message.entries);
    let Ok(table) = legacy_table_ref(message.table_name.as_deref().unwrap_or_default()) else {
        return Vec::new();
    };
    if message.storage_version != Some(version)
        || message.storage_epoch.unwrap_or_default() != epoch
    {
        return Vec::new();
    }
    let slug = durable.table_entry(&table).map(|entry| entry.slug.clone());
    let catalog = durable.trie_catalog();
    let mut rejected = BTreeSet::new();
    for entry in entries {
        let (Ok(key), Some(record)) = (
            entry
                .trie_key
                .as_deref()
                .unwrap_or_default()
                .parse::<TrieKey>(),
            &entry.record,
        ) else {
            continue;
        };
        if record.kind() == rtdb_format::entity_directory::RECORD_KIND {
            if catalog.accepts_entity_directory(&table, &key, record) {
                message.entries.push(entry);
            }
            continue;
        }
        if record.kind() == rtdb_format::search_manifest::RECORD_KIND {
            if key.level() == 0
                && (!requires_search_publication || search_publication_is_valid(record))
                && catalog.accepts_search_run(&table, record)
            {
                message.entries.push(entry);
            }
            continue;
        }
        let Ok(owner) = rtdb_format::keys::ArtefactOwner::of(&key, record) else {
            continue;
        };
        if catalog
            .trie(&table, &key)
            .is_some_and(|trie| trie.state == rtdb_index::TrieState::Live)
        {
            message.entries.push(entry);
            continue;
        }
        if owner
            .tries()
            .iter()
            .any(|member| member != &key && catalog.trie(&table, member).is_some())
        {
            continue;
        }
        if let Some(object) = slug
            .as_ref()
            .and_then(|slug| {
                slug.owner_artefact_key(
                    &owner,
                    record.kind(),
                    record.definition_id(),
                    record.definition_version(),
                )
                .ok()
            })
            .and_then(|key| rtdb_storage::ObjectKey::new(key).ok())
        {
            rejected.insert(object);
        }
    }
    rejected.into_iter().collect()
}

fn search_publication_is_valid(record: &proto::ArtefactRecord) -> bool {
    use rtdb_storage::{object_store::strong_entity_tag, valid_object_version};

    let Ok(change) = proto::SearchRunChange::from_artefact(record) else {
        return false;
    };
    if change.retire_only() {
        return true;
    }
    change
        .run
        .and_then(|run| run.publication)
        .is_some_and(|publication| {
            !publication.bucket().is_empty()
                && !publication.key().is_empty()
                && if publication.terminal.is_some() {
                    publication
                        .terminal_publication()
                        .is_some_and(|terminal| strong_entity_tag(&terminal.etag))
                } else {
                    valid_object_version(publication.version().as_bytes())
                }
        })
}

pub(super) async fn admit_search_intents(
    mut message: proto::ArtefactsAdded,
    durable: &Snapshot,
    store: &dyn ObjectStore,
    cancellation: &CancellationToken,
) -> Result<proto::ArtefactsAdded> {
    let Ok(table) = legacy_table_ref(message.table_name.as_deref().unwrap_or_default()) else {
        return Ok(message);
    };
    let admission = async {
        'entries: for entry in std::mem::take(&mut message.entries) {
            if let Some(record) = &entry.record
                && record.kind() == rtdb_format::search_manifest::RECORD_KIND
            {
                let Ok(change) = proto::SearchRunChange::from_artefact(record) else {
                    continue;
                };
                let Some(run) = change.run.as_ref() else {
                    continue;
                };
                if !change.retire_only()
                    && run.allocation.is_some()
                    && !durable
                        .trie_catalog()
                        .search_runs(&table)
                        .any(|active| active.digest() == run.digest())
                {
                    let Some(table_entry) = durable.table_entry(&table) else {
                        continue;
                    };
                    let Ok(intent) = run
                        .pending_key(&table_entry.slug)
                        .and_then(|key| Ok(ObjectKey::new(key)?))
                    else {
                        continue;
                    };
                    // An earlier source admission is ordered before pruning. A later one needs the intent again.
                    for may_retry in [true, false] {
                        match store.head_fresh(&intent).await {
                            Ok(_) => break,
                            Err(StorageError::MissingObject(_)) => continue 'entries,
                            Err(error) => {
                                let error = Anomaly::from(error);
                                if !may_retry
                                    || !matches!(
                                        error.category,
                                        AnomalyCategory::Unavailable | AnomalyCategory::Busy
                                    )
                                {
                                    return Err(error);
                                }
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                        }
                    }
                }
            }
            message.entries.push(entry);
        }
        Ok(message)
    };
    cancellation
        .run_until_cancelled(tokio::time::timeout(Duration::from_secs(5), admission))
        .await
        .ok_or_else(stopped)?
        .map_err(|_| {
            Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.replication/search-intent-timeout",
                "Search staging intent admission timed out",
            )
        })?
}

/// The objects of collected tries this node may hold copies of: data, meta, and the artefacts their entries record.
/// A group's artefact goes only with the last member the catalog holds.
pub(super) fn cached_objects(
    value: &rtdb_index::PartitionValue,
    table: &TableRef,
    keys: &BTreeSet<TrieKey>,
) -> Vec<rtdb_storage::ObjectKey> {
    let Some(entry) = value.table_catalog().entry(table) else {
        return Vec::new();
    };
    let tries = value.trie_catalog();
    let objects: BTreeSet<String> =
        keys.iter()
            .flat_map(|key| {
                let artefacts = tries
                    .trie(table, key)
                    .into_iter()
                    .flat_map(|trie| trie.artefacts.iter())
                    .filter_map(|record| {
                        rtdb_format::keys::ArtefactOwner::of(key, record)
                            .ok()
                            .map(|owner| (owner, record))
                    })
                    .filter(|(owner, _)| {
                        owner.tries().iter().all(|member| {
                            keys.contains(member) || tries.trie(table, member).is_none()
                        })
                    })
                    .filter_map(|(owner, record)| {
                        entry
                            .slug
                            .owner_artefact_key(
                                &owner,
                                record.kind(),
                                record.definition_id(),
                                record.definition_version(),
                            )
                            .ok()
                    });
                [entry.slug.data_key(key), entry.slug.metadata_key(key)]
                    .into_iter()
                    .chain(artefacts)
                    .collect::<Vec<_>>()
            })
            .collect();
    objects
        .into_iter()
        .filter_map(|key| rtdb_storage::ObjectKey::new(key).ok())
        .collect()
}

pub(crate) fn artefact_entries(
    entries: &[proto::ArtefactEntry],
) -> Vec<(TrieKey, proto::ArtefactRecord)> {
    entries
        .iter()
        .filter_map(|entry| {
            Some((
                entry.trie_key.as_deref()?.parse().ok()?,
                entry.record.clone()?,
            ))
        })
        .collect()
}

pub(super) fn trie_removal_unconfirmed() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.replication/trie-removal-unconfirmed",
        "The installed catalog and checkpoint do not confirm this trie removal",
    )
}
