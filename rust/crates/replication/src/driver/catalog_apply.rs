use super::*;

impl ReplicationDriver {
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
