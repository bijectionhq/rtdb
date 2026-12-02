use std::collections::BTreeMap;

use rtdb_format::{block::proto as block_pb, catalog::TableBlock, log::proto as log_pb};
use rtdb_types::{BlockIndex, CivilDate, Result, TableRef, Timestamp};

use super::{CatalogTrie, Shard, ShardValue, TableTries, TrieCatalog, TrieState, invalid};

impl TrieCatalog {
    pub fn partitions(&self, table: &TableRef) -> Result<Vec<block_pb::Partition>> {
        self.tables
            .get(table)
            .into_iter()
            .flat_map(|table| table.shards.iter())
            .map(|(shard, state)| {
                Ok(block_pb::Partition {
                    level: Some(i32::try_from(shard.level).map_err(invalid)?),
                    part: Some(shard.part.clone()),
                    recency: shard.recency.map(date_micros).transpose()?,
                    max_block_index: Some(state.max_block_index.0),
                    tries: [0, 1, 2]
                        .into_iter()
                        .flat_map(|state_order| {
                            state.tries.values().rev().filter(move |trie| {
                                state_order
                                    == match trie.state {
                                        TrieState::Live => 0,
                                        TrieState::Nascent => 1,
                                        TrieState::Garbage { .. } => 2,
                                    }
                            })
                        })
                        .map(|trie| {
                            let mut wire = trie.to_proto(table);
                            wire.table_name = None;
                            wire
                        })
                        .collect(),
                })
            })
            .collect()
    }

    pub fn load(
        blocks: &BTreeMap<TableRef, TableBlock>,
        file_size_target: i64,
        as_of: Timestamp,
    ) -> Result<Self> {
        let partitions = blocks
            .iter()
            .map(|(table, block)| Ok((table.clone(), table_partitions(block)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let modern = partitions
            .values()
            .filter_map(|partitions| {
                partitions
                    .iter()
                    .find_map(|partition| partition.tries.first())
            })
            .all(|trie| trie.trie_state.is_some());
        let mut catalog = Self::new(file_size_target)?;
        for (table, partitions) in partitions {
            if !modern {
                for partition in partitions {
                    catalog = catalog.with_tries(
                        table.clone(),
                        partition
                            .tries
                            .iter()
                            .map(CatalogTrie::from_proto)
                            .collect::<Result<Vec<_>>>()?,
                        as_of,
                    )?;
                }
                continue;
            }
            let reconstruct_watermarks = partitions
                .first()
                .is_some_and(|partition| partition.max_block_index.is_none());
            let mut state = TableTries::default();
            let wire = blocks[&table].as_proto();
            if wire
                .search_runs
                .iter()
                .chain(
                    wire.retired_search_runs
                        .iter()
                        .filter_map(|retired| retired.run.as_ref()),
                )
                .filter_map(|run| run.source_receipt.as_ref())
                .any(|receipt| receipt.table() != table.schema_and_table())
            {
                return Err(invalid("Search history receipt belongs to another table"));
            }
            state.directory =
                std::sync::Arc::new(crate::entity_directory::DirectoryManifest::load(
                    wire.entity_directory.clone(),
                    wire.retired_entity_directories.clone(),
                )?);
            state.search = std::sync::Arc::new(crate::search_manifest::SearchManifest::load(
                &wire.search_runs,
                &wire.retired_search_runs,
            )?);
            state.retired = wire.retired_as_of_micros.map(Timestamp);
            Self::load_term_directories(&mut state, &blocks[&table], as_of)?;
            for partition in partitions {
                let shard = decode_shard(&partition)?;
                let mut value = ShardValue::default();
                for wire in partition.tries {
                    let mut trie = CatalogTrie::from_proto(&wire)?;
                    trie.artefacts.retain(|record| {
                        rtdb_format::term_directory::sealed_change(record).is_none()
                    });
                    if Shard::of(&trie.key) != shard {
                        return Err(invalid("Recorded trie differs from its partition"));
                    }
                    value.insert(trie);
                }
                value.max_block_index = partition
                    .max_block_index
                    .map(BlockIndex)
                    .unwrap_or(value.max_block_index.max(BlockIndex(0)));
                state.shards.insert(shard, value);
            }
            catalog.install_restored_table(table, state, reconstruct_watermarks, as_of);
        }
        Ok(catalog)
    }
    fn load_term_directories(
        state: &mut TableTries,
        block: &TableBlock,
        as_of: Timestamp,
    ) -> Result<()> {
        let wire = block.as_proto();
        std::sync::Arc::make_mut(&mut state.search).load_term_directories(
            &wire.term_directories,
            &wire.retired_term_directories,
            as_of,
        )
    }
}

fn table_partitions(block: &TableBlock) -> Result<Vec<block_pb::Partition>> {
    if !block.partitions().is_empty() {
        return Ok(block.partitions().to_vec());
    }
    let mut shards: BTreeMap<Shard, Vec<log_pb::TrieDetails>> = BTreeMap::new();
    for wire in &block.as_proto().tries {
        let trie = CatalogTrie::from_proto(wire)?;
        shards
            .entry(Shard::of(&trie.key))
            .or_default()
            .push(wire.clone());
    }
    shards
        .into_iter()
        .map(|(shard, tries)| {
            Ok(block_pb::Partition {
                level: Some(i32::try_from(shard.level).map_err(invalid)?),
                part: Some(shard.part),
                recency: shard.recency.map(date_micros).transpose()?,
                tries,
                max_block_index: None,
            })
        })
        .collect()
}

fn decode_shard(partition: &block_pb::Partition) -> Result<Shard> {
    Ok(Shard {
        level: i64::from(partition.level.unwrap_or_default()),
        part: partition.part.clone().unwrap_or_default(),
        recency: partition
            .recency
            .map(|micros| CivilDate::from_epoch_day(micros.div_euclid(86_400_000_000)))
            .transpose()?,
    })
}
fn date_micros(date: CivilDate) -> Result<i64> {
    date.epoch_day()
        .checked_mul(86_400_000_000)
        .ok_or_else(|| invalid("Trie recency exceeds microsecond range"))
}
