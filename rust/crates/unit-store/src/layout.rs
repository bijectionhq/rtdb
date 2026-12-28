#[path = "layout_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout_step;

use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::ordered_hex::lex_hex,
    rtdb_storage_encoding::position::StorageEpoch,
    rtdb_storage_encoding::position::StorageVersion,
};

pub fn storage_root(version: StorageVersion, epoch: StorageEpoch, partition: u32, partitions: u32) -> Result<String> {
    Ok(StorageRoot::partitioned(version, epoch, partition, partitions)?.key())
}

/// Where one partition's objects live in a store: the storage version and epoch, and the partition when there are several.
/// Every object key a database writes is relative to its root, and a provider's configured prefix goes above it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageRoot { version: u64, epoch: u64, partition: u32, partitions: u32 }

impl StorageRoot {
    pub fn new(version: StorageVersion, epoch: StorageEpoch) -> Result<Self> {
        let (partition, partitions) = layout_step::single_partition();
        Self::partitioned(version, epoch, partition, partitions)
    }

    pub fn partitioned(version: StorageVersion, epoch: StorageEpoch, partition: u32, partitions: u32) -> Result<Self> {
        if !layout_step::has_partitions(partitions) {
            return Err(Anomaly::from_code(crate::errors::INVALID_TOTAL_PARTITIONS, "totalPartitions must be >= 1, got 0")
                .with_context("total-partitions", partitions.into()));
        }
        if !layout_step::in_range(partition, partitions) {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_PARTITION,
                format!("partition must be in 0..<{partitions}, got {partition}"),
            )
            .with_context("partition", partition.into())
            .with_context("total-partitions", partitions.into()));
        }
        Ok(Self { version: nonnegative(i64::from(version.0), "storage version")?, epoch: nonnegative(i64::from(epoch.0), "storage epoch")?, partition, partitions })
    }

    /// The root as a key prefix: `v06`, `v06_e110`, `parts/2/v06`.
    pub fn key(&self) -> String {
        let mut root = format!("v{}", lex_hex(self.version));
        if let Some(epoch) = layout_step::epoch_suffix(self.epoch) {
            root.push_str(&format!("_e{}", lex_hex(epoch)));
        }
        match layout_step::partition_directory(self.partition, self.partitions) {
            Some(part) => format!("parts/{part}/{root}"),
            None => root,
        }
    }

    /// `root` (a root's key) under a provider's configured prefix, if it has a non-empty one.
    pub fn under_prefix(prefix: Option<&str>, root: &str) -> String {
        match prefix { Some(prefix) if layout_step::use_prefix(prefix.len()) => format!("{prefix}/{root}"), _ => root.to_owned() }
    }
}

fn nonnegative(value: i64, name: &str) -> Result<u64> {
    layout_step::storage_position(value).ok_or_else(|| Anomaly::from_code(crate::errors::NEGATIVE_POSITION, format!("{name} must be non-negative")))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn partition_roots_preserve_the_single_partition_namespace() {
        assert_eq!(storage_root(StorageVersion(6), StorageEpoch(0), 0, 1).unwrap(), "v06");
        assert_eq!(storage_root(StorageVersion(6), StorageEpoch(16), 0, 1).unwrap(), "v06_e110");
        assert_eq!(storage_root(StorageVersion(6), StorageEpoch(0), 2, 4).unwrap(), "parts/2/v06");
        let invalid_partition = storage_root(StorageVersion(6), StorageEpoch(0), 2, 2).unwrap_err();
        assert_eq!(invalid_partition.code.name, "rtdb.unit-store/invalid-partition");
        assert_eq!(invalid_partition.message.as_deref(), Some("partition must be in 0..<2, got 2"));
        assert_eq!(invalid_partition.context, BTreeMap::from([
            ("partition".into(), 2.into()),
            ("total-partitions".into(), 2.into()),
        ]));
        let invalid_count = storage_root(StorageVersion(6), StorageEpoch(0), 0, 0).unwrap_err();
        assert_eq!(invalid_count.code.name, "rtdb.unit-store/invalid-total-partitions");
        assert_eq!(invalid_count.message.as_deref(), Some("totalPartitions must be >= 1, got 0"));
        assert_eq!(invalid_count.context, BTreeMap::from([("total-partitions".into(), 0.into())]));
        assert_eq!(StorageRoot::new(StorageVersion(6), StorageEpoch(16)).unwrap().key(), "v06_e110");
        assert_eq!(StorageRoot::under_prefix(Some("tenants/acme"), "v06"), "tenants/acme/v06");
        assert_eq!(StorageRoot::under_prefix(Some(""), "v06"), "v06", "an empty prefix is no prefix");
    }
}
