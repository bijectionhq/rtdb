use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use std::fmt;

macro_rules! position {
    ($($name:ident: $primitive:ty),+ $(,)?) => { $(
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(pub $primitive);
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
        }
    )+ };
}

position!(SourcePosition: i64, ReplicaPosition: i64,
    StorageEpoch: i32, StorageVersion: i32);

/// The installed replica prefix captured with a physical catalog.
/// The log epoch is explicit because its empty prefix is encoded as epoch base minus one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogCut {
    pub storage_version: StorageVersion,
    pub storage_epoch: StorageEpoch,
    pub replica_epoch: StorageEpoch,
    pub through: ReplicaPosition,
}

/// The published root used to reconstruct an admitted catalog cut.
#[derive(Clone, Copy, Debug)]
pub struct CatalogCheckpoint {
    pub boundary: ReplicaPosition,
    pub root: [u8; 32],
}


use rtdb_value::position::S3ObjectNamespace;

/// A conditional write at one physical S3 key in a bucket that has never been versioned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3TombstoneTarget {
    pub namespace: S3ObjectNamespace,
    pub key: String,
    pub condition: S3TombstoneCondition,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S3TombstoneCondition {
    Absent,
    Matches(String),
}

const OFFSET_LIMIT: i64 = 1_i64 << 48;
const EPOCH_LIMIT: i32 = 1_i32 << 15;

fn is_encodable_log_epoch(epoch: i32) -> bool { (0..EPOCH_LIMIT).contains(&epoch) }

fn encode_message_id(epoch: StorageEpoch, offset: i64) -> Result<i64> {
    if !is_encodable_log_epoch(epoch.0) {
        return Err(Anomaly::incorrect("xtdb/invalid-log-epoch", "Log epoch must be in 0..=32767"));
    }
    if !(-1..OFFSET_LIMIT).contains(&offset) {
        return Err(Anomaly::incorrect("xtdb/invalid-log-offset", "Log offset must be the empty prefix or a nonnegative 48-bit value"));
    }
    Ok((i64::from(epoch.0) << 48) + offset)
}

macro_rules! message_position {
    ($($name:ident),+ $(,)?) => { $(
        impl $name {
            /// Packs an epoch and a raw offset using XTDB's signed addition, including offset -1.
            pub fn from_epoch_offset(epoch: StorageEpoch, offset: i64) -> Result<Self> {
                encode_message_id(epoch, offset).map(Self)
            }
            pub fn epoch(self) -> StorageEpoch { StorageEpoch((self.0 >> 48) as i32) }
            pub fn offset(self) -> i64 { self.0 & (OFFSET_LIMIT - 1) }
            /// A foreign epoch or a negative message ID resumes at the start of this epoch.
            pub fn after_offset(self, epoch: StorageEpoch) -> i64 {
                if self.0 < 0 || self.epoch() != epoch { -1 } else { self.offset() }
            }
        }
    )+ };
}

message_position!(SourcePosition, ReplicaPosition);
