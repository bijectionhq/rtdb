//! Passive custody capabilities shared by publication, recovery and log keys.
use std::{path::Path, sync::Arc};

use bijection_effects::Entropy;
use futures::future::BoxFuture;
use keyhome::{FileKms, Kms, MemoryKms};
use bijection_effects::Key32;
use rtdb_value::error::Result;

use crate::keyrings::custody_error;

/// AWS KMS binds each envelope to the hex encoding of its wrapping context.
pub const WRAPPING_CONTEXT: &str = "keyhome-context";

/// The wrapping authority of one storage domain. Only the constructors below
/// choose media. A recovery authority gets a regional client alone.
pub struct DomainKey(Box<dyn Kms>);

impl DomainKey {
    pub(crate) fn memory(master: &crate::DataKey, entropy: Arc<dyn Entropy>) -> Arc<Self> {
        Arc::new(Self(Box::new(MemoryKms::new(Key32::copied(master), entropy))))
    }

    pub fn local(path: impl AsRef<Path>, entropy: Arc<dyn Entropy>) -> Result<Arc<Self>> {
        let key = FileKms::open(path, entropy).map_err(|error| custody_error("local domain key", error))?;
        Ok(Arc::new(Self(Box::new(key))))
    }

    #[cfg(feature = "aws")]
    pub fn regional(client: aws_sdk_kms::Client, key: impl Into<String>, domain: &str) -> Arc<Self> {
        Arc::new(Self(Box::new(keyhome::AwsKms::new(client, key, domain))))
    }

    #[cfg(feature = "aws")]
    pub fn replicated(
        primary: aws_sdk_kms::Client, key: String, replica: aws_sdk_kms::Client, replica_key: String, domain: &str,
    ) -> Arc<Self> {
        Arc::new(Self(Box::new(keyhome::AwsKms::with_replica(primary, key, replica, replica_key, domain))))
    }

    #[cfg(feature = "test-support")]
    pub async fn probe_wrap(&self, context: &[u8], key: &Key32) -> Result<Vec<u8>> {
        self.wrap(context, key).await.map_err(|error| custody_error("domain key probe", error))
    }
}

impl Kms for DomainKey {
    fn wrap<'a>(&'a self, context: &'a [u8], key: &'a Key32) -> BoxFuture<'a, keyhome::Result<Vec<u8>>> {
        self.0.wrap(context, key)
    }

    fn unwrap<'a>(&'a self, context: &'a [u8], wrapped: &'a [u8]) -> BoxFuture<'a, keyhome::Result<Key32>> {
        self.0.unwrap(context, wrapped)
    }
}

pub const SECONDARY_REPAIR_STUCK_TOTAL: &str = "keyhome_secondary_repair_stuck_total";

/// A metrics reader has no authority to open or retire a key.
pub trait RepairStats: Send + Sync {
    fn stuck_secondary_repairs(&self) -> u64;
}

impl RepairStats for keyhome::KeyHome {
    fn stuck_secondary_repairs(&self) -> u64 { self.stuck_secondary_repairs() }
}

/// Serving log writes can owe a follow. Fixtures that inspect both copies
/// immediately after a write require both acknowledgements.
pub const SERVING_LOG: keyhome::ReplicaPolicy = keyhome::ReplicaPolicy::DeferredFollow;
#[cfg(feature = "test-support")]
pub const MIRRORED_LOG: keyhome::ReplicaPolicy = keyhome::ReplicaPolicy::Synchronous;

struct LogKekNames;

impl keyhome::KeyNames for LogKekNames {
    const CONTEXT: &'static [u8] = b"rtdb/keyhome/log-pool-kek/v1\0";
    const LEASE: std::time::Duration = crate::keyrings::L_KEY;
    const WATCH: std::time::Duration = crate::keyrings::KEY_WATCH;
    type Id = ();

    fn path(&self, (): ()) -> String { String::new() }
    fn binding(&self, (): ()) -> Vec<u8> { Vec::new() }
}

/// The pool KEK generations kept in a storage domain's log key home.
pub struct LogPoolKeks {
    keys: keyhome::GroupKeys<LogKekNames>,
}

impl LogPoolKeks {
    pub async fn open(
        domain: &str,
        primary: Arc<dyn bijection_object_store::Bucket>,
        secondary: Arc<dyn bijection_object_store::Bucket>,
        policy: keyhome::ReplicaPolicy,
        kms: Arc<DomainKey>,
        runtime: keyhome::KeyRuntime,
    ) -> Result<Self> {
        let reserved = keyhome::KeyHome::open_reserving(domain, primary, secondary, policy, runtime, "log")
            .await
            .map_err(|error| custody_error("log key home", error))?;
        Ok(Self { keys: keyhome::GroupKeys::new(reserved, kms, LogKekNames) })
    }

    pub fn repairs(&self) -> Arc<dyn RepairStats> {
        self.keys.home().clone()
    }

    pub async fn newest(&self, pool: &str) -> Result<u32> {
        self.keys.group_kek_generation(pool).await.map_err(|error| custody_error(pool, error))
    }

    pub async fn rotate(&self, pool: &str, from: u32) -> Result<PoolRotation> {
        self.keys.rotate_group_kek(pool, from).await.map(Into::into).map_err(|error| custody_error(pool, error))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PoolRotation {
    Replaced { by: u32 },
    Other { newest: u32 },
}

impl From<keyhome::Rotation> for PoolRotation {
    fn from(rotation: keyhome::Rotation) -> Self {
        match rotation {
            keyhome::Rotation::Replaced { by } => Self::Replaced { by },
            keyhome::Rotation::Refused { newest } => Self::Other { newest },
        }
    }
}

#[cfg(feature = "test-support")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentKey {
    Absent,
    Present(Key32),
    Retired,
}

#[cfg(feature = "test-support")]
impl SegmentKey {
    pub fn observed(read: keyhome::Result<Key32>) -> Result<Self> {
        use crate::keyrings::{HomeRefusal, home_refusal};

        match read {
            Ok(key) => Ok(Self::Present(key)),
            Err(error) => match home_refusal(&error) {
                HomeRefusal::Retired => Ok(Self::Retired),
                HomeRefusal::Missing => Ok(Self::Absent),
                HomeRefusal::Busy | HomeRefusal::Unanswered | HomeRefusal::Other => Err(custody_error("segment key", error)),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_rotation_preserves_the_newest_generation_without_claiming_replacement() {
        assert_eq!(PoolRotation::from(keyhome::Rotation::Refused { newest: 9 }), PoolRotation::Other { newest: 9 });
        assert_eq!(PoolRotation::from(keyhome::Rotation::Replaced { by: 4 }), PoolRotation::Replaced { by: 4 });
    }

    #[cfg(feature = "test-support")]
    #[test]
    fn only_a_definitive_segment_read_reports_absence_or_retirement() {
        use keyhome::Error;

        let read = SegmentKey::observed;
        assert_eq!(read(Ok(Key32::new([7; 32]))).unwrap(), SegmentKey::Present(Key32::new([7; 32])));
        assert_eq!(read(Err(Error::NotFound("segment".into()))).unwrap(), SegmentKey::Absent);
        assert_eq!(read(Err(Error::Punctured)).unwrap(), SegmentKey::Retired);
        assert_eq!(read(Err(Error::Busy("busy".into()))).unwrap_err().code, rtdb_blob::error::KEY_HOME_BUSY);
        assert_eq!(read(Err(Error::Corrupt("bytes".into()))).unwrap_err().code, rtdb_blob::error::KEY_HOME_DAMAGED);
        let lost = read(Err(Error::Unsettled("lost".into()))).unwrap_err();
        assert!(lost.has_detail(rtdb_value::error::public::OUTCOME_UNKNOWN));
    }
}
