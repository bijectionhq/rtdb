use rtdb_register_schema::register::{GrantClass, RegisterFamily, RegisterKey, WriteDiscipline};
use rtdb_store::register::Domain;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

#[path = "pool_domain_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_domain_step;
use pool_domain_step as step;

/// The storage domain a pool serves.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolDomainRecord {
    pub domain: Domain,
}

/// Where a storage domain's objects, its two copies of keys, and Logkeeper's registers and copies of keys are, as its
/// deployment names them. The domain has one such
/// record for all of its pools, so no two of them open different media. Media under other names can be empty, and an empty
/// store reads as a store that owes nothing, so a process opens none before its own names match these.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaNames {
    pub objects: String,
    pub primary_keys: String,
    pub replica_keys: String,
    pub log_registers: String,
    pub log_primary_keys: String,
    pub log_replica_keys: String,
}

/// The storage domain a deployment names, with the names of its media.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageBinding {
    pub domain: Domain,
    pub media: MediaNames,
}

impl std::fmt::Display for PoolDomainRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "storage domain {}", self.domain) }
}

impl std::fmt::Display for MediaNames {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { objects, primary_keys, replica_keys, log_registers, log_primary_keys, log_replica_keys } = self;
        write!(f, "objects in {objects}, keys in {primary_keys} and {replica_keys}, log registers in {log_registers} and log keys in \
            {log_primary_keys} and {log_replica_keys}")
    }
}

impl std::fmt::Display for StorageBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "storage domain {} with {}", self.domain, self.media)
    }
}

impl StorageBinding {
    /// A storage domain whose media live in this process's memory.
    pub fn in_memory(domain: impl Into<String>) -> Self {
        let media = MediaNames {
            objects: step::memory_objects().into(),
            primary_keys: step::memory_keys(false).into(),
            replica_keys: step::memory_keys(true).into(),
            log_registers: step::memory_log_registers().into(),
            log_primary_keys: step::memory_log_keys(false).into(),
            log_replica_keys: step::memory_log_keys(true).into(),
        };
        Self { domain: Domain::new(domain), media }
    }
}

impl MediaNames {
    /// Control alone writes it: the bucket policy refuses every other principal and any replacement.
    pub const FAMILY: RegisterFamily = RegisterFamily::new(
        GrantClass::DomainMutable,
        WriteDiscipline::CreateThenDelete,
        rtdb_register_schema::register_owner!(),
        step::media_family(),
        step::media_format(),
    );
    pub const KEY_SUFFIX: &'static str = step::media_suffix();

    pub fn key(domain: &Domain) -> Result<RegisterKey> {
        Self::FAMILY.key(domain.as_str(), &[Self::KEY_SUFFIX])
    }
}

impl PoolDomainRecord {
    pub const FAMILY: RegisterFamily = RegisterFamily::new(
        GrantClass::PoolCreateOnly,
        WriteDiscipline::CreateThenDelete,
        rtdb_register_schema::register_owner!(),
        step::pool_family(),
        step::pool_format(),
    );
    pub const KEY_SUFFIX: &'static str = step::pool_suffix();

    pub fn key(pool: &str) -> Result<RegisterKey> {
        Self::FAMILY.key(pool, &[Self::KEY_SUFFIX])
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        rtdb_store::register::decode_envelope(Self::FAMILY.format(), bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::issuer_records::accounts::account_key;
    use rtdb_domain::cell_account::AccountId;

    #[test]
    fn issuer_records_use_the_deployed_register_namespaces() {
        let account = AccountId::parse("012345678901").unwrap();
        assert_eq!(
            account_key("cell-a", &account).unwrap().as_str(),
            "rtdb/cell/cell-a/cell-admin/rtdb-identity-records/member-account/012345678901",
        );
        assert_eq!(
            PoolDomainRecord::key("orders").unwrap().as_str(),
            "rtdb/pool/orders/pool-create/rtdb-identity-records/pool-domain/domain",
        );
        assert_eq!(
            MediaNames::key(&Domain::new("main")).unwrap().as_str(),
            "rtdb/domain/main/domain-mutable/rtdb-identity-records/domain-media/names",
        );
    }
}
