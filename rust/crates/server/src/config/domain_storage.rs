use std::time::Duration;

use rtdb_crypt::StorageDomain;
use rtdb_format::config::{Yaml, YamlFields};
use rtdb_types::Result;

use super::{duration, invalid};

/// `domainStorage`: the storage domain whose objects and keys a placed node's databases live in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomainStorageSettings {
    pub bucket: String,
    pub prefix: Option<String>,
    pub domain: StorageDomain,
    /// The collector's cadence, which `collection_grace` must cover twice; the server itself runs no collection loop.
    pub collection_interval: Duration,
    pub collection_grace: Duration,
    pub key_service: KeyServiceSettings,
}

/// The domain's key buckets and its multi-Region KMS key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyServiceSettings {
    pub primary_bucket: String,
    pub replica_bucket: String,
    pub kms_key_arn: String,
}

impl DomainStorageSettings {
    pub(super) fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage")?;
        let bucket = fields.required_string("bucket")?;
        let prefix = fields.string("prefix")?;
        let domain = StorageDomain::new(fields.required_string("domain")?)?;
        let collection_interval = duration(&mut fields, "collectionInterval", 10 * 60)?;
        let collection_grace = duration(&mut fields, "collectionGrace", 60 * 60)?;
        let key_service = KeyServiceSettings::decode(fields.require("keyService")?)?;
        fields.finish()?;
        if collection_interval.is_zero() {
            return Err(invalid("domainStorage.collectionInterval must be positive"));
        }
        if collection_grace < collection_interval.saturating_mul(2) {
            return Err(invalid("domainStorage.collectionGrace must be at least twice collectionInterval"));
        }
        Ok(Self { bucket, prefix, domain, collection_interval, collection_grace, key_service })
    }
}

impl KeyServiceSettings {
    fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "domainStorage.keyService")?;
        let settings = Self {
            primary_bucket: fields.required_string("primaryBucket")?,
            replica_bucket: fields.required_string("replicaBucket")?,
            kms_key_arn: fields.required_string("kmsKeyArn")?,
        };
        fields.finish()?;
        Ok(settings)
    }
}
