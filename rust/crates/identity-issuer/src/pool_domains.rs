use std::sync::Arc;

use rtdb_identity::issuer_records::PoolDomainRecord;
use rtdb_identity::PoolAddress;
use rtdb_identity_aws::{PoolDomainSource, registers::S3IssuerRegisters};
use rtdb_value::{error::Result};
use rtdb_domain::{names::DomainName};

pub(super) struct S3PoolDomains(pub(super) Arc<S3IssuerRegisters>);

#[async_trait::async_trait]
impl PoolDomainSource for S3PoolDomains {
    async fn current(&self, pool: &PoolAddress) -> Result<Option<DomainName>> {
        let key = PoolDomainRecord::key(pool.pool())?;
        self.0.read(key.as_str()).await?.map(|bytes| decode_domain(&bytes)).transpose()
    }
}

fn decode_domain(bytes: &[u8]) -> Result<DomainName> {
    DomainName::try_from(PoolDomainRecord::decode(bytes)?.domain.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_domain_envelopes_use_the_cell_format_and_a_single_safe_segment() {
        assert_eq!(
            decode_domain(br#"{"format":2,"write":"00000000-0000-4000-8000-000000000001","value":{"domain":"other-domain","media":{"objects":"s3://o","primary_keys":"s3://p","replica_keys":"s3://r"}}}"#).unwrap().as_str(),
            "other-domain",
        );
        assert!(decode_domain(br#"{"format":2,"value":{"domain":"other-domain","media":{"objects":"s3://o","primary_keys":"s3://p","replica_keys":"s3://r"}}}"#).is_err());
        assert!(decode_domain(br#"{"format":9,"write":"00000000-0000-4000-8000-000000000001","value":{"domain":"blue","media":{"objects":"s3://o","primary_keys":"s3://p","replica_keys":"s3://r"}}}"#).is_err());
        assert!(decode_domain(br#"{"format":2,"write":"00000000-0000-4000-8000-000000000001","value":{"domain":"blue/other","media":{"objects":"s3://o","primary_keys":"s3://p","replica_keys":"s3://r"}}}"#).is_err());
        assert!(decode_domain(br#"{"format":2,"write":"00000000-0000-4000-8000-000000000001","value":{"domain":"blue","media":{"objects":"s3://o","primary_keys":"s3://p","replica_keys":"s3://r"},"pool":"other"}}"#).is_err());
        assert!(decode_domain(br#"{"format":2,"write":"00000000-0000-4000-8000-000000000001","value":{"domain":"blue"}}"#).is_err(), "a binding names its media");
    }
}
