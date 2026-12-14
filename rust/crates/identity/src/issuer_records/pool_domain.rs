use rtdb_store::register::{Domain, GrantClass, RegisterFamily, RegisterKey, WriteDiscipline};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

/// Permanent pool to storage domain binding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolDomainRecord {
    pub domain: Domain,
}

impl PoolDomainRecord {
    pub const FAMILY: RegisterFamily = RegisterFamily::new(
        GrantClass::PoolCreateOnly,
        WriteDiscipline::CreateOnly,
        rtdb_store::register_owner!(persisted "rtdb-cell"),
        "pool-domain",
        1,
    );
    pub const KEY_SUFFIX: &'static str = "domain";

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
            "rtdb/cell/cell-a/cell-admin/rtdb-identity/member-account/012345678901",
        );
        assert_eq!(
            PoolDomainRecord::key("orders").unwrap().as_str(),
            "rtdb/pool/orders/pool-create/rtdb-cell/pool-domain/domain",
        );
    }
}
