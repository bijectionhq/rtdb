//! Byte encoding of the namespace used to address write receipts.

use rtdb_crypto::KeyDigest;
use sha2::{Digest, Sha256};

use crate::{
    capability::{Coverage, LabelCoverage, RootRef},
    trust_roots::AdmittedCapability,
};

mod f2;

pub use f2::{Account, ConfiguredSource, ExactBirth, candidate_for_capability, candidate_for_configured};

const DOMAIN_CAPABILITY: &[u8] = b"rtdb.auth/receipt-namespace/capability/v1\0";
const DOMAIN_CONFIGURED: &[u8] = b"rtdb.auth/receipt-namespace/configured/v1\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ReceiptNamespace([u8; 32]);

impl ReceiptNamespace {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn into_bytes(self) -> [u8; 32] {
        self.0
    }
}

/// Credential identity inputs in the existing configured receipt encoding.
pub enum ConfiguredAccount<'a> {
    Local(&'a str),
    Oidc { issuer: &'a str, subject: &'a str },
}

pub fn for_capability(capability: &AdmittedCapability) -> ReceiptNamespace {
    match capability.coverage() {
        Coverage::Database {
            id,
            birth_key,
            labels,
        } => capability_database(
            capability.root(),
            capability.subject_key(),
            *id,
            birth_key,
            labels,
        ),
        Coverage::Cell => capability_database(
            capability.root(),
            capability.subject_key(),
            [0; 16],
            &[],
            &LabelCoverage::All,
        ),
        Coverage::KeyRanges { ranges } => {
            let mut hash = Sha256::new();
            hash.update(DOMAIN_CAPABILITY);
            hash_root_ref(&mut hash, capability.root());
            hash.update(capability.subject_key());
            hash.update([2u8]);
            hash.update((ranges.len() as u64).to_be_bytes());
            for range in ranges {
                hash.update((range.start().len() as u64).to_be_bytes());
                hash.update(range.start());
                match range.end() {
                    Some(end) => {
                        hash.update([1u8]);
                        hash.update((end.len() as u64).to_be_bytes());
                        hash.update(end);
                    }
                    None => hash.update([0u8]),
                }
            }
            ReceiptNamespace(hash.finalize().into())
        }
    }
}

pub fn capability_database(
    root: &RootRef,
    subject_key: KeyDigest,
    database_id: [u8; 16],
    birth_key: &[u8],
    labels: &LabelCoverage,
) -> ReceiptNamespace {
    let mut hash = Sha256::new();
    hash.update(DOMAIN_CAPABILITY);
    hash_root_ref(&mut hash, root);
    hash.update(subject_key);
    hash_database_target(&mut hash, database_id, birth_key, labels);
    ReceiptNamespace(hash.finalize().into())
}

pub fn configured(
    account: ConfiguredAccount<'_>,
    database_id: [u8; 16],
    birth_key: &[u8],
    labels: &LabelCoverage,
) -> ReceiptNamespace {
    let mut hash = Sha256::new();
    hash.update(DOMAIN_CONFIGURED);
    match account {
        ConfiguredAccount::Local(name) => {
            hash.update([0u8]);
            hash.update((name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
        }
        ConfiguredAccount::Oidc { issuer, subject } => {
            hash.update([1u8]);
            hash.update((issuer.len() as u64).to_be_bytes());
            hash.update(issuer.as_bytes());
            hash.update((subject.len() as u64).to_be_bytes());
            hash.update(subject.as_bytes());
        }
    }
    hash_database_target(&mut hash, database_id, birth_key, labels);
    ReceiptNamespace(hash.finalize().into())
}

fn hash_root_ref(hash: &mut Sha256, root: &RootRef) {
    match root {
        RootRef::PoolSigner { .. } => hash.update([0u8]),
        RootRef::Operator(id) => {
            hash.update([1u8]);
            hash.update((id.as_str().len() as u64).to_be_bytes());
            hash.update(id.as_str().as_bytes());
        }
    }
}

fn hash_database_target(
    hash: &mut Sha256,
    database_id: [u8; 16],
    birth_key: &[u8],
    labels: &LabelCoverage,
) {
    hash.update(database_id);
    hash.update((birth_key.len() as u64).to_be_bytes());
    hash.update(birth_key);
    match labels {
        LabelCoverage::All => hash.update([0u8]),
        LabelCoverage::Only(scope) => {
            hash.update([1u8]);
            hash.update((scope.read.len() as u64).to_be_bytes());
            for label in &scope.read {
                hash.update((label.len() as u64).to_be_bytes());
                hash.update(label);
            }
            hash.update((scope.write.len() as u64).to_be_bytes());
            for label in &scope.write {
                hash.update((label.len() as u64).to_be_bytes());
                hash.update(label);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{labels::LabelScope, ordered_hex::hex_bytes};
    use rtdb_domain::{names::RootId};

    use super::*;

    #[test]
    fn existing_receipt_namespace_bytes_are_preserved() {
        let all = LabelCoverage::All;
        let restricted = LabelCoverage::Only(LabelScope {
            read: [b"r".to_vec()].into(),
            write: [b"w".to_vec()].into(),
        });
        let operator = RootRef::Operator(RootId::try_from("custodian".to_owned()).unwrap());
        let database = [1; 16];
        let birth = &[0, 1];
        for (namespace, expected) in [
            (
                configured(ConfiguredAccount::Local("alice"), database, birth, &all),
                "44cda18353a974312574b1234b6a67ca233cc7bd3b321be0c3340b211581a7e0",
            ),
            (
                configured(
                    ConfiguredAccount::Oidc {
                        issuer: "https://issuer.example/",
                        subject: "alice",
                    },
                    database,
                    birth,
                    &all,
                ),
                "28a21199d38febd65f96f201ff167a3b4dcf69c11b0fb2f4a46db0f930b66fd6",
            ),
            (
                capability_database(&operator, [3; 32], database, birth, &restricted),
                "815a8b96810a17524df81ecf342bcf273e8132b07d9ceb535cc1395a2bfe13fa",
            ),
        ] {
            assert_eq!(hex_bytes(namespace.as_bytes()), expected);
        }
    }
}
