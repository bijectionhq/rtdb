use std::num::NonZeroU64;

use minicbor::Encoder;
use rtdb_value::{error::Result};
use rtdb_domain::{names::{CellName, PoolName}, tenant::{AccountIncarnation, TenantSelector}};
use sha2::{Digest, Sha256};

use crate::{
    actor::{self, Purpose},
    capability::{AccessTarget, LabelCoverage, encode_coverage, encode_label_coverage, encode_pool_ceiling, encode_root_ref},
    trust_roots::{AdmittedCapability, invalid_grant},
};

use super::ReceiptNamespace;

mod preimage;

/// Authenticated birth facts supplied by the settlement owner.
pub struct ExactBirth<'a> {
    pub cell: &'a CellName,
    pub pool: &'a PoolName,
    pub database: [u8; 16],
    pub key: &'a [u8],
}

/// The immutable account identity available from verified proof.
pub enum Account<'a> {
    Local { realm: &'a CellName, subject: &'a str, incarnation: AccountIncarnation },
    Oidc { issuer: &'a str, subject: &'a str },
}

pub enum ConfiguredSource {
    Grant([u8; 32]),
    DevelopmentRule([u8; 32]),
}

/// A candidate for a first claim. The settlement owner must prove absence of an
/// original binding before classifying it. It carries no authority to order.
pub fn candidate_for_capability(
    capability: &AdmittedCapability,
    account: Option<Account<'_>>,
    epoch: NonZeroU64,
    birth: ExactBirth<'_>,
) -> Result<ReceiptNamespace> {
    check_birth(&birth, account.as_ref())?;
    let target = AccessTarget::Database {
        id: birth.database, birth_key: birth.key, labels: capability.label_coverage(),
    };
    if capability.cell() != birth.cell || capability.pool() != birth.pool
        || !capability.leaf().pool_ceiling.admits(birth.pool) || !capability.coverage().admits(target)
    {
        return Err(invalid_grant());
    }

    let stable_key = capability.tenant_member_key().unwrap_or_else(|| capability.subject_key());
    let mut source = Encoder::new(Vec::new());
    build(source.array(3).and_then(|e| e.u8(2)).and_then(|e| e.bytes(&stable_key)));
    build(encode_root_ref(&mut source, capability.root()));

    let mut coverage = Encoder::new(Vec::new());
    build(coverage.array(3).and_then(|e| e.u8(1)));
    build(encode_pool_ceiling(&mut coverage, &capability.leaf().pool_ceiling));
    build(encode_coverage(&mut coverage, capability.coverage()));

    let actor = account.map_or_else(
        || TenantSelector::CapabilityKey { cell: capability.cell().clone(), key_digest: stable_key },
        Account::selector,
    );
    let actor = actor::digest(Purpose::ReceiptCandidate, &actor);
    Ok(address(epoch, birth, actor, source.into_writer(), coverage.into_writer()))
}

pub fn candidate_for_configured(
    account: Account<'_>, source: ConfiguredSource, raw_labels: &LabelCoverage,
    epoch: NonZeroU64, birth: ExactBirth<'_>,
) -> Result<ReceiptNamespace> {
    check_birth(&birth, Some(&account))?;
    if !raw_labels.valid() { return Err(invalid_grant()); }
    let mut origin = Encoder::new(Vec::new());
    let (kind, id) = match source {
        ConfiguredSource::Grant(id) => (0, id),
        ConfiguredSource::DevelopmentRule(id) => (1, id),
    };
    build(origin.array(2).and_then(|e| e.u8(kind)).and_then(|e| e.bytes(&id)));

    let mut coverage = Encoder::new(Vec::new());
    build(coverage.array(2).and_then(|e| e.u8(0)));
    build(encode_label_coverage(&mut coverage, raw_labels));
    let actor = actor::digest(Purpose::ReceiptCandidate, &account.selector());
    Ok(address(epoch, birth, actor, origin.into_writer(), coverage.into_writer()))
}

fn check_birth(birth: &ExactBirth<'_>, account: Option<&Account<'_>>) -> Result<()> {
    let in_realm = match account {
        Some(Account::Local { realm, subject, .. }) => *realm == birth.cell && !subject.is_empty(),
        Some(Account::Oidc { issuer, subject }) => !issuer.is_empty() && !subject.is_empty(),
        None => true,
    };
    if birth.database == [0; 16] || birth.key.is_empty() || !in_realm {
        return Err(invalid_grant());
    }
    Ok(())
}

impl Account<'_> {
    fn selector(self) -> TenantSelector {
        match self {
            Self::Local { realm, subject, incarnation } =>
                TenantSelector::Local { realm: realm.clone(), subject: subject.to_owned(), incarnation },
            Self::Oidc { issuer, subject } => TenantSelector::Oidc { issuer: issuer.to_owned(), subject: subject.to_owned() },
        }
    }
}

fn address(epoch: NonZeroU64, birth: ExactBirth<'_>, actor: [u8; 32], source: Vec<u8>, coverage: Vec<u8>) -> ReceiptNamespace {
    let realm = digest(b"realm", birth.cell.as_str().as_bytes());
    let authority = digest(b"authority", &source);
    let raw = digest(b"coverage", &coverage);
    let encoded = preimage::encode(epoch.get(), &realm, &authority, &actor, &birth.database, &raw, birth.key);
    ReceiptNamespace(Sha256::digest(encoded).into())
}

fn digest(domain: &[u8], bytes: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.authz/receipt-field/v1\0");
    hash.update(domain);
    hash.update([0]);
    hash.update(bytes);
    hash.finalize().into()
}

#[allow(clippy::expect_used, reason = "A vector takes every write. A name made of a part would join two owners.")]
fn build<T>(encoded: std::result::Result<T, minicbor::encode::Error<std::convert::Infallible>>) {
    encoded.expect("writing canonical CBOR into an in-memory vector is infallible");
}

#[cfg(test)]
mod tests;
