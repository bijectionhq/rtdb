use std::num::NonZeroU64;

use rtdb_crypto::cbor::Writer;
use rtdb_value::{error::Result};
use rtdb_domain::{names::{CellName, PoolName}, tenant::{AccountIncarnation, TenantSelector}};
use sha2::{Digest, Sha256};

use crate::{
    actor::{self, Purpose},
    capability::{AccessTarget, LabelCoverage, encode_coverage, encode_label_coverage, encode_pool_ceiling, encode_root_ref},
    trust_roots::{AdmittedCapability, invalid_grant},
};

use super::ReceiptNamespace;
use birth_step::Holder;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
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
    let of_pool = birth_step::is_at_birth_pool(
        capability.cell().as_str().as_bytes(), capability.pool().as_str().as_bytes(),
        birth.cell.as_str().as_bytes(), birth.pool.as_str().as_bytes(),
    );
    if !of_pool || !capability.leaf().pool_ceiling.admits(birth.pool) || !capability.coverage().admits(target)
    {
        return Err(invalid_grant());
    }

    let stable_key = capability.tenant_member_key().unwrap_or_else(|| capability.subject_key());
    let mut source = Writer::new();
    source.array(3).u8(2).bytes(&stable_key);
    encode_root_ref(&mut source, capability.root());

    let mut coverage = Writer::new();
    coverage.array(3).u8(1);
    encode_pool_ceiling(&mut coverage, &capability.leaf().pool_ceiling);
    encode_coverage(&mut coverage, capability.coverage());

    let actor = account.map_or_else(
        || TenantSelector::CapabilityKey { cell: capability.cell().clone(), key_digest: stable_key },
        Account::selector,
    );
    let actor = actor::digest(Purpose::ReceiptCandidate, &actor);
    Ok(address(epoch, birth, actor, source.finish(), coverage.finish()))
}

pub fn candidate_for_configured(
    account: Account<'_>, source: ConfiguredSource, raw_labels: &LabelCoverage,
    epoch: NonZeroU64, birth: ExactBirth<'_>,
) -> Result<ReceiptNamespace> {
    check_birth(&birth, Some(&account))?;
    if !raw_labels.valid() { return Err(invalid_grant()); }
    let mut origin = Writer::new();
    let (kind, id) = match source {
        ConfiguredSource::Grant(id) => (0, id),
        ConfiguredSource::DevelopmentRule(id) => (1, id),
    };
    origin.array(2).u8(kind).bytes(&id);

    let mut coverage = Writer::new();
    coverage.array(2).u8(0);
    encode_label_coverage(&mut coverage, raw_labels);
    let actor = actor::digest(Purpose::ReceiptCandidate, &account.selector());
    Ok(address(epoch, birth, actor, origin.finish(), coverage.finish()))
}

fn check_birth(birth: &ExactBirth<'_>, account: Option<&Account<'_>>) -> Result<()> {
    let holder = account.map(|account| match account {
        Account::Local { realm, subject, .. } => Holder::Local { realm: realm.as_str().as_bytes(), subject: subject.as_bytes() },
        Account::Oidc { issuer, subject } => Holder::Oidc { issuer: issuer.as_bytes(), subject: subject.as_bytes() },
    });
    if !birth_step::is_exact(&birth.database, birth.key, birth.cell.as_str().as_bytes(), holder) {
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

#[cfg(test)]
mod tests;
