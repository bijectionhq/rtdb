//! The digest of a database's audience that its birth signs.
//!
//! No reply lists a database's members. Whoever opens one knows whom it should admit, computes this digest over that and
//! compares it with the one the verified birth signed. RTDB computes the digest from the access it stores. Only a fork states one, because its birth is signed before Attach
//! binds the audience, and Attach refuses an audience with another digest.
//!
//! The digest is SHA-256 over the domain [`DOMAIN`] and then:
//! - one byte for the access: 0 when no tenant is admitted, 1 when every tenant is, and 2 for a restricted audience;
//! - for a restricted audience, the number of identities and each identity, then the number of explicit ceilings and
//!   each one's identity followed by a byte whose bit 0 grants Erase and bit 1 grants Export.
//!
//! An identity is one byte for its kind and then its fields: 0 for a local account (realm, subject, 16-byte
//! incarnation), 1 for an OIDC subject (issuer, subject) and 2 for a capability key (Cell, 32-byte key digest).
//! A count and the byte length before a text are 32-bit big-endian. Identities are distinct and ordered by kind and then
//! by their fields in the order above, each compared as bytes. Ceilings follow the order of their identities.

use rtdb_domain::tenant::{ExplicitCeilings, TenantSelector, TenantSelectors};
use sha2::{Digest as _, Sha256};

use super::{AudienceDigest, BirthStatement, BirthTerms};

const DOMAIN: &[u8] = b"rtdb-birth-audience-v1\0";

/// Whom a database admits, as its birth or its first publication decided it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Audience<'a> {
    Closed,
    Open,
    Restricted { identities: &'a TenantSelectors, ceilings: &'a ExplicitCeilings },
}

impl Audience<'_> {
    pub fn digest(self) -> AudienceDigest {
        let mut hash = Sha256::new_with_prefix(DOMAIN);
        match self {
            Self::Closed => hash.update([0]),
            Self::Open => hash.update([1]),
            Self::Restricted { identities, ceilings } => {
                hash.update([2]);
                hash.update(length(identities.selectors().len()));
                for identity in identities.selectors() { hash_identity(&mut hash, identity); }
                hash.update(length(ceilings.entries().len()));
                for ceiling in ceilings.entries() {
                    hash_identity(&mut hash, &ceiling.identity);
                    hash.update([u8::from(ceiling.rights.erase) | u8::from(ceiling.rights.export) << 1]);
                }
            }
        }
        AudienceDigest::new(hash.finalize().into())
    }
}

impl BirthStatement {
    /// The terms of a birth that states this and admits `audience`.
    pub fn over(self, audience: Audience<'_>) -> BirthTerms {
        BirthTerms { statement: self, audience: audience.digest() }
    }
}

fn hash_identity(hash: &mut Sha256, identity: &TenantSelector) {
    match identity {
        TenantSelector::Local { realm, subject, incarnation } => {
            hash.update([0]);
            hash_text(hash, realm.as_str());
            hash_text(hash, subject);
            hash.update(incarnation.as_bytes());
        }
        TenantSelector::Oidc { issuer, subject } => {
            hash.update([1]);
            hash_text(hash, issuer);
            hash_text(hash, subject);
        }
        TenantSelector::CapabilityKey { cell, key_digest } => {
            hash.update([2]);
            hash_text(hash, cell.as_str());
            hash.update(key_digest);
        }
    }
}

fn hash_text(hash: &mut Sha256, text: &str) {
    hash.update(length(text.len()));
    hash.update(text);
}

/// An audience is decoded from messages and registers far below 4 GiB.
fn length(count: usize) -> [u8; 4] {
    u32::try_from(count).expect("an audience holds fewer than 2^32 entries and bytes").to_be_bytes()
}

#[cfg(test)]
mod tests {
    use rtdb_domain::names::CellName;
    use rtdb_domain::tenant::{AccountIncarnation, ExplicitCeiling, ExtendedRights};

    use super::*;

    fn cell() -> CellName { CellName::try_from("c1".to_owned()).unwrap() }

    fn key(digest: u8) -> TenantSelector { TenantSelector::CapabilityKey { cell: cell(), key_digest: [digest; 32] } }

    fn members(selectors: impl IntoIterator<Item = TenantSelector>) -> TenantSelectors {
        TenantSelectors::try_from(selectors.into_iter().collect::<std::collections::BTreeSet<_>>()).unwrap()
    }

    fn ceiling(digest: u8, erase: bool, export: bool) -> ExplicitCeiling {
        ExplicitCeiling { identity: key(digest), rights: ExtendedRights { erase, export } }
    }

    #[test]
    fn the_digest_covers_the_documented_bytes() {
        let account = TenantSelector::Local { realm: cell(), subject: "ann".into(), incarnation: AccountIncarnation::from_bytes([7; 16]) };
        let subject = TenantSelector::Oidc { issuer: "https://i.example".into(), subject: "bob".into() };
        let identities = members([key(3), subject, account]);
        let ceilings = ExplicitCeilings::try_from(vec![ceiling(3, true, true)]).unwrap();
        let bytes = [
            &b"rtdb-birth-audience-v1\0"[..], &[2], &[0, 0, 0, 3],
            &[0], &[0, 0, 0, 2], b"c1", &[0, 0, 0, 3], b"ann", &[7; 16],
            &[1], &[0, 0, 0, 17], b"https://i.example", &[0, 0, 0, 3], b"bob",
            &[2], &[0, 0, 0, 2], b"c1", &[3; 32],
            &[0, 0, 0, 1], &[2], &[0, 0, 0, 2], b"c1", &[3; 32], &[3],
        ].concat();
        let expected: [u8; 32] = Sha256::digest(bytes).into();
        assert_eq!(Audience::Restricted { identities: &identities, ceilings: &ceilings }.digest().bytes(), expected);
    }

    #[test]
    fn every_change_of_an_audience_changes_its_digest() {
        let none = ExplicitCeilings::NONE;
        let (one, two, both) = (members([key(1)]), members([key(2)]), members([key(1), key(2)]));
        let erase = ExplicitCeilings::try_from(vec![ceiling(1, true, false)]).unwrap();
        let export = ExplicitCeilings::try_from(vec![ceiling(1, false, true)]).unwrap();
        let digests = [
            Audience::Closed, Audience::Open,
            Audience::Restricted { identities: &one, ceilings: &none },
            Audience::Restricted { identities: &two, ceilings: &none },
            Audience::Restricted { identities: &both, ceilings: &none },
            Audience::Restricted { identities: &one, ceilings: &erase },
            Audience::Restricted { identities: &one, ceilings: &export },
        ].map(|audience| audience.digest().bytes());
        assert_eq!(digests.iter().collect::<std::collections::BTreeSet<_>>().len(), digests.len());
    }
}
