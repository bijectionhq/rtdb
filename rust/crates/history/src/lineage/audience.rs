//! The digest of a database's audience that its birth signs.
//!
//! No reply lists a database's members. Whoever opens one knows whom it should admit, computes this digest over that and
//! compares it with the one the verified birth signed. RTDB computes the digest from the access it stores. Only a fork states one, because its birth is signed before Attach
//! binds the audience, and Attach refuses an audience with another digest.
//!
//! [`layout`] states the bytes that are hashed. Identities are distinct and ordered by kind and then by their fields, each
//! compared as bytes, and ceilings follow the order of their identities, so one audience has one digest.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod layout;

use rtdb_domain::tenant::{ExplicitCeilings, TenantSelector, TenantSelectors};

use layout::{Admits, Ceiling, Identity};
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
        AudienceDigest::new(layout::digest(DOMAIN, &match self {
            Self::Closed => Admits::None,
            Self::Open => Admits::Every,
            Self::Restricted { identities, ceilings } => Admits::Only {
                identities: identities.selectors().map(identity).collect(),
                ceilings: ceilings.entries().iter().map(|ceiling| Ceiling {
                    identity: identity(&ceiling.identity), erase: ceiling.rights.erase, export: ceiling.rights.export,
                }).collect(),
            },
        }))
    }
}

impl BirthStatement {
    /// The terms of a birth that states this and admits `audience`.
    pub fn over(self, audience: Audience<'_>) -> BirthTerms {
        BirthTerms { statement: self, audience: audience.digest() }
    }
}

fn identity(selector: &TenantSelector) -> Identity<'_> {
    match selector {
        TenantSelector::Local { realm, subject, incarnation } => Identity::Local {
            realm: realm.as_str().as_bytes(), subject: subject.as_bytes(), incarnation: incarnation.as_bytes(),
        },
        TenantSelector::Oidc { issuer, subject } => Identity::Oidc { issuer: issuer.as_bytes(), subject: subject.as_bytes() },
        TenantSelector::CapabilityKey { cell, key_digest } => Identity::Key { cell: cell.as_str().as_bytes(), digest: key_digest },
    }
}

#[cfg(test)]
mod tests {
    use rtdb_domain::names::CellName;
    use rtdb_domain::tenant::{AccountIncarnation, ExplicitCeiling, ExtendedRights};
    use sha2::{Digest as _, Sha256};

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
        let count = |n: u64| n.to_be_bytes();
        let bytes = [
            &b"rtdb-birth-audience-v1\0"[..], &[2], &count(3),
            &[0], &count(2), b"c1", &count(3), b"ann", &[7; 16],
            &[1], &count(17), b"https://i.example", &count(3), b"bob",
            &[2], &count(2), b"c1", &[3; 32],
            &count(1), &[2], &count(2), b"c1", &[3; 32], &[3],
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
