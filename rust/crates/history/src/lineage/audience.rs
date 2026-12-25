//! The digest of a database's audience that its birth signs.
//!
//! No reply lists a database's members. Whoever opens one knows whom it should admit, computes the digest of that, puts it
//! under the salt that the reply tells, and compares the result with the one the verified birth signed
//! ([`super::BirthTerms::admits`]). RTDB computes the digest from the access it stores. Only a fork states one, because its
//! birth is signed before Attach binds the audience, and Attach refuses an audience with another digest.
//!
//! A member is often no more than an issuer and a subject, so a digest without a salt would confirm a guess. The signed birth
//! lies in the head register and is handed on as evidence. The salt follows from a secret seed in the birth
//! record, and the seed of a fork from that of its parent. Whoever opens a database hears its salt and never a seed, and finds
//! neither the seed nor the salt of a parent or a fork from it.
//!
//! [`layout`] states the bytes that are hashed. Identities are distinct and ordered by kind and then by their fields, each
//! compared as bytes, and ceilings follow the order of their identities, so one audience has one digest.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod layout;

use rtdb_domain::tenant::{ExplicitCeilings, TenantSelector, TenantSelectors};
use rtdb_value::coord::DatabaseId;

use layout::{Admits, Ceiling};
use super::{AdmittedDigest, AdmittedTerms, AudienceDigest, AudienceSalt, AudienceSeed, BirthStatement, BirthTerms};

const DOMAIN: &[u8] = b"rtdb-birth-audience-v1\0";
const SALTED: &[u8] = b"rtdb-birth-audience-salted-v1\0";
const SALT: &[u8] = b"rtdb-birth-audience-salt-v1\0";
const FORK_SEED: &[u8] = b"rtdb-birth-audience-fork-seed-v1\0";

/// Whom a database admits, as its birth or its first publication decided it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Audience<'a> {
    Closed,
    Open,
    Restricted { identities: &'a TenantSelectors, ceilings: &'a ExplicitCeilings },
}

impl Audience<'_> {
    pub fn digest(self) -> AdmittedDigest {
        AdmittedDigest::new(layout::digest(DOMAIN, &match self {
            Self::Closed => Admits::None,
            Self::Open => Admits::Every,
            Self::Restricted { identities, ceilings } => Admits::Only {
                identities: identities.selectors().map(TenantSelector::identity).collect(),
                ceilings: ceilings.entries().iter().map(|ceiling| Ceiling {
                    identity: ceiling.identity.identity(), erase: ceiling.rights.erase, export: ceiling.rights.export,
                }).collect(),
            },
        }))
    }
}

impl AdmittedDigest {
    /// What a birth with `salt` signs of this audience.
    pub fn salted(self, salt: AudienceSalt) -> AudienceDigest {
        AudienceDigest::new(layout::under_salt(SALTED, &salt.bytes(), &self.bytes()))
    }
}

impl AudienceSeed {
    /// The salt of the birth whose record has this seed.
    pub fn salt(self) -> AudienceSalt { AudienceSalt::new(layout::under_salt(SALT, &self.bytes(), &[])) }

    /// The seed of the fork `child` of a database with this one.
    pub fn of_fork(self, child: DatabaseId) -> Self {
        Self::new(layout::under_salt(FORK_SEED, &self.bytes(), &child.0))
    }
}

/// No log and no error tells a salt.
impl std::fmt::Debug for AudienceSalt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("AudienceSalt(..)") }
}

/// No log and no error tells a seed.
impl std::fmt::Debug for AudienceSeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("AudienceSeed(..)") }
}

impl AdmittedTerms {
    pub fn signed(self, salt: AudienceSalt) -> BirthTerms {
        BirthTerms { statement: self.statement, audience: self.audience.salted(salt) }
    }
}

impl BirthTerms {
    /// Whether the birth that signs this was made for `audience`, as told by whoever knows its `salt`. A false salt never
    /// makes another audience pass, unless SHA-256 collides.
    pub fn admits(self, audience: AdmittedDigest, salt: AudienceSalt) -> bool { self.audience == audience.salted(salt) }
}

impl BirthStatement {
    /// The terms of a birth that states this and admits `audience`.
    pub fn admitting(self, audience: Audience<'_>) -> AdmittedTerms {
        AdmittedTerms { statement: self, audience: audience.digest() }
    }

    /// What a birth signs that states this and admits `audience`.
    pub fn over(self, audience: Audience<'_>, salt: AudienceSalt) -> BirthTerms { self.admitting(audience).signed(salt) }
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
    fn a_birth_signs_its_audience_under_its_salt() {
        let (salt, other) = (AudienceSalt::new([7; 32]), AudienceSalt::new([8; 32]));
        let expected: [u8; 32] = Sha256::digest(
            [&b"rtdb-birth-audience-salted-v1\0"[..], &[7; 32], &Audience::Open.digest().bytes()].concat()).into();
        let signed = BirthStatement::new([1; 32]).unwrap().over(Audience::Open, salt);
        assert_eq!(signed.audience.bytes(), expected);
        assert!(signed.admits(Audience::Open.digest(), salt));
        assert!(!signed.admits(Audience::Open.digest(), other) && !signed.admits(Audience::Closed.digest(), salt));
        assert_eq!(format!("{salt:?}"), "AudienceSalt(..)");
    }

    #[test]
    fn the_salt_that_is_told_leads_to_no_other_database() {
        let hash = |parts: &[&[u8]]| -> [u8; 32] { Sha256::digest(parts.concat()).into() };
        let (seed, id) = (AudienceSeed::new([7; 32]), DatabaseId([9; 16]));
        let child = seed.of_fork(id);
        assert_eq!(seed.salt().bytes(), hash(&[b"rtdb-birth-audience-salt-v1\0", &[7; 32]]));
        assert_eq!(child.bytes(), hash(&[b"rtdb-birth-audience-fork-seed-v1\0", &[7; 32], &[9; 16]]));
        assert!(child == seed.of_fork(id) && child != seed.of_fork(DatabaseId([10; 16])) && child.salt() != seed.salt());
        // What a member of the parent can compute from the salt that it heard.
        let from_told = AudienceSeed::new(seed.salt().bytes()).of_fork(id);
        assert!(from_told != child && from_told.salt() != child.salt());
        assert_eq!(format!("{seed:?}"), "AudienceSeed(..)");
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
