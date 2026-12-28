//! Canonical coordinates of a verified principal, with distinct digest purposes.

use rtdb_storage_encoding::{hash::Digest as ActorDigest};

use rtdb_domain::{names::CellName, tenant::{ActorKey, PrincipalIdentity}};
use sha2::{Digest, Sha256};

use crate::{acl::LabelCoverage, rights::RightSet};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod layout;

use layout::{Authority, Grant, Labels};

const RECEIPT_OWNER: &[u8] = b"rtdb.auth/receipt-key-owner/v1\0";
const RECEIPT_CANDIDATE: &[u8] = b"rtdb.authz/receipt-actor/v1\0";
const TERMINAL_ACTOR: &[u8] = b"rtdb.authz/terminal-actor/v1\0";
const CONFIGURED_GRANT: &[u8] = b"rtdb.authz/configured-grant/v1\0";
const TERMINAL_AUTHORITY: &[u8] = b"rtdb.authz/terminal-authority/v1\0";
const _: () = {
    use rtdb_value::framing::apart;
    assert!(apart(RECEIPT_OWNER, RECEIPT_CANDIDATE) && apart(RECEIPT_OWNER, TERMINAL_ACTOR));
    assert!(apart(RECEIPT_CANDIDATE, TERMINAL_ACTOR));
    // One Control register holds the revocations of both.
    assert!(apart(TERMINAL_ACTOR, TERMINAL_AUTHORITY));
};

/// A durable purpose selects a prefix before the same canonical actor fields.
pub enum Purpose {
    ReceiptOwner,
    ReceiptCandidate,
}

/// The caller obtains the selector from authenticated proof, or opens it from
/// authenticated durable evidence. Encoding a selector supplies no authority.
pub fn digest(purpose: Purpose, actor: &PrincipalIdentity) -> ActorDigest {
    let domain = match purpose {
        Purpose::ReceiptOwner => RECEIPT_OWNER,
        Purpose::ReceiptCandidate => RECEIPT_CANDIDATE,
    };
    layout::of_actor(domain, &actor.identity())
}

/// The terminal Control key of an actor, by the opaque key under which a record names it. Every check of a live caller derives
/// that key too, so one row revokes the actor and everything that it wrote.
pub fn terminal_revocation(actor: &ActorKey) -> ActorDigest { layout::of_actor(TERMINAL_ACTOR, &actor.identity()) }

/// The stable identity of one configured grant entry for a proved account.
/// It commits the account, the configured database key (a name or `*`) and the entry's exact contents, so an edit
/// to any of them names a different grant.
pub fn configured_grant(
    actor: &PrincipalIdentity, database_key: &str, rights: RightSet, labels: &LabelCoverage, control: bool,
) -> ActorDigest {
    layout::of_grant(CONFIGURED_GRANT, &Grant {
        actor: actor.identity(), database: database_key.as_bytes(), rights: rights.bits(), control,
        labels: match labels {
            LabelCoverage::All => Labels::All,
            LabelCoverage::Only(scope) => Labels::Only {
                read: scope.read.iter().map(Vec::as_slice).collect(), write: scope.write.iter().map(Vec::as_slice).collect(),
            },
        },
    })
}

pub fn credential_digest(cell: &CellName, member: &[u8; 32]) -> ActorDigest {
    layout::of_authority(TERMINAL_AUTHORITY, cell.as_str().as_bytes(), Authority::Role(member))
}

/// A lifecycle reservation belongs to the stable assigned member and its authenticated actor.
pub fn lifecycle_principal(member: ActorDigest, actor: &PrincipalIdentity) -> String {
    let digest: ActorDigest = Sha256::new_with_prefix(b"rtdb.authz/lifecycle-reservation/v1\0")
        .chain_update(member).chain_update(digest(Purpose::ReceiptOwner, actor)).finalize().into();
    format!("assigned.{}", rtdb_value::ordered_hex::hex_bytes(&digest))
}

/// Pool retirement binds the retry to the named operator across changes of holder key.
pub fn retirement_principal(proved_key: ActorDigest) -> String {
    format!("retire-pool.{}", rtdb_value::ordered_hex::hex_bytes(&proved_key))
}

pub fn administrator_principal(actor: &PrincipalIdentity) -> String {
    let digest: ActorDigest = Sha256::new_with_prefix(b"rtdb.authz/installed-administrator/v1\0")
        .chain_update(digest(Purpose::ReceiptOwner, actor)).finalize().into();
    format!("installed-admin.{}", rtdb_value::ordered_hex::hex_bytes(&digest))
}

#[cfg(test)]
mod tests {
    use rtdb_domain::names::CellName;

    use super::*;

    #[test]
    fn every_digest_covers_the_documented_bytes() {
        use rtdb_domain::scope::ScopeGrant;
        let realm = CellName::try_from("c1".to_owned()).unwrap();
        let count = |n: u64| n.to_be_bytes();
        let hashed = |parts: &[&[u8]]| -> ActorDigest { Sha256::digest(parts.concat()).into() };
        let local = PrincipalIdentity::Local {
            realm: realm.clone(), subject: "ann".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([7; 16]),
        };
        let ann: Vec<u8> = [&[0][..], &count(2), b"c1", &count(3), b"ann", &[7; 16]].concat();
        let oidc = PrincipalIdentity::Oidc { issuer: "https://i".into(), subject: "bob".into() };
        let key = PrincipalIdentity::CapabilityKey { cell: realm.clone(), key_digest: [3; 32] };
        let opaque = hashed(&[b"rtdb.authz/account-key/v1\0", &ann]);
        assert_eq!(local.actor_key(&realm).unwrap().digest, opaque);
        assert_eq!(terminal_revocation(&local.actor_key(&realm).unwrap()),
            hashed(&[b"rtdb.authz/terminal-actor/v1\0", &[2], &count(2), b"c1", &opaque]));
        assert_eq!(digest(Purpose::ReceiptOwner, &oidc),
            hashed(&[b"rtdb.auth/receipt-key-owner/v1\0", &[1], &count(9), b"https://i", &count(3), b"bob"]));
        assert_eq!(digest(Purpose::ReceiptOwner, &key),
            hashed(&[b"rtdb.auth/receipt-key-owner/v1\0", &[2], &count(2), b"c1", &[3; 32]]));

        let rights = RightSet::only(crate::rights::Right::Read);
        let labels = LabelCoverage::Only(ScopeGrant { read: [b"a".to_vec(), b"bc".to_vec()].into(), write: Default::default() });
        assert_eq!(configured_grant(&local, "*", rights, &labels, true), hashed(&[
            b"rtdb.authz/configured-grant/v1\0", &ann, &count(1), b"*", &rights.bits().to_be_bytes(),
            &[1], &count(2), &count(1), b"a", &count(2), b"bc", &count(0), &[1],
        ]));
        assert_eq!(configured_grant(&local, "*", rights, &LabelCoverage::All, false), hashed(&[
            b"rtdb.authz/configured-grant/v1\0", &ann, &count(1), b"*", &rights.bits().to_be_bytes(), &[0], &[0],
        ]));
    }

    #[test]
    fn a_configured_grant_id_is_stable_and_names_every_coordinate() {
        use crate::{acl::LabelCoverage, rights::{Right, RightSet}};
        let realm = CellName::try_from("east".to_owned()).unwrap();
        let local = PrincipalIdentity::Local { realm: realm.clone(), subject: "service".to_owned(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
        let read = RightSet::only(Right::Read);
        let scoped = |label: &[u8]| LabelCoverage::Only(rtdb_domain::scope::ScopeGrant {
            read: [label.to_vec()].into(), write: Default::default(),
        });
        let base = configured_grant(&local, "orders", read, &LabelCoverage::All, false);
        assert_eq!(base, configured_grant(&local, "orders", read, &LabelCoverage::All, false));
        let others = [
            configured_grant(&PrincipalIdentity::Local {
                realm: realm.clone(), subject: "service".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([2; 16]),
            }, "orders", read, &LabelCoverage::All, false),
            configured_grant(&PrincipalIdentity::Oidc { issuer: "east".into(), subject: "service".into() }, "orders", read, &LabelCoverage::All, false),
            configured_grant(&PrincipalIdentity::Local { realm, subject: "other".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, "orders", read, &LabelCoverage::All, false),
            configured_grant(&local, "*", read, &LabelCoverage::All, false),
            configured_grant(&local, "orders", read.with(Right::Write), &LabelCoverage::All, false),
            configured_grant(&local, "orders", read, &scoped(b"a"), false),
            configured_grant(&local, "orders", read, &scoped(b"b"), false),
            configured_grant(&local, "orders", read, &LabelCoverage::All, true),
            digest(Purpose::ReceiptOwner, &local),
        ];
        let distinct: std::collections::BTreeSet<_> = others.iter().chain([&base]).collect();
        assert_eq!(distinct.len(), others.len() + 1);
    }

    #[test]
    fn actor_addresses_do_not_cross_realms_issuers_account_incarnations_or_key_actor_kinds() {
        let east = CellName::try_from("east".to_owned()).unwrap();
        let west = CellName::try_from("west".to_owned()).unwrap();
        let holder = |realm: &CellName, incarnation| PrincipalIdentity::Local {
            realm: realm.clone(), subject: "service".to_owned(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([incarnation; 16]),
        };
        let local = |realm: &CellName| holder(realm, 1);
        let oidc = |issuer: &str| PrincipalIdentity::Oidc { issuer: issuer.to_owned(), subject: "service".to_owned() };
        let key = |cell: &CellName| PrincipalIdentity::CapabilityKey { cell: cell.clone(), key_digest: [17; 32] };
        let actors = [local(&east), holder(&east, 2), local(&west), oidc("https://issuer.example/"), oidc("https://issuer.example"), key(&east), key(&west)];
        let revoked = |actor: &PrincipalIdentity| {
            let named = [&east, &west].into_iter().find_map(|cell| actor.actor_key(cell)).unwrap();
            terminal_revocation(&named)
        };
        let addresses: std::collections::BTreeSet<_> = actors.iter().map(revoked).collect();
        assert_eq!(addresses.len(), actors.len());
        for actor in &actors {
            let terminal = revoked(actor);
            let owner = digest(Purpose::ReceiptOwner, actor);
            let candidate = digest(Purpose::ReceiptCandidate, actor);
            assert_ne!(terminal, owner);
            assert_ne!(terminal, candidate);
            assert_ne!(candidate, owner);
        }
    }
}

/// A retry key is private to the account incarnation or authenticated subject that issued it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct OwnerId([u8; 32]);

impl OwnerId {
    fn identity(fields: &[&[u8]]) -> Self {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new_with_prefix(b"rtdb.db/receipt-owner/v1\0");
        for field in fields {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        Self(hash.finalize().into())
    }

    pub fn account(name: &str, incarnation: &[u8; 16]) -> Self {
        Self::identity(&[b"local", name.as_bytes(), incarnation])
    }

    pub fn member(cell: &rtdb_domain::names::CellName, subject: &[u8; 32]) -> Self {
        Self::identity(&[b"db", cell.as_str().as_bytes(), subject])
    }

    pub(crate) fn oidc(issuer: &str, subject: &str) -> Self {
        Self::identity(&[b"oidc", issuer.as_bytes(), subject.as_bytes()])
    }

    pub(crate) fn named(name: &str) -> Self { Self::identity(&[b"named", name.as_bytes()]) }
    pub const fn as_bytes(&self) -> &[u8; 32] { &self.0 }
    pub const fn into_bytes(self) -> [u8; 32] { self.0 }
}

#[cfg(test)]
mod owner_tests {
    use super::OwnerId;
    use rtdb_domain::names::CellName;
    use sha2::{Digest, Sha256};

    fn framed(fields: &[&[u8]]) -> OwnerId {
        let mut hash = Sha256::new_with_prefix(b"rtdb.db/receipt-owner/v1\0");
        for field in fields {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        OwnerId(hash.finalize().into())
    }

    #[test]
    fn owner_domains_preserve_field_order_and_empty_fields() {
        let cell = CellName::try_from("west".to_owned()).unwrap();
        assert_eq!(OwnerId::account("alice", &[7; 16]), framed(&[b"local", b"alice", &[7; 16]]));
        assert_eq!(OwnerId::member(&cell, &[8; 32]), framed(&[b"db", b"west", &[8; 32]]));
        assert_eq!(OwnerId::oidc("issuer", ""), framed(&[b"oidc", b"issuer", b""]));
        assert_eq!(OwnerId::named("issuer"), framed(&[b"named", b"issuer"]));
    }
}
