//! Canonical coordinates of a verified principal, with distinct digest purposes.

use rtdb_value::{hash::Digest as ActorDigest};

use rtdb_domain::admission::{PermitOrigin};
use rtdb_domain::{names::CellName, tenant::TenantSelector};
use sha2::{Digest, Sha256};

use crate::{capability::LabelCoverage, rights::RightSet};

/// A durable purpose selects a prefix before the same canonical actor fields.
pub enum Purpose {
    ReceiptOwner,
    ReceiptCandidate,
    TerminalRevocation,
    /// The actor half of every fence lineage namespace.
    FenceActor,
}

/// The caller obtains the selector from authenticated proof, or opens it from
/// authenticated durable evidence. Encoding a selector supplies no authority.
pub fn digest(purpose: Purpose, actor: &TenantSelector) -> ActorDigest {
    let domain: &[u8] = match purpose {
        Purpose::ReceiptOwner => b"rtdb.auth/receipt-key-owner/v1\0",
        Purpose::ReceiptCandidate => b"rtdb.authz/receipt-actor/v1\0",
        Purpose::TerminalRevocation => b"rtdb.authz/terminal-actor/v1\0",
        Purpose::FenceActor => b"rtdb.fence/actor/v1\0",
    };
    let mut hash = Sha256::new_with_prefix(domain);
    actor_fields(&mut hash, actor);
    hash.finalize().into()
}

fn actor_fields(hash: &mut Sha256, actor: &TenantSelector) {
    match actor {
        TenantSelector::Local { realm, subject, incarnation } => {
            hash.update([0]);
            text(hash, realm.as_str());
            text(hash, subject);
            hash.update(incarnation.as_bytes());
        }
        TenantSelector::Oidc { issuer, subject } => {
            hash.update([1]);
            text(hash, issuer);
            text(hash, subject);
        }
        TenantSelector::CapabilityKey { cell, key_digest } => {
            hash.update([2]);
            text(hash, cell.as_str());
            hash.update(key_digest);
        }
    }
}

/// The stable identity of one configured grant entry for a proved account.
/// It commits the account, the configured database key (a name or `*`) and the entry's exact contents, so an edit
/// to any of them names a different grant.
pub fn configured_grant(
    actor: &TenantSelector, database_key: &str, rights: RightSet, labels: &LabelCoverage, control: bool,
) -> ActorDigest {
    let mut hash = Sha256::new_with_prefix(b"rtdb.authz/configured-grant/v1\0");
    actor_fields(&mut hash, actor);
    text(&mut hash, database_key);
    hash.update(rights.bits().to_be_bytes());
    match labels {
        LabelCoverage::All => hash.update([0]),
        LabelCoverage::Only(scope) => {
            hash.update([1]);
            for set in [&scope.read, &scope.write] {
                hash.update((set.len() as u64).to_be_bytes());
                for label in set {
                    hash.update((label.len() as u64).to_be_bytes());
                    hash.update(label);
                }
            }
        }
    }
    hash.update([u8::from(control)]);
    hash.finalize().into()
}

fn text(hash: &mut Sha256, value: &str) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
}

/// A terminal Control key for the credential or grant committed with an event.
pub fn authority_revocation(cell: &CellName, origin: &PermitOrigin) -> ActorDigest {
    let (kind, id) = match origin {
        PermitOrigin::Configured { grant, .. } => (0, grant),
        PermitOrigin::Capability { member, .. } => (1, member),
        PermitOrigin::Development { rule, .. } => (2, rule),
    };
    let mut hash = Sha256::new_with_prefix(b"rtdb.authz/terminal-authority/v1\0");
    hash.update([kind]);
    text(&mut hash, cell.as_str());
    hash.update(id);
    hash.finalize().into()
}

/// A lifecycle reservation belongs to the stable assigned member and its authenticated actor.
pub fn lifecycle_principal(member: ActorDigest, actor: &TenantSelector) -> String {
    let digest: ActorDigest = Sha256::new_with_prefix(b"rtdb.authz/lifecycle-reservation/v1\0")
        .chain_update(member).chain_update(digest(Purpose::ReceiptOwner, actor)).finalize().into();
    format!("assigned.{}", rtdb_value::ordered_hex::hex_bytes(&digest))
}

/// Pool retirement binds the retry to the named operator across changes of holder key.
pub fn retirement_principal(proved_key: ActorDigest) -> String {
    format!("retire-pool.{}", rtdb_value::ordered_hex::hex_bytes(&proved_key))
}

pub fn installation_principal(actor: &TenantSelector) -> String {
    let digest: ActorDigest = Sha256::new_with_prefix(b"rtdb.authz/installed-administrator/v1\0")
        .chain_update(digest(Purpose::ReceiptOwner, actor)).finalize().into();
    format!("installed-admin.{}", rtdb_value::ordered_hex::hex_bytes(&digest))
}

#[cfg(test)]
mod tests {
    use rtdb_domain::names::CellName;

    use super::*;

    #[test]
    fn a_configured_grant_id_is_stable_and_names_every_coordinate() {
        use crate::{capability::LabelCoverage, rights::{Right, RightSet}};
        let realm = CellName::try_from("east".to_owned()).unwrap();
        let local = TenantSelector::Local { realm: realm.clone(), subject: "service".to_owned(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) };
        let read = RightSet::only(Right::Read);
        let scoped = |label: &[u8]| LabelCoverage::Only(rtdb_value::labels::LabelScope {
            read: [label.to_vec()].into(), write: Default::default(),
        });
        let base = configured_grant(&local, "orders", read, &LabelCoverage::All, false);
        assert_eq!(base, configured_grant(&local, "orders", read, &LabelCoverage::All, false));
        let others = [
            configured_grant(&TenantSelector::Local {
                realm: realm.clone(), subject: "service".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([2; 16]),
            }, "orders", read, &LabelCoverage::All, false),
            configured_grant(&TenantSelector::Oidc { issuer: "east".into(), subject: "service".into() }, "orders", read, &LabelCoverage::All, false),
            configured_grant(&TenantSelector::Local { realm, subject: "other".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, "orders", read, &LabelCoverage::All, false),
            configured_grant(&local, "*", read, &LabelCoverage::All, false),
            configured_grant(&local, "orders", read.with(Right::Write), &LabelCoverage::All, false),
            configured_grant(&local, "orders", read, &scoped(b"a"), false),
            configured_grant(&local, "orders", read, &scoped(b"b"), false),
            configured_grant(&local, "orders", read, &LabelCoverage::All, true),
            digest(Purpose::TerminalRevocation, &local),
        ];
        let distinct: std::collections::BTreeSet<_> = others.iter().chain([&base]).collect();
        assert_eq!(distinct.len(), others.len() + 1);
    }

    #[test]
    fn actor_addresses_do_not_cross_realms_issuers_account_incarnations_or_key_actor_kinds() {
        let east = CellName::try_from("east".to_owned()).unwrap();
        let west = CellName::try_from("west".to_owned()).unwrap();
        let holder = |realm: &CellName, incarnation| TenantSelector::Local {
            realm: realm.clone(), subject: "service".to_owned(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([incarnation; 16]),
        };
        let local = |realm: &CellName| holder(realm, 1);
        let oidc = |issuer: &str| TenantSelector::Oidc { issuer: issuer.to_owned(), subject: "service".to_owned() };
        let key = |cell: &CellName| TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: [17; 32] };
        let actors = [local(&east), holder(&east, 2), local(&west), oidc("https://issuer.example/"), oidc("https://issuer.example"), key(&east), key(&west)];
        let addresses: std::collections::BTreeSet<_> = actors.iter().map(|actor| digest(Purpose::TerminalRevocation, actor)).collect();
        assert_eq!(addresses.len(), actors.len());
        for actor in &actors {
            let terminal = digest(Purpose::TerminalRevocation, actor);
            let owner = digest(Purpose::ReceiptOwner, actor);
            let candidate = digest(Purpose::ReceiptCandidate, actor);
            assert_ne!(terminal, owner);
            assert_ne!(terminal, candidate);
            assert_ne!(candidate, owner);
            let fence = digest(Purpose::FenceActor, actor);
            assert!(![terminal, owner, candidate].contains(&fence), "a fence actor shares no digest with another purpose");
        }
        let fences: std::collections::BTreeSet<_> = actors.iter().map(|actor| digest(Purpose::FenceActor, actor)).collect();
        assert_eq!(fences.len(), actors.len(), "fence actors never cross realms, issuers, account incarnations or key actor kinds");
    }
}
