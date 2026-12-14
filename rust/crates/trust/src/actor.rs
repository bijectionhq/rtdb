//! Canonical coordinates of a verified principal, with distinct digest purposes.

use rtdb_value::{admission::PermitOrigin, hash::Digest as ActorDigest, names::CellName, tenant::TenantSelector};
use sha2::{Digest, Sha256};

/// A durable purpose selects a prefix before the same canonical actor fields.
pub enum Purpose {
    ReceiptOwner,
    ReceiptCandidate,
    TerminalRevocation,
}

/// The caller obtains the selector from authenticated proof, or opens it from
/// authenticated durable evidence. Encoding a selector supplies no authority.
pub fn digest(purpose: Purpose, actor: &TenantSelector) -> ActorDigest {
    let domain: &[u8] = match purpose {
        Purpose::ReceiptOwner => b"rtdb.auth/receipt-key-owner/v1\0",
        Purpose::ReceiptCandidate => b"rtdb.authz/receipt-actor/v1\0",
        Purpose::TerminalRevocation => b"rtdb.authz/terminal-actor/v1\0",
    };
    let mut hash = Sha256::new_with_prefix(domain);
    match actor {
        TenantSelector::Local { realm, subject } => {
            hash.update([0]);
            text(&mut hash, realm.as_str());
            text(&mut hash, subject);
        }
        TenantSelector::Oidc { issuer, subject } => {
            hash.update([1]);
            text(&mut hash, issuer);
            text(&mut hash, subject);
        }
        TenantSelector::CapabilityKey { cell, key_digest } => {
            hash.update([2]);
            text(&mut hash, cell.as_str());
            hash.update(key_digest);
        }
    }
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
    format!("assigned:{}", rtdb_value::ordered_hex::hex_bytes(&digest))
}

pub fn installation_principal(actor: &TenantSelector) -> String {
    let digest: ActorDigest = Sha256::new_with_prefix(b"rtdb.authz/installed-administrator/v1\0")
        .chain_update(digest(Purpose::ReceiptOwner, actor)).finalize().into();
    format!("installed-admin.{}", rtdb_value::ordered_hex::hex_bytes(&digest))
}

#[cfg(test)]
mod tests {
    use rtdb_value::names::CellName;

    use super::*;

    #[test]
    fn terminal_tombstones_do_not_cross_realms_issuers_or_key_actor_kinds() {
        let east = CellName::try_from("east".to_owned()).unwrap();
        let west = CellName::try_from("west".to_owned()).unwrap();
        let local = |realm: &CellName| TenantSelector::Local { realm: realm.clone(), subject: "service".to_owned() };
        let oidc = |issuer: &str| TenantSelector::Oidc { issuer: issuer.to_owned(), subject: "service".to_owned() };
        let key = |cell: &CellName| TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: [17; 32] };
        let actors = [local(&east), local(&west), oidc("https://issuer.example/"), oidc("https://issuer.example"), key(&east), key(&west)];
        let addresses: std::collections::BTreeSet<_> = actors.iter().map(|actor| digest(Purpose::TerminalRevocation, actor)).collect();
        assert_eq!(addresses.len(), actors.len());
        for actor in &actors {
            let terminal = digest(Purpose::TerminalRevocation, actor);
            let owner = digest(Purpose::ReceiptOwner, actor);
            let candidate = digest(Purpose::ReceiptCandidate, actor);
            assert_ne!(terminal, owner);
            assert_ne!(terminal, candidate);
            assert_ne!(candidate, owner);
        }
    }
}
