use rtdb_value::admission::ClientAdmissionTag;
use rtdb_value::{error::{Anomaly, ForbiddenKind, Kind, Result}, names::CellName, tenant::{TenantMember, TenantSelector}};

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.admission.v1.rs"));
}

impl TryFrom<&v1::ClientAdmissionTag> for ClientAdmissionTag {
    type Error = Anomaly;

    fn try_from(wire: &v1::ClientAdmissionTag) -> Result<Self> {
        Self::from_versioned(wire.version, &wire.payload)
    }
}

impl From<&ClientAdmissionTag> for v1::ClientAdmissionTag {
    fn from(tag: &ClientAdmissionTag) -> Self {
        Self { version: ClientAdmissionTag::VERSION, payload: tag.payload().to_vec() }
    }
}

/// Encodes an identity already authenticated by the node issuing the delegation.
pub fn proved_actor(realm: &CellName, member: TenantMember<'_>) -> Result<v1::Actor> {
    use v1::actor::Identity;

    let selector = TenantSelector::from_member(realm, member).ok_or_else(invalid)?;
    let identity = match selector {
        TenantSelector::Local { realm, subject } => Identity::Local(v1::Local { realm: realm.to_string(), subject }),
        TenantSelector::Oidc { issuer, subject } => Identity::Oidc(v1::Oidc { issuer, subject }),
        TenantSelector::CapabilityKey { cell, key_digest } => Identity::CapabilityKey(v1::CapabilityKey {
            cell: cell.to_string(), key_digest: key_digest.to_vec(),
        }),
    };
    Ok(v1::Actor { identity: Some(identity), proof: v1::Proof::Proved.into() })
}

/// Opens the actor of an already authenticated member delegation in this cell.
pub fn open_proved_actor(wire: &v1::Actor, realm: &CellName) -> Result<TenantSelector> {
    use v1::actor::Identity;

    if wire.proof != i32::from(v1::Proof::Proved) {
        return Err(invalid());
    }
    let actor = match wire.identity.as_ref().ok_or_else(invalid)? {
        Identity::Local(local) => TenantSelector::Local {
            realm: CellName::try_from(local.realm.clone()).map_err(|_| invalid())?, subject: local.subject.clone(),
        },
        Identity::Oidc(oidc) => TenantSelector::Oidc { issuer: oidc.issuer.clone(), subject: oidc.subject.clone() },
        Identity::CapabilityKey(key) => TenantSelector::CapabilityKey {
            cell: CellName::try_from(key.cell.clone()).map_err(|_| invalid())?,
            key_digest: key.key_digest.as_slice().try_into().map_err(|_| invalid())?,
        },
    };
    actor.member_in(realm).ok_or_else(invalid)?;
    Ok(actor)
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable).code(), "The member admission actor is invalid")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn actor_preserves_issuer_bytes_and_refuses_foreign_local_realms() {
        let home = CellName::try_from("home".to_owned()).unwrap();
        let other = CellName::try_from("other".to_owned()).unwrap();
        let local = proved_actor(&home, TenantMember::Local("reader")).unwrap();
        assert!(open_proved_actor(&local, &other).is_err());
        let mut selectors = Vec::new();
        for issuer in ["https://issuer.example/team", "https://issuer.example/team/"] {
            let oidc = proved_actor(&home, TenantMember::Oidc { issuer, subject: "reader" }).unwrap();
            let opened = open_proved_actor(&oidc, &home).unwrap();
            assert_eq!(opened, TenantSelector::Oidc { issuer: issuer.into(), subject: "reader".into() });
            selectors.push(opened);
        }
        assert_ne!(selectors[0], selectors[1]);
    }
}
