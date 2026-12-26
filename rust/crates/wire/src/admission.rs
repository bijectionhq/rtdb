use crate::admission_rule::{
    ActorProof, AuthorityArm, AuthorityForm, PositionForm, authority_form, position_form, proof_wire_number,
    read_authority, read_position, read_proof,
};
use rtdb_value::admission::{ClientAdmissionTag};
use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance, WriteAdmission};
use rtdb_value::{error::{Anomaly, ForbiddenKind, IncorrectKind, Kind, Result}};
use rtdb_domain::{names::CellName, tenant::{AccountIncarnation, TenantMember, TenantSelector}};

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.admission.v1.rs"));
}

const _: () = assert!(
    v1::Proof::Proved as i32 == crate::admission_rule::PROOF_PROVED
        && v1::Proof::Named as i32 == crate::admission_rule::PROOF_NAMED
);

/// Bytes for an authenticated event or publication record.
pub fn encode_write_admission(recorded: &WriteAdmission) -> Vec<u8> {
    use prost::Message as _;
    v1::WriteAdmission::from(recorded).encode_to_vec()
}

/// Opens the exact canonical protobuf of admission bytes from an authenticated retained event.
pub fn decode_write_admission(bytes: &[u8]) -> Result<v1::WriteAdmission> {
    use prost::Message as _;
    let admission = if rtdb_effects::buggify!("wire::fragment_write_admission") {
        let (tag, body) = bytes.split_at(bytes.len().min(1));
        v1::WriteAdmission::decode(bytes::Buf::chain(tag, body))
    } else {
        v1::WriteAdmission::decode(bytes)
    }.map_err(|_| invalid_write_admission())?;
    if !rtdb_value::canonical::is_encoding(bytes, &admission.encode_to_vec()) {
        return Err(invalid_write_admission());
    }
    open_admission_body(&admission)?;
    Ok(admission)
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
    let selector = TenantSelector::from_member(realm, member).ok_or_else(invalid)?;
    Ok(encode_actor(selector, proof_wire_number(ActorProof::Proved)))
}

fn encode_actor(selector: TenantSelector, proof: i32) -> v1::Actor {
    use v1::actor::Identity;

    let identity = match selector {
        TenantSelector::Local { realm, subject, incarnation } => Identity::Local(v1::Local {
            realm: realm.to_string(), subject, incarnation: incarnation.as_bytes().to_vec(),
        }),
        TenantSelector::Oidc { issuer, subject } => Identity::Oidc(v1::Oidc { issuer, subject }),
        TenantSelector::CapabilityKey { cell, key_digest } => Identity::CapabilityKey(v1::CapabilityKey {
            cell: cell.to_string(), key_digest: key_digest.to_vec(),
        }),
    };
    v1::Actor { identity: Some(identity), proof }
}

/// Opens the actor of an already authenticated member delegation in this cell.
pub fn open_proved_actor(wire: &v1::Actor, realm: &CellName) -> Result<TenantSelector> {
    if !matches!(read_proof(wire.proof), Some(ActorProof::Proved)) {
        return Err(invalid());
    }
    let actor = decode_actor_identity(wire)?;
    actor.member_in(realm).ok_or_else(invalid)?;
    Ok(actor)
}

fn decode_actor_identity(wire: &v1::Actor) -> Result<TenantSelector> {
    use v1::actor::Identity;

    Ok(match wire.identity.as_ref().ok_or_else(invalid)? {
        Identity::Local(local) => TenantSelector::Local {
            realm: CellName::try_from(local.realm.clone()).map_err(|_| invalid())?, subject: local.subject.clone(),
            incarnation: local_incarnation(local).ok_or_else(invalid)?,
        },
        Identity::Oidc(oidc) => TenantSelector::Oidc { issuer: oidc.issuer.clone(), subject: oidc.subject.clone() },
        Identity::CapabilityKey(key) => TenantSelector::CapabilityKey {
            cell: CellName::try_from(key.cell.clone()).map_err(|_| invalid())?,
            key_digest: crate::admission_rule::exact_bytes(&key.key_digest).ok_or_else(invalid)?,
        },
    })
}

/// The incarnation a local identity names; a message without one names no account.
fn local_incarnation(local: &v1::Local) -> Option<AccountIncarnation> {
    crate::admission_rule::exact_bytes::<16>(&local.incarnation).map(AccountIncarnation::from_bytes)
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable).code(), "The member admission actor is invalid")
}

impl From<&WriteAdmission> for v1::WriteAdmission {
    fn from(recorded: &WriteAdmission) -> Self {
        use v1::authority::Kind;

        let (selector, evidence) = match recorded.provenance.origin() {
            PermitOrigin::Configured { actor, grant } => {
                (actor.clone(), authority_form(AuthorityArm::ConfiguredGrant, grant))
            }
            PermitOrigin::Capability { actor, member } => {
                (actor.clone(), authority_form(AuthorityArm::ChainMember, member))
            }
            PermitOrigin::Development { realm, name, incarnation, rule } => {
                let local = TenantSelector::Local { realm: realm.clone(), subject: name.clone(), incarnation: *incarnation };
                (local, authority_form(AuthorityArm::DevelopmentRule, rule))
            }
        };
        let actor = encode_actor(selector, evidence.proof);
        let identifier = evidence.identifier.to_vec();
        let kind = match evidence.arm {
            AuthorityArm::ConfiguredGrant => Kind::ConfiguredGrantId(identifier),
            AuthorityArm::ChainMember => Kind::ChainMemberDigest(identifier),
            AuthorityArm::DevelopmentRule => Kind::DevelopmentRuleId(identifier),
        };
        let position = recorded.provenance.position();
        let form = position_form(position.epoch(), position.source(), position.incarnation(), position.version());
        Self {
            provenance: Some(v1::PermitProvenance {
                version: PermitProvenance::VERSION,
                actor: Some(actor),
                authority: Some(v1::Authority { kind: Some(kind) }),
                position: Some(v1::AuthorityPosition {
                    epoch: form.epoch, source: form.source.to_vec(),
                    incarnation: form.incarnation.to_vec(), version: form.version,
                }),
            }),
            client_tag: recorded.client_tag.as_ref().map(Into::into),
        }
    }
}

/// Decodes the evidence carried by an already authenticated committed event or receipt.
pub fn open_write_admission(wire: &v1::WriteAdmission, realm: &CellName) -> Result<WriteAdmission> {
    let opened = open_admission_body(wire)?;
    opened.provenance.require_realm(realm)?;
    Ok(opened)
}

fn open_admission_body(wire: &v1::WriteAdmission) -> Result<WriteAdmission> {
    use v1::authority::Kind as Authority;

    let provenance = wire.provenance.as_ref().ok_or_else(invalid_write_admission)?;
    let position = provenance.position.as_ref().ok_or_else(invalid_write_admission)?;
    let actor = provenance.actor.as_ref().ok_or_else(invalid_write_admission)?;
    let authority = provenance.authority.as_ref().and_then(|authority| authority.kind.as_ref()).ok_or_else(invalid_write_admission)?;
    let fields = read_position(PositionForm {
        epoch: position.epoch, source: &position.source, incarnation: &position.incarnation, version: position.version,
    }).ok_or_else(invalid_write_admission)?;
    let position = AuthorityPosition::from_coordinates(fields.epoch, fields.source, fields.incarnation, fields.version)?;
    let (arm, identifier) = match authority {
        Authority::ConfiguredGrantId(grant) => (AuthorityArm::ConfiguredGrant, grant),
        Authority::ChainMemberDigest(member) => (AuthorityArm::ChainMember, member),
        Authority::DevelopmentRuleId(rule) => (AuthorityArm::DevelopmentRule, rule),
    };
    let form = AuthorityForm { arm, proof: actor.proof, identifier };
    let local = matches!(actor.identity, Some(v1::actor::Identity::Local(_)));
    let (arm, identifier) = read_authority(form, local).ok_or_else(invalid_write_admission)?;
    let origin = match arm {
        AuthorityArm::ConfiguredGrant => PermitOrigin::Configured {
            actor: decode_actor_identity(actor).map_err(|_| invalid_write_admission())?, grant: identifier,
        },
        AuthorityArm::ChainMember => PermitOrigin::Capability {
            actor: decode_actor_identity(actor).map_err(|_| invalid_write_admission())?, member: identifier,
        },
        AuthorityArm::DevelopmentRule => open_development_origin(actor, identifier)?,
    };
    let provenance = PermitProvenance::from_recorded_structure(provenance.version, position, origin)?;
    let client_tag = wire.client_tag.as_ref().map(ClientAdmissionTag::try_from).transpose()?;
    Ok(WriteAdmission { provenance, client_tag })
}

fn open_development_origin(actor: &v1::Actor, rule: [u8; 32]) -> Result<PermitOrigin> {
    use v1::actor::Identity;

    let Some(Identity::Local(local)) = &actor.identity else {
        return Err(invalid_write_admission());
    };
    let realm = CellName::try_from(local.realm.clone()).map_err(|_| invalid_write_admission())?;
    let incarnation = local_incarnation(local).ok_or_else(invalid_write_admission)?;
    Ok(PermitOrigin::Development { realm, name: local.subject.clone(), incarnation, rule })
}

fn invalid_write_admission() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "The recorded write admission is invalid")
}

#[cfg(test)]
mod tests {
    use prost::Message as _;
    use super::*;

    #[test]
    fn only_an_explicit_marker_agrees_with_an_unwitnessed_request() {
        use crate::admission_rule::{FootprintEvidence, permits_footprint};

        for dependency in [None, Some(FootprintEvidence::Derived), Some(FootprintEvidence::PlaceWide)] {
            assert!(permits_footprint(false, dependency));
            assert!(!permits_footprint(true, dependency));
        }
        assert!(!permits_footprint(false, Some(FootprintEvidence::Unwitnessed)));
        assert!(permits_footprint(true, Some(FootprintEvidence::Unwitnessed)));
    }

    #[test]
    fn only_the_two_declared_proofs_round_trip() {
        for proof in [ActorProof::Proved, ActorProof::Named] {
            assert_eq!(read_proof(proof_wire_number(proof)), Some(proof));
        }
        for number in [i32::MIN, -1, 0, 3, i32::MAX] {
            assert_eq!(read_proof(number), None);
        }
    }

    #[test]
    fn actor_preserves_issuer_bytes_and_refuses_foreign_local_realms() {
        let home = CellName::try_from("home".to_owned()).unwrap();
        let other = CellName::try_from("other".to_owned()).unwrap();
        let local = proved_actor(&home, TenantMember::Local { subject: "reader", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }).unwrap();
        assert!(open_proved_actor(&local, &other).is_err());
        assert_eq!(open_proved_actor(&local, &home).unwrap(), TenantSelector::Local {
            realm: home.clone(), subject: "reader".into(), incarnation: AccountIncarnation::from_bytes([1; 16]),
        });
        for incarnation in [vec![], vec![1; 15], vec![1; 17]] {
            let mut nameless = local.clone();
            let Some(v1::actor::Identity::Local(account)) = &mut nameless.identity else { unreachable!() };
            account.incarnation = incarnation;
            assert!(open_proved_actor(&nameless, &home).is_err(), "a local actor is never opened by its name alone");
        }
        let mut selectors = Vec::new();
        for issuer in ["https://issuer.example/team", "https://issuer.example/team/"] {
            let oidc = proved_actor(&home, TenantMember::Oidc { issuer, subject: "reader" }).unwrap();
            let opened = open_proved_actor(&oidc, &home).unwrap();
            assert_eq!(opened, TenantSelector::Oidc { issuer: issuer.into(), subject: "reader".into() });
            selectors.push(opened);
        }
        assert_ne!(selectors[0], selectors[1]);
    }

    #[test]
    fn commit_evidence_round_trips_the_actor_position_and_opaque_bytes() {
        let realm = CellName::try_from("home".to_owned()).unwrap();
        let position = AuthorityPosition::from_coordinates(2, [1; 32], [2; 16], 41).unwrap();
        let origins = [
            PermitOrigin::Configured {
                actor: TenantSelector::Oidc { issuer: "https://id.example/team/".into(), subject: "reader".into() },
                grant: [7; 32],
            },
            PermitOrigin::Capability {
                actor: TenantSelector::CapabilityKey { cell: realm.clone(), key_digest: [8; 32] }, member: [9; 32],
            },
            PermitOrigin::Development { realm: realm.clone(), name: "rtdb".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), rule: [10; 32] },
        ];
        for origin in origins {
            let admission = WriteAdmission {
                provenance: PermitProvenance::recorded(&realm, 1, position, origin).unwrap(),
                client_tag: Some(ClientAdmissionTag::from_versioned(1, &[0xff, 0x00, 0xfe]).unwrap()),
            };
            let mut wire = v1::WriteAdmission::from(&admission);
            assert_eq!(decode_write_admission(&wire.encode_to_vec()).unwrap(), wire);
            assert_eq!(open_write_admission(&wire, &realm).unwrap(), admission);
            let proof = wire.provenance.as_ref().unwrap().actor.as_ref().unwrap().proof;
            for malformed in [vec![7; 31], vec![7; 33], vec![0; 32]] {
                let provenance = wire.provenance.as_mut().unwrap();
                use v1::authority::Kind;
                let id = match provenance.authority.as_mut().unwrap().kind.as_mut().unwrap() {
                    Kind::ConfiguredGrantId(id) | Kind::ChainMemberDigest(id) | Kind::DevelopmentRuleId(id) => id,
                };
                *id = malformed;
                assert!(decode_write_admission(&wire.encode_to_vec()).is_err());
                assert!(open_write_admission(&wire, &realm).is_err());
            }
            for other in [0, 1, 2, i32::MAX] {
                let mut changed = v1::WriteAdmission::from(&admission);
                changed.provenance.as_mut().unwrap().actor.as_mut().unwrap().proof = other;
                assert_eq!(decode_write_admission(&changed.encode_to_vec()).is_ok(), other == proof);
                assert_eq!(open_write_admission(&changed, &realm).is_ok(), other == proof);
            }
        }
    }

    #[test]
    fn committed_admission_requires_a_complete_authority_position() {
        let realm = CellName::try_from("home".to_owned()).unwrap();
        let position = AuthorityPosition::from_coordinates(2, [1; 32], [2; 16], 41).unwrap();
        let admission = WriteAdmission {
            provenance: PermitProvenance::recorded(&realm, 1, position, PermitOrigin::Development {
                realm: realm.clone(), name: "rtdb".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::ROOT, rule: [10; 32],
            }).unwrap(),
            client_tag: Some(ClientAdmissionTag::from_versioned(1, &[]).unwrap()),
        };
        let wire = v1::WriteAdmission::from(&admission);
        assert_eq!(open_write_admission(&wire, &realm).unwrap(), admission);
        let mut start = wire.clone();
        start.provenance.as_mut().unwrap().position.as_mut().unwrap().version = Some(0);
        let start = decode_write_admission(&start.encode_to_vec()).unwrap();
        let opened = open_write_admission(&start, &realm).unwrap();
        assert_eq!(opened.provenance.position().version(), 0);
        assert_eq!(v1::WriteAdmission::from(&opened), start);
        for width in [0, 15, 17] {
            let mut malformed = wire.clone();
            malformed.provenance.as_mut().unwrap().position.as_mut().unwrap().incarnation = vec![2; width];
            assert!(decode_write_admission(&malformed.encode_to_vec()).is_err());
            assert!(open_write_admission(&malformed, &realm).is_err());
        }
        let mut malformed = wire.clone();
        malformed.provenance.as_mut().unwrap().version = 2;
        assert!(decode_write_admission(&malformed.encode_to_vec()).is_err());
        assert!(open_write_admission(&malformed, &realm).is_err());
        let mut malformed = wire.clone();
        malformed.provenance.as_mut().unwrap().position.as_mut().unwrap().source.pop();
        assert!(decode_write_admission(&malformed.encode_to_vec()).is_err());
        assert!(open_write_admission(&malformed, &realm).is_err());
        let mut malformed = wire.clone();
        malformed.provenance.as_mut().unwrap().position.as_mut().unwrap().version = None;
        assert!(decode_write_admission(&malformed.encode_to_vec()).is_err());
        assert!(open_write_admission(&malformed, &realm).is_err());
        let mut malformed = wire;
        malformed.provenance.as_mut().unwrap().position.as_mut().unwrap().epoch = 0;
        assert!(decode_write_admission(&malformed.encode_to_vec()).is_err());
        assert!(open_write_admission(&malformed, &realm).is_err());
    }

    #[test]
    fn retained_admission_distinguishes_absent_empty_and_duplicate_tags() {
        let realm = CellName::try_from("home".to_owned()).unwrap();
        let position = AuthorityPosition::from_coordinates(2, [1; 32], [2; 16], 41).unwrap();
        let mut admission = WriteAdmission {
            provenance: PermitProvenance::recorded(&realm, 1, position, PermitOrigin::Development {
                realm: realm.clone(), name: "writer".into(), incarnation: AccountIncarnation::from_bytes([3; 16]),
                rule: [4; 32],
            }).unwrap(),
            client_tag: None,
        };
        let absent = encode_write_admission(&admission);
        assert!(decode_write_admission(&absent).unwrap().client_tag.is_none());

        admission.client_tag = Some(ClientAdmissionTag::from_versioned(1, &[]).unwrap());
        let mut bytes = encode_write_admission(&admission);
        let wire = decode_write_admission(&bytes).unwrap();
        assert_eq!(open_write_admission(&wire, &realm).unwrap(), admission);
        assert_ne!(absent, bytes);

        let mut with_unknown = bytes.clone();
        prost::encoding::uint64::encode(1_000, &1, &mut with_unknown);
        assert_eq!(v1::WriteAdmission::decode(with_unknown.as_slice()).unwrap(), wire);
        assert!(decode_write_admission(&with_unknown).is_err());

        // A second occurrence of the singular field can merge to the same message.
        let repeated = v1::WriteAdmission { provenance: None, client_tag: wire.client_tag.clone() };
        bytes.extend(repeated.encode_to_vec());
        assert_eq!(v1::WriteAdmission::decode(bytes.as_slice()).unwrap(), wire);
        assert!(decode_write_admission(&bytes).is_err());

        let mut malformed = wire;
        malformed.client_tag.as_mut().unwrap().version = 2;
        assert!(decode_write_admission(&malformed.encode_to_vec()).is_err());
        assert!(open_write_admission(&malformed, &realm).is_err());
    }

    #[test]
    fn canonical_admission_bytes_still_require_a_valid_typed_body() {
        use v1::authority::Kind;

        let realm = CellName::try_from("home".to_owned()).unwrap();
        let remote = CellName::try_from("other".to_owned()).unwrap();
        let position = AuthorityPosition::from_coordinates(2, [1; 32], [2; 16], 41).unwrap();
        let admission = WriteAdmission {
            provenance: PermitProvenance::recorded(&realm, 1, position, PermitOrigin::Capability {
                actor: TenantSelector::CapabilityKey { cell: realm.clone(), key_digest: [8; 32] }, member: [9; 32],
            }).unwrap(),
            client_tag: None,
        };
        let wire = v1::WriteAdmission::from(&admission);
        assert_eq!(decode_write_admission(&wire.encode_to_vec()).unwrap(), wire);
        assert!(open_write_admission(&wire, &remote).is_err());

        for authority in [None, Some(Kind::ChainMemberDigest(vec![0; 32])), Some(Kind::ConfiguredGrantId(vec![7; 32]))] {
            let mut malformed = wire.clone();
            malformed.provenance.as_mut().unwrap().authority.as_mut().unwrap().kind = authority;
            assert!(decode_write_admission(&malformed.encode_to_vec()).is_err());
        }
    }
}
