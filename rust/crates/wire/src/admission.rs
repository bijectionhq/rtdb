use crate::admission_rule::{
    AuthorityArm, AuthorityForm, PositionForm, authority_form, position_form, read_authority, read_position,
};
use rtdb_domain::admission::client_tag::ClientAdmissionTag;
use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance, WriteAdmission};
use rtdb_value::{error::{Anomaly, ForbiddenKind, IncorrectKind, Kind, Result}};
use rtdb_domain::{names::CellName, tenant::ActorKey};

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.admission.v1.rs"));
}

/// Bytes for an authenticated event or publication record.
pub fn encode_write_admission(recorded: &WriteAdmission) -> Vec<u8> {
    use prost::Message as _;
    v1::WriteAdmission::from(recorded).encode_to_vec()
}

/// Opens the exact canonical protobuf of admission bytes from an authenticated retained event.
pub fn decode_write_admission(bytes: &[u8]) -> Result<v1::WriteAdmission> {
    use prost::Message as _;
    let admission = if rtdb_buggify::buggify!("wire::fragment_write_admission") {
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

impl From<&ActorKey> for v1::CapabilityKey {
    fn from(actor: &ActorKey) -> Self { Self { cell: actor.cell.to_string(), key_digest: actor.digest.to_vec() } }
}

/// Opens the opaque key of the account that an already authenticated delegation of this cell names.
pub fn open_account(wire: &v1::CapabilityKey, realm: &CellName) -> Result<ActorKey> {
    read_actor(wire).filter(|actor| actor.cell == *realm).ok_or_else(invalid)
}

fn read_actor(wire: &v1::CapabilityKey) -> Option<ActorKey> {
    Some(ActorKey {
        cell: CellName::try_from(wire.cell.clone()).ok()?, digest: crate::admission_rule::exact_bytes(&wire.key_digest)?,
    })
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable).code(), "The member admission actor is invalid")
}

impl From<&WriteAdmission> for v1::WriteAdmission {
    fn from(recorded: &WriteAdmission) -> Self {
        use v1::authority::Kind;

        let (actor, evidence) = match recorded.provenance.origin() {
            PermitOrigin::Configured { actor, grant } => (actor, authority_form(AuthorityArm::ConfiguredGrant, grant)),
            PermitOrigin::Capability { actor, member } => (actor, authority_form(AuthorityArm::ChainMember, member)),
            PermitOrigin::Development { actor, rule } => (actor, authority_form(AuthorityArm::DevelopmentRule, rule)),
        };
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
                actor: Some(actor.into()),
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
    let actor = provenance.actor.as_ref().and_then(read_actor).ok_or_else(invalid_write_admission)?;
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
    let (arm, identifier) = read_authority(AuthorityForm { arm, identifier }).ok_or_else(invalid_write_admission)?;
    let origin = match arm {
        AuthorityArm::ConfiguredGrant => PermitOrigin::Configured { actor, grant: identifier },
        AuthorityArm::ChainMember => PermitOrigin::Capability { actor, member: identifier },
        AuthorityArm::DevelopmentRule => PermitOrigin::Development { actor, rule: identifier },
    };
    let provenance = PermitProvenance::from_recorded_structure(provenance.version, position, origin)?;
    let client_tag = wire.client_tag.as_ref().map(ClientAdmissionTag::try_from).transpose()?;
    Ok(WriteAdmission { provenance, client_tag })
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
    fn a_delegated_account_opens_only_as_an_exact_key_of_its_own_cell() {
        let home = CellName::try_from("home".to_owned()).unwrap();
        let other = CellName::try_from("other".to_owned()).unwrap();
        let account = ActorKey { cell: home.clone(), digest: [5; 32] };
        let wire = v1::CapabilityKey::from(&account);
        assert_eq!(open_account(&wire, &home).unwrap(), account);
        assert!(open_account(&wire, &other).is_err());
        for width in [0, 31, 33] {
            assert!(open_account(&v1::CapabilityKey { key_digest: vec![5; width], ..wire.clone() }, &home).is_err());
        }
        assert!(open_account(&v1::CapabilityKey { cell: String::new(), ..wire }, &home).is_err());
    }

    #[test]
    fn commit_evidence_round_trips_the_actor_position_and_opaque_bytes() {
        let realm = CellName::try_from("home".to_owned()).unwrap();
        let position = AuthorityPosition::from_coordinates(2, [1; 32], [2; 16], 41).unwrap();
        let actor = |byte| ActorKey { cell: realm.clone(), digest: [byte; 32] };
        let origins = [
            PermitOrigin::Configured { actor: actor(6), grant: [7; 32] },
            PermitOrigin::Capability { actor: actor(8), member: [9; 32] },
            PermitOrigin::Development { actor: actor(11), rule: [10; 32] },
        ];
        for origin in origins {
            let admission = WriteAdmission {
                provenance: PermitProvenance::recorded(&realm, 1, position, origin).unwrap(),
                client_tag: Some(ClientAdmissionTag::from_versioned(1, &[0xff, 0x00, 0xfe]).unwrap()),
            };
            let mut wire = v1::WriteAdmission::from(&admission);
            assert_eq!(decode_write_admission(&wire.encode_to_vec()).unwrap(), wire);
            assert_eq!(open_write_admission(&wire, &realm).unwrap(), admission);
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
            for key_digest in [vec![], vec![8; 31], vec![8; 33]] {
                let mut changed = v1::WriteAdmission::from(&admission);
                changed.provenance.as_mut().unwrap().actor.as_mut().unwrap().key_digest = key_digest;
                assert!(decode_write_admission(&changed.encode_to_vec()).is_err());
                assert!(open_write_admission(&changed, &realm).is_err());
            }
        }
    }

    #[test]
    fn committed_admission_requires_a_complete_authority_position() {
        let realm = CellName::try_from("home".to_owned()).unwrap();
        let position = AuthorityPosition::from_coordinates(2, [1; 32], [2; 16], 41).unwrap();
        let admission = WriteAdmission {
            provenance: PermitProvenance::recorded(&realm, 1, position, PermitOrigin::Development {
                actor: ActorKey { cell: realm.clone(), digest: [3; 32] }, rule: [10; 32],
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
                actor: ActorKey { cell: realm.clone(), digest: [3; 32] }, rule: [4; 32],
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
                actor: ActorKey { cell: realm.clone(), digest: [8; 32] }, member: [9; 32],
            }).unwrap(),
            client_tag: None,
        };
        let wire = v1::WriteAdmission::from(&admission);
        assert_eq!(decode_write_admission(&wire.encode_to_vec()).unwrap(), wire);
        assert!(open_write_admission(&wire, &remote).is_err());

        for authority in [None, Some(Kind::ChainMemberDigest(vec![0; 32])), Some(Kind::ConfiguredGrantId(vec![7; 31]))] {
            let mut malformed = wire.clone();
            malformed.provenance.as_mut().unwrap().authority.as_mut().unwrap().kind = authority;
            assert!(decode_write_admission(&malformed.encode_to_vec()).is_err());
        }
    }
}
