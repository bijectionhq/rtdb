//! The canonical body of Cell Control's signed founder register.

use std::num::NonZeroU64;

use prost::Message;
use sha2::{Digest as _, Sha256};
use rtdb_value::{
    error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result}, hash::Digest, names::CellName,
};

use crate::family::{array, decode, invalid, proto};

const SIGNATURE_DOMAIN: &[u8] = b"rtdb.control/founder-authority/v1\0";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FounderAuthority {
    cell: CellName,
    founder: [u8; 16],
    stale_work_bound_micros: Option<u64>,
    escrow_issuer: Option<EscrowIssuerTerm>,
    entry_revision: NonZeroU64,
}

/// The original signed body retained with an ordered issuer action.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FounderOpening {
    authority: FounderAuthority,
    signature: Vec<u8>,
    chain: Vec<Vec<u8>>,
}

impl FounderOpening {
    pub fn verify(canonical_body: &[u8], signature: Vec<u8>, chain: Vec<Vec<u8>>) -> Result<Self> {
        let leaf = chain.first().ok_or_else(|| invalid("The founder opening requires a Control certificate"))?;
        let key = rtdb_crypto::PublicKey::from_x509_der(leaf)?;
        if !key.verify_der_signature(&signing_bytes(canonical_body), &signature) {
            return Err(invalid("The founder opening does not verify against its Control certificate"));
        }
        let authority = FounderAuthority::from_canonical_body(canonical_body)?;
        Ok(Self { authority, signature, chain })
    }

    pub fn authority(&self) -> &FounderAuthority { &self.authority }

    pub(crate) fn message(&self) -> proto::FounderAuthorityOpening {
        proto::FounderAuthorityOpening {
            canonical_body: self.authority.canonical_body(),
            control_signature: self.signature.clone(),
            control_certificate_chain: self.chain.clone(),
        }
    }

    pub(crate) fn of_message(message: proto::FounderAuthorityOpening) -> Result<Self> {
        Self::verify(&message.canonical_body, message.control_signature, message.control_certificate_chain)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EscrowIssuerTerm {
    pub database: [u8; 16],
    pub writer_epoch: NonZeroU64,
    pub principal: Digest,
    pub revision: NonZeroU64,
    pub predecessor_end: Option<Digest>,
}

/// A successor selected by Control after verifying the departing writer's terminal frontier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EscrowIssuerSuccessor {
    Rebind { writer_epoch: NonZeroU64 },
    Rotate { writer_epoch: NonZeroU64, principal: Digest },
    Transfer { database: [u8; 16], writer_epoch: NonZeroU64 },
}

/// The edit is applied to the entire current signed body on each attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FounderEdit {
    RaiseStaleWorkBound(u64),
    BindEscrowIssuer {
        departing: EscrowIssuerTerm,
        successor: EscrowIssuerSuccessor,
        predecessor_end: Digest,
    },
}

impl FounderEdit {
    pub fn apply(self, current: &FounderAuthority) -> Result<Option<FounderAuthority>> {
        let mut next = current.clone();
        match self {
            Self::RaiseStaleWorkBound(requested) => {
                if let Some(held) = current.stale_work_bound_micros {
                    if requested == held { return Ok(None); }
                    if requested < held {
                        return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                            "A founder's declared stale-work bound cannot be lowered"));
                    }
                }
                next.stale_work_bound_micros = Some(requested);
            }
            Self::BindEscrowIssuer { departing, successor, predecessor_end } => {
                if current.escrow_issuer != Some(departing) {
                    return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::WriterEpochStale).code(),
                        "The departing issuer term no longer owns the founder entry"));
                }
                let (database, writer_epoch, principal) = match successor {
                    EscrowIssuerSuccessor::Rebind { writer_epoch } => (departing.database, writer_epoch, departing.principal),
                    EscrowIssuerSuccessor::Rotate { writer_epoch, principal } => (departing.database, writer_epoch, principal),
                    EscrowIssuerSuccessor::Transfer { database, writer_epoch } => {
                        if database == departing.database || database == [0; 16] {
                            return Err(invalid("An issuer loss transfer requires a distinct, nonzero database ID"));
                        }
                        (database, writer_epoch, departing.principal)
                    }
                };
                if database == departing.database && writer_epoch <= departing.writer_epoch {
                    return Err(invalid("An issuer handoff requires a later writer epoch for the same database"));
                }
                next.escrow_issuer = Some(EscrowIssuerTerm {
                    database, writer_epoch, principal, revision: advance(departing.revision)?,
                    predecessor_end: Some(predecessor_end),
                });
            }
        }
        next.entry_revision = advance(current.entry_revision)?;
        Ok(Some(next))
    }
}

impl FounderAuthority {
    pub fn birth(cell: CellName, database: [u8; 16], issuer: Option<Digest>) -> Result<Self> {
        if database == [0; 16] { return Err(invalid("A founder has a nonzero database ID")); }
        Ok(Self {
            cell, founder: database, stale_work_bound_micros: None, entry_revision: NonZeroU64::MIN,
            escrow_issuer: issuer.map(|principal| EscrowIssuerTerm {
                database, writer_epoch: NonZeroU64::MIN, principal, revision: NonZeroU64::MIN, predecessor_end: None,
            }),
        })
    }

    pub fn cell(&self) -> &CellName { &self.cell }
    pub fn founder(&self) -> [u8; 16] { self.founder }
    pub fn entry_revision(&self) -> NonZeroU64 { self.entry_revision }
    pub fn stale_work_bound_micros(&self) -> Option<u64> { self.stale_work_bound_micros }
    pub fn term(&self) -> Option<EscrowIssuerTerm> { self.escrow_issuer }

    pub fn revision_floor(&self) -> rtdb_log::head_annex::FounderRevision {
        rtdb_log::head_annex::FounderRevision {
            revision: self.entry_revision, body_digest: Sha256::digest(self.canonical_body()).into(),
        }
    }

    pub fn canonical_body(&self) -> Vec<u8> {
        proto::FounderAuthority {
            cell: self.cell.as_str().to_owned(), founder_database_id: self.founder.to_vec(),
            stale_work_bound_micros: self.stale_work_bound_micros, entry_revision: self.entry_revision.get(),
            escrow_issuer: self.escrow_issuer.map(|term| proto::EscrowIssuerTerm {
                database_id: term.database.to_vec(), writer_epoch: Some(term.writer_epoch.get()),
                principal: term.principal.to_vec(), revision: term.revision.get(),
                predecessor_end_sha256: term.predecessor_end.map(|digest| digest.to_vec()),
            }),
        }.encode_to_vec()
    }

    pub fn from_canonical_body(body: &[u8]) -> Result<Self> {
        let wire: proto::FounderAuthority = decode(body)?;
        let cell = CellName::try_from(wire.cell)?;
        let founder = array(wire.founder_database_id, "founder database")?;
        let entry_revision = positive(wire.entry_revision, "entry revision")?;
        let escrow_issuer = wire.escrow_issuer.map(|term| {
            let database = array(term.database_id, "issuer database")?;
            let writer_epoch = positive(term.writer_epoch.unwrap_or(0), "issuer writer epoch")?;
            let revision = positive(term.revision, "issuer revision")?;
            let principal = array(term.principal, "issuer principal")?;
            let predecessor_end = term.predecessor_end_sha256.map(|digest| array(digest, "predecessor end digest")).transpose()?;
            if database == [0; 16] || revision > entry_revision
                || (revision == NonZeroU64::MIN && (database != founder || writer_epoch != NonZeroU64::MIN))
                || (revision == NonZeroU64::MIN) != predecessor_end.is_none()
            {
                return Err(invalid("An issuer term must be the founder term or name its fenced predecessor"));
            }
            Ok(EscrowIssuerTerm { database, writer_epoch, principal, revision, predecessor_end })
        }).transpose()?;
        let value = Self { cell, founder, stale_work_bound_micros: wire.stale_work_bound_micros, escrow_issuer, entry_revision };
        if founder == [0; 16] || value.canonical_body() != body {
            return Err(invalid("The founder authority body is not canonical"));
        }
        Ok(value)
    }
}

pub fn signing_bytes(canonical_body: &[u8]) -> Vec<u8> {
    [SIGNATURE_DOMAIN, canonical_body].concat()
}

fn positive(value: u64, field: &'static str) -> Result<NonZeroU64> {
    NonZeroU64::new(value).ok_or_else(|| invalid(format!("A founder authority requires a positive {field}")))
}

fn advance(revision: NonZeroU64) -> Result<NonZeroU64> {
    revision.checked_add(1).ok_or_else(|| invalid("The founder revision is exhausted"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn birth_authority_binds_the_exact_database_epoch_and_principal() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let entry = FounderAuthority::birth(cell, [1; 16], Some([2; 32])).unwrap();
        assert_eq!(FounderAuthority::from_canonical_body(&entry.canonical_body()).unwrap(), entry);
        assert_eq!(entry.term().unwrap(), EscrowIssuerTerm {
            database: [1; 16], writer_epoch: NonZeroU64::MIN, principal: [2; 32], revision: NonZeroU64::MIN, predecessor_end: None,
        });
        let mut wire = proto::FounderAuthority::decode(entry.canonical_body().as_slice()).unwrap();
        wire.entry_revision = 0;
        assert!(FounderAuthority::from_canonical_body(&wire.encode_to_vec()).is_err());
        wire.entry_revision = 1;
        wire.escrow_issuer.as_mut().unwrap().database_id = vec![3; 16];
        assert!(FounderAuthority::from_canonical_body(&wire.encode_to_vec()).is_err());
    }

    #[test]
    fn a_founder_raise_and_rotation_preserve_the_other_update_in_either_order() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let birth = FounderAuthority::birth(cell, [1; 16], Some([2; 32])).unwrap();
        let raise = FounderEdit::RaiseStaleWorkBound(100);
        let rotate = FounderEdit::BindEscrowIssuer {
            departing: birth.term().unwrap(),
            successor: EscrowIssuerSuccessor::Rotate { writer_epoch: NonZeroU64::new(2).unwrap(), principal: [3; 32] },
            predecessor_end: [4; 32],
        };
        let raised_then_rotated = rotate.apply(&raise.apply(&birth).unwrap().unwrap()).unwrap().unwrap();
        let rotated_then_raised = raise.apply(&rotate.apply(&birth).unwrap().unwrap()).unwrap().unwrap();
        assert_eq!(raised_then_rotated, rotated_then_raised);
        assert_eq!(raised_then_rotated.entry_revision().get(), 3);
        assert_eq!(raised_then_rotated.stale_work_bound_micros(), Some(100));
        let term = raised_then_rotated.term().unwrap();
        assert_eq!(term.principal, [3; 32]);
        assert_eq!(term.revision.get(), 2);
        assert_eq!(term.predecessor_end, Some([4; 32]));
        assert!(rotate.apply(&raised_then_rotated).is_err());
        assert_eq!(raise.apply(&raised_then_rotated).unwrap(), None);
        assert!(FounderEdit::RaiseStaleWorkBound(99).apply(&raised_then_rotated).is_err());
    }
}
