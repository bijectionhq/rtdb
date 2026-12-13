//! The canonical body of Cell Control's signed founder register.

use std::num::NonZeroU64;

use prost::Message;
use sha2::{Digest as _, Sha256};
use rtdb_value::{
    error::{Anomaly, IncorrectKind, Kind, Result}, names::CellName,
};

use crate::family::{array, decode, invalid, proto};

const SIGNATURE_DOMAIN: &[u8] = b"rtdb.control/founder-authority/v1\0";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FounderAuthority {
    cell: CellName,
    founder: [u8; 16],
    stale_work_bound_micros: Option<u64>,
    entry_revision: NonZeroU64,
}

/// The edit is applied to the entire current signed body on each attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FounderEdit {
    RaiseStaleWorkBound(u64),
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
        }
        next.entry_revision = advance(current.entry_revision)?;
        Ok(Some(next))
    }
}

impl FounderAuthority {
    pub fn birth(cell: CellName, database: [u8; 16]) -> Result<Self> {
        if database == [0; 16] { return Err(invalid("A founder has a nonzero database ID")); }
        Ok(Self {
            cell, founder: database, stale_work_bound_micros: None, entry_revision: NonZeroU64::MIN,
        }),
        })
    }

    pub fn cell(&self) -> &CellName { &self.cell }
    pub fn founder(&self) -> [u8; 16] { self.founder }
    pub fn entry_revision(&self) -> NonZeroU64 { self.entry_revision }
    pub fn stale_work_bound_micros(&self) -> Option<u64> { self.stale_work_bound_micros }

    pub fn revision_floor(&self) -> rtdb_log::head_annex::FounderRevision {
        rtdb_log::head_annex::FounderRevision {
            revision: self.entry_revision, body_digest: Sha256::digest(self.canonical_body()).into(),
        }
    }

    pub fn canonical_body(&self) -> Vec<u8> {
        proto::FounderAuthority {
            cell: self.cell.as_str().to_owned(), founder_database_id: self.founder.to_vec(),
            stale_work_bound_micros: self.stale_work_bound_micros, entry_revision: self.entry_revision.get(),
        }.encode_to_vec()
    }

    pub fn from_canonical_body(body: &[u8]) -> Result<Self> {
        let wire: proto::FounderAuthority = decode(body)?;
        let cell = CellName::try_from(wire.cell)?;
        let founder = array(wire.founder_database_id, "founder database")?;
        let entry_revision = positive(wire.entry_revision, "entry revision")?;
        let value = Self { cell, founder, stale_work_bound_micros: wire.stale_work_bound_micros, entry_revision };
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
    fn founder_birth_and_stale_work_raise_keep_the_signed_identity() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let birth = FounderAuthority::birth(cell.clone(), [1; 16]).unwrap();
        assert_eq!(FounderAuthority::from_canonical_body(&birth.canonical_body()).unwrap(), birth);
        assert_eq!(birth.entry_revision(), NonZeroU64::MIN);

        let raise = FounderEdit::RaiseStaleWorkBound(100);
        let current = raise.apply(&birth).unwrap().unwrap();
        assert_eq!(current.cell(), &cell);
        assert_eq!(current.founder(), [1; 16]);
        assert_eq!(current.stale_work_bound_micros(), Some(100));
        assert_eq!(current.entry_revision().get(), 2);
        assert!(current.revision_floor().advances(birth.revision_floor()).unwrap());
        assert_eq!(raise.apply(&current).unwrap(), None);
        assert!(FounderEdit::RaiseStaleWorkBound(99).apply(&current).is_err());
    }

    #[test]
    fn founder_canonical_decode_rejects_the_retired_issuer_field() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let birth = FounderAuthority::birth(cell, [1; 16]).unwrap();
        let mut body = birth.canonical_body();
        body.extend([0x22, 0x00]);
        assert!(FounderAuthority::from_canonical_body(&body).is_err());

        let mut wire = proto::FounderAuthority::decode(birth.canonical_body().as_slice()).unwrap();
        wire.entry_revision = 0;
        assert!(FounderAuthority::from_canonical_body(&wire.encode_to_vec()).is_err());
    }
}
