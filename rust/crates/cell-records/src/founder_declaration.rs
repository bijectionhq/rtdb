//! The canonical body of Cell Control's signed founder register.

use std::num::NonZeroU64;

use prost::Message;
use rtdb_crypto::signed::SigningDomain;
use rtdb_value::error::{Anomaly, Result, Wording};
use rtdb_domain::names::CellName;

/// The body that Control signs. Its bytes are what the signature covers, so a change of this schema changes each of them.
mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.cell.rs"));
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod raise;
use raise::{Raise, raise};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FounderAuthority {
    cell: CellName,
    founder: [u8; 16],
    stale_work_bound: StaleWorkBound,
    entry_revision: NonZeroU64,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod founder_authority_step;
use rtdb_tx_contract::stale_work::StaleWorkBound;

/// The edit is applied to the entire current signed body on each attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FounderEdit {
    RaiseStaleWorkBound(u64),
}

pub enum FounderEditOutcome {
    Raised(FounderAuthority),
    Unchanged,
    Lowered,
}

impl FounderEdit {
    pub fn apply(self, current: &FounderAuthority) -> Result<FounderEditOutcome> {
        let Self::RaiseStaleWorkBound(requested) = self;
        let held = match current.stale_work_bound {
            StaleWorkBound::Undeclared => None,
            StaleWorkBound::Declared(held) => Some(held),
        };
        Ok(match raise(held, requested, current.entry_revision.get()) {
            Raise::Same => FounderEditOutcome::Unchanged,
            Raise::Lower => FounderEditOutcome::Lowered,
            Raise::Exhausted => return Err(invalid("The founder revision is exhausted")),
            Raise::To { revision } => FounderEditOutcome::Raised(FounderAuthority {
                stale_work_bound: StaleWorkBound::Declared(requested),
                entry_revision: positive(revision, "entry revision")?,
                ..current.clone()
            }),
        })
    }
}

impl FounderAuthority {
    pub fn birth(cell: CellName, database: [u8; 16], stale_work_bound: StaleWorkBound) -> Result<Self> {
        if !founder_authority_step::names_database(u128::from_be_bytes(database)) {
            return Err(invalid("A founder has a nonzero database ID"));
        }
        Ok(Self {
            cell, founder: database, stale_work_bound, entry_revision: NonZeroU64::MIN,
        })
    }

    pub fn cell(&self) -> &CellName { &self.cell }
    pub fn founder(&self) -> [u8; 16] { self.founder }
    pub fn entry_revision(&self) -> NonZeroU64 { self.entry_revision }
    pub fn stale_work_bound(&self) -> StaleWorkBound { self.stale_work_bound }

    pub fn canonical_body(&self) -> Vec<u8> {
        let (stale_work_bound_micros, entry_revision) =
            founder_authority_step::entry_fields(self.stale_work_bound, self.entry_revision.get());
        proto::FounderAuthority {
            cell: self.cell.as_str().to_owned(),
            founder_database_id: founder_authority_step::founder_bytes(&self.founder),
            stale_work_bound_micros, entry_revision,
        }.encode_to_vec()
    }

    pub fn from_canonical_body(body: &[u8]) -> Result<Self> {
        let wire = proto::FounderAuthority::decode(body).map_err(|error| invalid(error.to_string()))?;
        let cell = CellName::try_from(wire.cell)?;
        let founder = rtdb_value::record_field::fixed(&wire.founder_database_id)
            .ok_or_else(|| invalid("A founder database is not an ID of 16 bytes"))?;
        let entry_revision = positive(wire.entry_revision, "entry revision")?;
        let stale_work_bound = founder_authority_step::read_bound(wire.stale_work_bound_micros);
        let value = Self { cell, founder, stale_work_bound, entry_revision };
        if !founder_authority_step::names_database(u128::from_be_bytes(founder)) || value.canonical_body() != body {
            return Err(invalid("The founder authority body is not canonical"));
        }
        Ok(value)
    }
}

pub fn signing_bytes(canonical_body: &[u8], trust_revision: NonZeroU64) -> Vec<u8> {
    founder_authority_step::signed_body(SigningDomain::FounderAuthority.as_bytes(), trust_revision.get(), canonical_body)
}

fn invalid(message: impl Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::FOUNDER_DECLARATION, message)
}

fn positive(value: u64, field: &'static str) -> Result<NonZeroU64> {
    NonZeroU64::new(value).ok_or_else(|| invalid(format!("A founder authority requires a positive {field}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_bind_the_domain_revision_and_exact_body() {
        let revision = NonZeroU64::new(0x0123_4567_89ab_cdef).unwrap();
        let body = b"\0entry";
        assert_eq!(signing_bytes(body, revision), [&b"rtdb.control/founder-authority/v2\0"[..], &revision.get().to_be_bytes(), body].concat());
    }

    #[test]
    fn founder_birth_and_opening_both_reject_the_reserved_database() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        assert!(FounderAuthority::birth(cell.clone(), [0; 16], StaleWorkBound::Undeclared).is_err());
        let founder = FounderAuthority::birth(cell, 1u128.to_be_bytes(), StaleWorkBound::Declared(0)).unwrap();
        assert_eq!(FounderAuthority::from_canonical_body(&founder.canonical_body()).unwrap(), founder);
        let mut wire = proto::FounderAuthority::decode(founder.canonical_body().as_slice()).unwrap();
        wire.founder_database_id = vec![0; 16];
        assert!(FounderAuthority::from_canonical_body(&wire.encode_to_vec()).is_err());
    }

    #[test]
    fn founder_birth_and_stale_work_raise_keep_the_signed_identity() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let birth = FounderAuthority::birth(cell.clone(), [1; 16], StaleWorkBound::Undeclared).unwrap();
        assert_eq!(birth.stale_work_bound(), StaleWorkBound::Undeclared);
        assert_eq!(FounderAuthority::from_canonical_body(&birth.canonical_body()).unwrap(), birth);
        assert_eq!(birth.entry_revision(), NonZeroU64::MIN);

        let raise = FounderEdit::RaiseStaleWorkBound(100);
        let FounderEditOutcome::Raised(current) = raise.apply(&birth).unwrap() else { panic!("expected a raise") };
        assert_eq!(current.cell(), &cell);
        assert_eq!(current.founder(), [1; 16]);
        assert_eq!(current.stale_work_bound(), StaleWorkBound::Declared(100));
        assert_eq!(FounderAuthority::from_canonical_body(&current.canonical_body()).unwrap(), current);
        assert_eq!(current.entry_revision().get(), 2);
        assert!(matches!(raise.apply(&current).unwrap(), FounderEditOutcome::Unchanged));
        assert!(matches!(FounderEdit::RaiseStaleWorkBound(99).apply(&current).unwrap(), FounderEditOutcome::Lowered));
    }

    #[test]
    fn a_declared_founder_bound_is_signed_at_the_initial_revision() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let birth = FounderAuthority::birth(cell, [1; 16], StaleWorkBound::Declared(100)).unwrap();
        let opened = FounderAuthority::from_canonical_body(&birth.canonical_body()).unwrap();
        assert_eq!(opened.stale_work_bound(), StaleWorkBound::Declared(100));
        assert_eq!(opened.entry_revision(), NonZeroU64::MIN);
        assert!(matches!(FounderEdit::RaiseStaleWorkBound(99).apply(&opened).unwrap(), FounderEditOutcome::Lowered));
    }

    #[test]
    fn founder_canonical_decode_rejects_the_retired_issuer_field() {
        let cell = CellName::try_from("c1".to_owned()).unwrap();
        let birth = FounderAuthority::birth(cell, [1; 16], StaleWorkBound::Undeclared).unwrap();
        let mut body = birth.canonical_body();
        body.extend([0x22, 0x00]);
        assert!(FounderAuthority::from_canonical_body(&body).is_err());

        let mut wire = proto::FounderAuthority::decode(birth.canonical_body().as_slice()).unwrap();
        wire.entry_revision = 0;
        assert!(FounderAuthority::from_canonical_body(&wire.encode_to_vec()).is_err());
    }
}
