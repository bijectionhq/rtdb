//! The closed set of kernel requests admitted at the database's ordering point.

#[path = "request_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod request_step;

use std::collections::BTreeSet;

pub use rtdb_catalog::{Decision as PublicationDecision, PublicationRequest};
pub use rtdb_fold_persisted::catalog::PublicationView;
use rtdb_value::{
    error::Result,
    id::TableRef,
};
use prost::Message as _;
use sha2::{Digest, Sha256};

use crate::{
    ledger::TxKey,
    model::GuardedWrite,
};

/// The admission kind of a request, for writer admission checks: each [`Request`] family's own kind, and
/// [`RequestKind::Erasure`] for a typed submit whose every operation is an erase (the writer's `transact_kind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestKind {
    Write,
    Erasure,
    Publication,
}

/// The closed set of requests admitted by the database writer.
/// Dispatched by one exhaustive `match` in [`crate::decide`].
pub enum Request {
    Write(Box<GuardedWrite>),
    Publication(PublicationRequest),
    /// A fork family member's resolution of an erase by unit another database of its family issued: its writer's own,
    /// never a client's.
    Resolve(FamilyResolution),
    /// One record that writes or removes held copies ahead of their erase: the writer's own, never a client's.
    HeldCopies(HeldCopies),
    /// A place owner's internal router lifecycle transaction.
    Router(crate::typed::routers::RouterCommit),
    RouterCalibration(crate::typed::routers::RouterCalibrationCommit),
    }

/// A fork family member's resolution of `erase` (`spec/erasure.allium` `MemberResolvesFamilyEraseInOrder`): an erase of
/// the versions of the member's own history that carry one of the erase's units, which owes the member's own ledger
/// entry recording the resolution. The issuer owes one itself where its erase left its rows to later records. Its receipt
/// key names the member, the erase and the part, so a member resolves each erase once and never takes a receipt that it
/// inherited from the database it was forked from for its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FamilyResolution {
    /// The database that resolves the erase.
    pub member: [u8; 16],
    pub erase: rtdb_fold_core::erasure::FamilyErase,
    /// How many earlier records of this database hold a part of the erase. An issuer's first record is one of them.
    pub part: u64,
    /// About how many bytes of versions this part may name before it leaves the rest to the next one. Each attempt may
    /// choose its own, so the receipt key and the canonical request leave it out.
    pub budget: u64,
}

impl FamilyResolution {
    /// The least [`Self::budget`] that a smaller part is tried with. A part of no more reads its rows one by one.
    pub const LEAST_BUDGET: u64 = 64 << 10;

    pub fn new(member: [u8; 16], erase: rtdb_fold_core::erasure::FamilyErase, part: u64) -> Self {
        Self { member, erase, part, budget: rtdb_typed::erase::parts::ERASE_PART_BYTES }
    }

    /// Its receipt key, `family-erase\0`, the member, the issuer, the position and a part past the first, under the
    /// resolution namespace, and the digest of its canonical request.
    pub fn retry(&self) -> (TxKey, [u8; 32]) {
        let part = request_step::resolution_part(self.part);
        let mut payload = Vec::with_capacity(53 + request_step::resolution_suffix(part));
        payload.extend_from_slice(request_step::key_prefix(true).as_bytes());
        payload.extend_from_slice(&self.member);
        payload.extend_from_slice(&self.erase.issuer);
        payload.extend_from_slice(&self.erase.position.to_be_bytes());
        if let Some(number) = part {
            payload = request_step::append(payload, &number.to_be_bytes());
        }
        #[allow(clippy::expect_used, reason = "The payload is 53 or 61 bytes and starts with text. A perpetual key takes 16 to 63 bytes that are not all zero.")]
        let key = rtdb_value::retry_identity::RetryIdentity::perpetual(payload)
            .expect("family-erase key has at most 61 non-zero bytes");
        let mut digest = Sha256::new();
        digest.update(request_step::fingerprint_domain(true).as_bytes());
        digest.update(self.admission());
        (TxKey { namespace: Some(resolution_namespace()), key }, digest.finalize().into())
    }

    /// Its canonical `rtdb.tx.ResolutionAdmission` message.
    pub(crate) fn admission(&self) -> Vec<u8> {
        crate::family::proto::ResolutionAdmission {
            issuer: Some(self.erase.issuer.to_vec()),
            position: Some(self.erase.position),
            units: self.erase.units.iter().map(|unit| unit.to_vec()).collect(),
            part: request_step::resolution_part(self.part),
            member: Some(self.member.to_vec()),
        }.encode_to_vec()
    }
}

/// One record of a preparation of held copies (`spec/erasure.allium` `HeldCopiesGoAhead`). An erase whose copies one record
/// does not carry writes them in such records before the one that closes its units. Where that one never comes, the next
/// writer takes them away in such records.
#[derive(Clone, Debug)]
pub struct HeldCopies {
    /// The database whose log the record is in. A fork keeps the receipts of its parent, and never takes one for its own.
    pub member: [u8; 16],
    /// The digest of the unit that every copy of the preparation carries.
    pub unit: [u8; 32],
    pub part: u64,
    pub work: HeldCopiesWork,
}

#[derive(Clone, Debug)]
pub enum HeldCopiesWork {
    /// Writes `copies`, each of which carries the preparation's unit. `custody_edep` is the dependency of their erase.
    Write { copies: Vec<rtdb_typed::model::Row>, custody_edep: Option<u64> },
    /// Removes copies of about `budget` bytes of a record.
    Remove { budget: u64 },
}

impl HeldCopies {
    pub fn removes(&self) -> bool { matches!(self.work, HeldCopiesWork::Remove { .. }) }

    /// Its receipt key under a namespace of its own, and the digest of its canonical request.
    pub fn retry(&self) -> (TxKey, [u8; 32]) { retry_held_copies(self.member, self.unit, self.part, self.removes()) }
}

pub(crate) fn retry_held_copies(member: [u8; 16], unit: [u8; 32], part: u64, removes: bool) -> (TxKey, [u8; 32]) {
    let fingerprint: [u8; 32] = Sha256::new_with_prefix(request_step::fingerprint_domain(false).as_bytes())
        .chain_update(held_copies_admission(member, unit, part, removes)).finalize().into();
    #[allow(clippy::expect_used, reason = "The payload is 44 bytes and starts with text. A perpetual key takes 16 to 63 bytes that are not all zero.")]
    let key = rtdb_value::retry_identity::RetryIdentity::perpetual(request_step::append(
        request_step::key_prefix(false).as_bytes().to_vec(), &fingerprint,
    ))
        .expect("held-copies key has 44 bytes that start with text");
    (TxKey { namespace: Some(held_copies_namespace()), key }, fingerprint)
}

/// The canonical `rtdb.tx.HeldCopiesAdmission` message of one record. The rows are in its effects, which its step counts.
pub(crate) fn held_copies_admission(member: [u8; 16], unit: [u8; 32], part: u64, removes: bool) -> Vec<u8> {
    let (part, removes) = request_step::held_fields(part, removes);
    crate::family::proto::HeldCopiesAdmission {
        member: Some(member.to_vec()), unit: Some(unit.to_vec()), part, removes,
    }.encode_to_vec()
}

/// The receipt namespace of every record of held copies, which no client's namespace digests to.
pub(crate) fn held_copies_namespace() -> [u8; 32] {
    Sha256::digest(request_step::receipt_domain(false).as_bytes()).into()
}

/// The receipt namespace of every family erase resolution, which no client's namespace digests to.
pub(crate) fn resolution_namespace() -> [u8; 32] {
    Sha256::digest(request_step::receipt_domain(true).as_bytes()).into()
}

impl Request {
    pub fn kind(&self) -> RequestKind {
        match self {
            Self::Write(_) => RequestKind::Write,
            Self::Publication(_) => RequestKind::Publication,
            Self::Resolve(_) | Self::HeldCopies(_) => RequestKind::Erasure,
            Self::Router(router) if request_step::router_erases(
                matches!(router.change, crate::typed::routers::RouterChange::Taint { .. }),
                matches!(router.change, crate::typed::routers::RouterChange::Retire { .. }),
            ) => RequestKind::Erasure,
            Self::Router(_) | Self::RouterCalibration(_) => RequestKind::Write,
        }
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        match self {
            Self::Write(write) => write.tables(),
            Self::Publication(_) | Self::Resolve(_) => BTreeSet::new(),
            Self::HeldCopies(_) => crate::record_effect::held_tables(),
            Self::Router(_) | Self::RouterCalibration(_) => BTreeSet::from([
                crate::typed::routers::router_generations_table(), crate::typed::routers::router_models_table(),
            ]),
        }
    }

    pub fn admission_bytes(&self) -> Result<u64> {
        match self {
            Self::Write(write) => write.admission_bytes(),
            Self::Publication(_) | Self::Resolve(_) | Self::HeldCopies(_) => Ok(0),
            Self::Router(request) => Ok(request.admission_bytes()),
            Self::RouterCalibration(request) => Ok(request.admission_bytes()),
        }
    }
}
