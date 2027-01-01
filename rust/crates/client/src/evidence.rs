//! What the handles of `rtdb_client_api` rest on: the checks of a reply under an authority that the caller holds itself.
//!
//! A caller names the roots of its trust once, as [`TrustBundle`], and hears conclusions. The certificates, segments, frames
//! and keys that lead there stay in this crate.
//!
//! The installation supplies one encoded bundle per cell, independently of any reply.
mod verifier;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
mod evidence_w40_step;

use std::sync::Arc;
use bytes::Bytes;
use prost::Message;
use rtdb_history::proof;

use rtdb_adapter_api::{
    v1::tables as proto,
    evidence::{reply::{Commitment, ReplyVerifier}, request::DecisionRequest},
    typed,
};
use rtdb_adapter_api::v1::receipt::Outcome;
use rtdb_client_api::{CommitReceipt, VerifiedCut};
use rtdb_crypto::{PublicKey, cbor::{Reader, Writer}};
use rtdb_domain::names::{CellName, PoolName};
use rtdb_identity::cell_authority::{CellAuthority, EvidenceVerifier as WriterVerifier};
use rtdb_outbound::{ClientIdentity, TransportSecurity, TrustAnchors};
use rtdb_crypto::evidence::PoolSignerSlot;
use rtdb_trust::{actor::OwnerId};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut};
use rtdb_value::{error::{Anomaly, FaultKind, IncorrectKind, Kind}, timestamp::Timestamp};

use evidence_w40_step::{Claim, KeyStep};
pub use verifier::EvidenceVerifier;

/// One replacement under a stable declaration of regional loss.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailoverRegion {
    /// Use the same identifier for every order about the lost cell.
    pub loss: [u8; 16],
    pub lost_cell: CellName,
    pub lost: DatabaseId,
    /// A fresh identity in the surviving cell.
    pub replacement: DatabaseId,
}

/// A reply that breaks the contract. It settles nothing, whatever it says.
pub(crate) fn malformed() -> Anomaly {
    Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), "The reply of the server cannot be read").with_prior_use_unknown()
}

pub(crate) fn from_database(id: DatabaseId, told: &Bytes) -> Result<(), Anomaly> {
    if told.as_ref() == id.0.as_slice() { Ok(()) } else { Err(malformed()) }
}

pub(crate) fn cut(id: DatabaseId, cut: &proto::Cut) -> Result<TimedCut, Anomaly> {
    from_database(id, &cut.database_id)?;
    typed::table_versions::cut_from_wire(cut).map_err(|_| malformed())
}

pub(crate) fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

fn unread_bundle() -> Anomaly { invalid("Invalid cell trust bundle") }

/// Whom a caller believes about one cell. It comes from the installation, and never from a reply.
///
/// The name of the cell is part of it, because one CA can certify the writers of several cells.
#[derive(Clone)]
pub struct TrustBundle {
    cell: CellName,
    writers: Arc<dyn WriterVerifier>,
    connection_cas: TrustAnchors,
    pool_keys: Vec<PoolKey>,
    control_keys: Vec<PublicKey>,
}

impl TrustBundle {
    /// Load the installation's bundle for the expected cell. Historical signers never become TLS roots.
    pub fn from_bytes(cell: CellName, bytes: &[u8]) -> Result<Self, Anomaly> {
        let mut input = Reader::new(bytes);
        if !evidence_w40_step::bundle_head(input.array(), input.str().map(str::as_bytes), cell.as_str().as_bytes()) {
            return Err(unread_bundle());
        }
        let current = input.bytes().ok_or_else(unread_bundle)?;
        let history = input.bytes().ok_or_else(unread_bundle)?;
        let bundle = Self::authorities(cell, current, history)?.with_pool_keys(&mut input)?.with_control_keys(&mut input)?;
        if !input.finished() { return Err(unread_bundle()); }
        Ok(bundle)
    }

    fn with_pool_keys(mut self, input: &mut Reader<'_>) -> Result<Self, Anomaly> {
        for _ in 0..input.array().ok_or_else(unread_bundle)? {
            self = self.with_pool_key(PoolKey::from_bytes(input.bytes().ok_or_else(unread_bundle)?)?)?;
        }
        Ok(self)
    }

    fn with_control_keys(mut self, input: &mut Reader<'_>) -> Result<Self, Anomaly> {
        for _ in 0..input.array().ok_or_else(unread_bundle)? {
            let key = PublicKey::from_spki(input.bytes().ok_or_else(unread_bundle)?)?;
            if let Some(key) = evidence_w40_step::new_control(self.control_keys.contains(&key), key) {
                self.control_keys.push(key);
            }
        }
        Ok(self)
    }

    fn authorities(cell: CellName, current: &[u8], history: &[u8]) -> Result<Self, Anomaly> {
        let writers = Arc::new(CellAuthority::from_pem(current, history)?);
        Ok(Self { cell, writers, connection_cas: TrustAnchors::from_pem(current)?, pool_keys: Vec::new(), control_keys: Vec::new() })
    }

    #[cfg(feature = "test-support")]
    pub fn simulated(cell: CellName, pem: &[u8], writers: Arc<dyn WriterVerifier>) -> Result<Self, Anomaly> {
        Ok(Self { writers, ..Self::authorities(cell, pem, pem)? })
    }

    /// Also believes this key about its pool. Add each key under which evidence was kept: a pool changes its key, and the cell
    /// tells only the present one.
    fn with_pool_key(mut self, key: PoolKey) -> Result<Self, Anomaly> {
        match evidence_w40_step::joins(key.cell == self.cell, self.pool_keys.contains(&key)) {
            KeyStep::Foreign => return Err(invalid("The key is one of another cell")),
            KeyStep::Held => {}
            KeyStep::New => self.pool_keys.push(key),
        }
        Ok(self)
    }

    pub(crate) fn names_control(&self) -> bool { evidence_w40_step::names_key(self.control_keys.len()) }

    pub fn cell(&self) -> &CellName { &self.cell }

    /// The TLS of a connection to the cell for [`crate::Origin::tls`]: the CAs of the cell have to certify the server, and
    /// `caller` is the certificate that the caller proves itself with.
    pub fn tls(&self, caller: Option<ClientIdentity>) -> TransportSecurity {
        TransportSecurity::VerifiedTls { anchors: self.connection_cas.clone(), server_name: None, client_identity: caller }
    }

    pub(crate) fn replies(&self, id: DatabaseId) -> ReplyVerifier<'_> { ReplyVerifier::new(self.cell.as_str(), id.0, &*self.writers) }
}

impl std::fmt::Debug for TrustBundle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("TrustBundle").field("cell", &self.cell).finish_non_exhaustive()
    }
}

/// The key under which a pool sealed its statements at one time.
///
/// Obtain this key through authenticated operator provisioning and keep it apart from the evidence.
#[derive(Clone, Eq, PartialEq)]
pub(super) struct PoolKey {
    cell: CellName,
    pool: PoolName,
    signer: PoolSignerSlot,
}

impl std::fmt::Debug for PoolKey {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("PoolKey").field("cell", &self.cell).finish_non_exhaustive()
    }
}

impl PoolKey {
    const FIELDS: u64 = 4;

    #[cfg(test)]
    fn told(cell: CellName, pool: PoolName, signer: PoolSignerSlot) -> Self { Self { cell, pool, signer } }

    #[cfg(test)]
    fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.array(Self::FIELDS).str(self.cell.as_str()).str(self.pool.as_str()).u64(self.signer.version()).bytes(self.signer.key().spki());
        out.finish()
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self, Anomaly> {
        let unread = || invalid("The bytes are not a pool key");
        let mut input = Reader::new(bytes);
        if !evidence_w40_step::has_fields(input.array(), Self::FIELDS) { return Err(unread()); }
        let cell = CellName::try_from(input.str().ok_or_else(unread)?.to_owned()).map_err(|_| unread())?;
        let pool = PoolName::try_from(input.str().ok_or_else(unread)?.to_owned()).map_err(|_| unread())?;
        let version = input.u64().ok_or_else(unread)?;
        let key = PublicKey::from_spki(input.bytes().ok_or_else(unread)?)?;
        if !input.finished() { return Err(unread()); }
        Ok(Self { cell, pool, signer: PoolSignerSlot::new(version, key)? })
    }
}

/// By what a handle judges the evidence that it is given.
#[derive(Clone, Debug)]
pub struct HandleEvidence {
    pub anchors: TrustBundle,
    /// Under whose name the submissions of the handle are decided. A decision of anyone else does not verify.
    pub owner: OwnerId,
}

impl HandleEvidence {
    /// The receipt address of the configured account, independent of its password.
    pub fn account(anchors: TrustBundle, name: &str, incarnation: &[u8; 16]) -> Self {
        Self { anchors, owner: OwnerId::account(name, incarnation) }
    }

    /// The stable commissioned member owns receipts across rotations of a signing leaf.
    pub fn member(anchors: TrustBundle, member_digest: [u8; 32]) -> Self {
        Self { owner: OwnerId::member(anchors.cell(), &member_digest), anchors }
    }

    /// Verifies the record at the cut of a page. `cut` is that cut, decoded.
    pub(crate) fn page(&self, id: DatabaseId, page: &proto::ReadPage) -> Result<VerifiedCut, Anomaly> {
        EvidenceVerifier::read_cut(&self.anchors, id, page)
    }

    /// Verifies the record of a decision. `None` for an answer that claims no record, and for one whose record is erased.
    pub(crate) fn decision(
        &self, id: DatabaseId, request: &DecisionRequest, reply: &rtdb_adapter_api::v1::Receipt,
    ) -> Result<Option<CommitReceipt>, Anomaly> {
        Ok(self.commitment(id, request, reply)?.map(|commitment| receipt(id, &commitment, reply)))
    }

    fn commitment(
        &self, id: DatabaseId, request: &DecisionRequest, reply: &rtdb_adapter_api::v1::Receipt,
    ) -> Result<Option<Commitment>, Anomaly> {
        match claim(reply.outcome.as_ref()) {
            Claim::Nothing => Ok(None),
            Claim::Erased => self.anchors.replies(id).erased(reply).map(|_| None).map_err(unproven),
            Claim::Foreign => Err(unproven(malformed())),
            Claim::Recorded => self.recorded(id, request, reply).map(Some).map_err(unproven),
        }
    }

    /// Verifies the record that an outcome claims. One that claims none has none to verify.
    fn recorded(
        &self, id: DatabaseId, request: &DecisionRequest, reply: &rtdb_adapter_api::v1::Receipt,
    ) -> Result<Commitment, Anomaly> {
        let (verifier, owner) = (self.anchors.replies(id), self.owner.into_bytes());
        match &reply.outcome {
            Some(Outcome::Applied(applied)) => verifier.applied(applied, &owner, request),
            Some(Outcome::ErasedLate(late)) => verifier.erased_late(late, &owner, request),
            Some(Outcome::Refusal(_)) => verifier.refused(reply, &owner, request).map(|(_, commitment)| commitment),
            Some(Outcome::AnswerErased(_) | Outcome::Then(_) | Outcome::Otherwise(_) | Outcome::HistoryPin(_) | Outcome::Validated(_))
            | None => Err(malformed()),
        }
    }
}

/// What the outcome of a submission claims to have on record.
fn claim(outcome: Option<&Outcome>) -> Claim {
    match outcome {
        Some(Outcome::Applied(_) | Outcome::ErasedLate(_)) => Claim::Recorded,
        Some(Outcome::Refusal(refusal)) => evidence_w40_step::refusal_claim(refusal.recorded_cut.is_some()),
        Some(Outcome::AnswerErased(_)) => Claim::Erased,
        Some(Outcome::Then(_) | Outcome::Otherwise(_) | Outcome::HistoryPin(_)) => Claim::Foreign,
        Some(Outcome::Validated(_)) | None => Claim::Nothing,
    }
}

fn receipt(id: DatabaseId, commitment: &Commitment, reply: &rtdb_adapter_api::v1::Receipt) -> CommitReceipt {
    let opening = commitment.opening();
    let cut = TimedCut { basis: Cut::new(id.0, opening.version), system_time: Timestamp(opening.time) };
    let proof = rtdb_client_api::CommitProof::from_bytes(proof::wrap(proof::DECISION_V1, reply.encode_to_vec()));
    CommitReceipt::new(cut.into(), opening.header_digest, commitment.evidence(), proof)
}

/// A reply that does not prove what it says. It settles nothing.
fn unproven(anomaly: Anomaly) -> Anomaly { anomaly.with_prior_use_unknown() }

#[cfg(test)]
mod tests {
    use rtdb_crypto::evidence::PoolSigner;

    use super::*;

    fn key(cell: &str, version: u64) -> PoolKey {
        PoolKey::told(
            CellName::try_from(cell.to_owned()).unwrap(), PoolName::try_from("pool".to_owned()).unwrap(),
            PoolSigner::new(version, &[7; 32]).slot(),
        )
    }

    #[test]
    fn a_pool_key_comes_back_from_its_bytes_and_from_no_others() {
        let kept = key("cell", 3);
        assert!(!format!("{kept:?}").contains(kept.pool.as_str()));
        let bytes = kept.to_bytes();
        assert_eq!(PoolKey::from_bytes(&bytes).unwrap(), kept);
        assert!(PoolKey::from_bytes(&bytes[..bytes.len() - 1]).is_err());
        assert!(PoolKey::from_bytes(&[&bytes[..], &[0]].concat()).is_err());
        assert!(PoolKey::from_bytes(&key("cell", 0).to_bytes()).is_err(), "no activation has the version zero");
    }

    #[test]
    fn anchors_need_a_certificate() {
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        assert!(TrustBundle::from_bytes(cell, b"").is_err());
    }
}
