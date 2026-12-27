//! What the handles of `rtdb_client_api` rest on: the checks of a reply under an authority that the caller holds itself.
//!
//! A caller names the roots of its trust once, as [`CellTrustAnchors`], and hears conclusions. The certificates, segments, frames
//! and keys that lead there stay in this crate.
//!
//! Two things have authority in a cell. The CAs certify its writers and keepers, and so the records of the log. Statements about
//! the cell's own work, such as a purge or an end, are sealed by the signer of a pool. No CA certifies that signer: its key is told
//! over an authenticated connection to the cell, and is a [`PoolKey`]. The takeover of a lost cell is signed by Control, whose key the
//! installation names too.
mod verifier;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_w40_step;

use std::sync::Arc;
use prost::Message;
use rtdb_history::proof;

use rtdb_adapter_api::{
    data::v1::{self as proto, submit_reply::Outcome},
    evidence::{certificate::PageRecord, cut::CutStanding, reply::{Commitment, ReplyVerifier}, request::DecisionRequest},
};
use rtdb_client_api::{CommitReceipt, CutRecord, VerifiedCut};
use rtdb_crypto::{PublicKey, cbor::{Reader, Writer}};
use rtdb_domain::names::{CellName, PoolName};
use rtdb_identity::cell_authority::CellAuthority;
use rtdb_outbound::{ClientIdentity, TransportSecurity, TrustAnchors};
use rtdb_trust::{capability::PoolSignerSlot, receipt_namespace::OwnerId};
use rtdb_value::{
    coord::{Cut, DatabaseId, TimedCut},
    error::Anomaly,
    timestamp::Timestamp,
};

use crate::answers::invalid;
use evidence_w40_step::KeyStep;
pub use verifier::EvidenceVerifier;

/// Whom a caller believes about one cell. It comes from the installation, and never from a reply.
///
/// The name of the cell is part of it, because one CA can certify the writers of several cells.
#[derive(Clone)]
pub struct CellTrustAnchors {
    cell: CellName,
    writers: Arc<CellAuthority>,
    connection_cas: TrustAnchors,
    pool_keys: Vec<PoolKey>,
    control_keys: Vec<PublicKey>,
}

impl CellTrustAnchors {
    /// `connection_ca_pem` holds the CAs of the cell today. `evidence_cas_pem` holds every CA that certified evidence which the
    /// cell or the caller still keeps, those of today included.
    pub fn from_pem(cell: CellName, connection_ca_pem: &[u8], evidence_cas_pem: &[u8]) -> Result<Self, Anomaly> {
        let writers = Arc::new(CellAuthority::from_pem(connection_ca_pem, evidence_cas_pem)?);
        Ok(Self { cell, writers, connection_cas: TrustAnchors::from_pem(connection_ca_pem)?, pool_keys: Vec::new(), control_keys: Vec::new() })
    }

    /// Also believes this key about its pool. Add each key under which evidence was kept: a pool changes its key, and the cell
    /// tells only the present one.
    pub fn with_pool_key(mut self, key: PoolKey) -> Result<Self, Anomaly> {
        match evidence_w40_step::joins(key.cell == self.cell, self.pool_keys.contains(&key)) {
            KeyStep::Foreign => return Err(invalid("The key is one of another cell")),
            KeyStep::Held => {}
            KeyStep::New => self.pool_keys.push(key),
        }
        Ok(self)
    }

    /// Also believes this key about the takeover of lost cells, which the Control of this cell signs. `spki` is the public key in
    /// DER, from the trust history of the cell and never from a certificate. Add each key that Control had.
    pub fn with_control_key(mut self, spki: &[u8]) -> Result<Self, Anomaly> {
        let key = PublicKey::from_spki(spki)?;
        if !self.control_keys.contains(&key) { self.control_keys.push(key); }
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

impl std::fmt::Debug for CellTrustAnchors {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CellTrustAnchors").field("cell", &self.cell).field("pool_keys", &self.pool_keys).field("control_keys", &self.control_keys).finish_non_exhaustive()
    }
}

/// The key under which a pool sealed its statements at one time.
///
/// Obtain this key through authenticated operator provisioning and keep it apart from the evidence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolKey {
    cell: CellName,
    pool: PoolName,
    signer: PoolSignerSlot,
}

impl PoolKey {
    const FIELDS: u64 = 4;

    /// The operator verified Control's identity and asked for this pool's roots over that connection.
    pub(crate) fn from_operator(cell: CellName, pool: PoolName, roots: &rtdb_adapter_api::operator::v1::GrantRootSet) -> Result<Self, Anomaly> {
        Ok(Self::told(cell, pool, rtdb_adapter_api::evidence::pool_signer::of_roots(roots)?))
    }

    pub(crate) fn told(cell: CellName, pool: PoolName, signer: PoolSignerSlot) -> Self { Self { cell, pool, signer } }

    pub fn pool(&self) -> &PoolName { &self.pool }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.array(Self::FIELDS).str(self.cell.as_str()).str(self.pool.as_str()).u64(self.signer.version()).bytes(self.signer.key().spki());
        out.finish()
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Anomaly> {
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
    pub anchors: CellTrustAnchors,
    /// Under whose name the submissions of the handle are decided. A decision of anyone else does not verify.
    pub owner: OwnerId,
}

impl HandleEvidence {
    /// The receipt address of the configured account, independent of its password.
    pub fn account(anchors: CellTrustAnchors, name: &str, incarnation: &[u8; 16]) -> Self {
        let namespace = rtdb_trust::principal::receipt_owner::configured_account(name, incarnation);
        Self { anchors, owner: OwnerId::from_digest(namespace.into_bytes()) }
    }

    /// The stable commissioned member owns receipts across rotations of a signing leaf.
    pub fn member(anchors: CellTrustAnchors, member_digest: [u8; 32]) -> Self {
        let namespace = rtdb_trust::principal::receipt_owner::capability_member(anchors.cell(), member_digest);
        Self { anchors, owner: OwnerId::from_digest(namespace.into_bytes()) }
    }

    /// Verifies the record at the cut of a page. `cut` is that cut, decoded.
    pub(crate) fn page(&self, id: DatabaseId, cut: TimedCut, page: &proto::ReadPage) -> Result<VerifiedCut, Anomaly> {
        let verifier = self.anchors.replies(id);
        let record = record_of(verifier.page_record(page).map_err(unproven)?);
        // A follower has no signature for a cut that the caller named, and leaves it out. One that is there has to hold.
        let signed = page.signed_cut.as_ref().map(|_| verifier.read_page(page)).transpose().map_err(unproven)?;
        let committed = signed.map(|signed| signed.standing == CutStanding::Committed);
        Ok(VerifiedCut::new(cut, record, evidence_w40_step::shows_committed(committed)))
    }

    /// Verifies the record of a decision. `None` for an answer that claims no record, and for one whose record is erased.
    pub(crate) fn decision(
        &self, id: DatabaseId, request: &DecisionRequest, reply: &proto::SubmitReply,
    ) -> Result<Option<CommitReceipt>, Anomaly> {
        Ok(self.commitment(id, request, reply)?.map(|commitment| receipt(id, &commitment, reply)))
    }

    fn commitment(
        &self, id: DatabaseId, request: &DecisionRequest, reply: &proto::SubmitReply,
    ) -> Result<Option<Commitment>, Anomaly> {
        let (verifier, owner) = (self.anchors.replies(id), self.owner.into_bytes());
        let verified = match &reply.outcome {
            Some(Outcome::Applied(applied)) => verifier.applied(applied, &owner, request),
            Some(Outcome::ErasedLate(late)) => verifier.erased_late(late, &owner, request),
            Some(Outcome::Refusal(refusal)) if refusal.recorded_cut.is_some() => {
                verifier.refused(reply, &owner, request).map(|(_, commitment)| commitment)
            }
            Some(Outcome::AnswerErased(_)) => return verifier.erased(reply).map(|_| None).map_err(unproven),
            Some(Outcome::Refusal(_) | Outcome::Validated(_) | Outcome::Decided(_)) | None => return Ok(None),
        };
        verified.map(Some).map_err(unproven)
    }
}

fn record_of(record: PageRecord) -> CutRecord {
    match record {
        PageRecord::Empty => CutRecord::Empty,
        PageRecord::Frame { digest, signs_time } => CutRecord::Frame { digest, signs_time },
        PageRecord::Birth { digest, .. } => CutRecord::Birth { digest },
    }
}

fn receipt(id: DatabaseId, commitment: &Commitment, reply: &proto::SubmitReply) -> CommitReceipt {
    let opening = commitment.opening();
    let cut = TimedCut { basis: Cut::new(id.0, opening.version), system_time: Timestamp(opening.time) };
    let proof = rtdb_client_api::CommitProof::from_bytes(proof::wrap(proof::DECISION_V1, reply.encode_to_vec()));
    CommitReceipt::new(cut, opening.header_digest, commitment.evidence(), proof)
}

/// A reply that does not prove what it says. It settles nothing.
fn unproven(anomaly: Anomaly) -> Anomaly { anomaly.with_prior_use_unknown() }

#[cfg(test)]
mod tests {
    use rtdb_trust::capability::PoolSigner;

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
        let bytes = kept.to_bytes();
        assert_eq!(PoolKey::from_bytes(&bytes).unwrap(), kept);
        assert!(PoolKey::from_bytes(&bytes[..bytes.len() - 1]).is_err());
        assert!(PoolKey::from_bytes(&[&bytes[..], &[0]].concat()).is_err());
        assert!(PoolKey::from_bytes(&key("cell", 0).to_bytes()).is_err(), "no activation has the version zero");
    }

    #[test]
    fn anchors_need_a_certificate() {
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        assert!(CellTrustAnchors::from_pem(cell, b"", b"").is_err());
    }
}
