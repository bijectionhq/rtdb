//! Who certifies the log writers and keepers of one cell, for a client that judges the evidence it is given.
//!
//! A writer binds a segment with the client certificate it dials keepers with, and a keeper signs the end of a segment
//! with its server certificate. [`CellAuthority`] decides both from the cell's CAs alone. It takes no name and no key from
//! the evidence, and it reads the names of a certificate with Logkeeper's own reader, so a client reads no subject itself.
//!
//! It is an [`EvidenceVerifier`], which is what `rtdb_frame_evidence::writer_evidence::WriterSegment::decode_history` and the
//! judges of `rtdb_adapter_api::evidence` ask. A server that knows when a CA was retired uses the bounded verifier of its
//! deployment instead.

use std::collections::BTreeMap;
use std::sync::Arc;

use logkeeper_contract::{Caller, ClusterId, IdentitySignature, KeeperId, SignKind, Zone};
use logkeeper_pki::{CaIdentityVerifier, TrustAnchors};
use parking_lot::Mutex;
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

pub use logkeeper_contract::{EvidenceVerifier, IdentityVerifier, NoneRetired};

use crate::{Trust, UrnSubjectCodec};
use rtdb_identity_records::subject::invalid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell_authority_step;
use cell_authority_step as step;

/// A writer opens one segment for each database and epoch. A process that reads more of them than this checks some of
/// their certificates again.
const MAX_CERTIFIED: usize = 4096;

/// The CAs that certify the writers and keepers of one cell.
///
/// `now` holds today's CAs. They alone judge an answer of this moment. `ever` holds every CA that certified evidence the
/// cell still retains, and judges that evidence at the time the evidence states.
///
/// That time is the word of the signer. This type knows no time at which a CA was retired and nobody reads a revocation,
/// so who holds the key of a former CA can still date evidence back.
pub struct CellAuthority {
    now: Anchors,
    ever: Anchors,
}

impl CellAuthority {
    /// Reads both lists from PEM. `ever` contains each certificate of `now`: without today's CA no new segment would be
    /// accepted, so a list that omits it is refused, and so is an empty one.
    pub fn from_pem(now: &[u8], ever: &[u8]) -> Result<Self> {
        let now = Trust::from_pem(now, Arc::new(UrnSubjectCodec::logkeeper()))?;
        let ever = Trust::from_pem(ever, Arc::new(UrnSubjectCodec::logkeeper()))?;
        if !now.anchors().iter().all(|ca| ever.anchors().contains(ca)) {
            return Err(invalid("The CAs of the cell's retained evidence omit a CA of the cell's present trust"));
        }
        Ok(Self { now: Anchors::new(&now), ever: Anchors::new(&ever) })
    }
}

/// One fixed set of trust anchors, and the writers it has already certified.
struct Anchors {
    verifier: CaIdentityVerifier,
    /// Who made each signature that passed, by the digest of all that the verdict follows from. The anchors never change
    /// and the time is that of the evidence, so a verdict holds for good.
    certified: Mutex<BTreeMap<[u8; 32], Caller>>,
}

impl Anchors {
    fn new(trust: &Trust) -> Self {
        Self { verifier: CaIdentityVerifier::new(TrustAnchors::from(&trust.root_store().roots[..])), certified: Mutex::default() }
    }

    fn caller(&self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Caller> {
        let logkeeper_contract::SignerCredential::CertChain(chain) = signature.credential() else { return None };
        let question = question(at_ms, kind, bytes, signature, chain);
        if let Some(caller) = self.certified.lock().get(&question) {
            return Some(caller.clone());
        }
        let caller = self.verifier.verify_caller(at_ms, kind, bytes, signature)?;
        let mut certified = self.certified.lock();
        if step::forgets(certified.len(), MAX_CERTIFIED) {
            certified.clear();
        }
        certified.insert(question, caller.clone());
        Some(caller)
    }
}

/// The digest of everything besides the anchors that decides who signed, each part under its length.
fn question(
    at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature, chain: &[Vec<u8>],
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(at_ms.to_be_bytes());
    digest.update(signature.scheme.to_be_bytes());
    let signed = logkeeper_contract::signed_bytes(kind, bytes);
    for part in [signed.as_slice(), signature.signature()].into_iter().chain(chain.iter().map(Vec::as_slice)) {
        digest.update(step::part_length(part.len()).to_be_bytes());
        digest.update(part);
    }
    digest.finalize().into()
}

impl IdentityVerifier for CellAuthority {
    fn verify_identity(
        &self, keeper: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Zone> {
        self.now.verifier.verify_identity(keeper, at_ms, kind, bytes, signature)
    }

    fn verify_keeper_node(
        &self, keeper: KeeperId, cluster: &ClusterId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> bool {
        self.now.verifier.verify_keeper_node(keeper, cluster, at_ms, kind, bytes, signature)
    }

    fn verify_caller(&self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Caller> {
        self.now.caller(at_ms, kind, bytes, signature)
    }

    /// Its anchors never change.
    fn snapshot(&self) -> Option<Arc<dyn IdentityVerifier>> { None }
}

impl EvidenceVerifier for CellAuthority {
    fn now(&self) -> &dyn IdentityVerifier { self }

    fn unchanging(&self) -> Option<Arc<dyn EvidenceVerifier>> { None }

    fn kept_identity(
        &self, keeper: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Zone> {
        self.ever.verifier.verify_identity(keeper, at_ms, kind, bytes, signature)
    }

    fn kept_keeper_node(
        &self, keeper: KeeperId, cluster: &ClusterId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> bool {
        self.ever.verifier.verify_keeper_node(keeper, cluster, at_ms, kind, bytes, signature)
    }

    fn kept_caller(&self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Caller> {
        self.ever.caller(at_ms, kind, bytes, signature)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use logkeeper_contract::{IdentitySigner, Role};
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, SanType};
    use rtdb_domain::names::{DomainName, NodeId};

    use super::*;
    use crate::{NodeKey, issuance::{CertificateAuthority, IssuableSubject}, local::LocalAuthority};
    use rtdb_identity_records::{NodeSubject, PoolAddress, errors::INVALID_CERTIFICATE};

    const NODE: uuid::Uuid = uuid::Uuid::from_u128(7);
    const KEEPER: KeeperId = KeeperId(7);

    fn ca() -> Arc<LocalAuthority> {
        LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::logkeeper()).unwrap()
    }

    fn pem(cas: &[&LocalAuthority]) -> Vec<u8> {
        cas.iter().map(|ca| rtdb_net::tls::pem::encode("CERTIFICATE", ca.root())).collect::<String>().into_bytes()
    }

    fn authority(now: &[&LocalAuthority], ever: &[&LocalAuthority]) -> Result<CellAuthority> {
        CellAuthority::from_pem(&pem(now), &pem(ever))
    }

    fn writer() -> IssuableSubject {
        let member = NodeSubject::member(NodeId::new(NODE).unwrap(), PoolAddress::new("cell", "pool").unwrap());
        IssuableSubject::task(member.with_domain(DomainName::try_from("bound".to_owned()).unwrap()).unwrap()).unwrap()
    }

    fn keeper_position() -> (Vec<u8>, IdentitySignature) {
        let root_key = KeyPair::generate().unwrap();
        let mut root = CertificateParams::default();
        root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = root.self_signed(&root_key).unwrap();
        let issuer = Issuer::new(root, root_key);
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();

        let key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::default();
        leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
        leaf.subject_alt_names = [
            format!("urn:logkeeper:node:{NODE}"),
            "urn:logkeeper:cluster:cell".to_owned(),
            "urn:logkeeper:role:keeper".to_owned(),
            "urn:logkeeper:zone:euw1-az1".to_owned(),
        ].into_iter().map(|name| SanType::URI(name.try_into().unwrap())).collect();
        let certificate = leaf.signed_by(&key, &issuer).unwrap();
        let key = rustls::pki_types::PrivateKeyDer::try_from(key.serialize_der()).unwrap();
        let keeper = logkeeper_net::NodeIdentity::new(vec![certificate.der().clone()], key, roots).unwrap();
        let position = keeper.sign(SignKind::Position, b"position").unwrap();
        (rtdb_net::tls::pem::encode("CERTIFICATE", ca.der()).into_bytes(), position)
    }

    async fn signed_by_writer(ca: &LocalAuthority, kind: SignKind, bytes: &[u8]) -> IdentitySignature {
        let key = NodeKey::generate(rtdb_effects::system::entropy().as_ref()).unwrap();
        let certificate = ca.issue(&key.csr().unwrap(), &writer(), SystemTime::now() + Duration::from_secs(3600)).await.unwrap();
        logkeeper_net::NodeIdentity::new(certificate.chain().to_vec(), key.private_key_der(), ca.trust().root_store()).unwrap()
            .sign(kind, bytes).unwrap()
    }

    fn now_ms() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
    }

    #[tokio::test]
    async fn a_writer_is_the_one_its_certificate_names_and_signs_only_its_own_bytes() {
        let (cell, other) = (ca(), ca());
        let judge = authority(&[&cell], &[&cell]).unwrap();
        let signature = signed_by_writer(&cell, SignKind::WriterBinding, b"binding").await;
        let at = now_ms();
        for _ in 0..2 {
            let caller = judge.kept_caller(at, SignKind::WriterBinding, b"binding", &signature).unwrap();
            assert_eq!(caller.node.0, NODE.as_u128());
            assert_eq!(caller.cluster.as_str(), "cell");
            assert!(matches!(caller.role, Role::Writer(_)));
            assert!(judge.kept_caller(at, SignKind::WriterBinding, b"another", &signature).is_none());
            assert!(judge.kept_caller(at, SignKind::Attestation, b"binding", &signature).is_none());
            assert!(judge.kept_caller(at + 7_200_000, SignKind::WriterBinding, b"binding", &signature).is_none());
        }
        let foreign = signed_by_writer(&other, SignKind::WriterBinding, b"binding").await;
        assert!(judge.kept_caller(now_ms(), SignKind::WriterBinding, b"binding", &foreign).is_none());
    }

    #[tokio::test]
    async fn a_former_ca_certifies_retained_evidence_and_no_answer_of_this_moment() {
        let (former, today) = (ca(), ca());
        let (keeper_root, position) = keeper_position();
        let retained = [pem(&[&former, &today]), keeper_root].concat();
        let judge = CellAuthority::from_pem(&pem(&[&today]), &retained).unwrap();
        let binding = signed_by_writer(&former, SignKind::WriterBinding, b"binding").await;
        let at = now_ms();
        assert!(judge.kept_caller(at, SignKind::WriterBinding, b"binding", &binding).is_some());
        assert!(judge.now().verify_caller(at, SignKind::WriterBinding, b"binding", &binding).is_none());
        assert!(judge.kept_identity(KEEPER, at, SignKind::Position, b"position", &position).is_some());
        assert!(judge.now().verify_identity(KEEPER, at, SignKind::Position, b"position", &position).is_none());
    }

    #[tokio::test]
    async fn a_keeper_is_known_by_its_own_name_cell_and_zone_and_a_writer_is_no_keeper() {
        let cell = ca();
        let (keeper_root, position) = keeper_position();
        let roots = [pem(&[&cell]), keeper_root].concat();
        let judge = CellAuthority::from_pem(&roots, &roots).unwrap();
        let binding = signed_by_writer(&cell, SignKind::Position, b"position").await;
        let at = now_ms();
        let zone = judge.now().verify_identity(KEEPER, at, SignKind::Position, b"position", &position).unwrap();
        assert_eq!(zone.to_string(), "euw1-az1");
        assert!(judge.now().verify_identity(KeeperId(8), at, SignKind::Position, b"position", &position).is_none());
        assert!(judge.now().verify_identity(KEEPER, at, SignKind::Position, b"position", &binding).is_none());
        for (name, own) in [("cell", true), ("another", false)] {
            let named = ClusterId::new(name).unwrap();
            assert_eq!(judge.now().verify_keeper_node(KEEPER, &named, at, SignKind::Position, b"position", &position), own);
        }
    }

    #[test]
    fn retained_evidence_needs_todays_ca_too_and_neither_list_is_empty() {
        let (former, today) = (ca(), ca());
        for (now, ever) in [
            (&[&*today][..], &[&*former][..]),
            (&[&*former, &*today], &[&*today]),
            (&[&*today], &[]),
            (&[], &[&*today]),
        ] {
            assert_eq!(authority(now, ever).err().unwrap().code, INVALID_CERTIFICATE);
        }
    }
}
