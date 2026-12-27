//! The pool signer's statement over one answer that is not rows.
//!
//! A page of the pool feed is stated in the same form.
//!
//! One form serves every such answer: a COSE_Sign1 envelope by the pool signer of the database's pool, under one domain,
//! naming the signer's activation and three digests: the kind of answer with its cell and pool, what was asked, and the
//! whole answer with the evidence of its cut. The kind separates answers, so a statement about one never opens another.
//!
//! It binds the serving node to its words. That those words are the database's true state is not shown by it.
//! The statement does not expire: it is evidence for as long as the activation's key is known.

use bytes::Bytes;
use rtdb_crypto::cbor::Reader;
use prost::Message;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_frame_evidence::certificate::Invalid;
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::Result;
use sha2::{Digest as _, Sha256};

use super::cut::judge::{AnswerClaim, answers};
use crate::{admin::observation::v1 as cell, v1::tables as proto};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_step;

use answer_step::Kind;

/// The cell and pool an answer comes from.
#[derive(Clone, Copy, Debug)]
pub struct Origin<'a> {
    pub cell: &'a str,
    pub pool: &'a str,
}

impl Signable for AnswerClaim {
    const DOMAIN: SigningDomain = SigningDomain::Answer;
    const MAX_PAYLOAD_BYTES: usize = 256;

    fn encode_cbor(&self) -> Vec<u8> {
        super::cbor(|b| b.array(answer_step::claim_items()).u64(self.activation).bytes(&self.scope).bytes(&self.subject).bytes(&self.content))
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if !answer_step::is_claim(decoder.array()?) { return None; }
        let activation = decoder.u64()?;
        let mut digest = || -> Option<[u8; 32]> { rtdb_value::record_field::fixed(decoder.bytes()?) };
        let (scope, subject, content) = (digest()?, digest()?, digest()?);
        decoder.finished().then_some(Self { activation, scope, subject, content })
    }
}

/// The digest of `parts`, each length-prefixed.
pub(super) fn digest<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> [u8; 32] {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(answer_step::part_word(part.len()).to_be_bytes());
        hash.update(part);
    }
    hash.finalize().into()
}

/// One answer as its statement binds it.
struct Stated {
    kind: Kind,
    subject: [u8; 32],
    content: [u8; 32],
}

impl Stated {
    fn claim(&self, origin: Origin<'_>, activation: u64) -> AnswerClaim {
        let scope = digest([answer_step::domain(self.kind).as_bytes(), origin.cell.as_bytes(), origin.pool.as_bytes()]);
        AnswerClaim { activation, scope, subject: self.subject, content: self.content }
    }

    fn sign(&self, origin: Origin<'_>, signer: &PoolSigner) -> Result<Bytes> {
        Ok(Bytes::from(Signed::sign(&self.claim(origin, signer.version()), signer)?.into_bytes()))
    }

    fn verify(&self, seal: &[u8], origin: Origin<'_>, slot: &PoolSignerSlot) -> Result<()> {
        let signed = Signed::<AnswerClaim>::from_bytes(seal)?.verify(slot.key())?;
        if answers(&signed, &self.claim(origin, slot.version())) { Ok(()) } else { Err(Invalid::Ack.anomaly()) }
    }
}

fn erasure(database: &[u8], issuer: &[u8], certificate: &proto::ErasureCertificate) -> Stated {
    let unsigned = proto::ErasureCertificate { proof: Bytes::new(), ..certificate.clone() };
    Stated {
        kind: Kind::Erasure,
        subject: digest([database, issuer]),
        content: Sha256::digest(unsigned.encode_to_vec()).into(),
    }
}

/// The digest of the intervals a feed reader registered or a page covers.
pub(super) fn selection(intervals: &[proto::FeedKeyInterval]) -> [u8; 32] {
    let encoded = intervals.iter().map(Message::encode_to_vec).collect::<Vec<_>>();
    digest(encoded.iter().map(Vec::as_slice))
}

fn pool_watch(page: &crate::peer::directory::v1::PoolWatchPage, registered: &[proto::FeedKeyInterval]) -> Stated {
    let answer = crate::peer::directory::v1::PoolWatchPage { seal: Bytes::new(), ..page.clone() };
    Stated {
        kind: Kind::PoolWatch,
        subject: digest([selection(registered).as_slice()]),
        content: digest([answer.encode_to_vec().as_slice()]),
    }
}

/// Signs `page` as the changes of the `registered` intervals after its start and through its position.
pub fn seal_pool_page(
    page: &mut crate::peer::directory::v1::PoolWatchPage, registered: &[proto::FeedKeyInterval], origin: Origin<'_>, signer: &PoolSigner,
) -> Result<()> {
    page.seal = pool_watch(page, registered).sign(origin, signer)?;
    Ok(())
}

pub(super) fn verify_pool_page(
    page: &crate::peer::directory::v1::PoolWatchPage, registered: &crate::peer::directory::v1::PoolWatchRequest, origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<()> {
    pool_watch(page, &registered.intervals).verify(&page.seal, origin, slot)
}

pub fn seal_erasure(
    certificate: &mut proto::ErasureCertificate, database: &[u8; 16], issuer: &[u8; 16], origin: Origin<'_>, signer: &PoolSigner,
) -> Result<()> {
    certificate.proof = erasure(database, issuer, certificate).sign(origin, signer)?;
    Ok(())
}

pub(super) fn verify_erasure(
    certificate: &proto::ErasureCertificate, database: &[u8; 16], issuer: &[u8; 16], origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<()> {
    erasure(database, issuer, certificate).verify(&certificate.proof, origin, slot)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGIN: Origin<'static> = Origin { cell: "cell", pool: "pool" };

    #[test]
    fn answer_scopes_use_the_wire_domain_of_each_kind() {
        for (kind, label) in [(Kind::Erasure, "erasure-certificate/v1"), (Kind::PoolWatch, "pool-watch")] {
            let stated = Stated { kind, subject: [0; 32], content: [0; 32] };
            assert_eq!(stated.claim(ORIGIN, 1).scope, digest([label.as_bytes(), ORIGIN.cell.as_bytes(), ORIGIN.pool.as_bytes()]));
        }
    }

    #[test]
    fn erasure_binds_scope_issuer_id_time_and_status() {
        use proto::erasure_certificate::Status;
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut certificate = proto::ErasureCertificate {
            erasure_id: Bytes::from_static(&[1; 16]), erased_at_micros: Some(0),
            status: Some(Status::Pending as i32), proof: Bytes::new(),
        };
        seal_erasure(&mut certificate, &[6; 16], &[5; 16], ORIGIN, &signer).unwrap();
        let verify = |value: &proto::ErasureCertificate, database: &[u8; 16], issuer: &[u8; 16]| verify_erasure(value, database, issuer, ORIGIN, &signer.slot());
        verify(&certificate, &[6; 16], &[5; 16]).unwrap();
        assert!(verify(&certificate, &[7; 16], &[5; 16]).is_err());
        assert!(verify(&certificate, &[6; 16], &[7; 16]).is_err());
        for changed in [
            proto::ErasureCertificate { status: Some(Status::Destroyed as i32), ..certificate.clone() },
            proto::ErasureCertificate { erased_at_micros: Some(1), ..certificate.clone() },
            proto::ErasureCertificate { erasure_id: Bytes::from_static(&[2; 16]), ..certificate.clone() },
        ] {
            assert!(verify(&changed, &[6; 16], &[5; 16]).is_err());
        }
    }

}
