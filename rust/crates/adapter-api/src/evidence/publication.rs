//! The commitment and pool signature shared by the pages of a Publish reply.

use bytes::Bytes;
use minicbor::{Decoder, Encoder};
use prost::Message as _;
use rtdb_crypto::signed::{Signable, Signed};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use sha2::{Digest as _, Sha256};

use super::certificate::CutVerifier;
use crate::data::v1 as proto;

pub const PAGE_BYTES: usize = 256 << 10;

/// Digest of the protobuf message after decoding and canonical re-encoding.
pub fn request_digest(request: &proto::PublishRequest) -> [u8; 32] {
    Sha256::digest(request.encode_to_vec()).into()
}

/// Checks that a verified commitment answers this exact request, including its terminal part and seal kind.
pub fn check_request(commitment: &proto::PublicationReplyCommitment, request: &proto::PublishRequest) -> Result<()> {
    if commitment.request_sha256.as_ref() != request_digest(request).as_slice() {
        return Err(invalid());
    }
    Ok(())
}

/// The pool signer that bound the encoded publication reply to the request and its retained cut.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationReplySeal {
    pub activation: u64,
    pub cell: String,
    pub pool: String,
    commitment: [u8; 32],
}

impl Signable for PublicationReplySeal {
    const DOMAIN: &'static str = "rtdb.data.v1/publication-reply/v1";
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = Encoder::new(Vec::new());
        buffer.array(4)
            .and_then(|b| b.u64(self.activation)?.str(&self.cell)?.str(&self.pool)?.bytes(&self.commitment))
            .expect("Vec write");
        buffer.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(4) { return None; }
        let activation = decoder.u64().ok()?;
        let cell = decoder.str().ok()?.to_owned();
        let pool = decoder.str().ok()?.to_owned();
        let commitment = decoder.bytes().ok()?.try_into().ok()?;
        (decoder.position() == bytes.len()).then_some(Self { activation, cell, pool, commitment })
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid publication reply commitment")
}

fn commitment_digest(commitment: &proto::PublicationReplyCommitment) -> Result<[u8; 32]> {
    if commitment.database_id.len() != 16 || commitment.receipt_key.len() != 32 || commitment.manifest.len() != 32
        || commitment.reply_sha256.len() != 32 || commitment.length == 0
        || (!commitment.request_sha256.is_empty() && commitment.request_sha256.len() != 32)
    {
        return Err(invalid());
    }
    let canonical = proto::PublicationReplyCommitment { seal: Bytes::new(), ..commitment.clone() };
    Ok(Sha256::digest(canonical.encode_to_vec()).into())
}

pub fn seal(commitment: &mut proto::PublicationReplyCommitment, cell: &str, pool: &str, signer: &PoolSigner) -> Result<()> {
    let statement = PublicationReplySeal {
        activation: signer.version(), cell: cell.to_owned(), pool: pool.to_owned(), commitment: commitment_digest(commitment)?,
    };
    commitment.seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
    Ok(())
}

pub fn verify(commitment: &proto::PublicationReplyCommitment, slot: &PoolSignerSlot) -> Result<PublicationReplySeal> {
    let statement = Signed::<PublicationReplySeal>::from_bytes(&commitment.seal)?.verify(slot.key())?;
    if statement.activation != slot.version() || statement.commitment != commitment_digest(commitment)? {
        return Err(invalid());
    }
    Ok(statement)
}

/// Opens the concatenated page payloads. A caller authenticating a remote reply also verifies its seal and exact request.
pub fn open(
    commitment: &proto::PublicationReplyCommitment, bytes: Bytes, verifier: Option<&'static dyn CutVerifier>,
) -> Result<proto::SubmitReply> {
    commitment_digest(commitment)?;
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    if commitment.length != bytes.len() as u64 || commitment.reply_sha256.as_ref() != digest.as_slice() {
        return Err(invalid());
    }
    let reply = proto::SubmitReply::decode(bytes).map_err(|_| invalid())?;
    if reply.database_id != commitment.database_id || reply.outcome.is_none() { return Err(invalid()); }
    if let Some(proto::submit_reply::Outcome::Refusal(refusal)) = &reply.outcome {
        refusal.admitted_edep(verifier)?;
    }
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_publication_reply_signature_binds_the_manifest_and_complete_reply() {
        let reply = proto::SubmitReply {
            database_id: Bytes::from_static(&[9; 16]),
            outcome: Some(proto::submit_reply::Outcome::Validated(proto::Validated::default())),
            ..Default::default()
        };
        let bytes = Bytes::from(reply.encode_to_vec());
        let request = proto::PublishRequest { manifest: Bytes::from_static(&[2; 32]), ..Default::default() };
        let mut commitment = proto::PublicationReplyCommitment {
            database_id: reply.database_id.clone(), receipt_key: Bytes::from_static(&[1; 32]), manifest: request.manifest.clone(),
            length: bytes.len() as u64, reply_sha256: Bytes::copy_from_slice(&Sha256::digest(&bytes)), seal: Bytes::new(),
            request_sha256: Bytes::copy_from_slice(&request_digest(&request)),
        };
        let signer = PoolSigner::new(1, &[7; 32]);
        seal(&mut commitment, "cell", "pool", &signer).unwrap();
        assert_eq!(verify(&commitment, &signer.slot()).unwrap().pool, "pool");
        check_request(&commitment, &request).unwrap();
        assert_eq!(open(&commitment, bytes.clone(), None).unwrap(), reply);
        assert!(open(&commitment, bytes.slice(1..), None).is_err());
        let changed = proto::PublishRequest { terminal: Some(proto::PublicationPart::default()), ..request };
        assert!(check_request(&commitment, &changed).is_err());
        let wrong_request = proto::PublicationReplyCommitment {
            request_sha256: Bytes::copy_from_slice(&request_digest(&changed)), ..commitment.clone()
        };
        assert!(verify(&wrong_request, &signer.slot()).is_err());
        commitment.manifest = Bytes::from_static(&[3; 32]);
        assert!(verify(&commitment, &signer.slot()).is_err());
    }
}
