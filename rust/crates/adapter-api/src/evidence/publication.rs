//! Staging acknowledgements and the signed commitment shared by the pages of a Publish reply.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_step;

use super::seal_step;
use bytes::Bytes;
use rtdb_crypto::cbor::Reader;
use prost::Message as _;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use sha2::{Digest as _, Sha256};

use crate::data::v1 as proto;

pub const PAGE_BYTES: usize = 256 << 10;

/// The exact directory prefix a client has acknowledged. A Stage reply can
/// already cover a longer prefix on retry. Only a matching prefix may be released.
#[derive(Clone, Default)]
pub struct AcknowledgedParts(rtdb_domain::publication::Manifest);

impl AcknowledgedParts {
    pub fn append(&mut self, request: &proto::AdmitPublicationPartRequest, part: &[u8; 32]) -> Result<[u8; 32]> {
        use proto::publication_cell::Location;

        let missing = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Missing publication part address");
        let location = request.cell.as_ref().and_then(|cell| cell.location.as_ref());
        let endpoints = match publication_step::part_location(request.part_name.len(), location).ok_or_else(missing)? {
            Location::Home(_) => None,
            Location::Span(span) => {
                let (start, end) = publication_step::span_bounds(span.start, span.end).ok_or_else(missing)?;
                let range = rtdb_domain::cell::CellRange::new(start, end)?;
                publication_step::manifest_span(range.start, range.end)
            }
        };
        self.0.append(endpoints, &request.part_name, part);
        Ok(self.0.clone().finish())
    }
}

/// The server's stage receipt names exactly one digest, directory and lease.
pub fn stage_reply(part: &[u8; 32], manifest: &[u8; 32], until: i64) -> proto::AdmitPublicationPartReply {
    proto::AdmitPublicationPartReply {
        part_digest: Bytes::copy_from_slice(part), manifest: Bytes::copy_from_slice(manifest),
        lease_until_micros: Some(until),
    }
}

/// A Stage receipt checked against this attempt's lease.
pub struct StagedPart {
    part: [u8; 32],
    manifest: [u8; 32],
    until: i64,
}

impl StagedPart {
    pub fn from_reply(sent: Option<i64>, reply: &proto::AdmitPublicationPartReply) -> Result<Self> {
        let malformed = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid stage receipt or lease");
        if !publication_step::lease_echoed(sent, reply.lease_until_micros) { return Err(malformed()); }
        Ok(Self {
            part: reply.part_digest.as_ref().try_into().map_err(|_| malformed())?,
            manifest: reply.manifest.as_ref().try_into().map_err(|_| malformed())?,
            until: sent.ok_or_else(malformed)?,
        })
    }

    pub fn digest(&self) -> [u8; 32] { self.part }

    /// Retain the exact old part as the condition for a lease extension.
    /// The caller owns the deadline and must attach a fresh one before sending.
    pub fn renewal_template(&self, mut request: proto::AdmitPublicationPartRequest) -> Result<proto::AdmitPublicationPartRequest> {
        if request.lease_until_micros.take() != Some(self.until) { return Err(invalid()); }
        request.replaces = Some(proto::admit_publication_part_request::Replaces::ExpectedPart(Bytes::copy_from_slice(&self.part)));
        Ok(request)
    }
}

/// One local ordered pass over a publication. On retry the server can report
/// a longer prefix than this pass has observed. Neither publication nor
/// abandonment may use that manifest until this pass catches up.
pub struct StagingTranscript<'a> {
    target: &'a proto::PublicationTarget,
    prefix: AcknowledgedParts,
    confirmed: Option<[u8; 32]>,
}

impl<'a> StagingTranscript<'a> {
    pub fn new(target: &'a proto::PublicationTarget) -> Self {
        Self { target, prefix: AcknowledgedParts::default(), confirmed: None }
    }

    pub fn acknowledge(&mut self, request: &proto::AdmitPublicationPartRequest, reply: &StagedPart) -> Result<()> {
        self.confirmed = None;
        if request.target.as_ref() != Some(self.target) || request.lease_until_micros != Some(reply.until) {
            return Err(invalid());
        }
        let expected = self.prefix.append(request, &reply.part)?;
        self.confirmed = publication_step::confirmed_manifest(expected == reply.manifest, reply.manifest);
        Ok(())
    }

    /// A disagreement revokes the previous authority, including cleanup.
    pub fn renewed(&mut self, expected: &[u8; 32], reply: &StagedPart) -> bool {
        let matches = publication_step::renewal_matches(
            expected == &reply.part, self.confirmed.is_some(), self.confirmed == Some(reply.manifest),
        );
        if !matches { self.confirmed = None; }
        matches
    }

    pub fn manifest(&self) -> Option<[u8; 32]> { self.confirmed }

    pub fn abandon(self) -> Option<proto::AbandonRequest> {
        Some(proto::AbandonRequest { target: Some(self.target.clone()), manifest: Bytes::copy_from_slice(&self.confirmed?) })
    }
}

/// Digest of the protobuf message after decoding and canonical re-encoding.
pub fn request_digest(request: &proto::PublishRequest) -> [u8; 32] {
    Sha256::digest(request.encode_to_vec()).into()
}

/// Checks that a verified commitment answers this exact request, including its terminal part and seal kind.
pub fn check_request(commitment: &proto::PublicationReplyCommitment, request: &proto::PublishRequest) -> Result<()> {
    if !publication_step::binds_digest(&commitment.request_sha256, &request_digest(request)) {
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
    const DOMAIN: SigningDomain = SigningDomain::PublicationReply;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        super::cbor(|b| b.array(seal_step::seal_items()).u64(self.activation).str(&self.cell).str(&self.pool).bytes(&self.commitment))
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if !seal_step::is_seal(decoder.array()?) { return None; }
        let activation = decoder.u64()?;
        let cell = decoder.str()?.to_owned();
        let pool = decoder.str()?.to_owned();
        let commitment = decoder.bytes()?.try_into().ok()?;
        seal_step::finish_seal(decoder.finished(), Self { activation, cell, pool, commitment })
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid publication reply commitment")
}

fn commitment_digest(commitment: &proto::PublicationReplyCommitment) -> Result<[u8; 32]> {
    if !super::pool_step::commitment_shape(
        commitment.database_id.len(), commitment.receipt_key.len(), commitment.manifest.len(),
        commitment.reply_sha256.len(), commitment.request_sha256.len(), commitment.length,
    ) {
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

/// Verifies the pool signer's seal over `commitment`, and answers the cell and pool it signed for the caller to compare.
///
/// It does not show that the commitment answers the caller's request, nor that page bytes belong to it: [`check_request`]
/// and [`open`] do.
pub fn verify(commitment: &proto::PublicationReplyCommitment, slot: &PoolSignerSlot) -> Result<PublicationReplySeal> {
    let statement = Signed::<PublicationReplySeal>::from_bytes(&commitment.seal)?.verify(slot.key())?;
    let signed = publication_step::at_activation(statement.activation, slot.version(), statement.commitment).ok_or_else(invalid)?;
    if !publication_step::binds_digest(&signed, &commitment_digest(commitment)?) {
        return Err(invalid());
    }
    Ok(statement)
}

/// Opens the concatenated page payloads. A caller authenticating a remote reply also verifies its seal and exact request.
pub fn open(
    commitment: &proto::PublicationReplyCommitment, bytes: Bytes,
) -> Result<proto::SubmitReply> {
    commitment_digest(commitment)?;
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    if !super::pool_step::complete_payload(
        commitment.length, bytes.len(), publication_step::binds_digest(&commitment.reply_sha256, &digest),
    ) {
        return Err(invalid());
    }
    super::retired_wire::check_reply_fields::<proto::SubmitReply>(&bytes)
        .map_err(|_| invalid().with_prior_use_unknown())?;
    let reply = proto::SubmitReply::decode(bytes).map_err(|_| invalid())?;
    if !super::pool_step::publication_reply(reply.database_id == commitment.database_id, reply.outcome.is_some()) {
        return Err(invalid());
    }
    if let Some(proto::submit_reply::Outcome::Refusal(refusal)) = &reply.outcome {
        refusal.admitted_edep()?;
    }
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_matching_pass_can_publish_or_abandon() {
        let target = proto::PublicationTarget { database: "db".into(), ..Default::default() };
        let part = |name: &'static [u8]| proto::AdmitPublicationPartRequest {
            target: Some(target.clone()), lease_until_micros: Some(50),
            cell: Some(proto::PublicationCell { location: Some(proto::publication_cell::Location::Home(proto::Empty {})) }),
            part_name: Bytes::from_static(name),
            ..Default::default()
        };
        let mut complete = AcknowledgedParts::default();
        complete.append(&part(b"a"), &[7; 32]).unwrap();
        let manifest = complete.append(&part(b"b"), &[7; 32]).unwrap();
        let reply = stage_reply(&[7; 32], &manifest, 50);
        assert!(StagedPart::from_reply(None, &reply).is_err());
        assert!(StagedPart::from_reply(Some(51), &reply).is_err());
        let reply = StagedPart::from_reply(Some(50), &reply).unwrap();
        let mut pass = StagingTranscript::new(&target);
        pass.acknowledge(&part(b"a"), &reply).unwrap();
        assert_eq!(pass.manifest(), None);
        assert!(pass.renewed(&[7; 32], &reply));
        assert_eq!(pass.manifest(), None);
        pass.acknowledge(&part(b"b"), &reply).unwrap();
        assert_eq!(pass.manifest(), Some(manifest));
        let renewal = reply.renewal_template(part(b"b")).unwrap();
        assert_eq!(renewal.lease_until_micros, None);
        let changed = StagedPart::from_reply(Some(70), &stage_reply(&[7; 32], &[1; 32], 70)).unwrap();
        assert!(!pass.renewed(&[7; 32], &changed));
        assert!(pass.renewed(&[7; 32], &reply));
        assert!(pass.abandon().is_none());

        let mut repeated = StagingTranscript::new(&target);
        repeated.acknowledge(&part(b"a"), &reply).unwrap();
        repeated.acknowledge(&part(b"a"), &reply).unwrap();
        assert_eq!(repeated.manifest(), None);
        assert!(repeated.acknowledge(&Default::default(), &reply).is_err());

        let mut matched = StagingTranscript::new(&target);
        matched.acknowledge(&part(b"a"), &reply).unwrap();
        matched.acknowledge(&part(b"b"), &reply).unwrap();
        let abandon = matched.abandon().unwrap();
        assert_eq!(abandon.target.as_ref(), Some(&target));
        assert_eq!(abandon.manifest.as_ref(), manifest.as_slice());
    }

    #[test]
    fn malformed_addresses_leave_the_acknowledged_prefix_unchanged() {
        use proto::publication_cell::{Location, Span};
        let request = |start, end| proto::AdmitPublicationPartRequest {
            cell: Some(proto::PublicationCell { location: Some(Location::Span(Span { start, end })) }),
            part_name: Bytes::from_static(b"p"),
            ..Default::default()
        };
        let mut prefix = AcknowledgedParts::default();
        for bad in [request(None, None), request(Some(0), Some(0)), request(Some(3), Some(2))] {
            assert!(prefix.append(&bad, &[7; 32]).is_err());
        }
        let mut expected = rtdb_domain::publication::Manifest::default();
        expected.append(Some((1, 2)), b"p", &[7; 32]);
        assert_eq!(prefix.append(&request(Some(1), Some(3)), &[7; 32]).unwrap(), expected.clone().finish());
        expected.append(Some((u64::MAX, u64::MAX)), b"p", &[7; 32]);
        assert_eq!(prefix.append(&request(Some(u64::MAX), None), &[7; 32]).unwrap(), expected.finish());
    }

    #[test]
    fn a_publication_reply_signature_binds_the_manifest_and_complete_reply() {
        let reply = proto::SubmitReply {
            database_id: Bytes::from_static(&[9; 16]),
            outcome: Some(proto::submit_reply::Outcome::Validated(proto::Validated::default())),
            ..Default::default()
        };
        let bytes = Bytes::from(reply.encode_to_vec());
        let request = proto::PublishRequest { manifest: Bytes::from_static(&[2; 32]), within: Some(proto::HistoryWindow::open()), ..Default::default() };
        let mut commitment = proto::PublicationReplyCommitment {
            database_id: reply.database_id.clone(), receipt_key: Bytes::from_static(&[1; 32]), manifest: request.manifest.clone(),
            length: bytes.len() as u64, reply_sha256: Bytes::copy_from_slice(&Sha256::digest(&bytes)), seal: Bytes::new(),
            request_sha256: Bytes::copy_from_slice(&request_digest(&request)),
        };
        let signer = PoolSigner::new(1, &[7; 32]);
        seal(&mut commitment, "cell", "pool", &signer).unwrap();
        assert_eq!(verify(&commitment, &signer.slot()).unwrap().pool, "pool");
        assert!(verify(&commitment, &PoolSigner::new(2, &[7; 32]).slot()).is_err());
        check_request(&commitment, &request).unwrap();
        let short = commitment.request_sha256.slice(..31);
        let mut extended_digest = commitment.request_sha256.to_vec();
        extended_digest.push(0);
        for request_sha256 in [short, Bytes::from(extended_digest)] {
            assert!(check_request(&proto::PublicationReplyCommitment { request_sha256, ..commitment.clone() }, &request).is_err());
        }
        assert_eq!(open(&commitment, bytes.clone()).unwrap(), reply);
        assert!(open(&commitment, bytes.slice(1..)).is_err());
        let wrong_length = proto::PublicationReplyCommitment { length: commitment.length + 1, ..commitment.clone() };
        assert!(open(&wrong_length, bytes.clone()).is_err());
        let wrong_digest = proto::PublicationReplyCommitment { reply_sha256: Bytes::from_static(&[0; 32]), ..commitment.clone() };
        assert!(open(&wrong_digest, bytes.clone()).is_err());
        let wrong_database = proto::PublicationReplyCommitment { database_id: Bytes::from_static(&[8; 16]), ..commitment.clone() };
        assert!(open(&wrong_database, bytes.clone()).is_err());
        let mut empty = proto::PublicationReplyCommitment { length: 0, ..commitment.clone() };
        assert!(seal(&mut empty, "cell", "pool", &signer).is_err());
        // Even a signed reply may have been produced by a peer that adds a field this client cannot interpret.
        let mut extended = bytes.to_vec();
        extended.extend_from_slice(&[0xf8, 0x7f, 0x01]); // unknown field 2047
        let mut new_reply = proto::PublicationReplyCommitment {
            length: extended.len() as u64, reply_sha256: Bytes::copy_from_slice(&Sha256::digest(&extended)),
            ..commitment.clone()
        };
        seal(&mut new_reply, "cell", "pool", &signer).unwrap();
        assert!(verify(&new_reply, &signer.slot()).is_ok());
        assert!(open(&new_reply, extended.into()).is_err());
        let changed = proto::PublishRequest { terminal: Some(proto::PublicationPart::default()), ..request };
        assert!(check_request(&commitment, &changed).is_err());
        let wrong_request = proto::PublicationReplyCommitment {
            request_sha256: Bytes::copy_from_slice(&request_digest(&changed)), ..commitment.clone()
        };
        assert!(verify(&wrong_request, &signer.slot()).is_err());
        let mut unnamed = proto::PublicationReplyCommitment { request_sha256: Bytes::new(), ..commitment.clone() };
        assert!(verify(&unnamed, &signer.slot()).is_err());
        assert!(open(&unnamed, bytes).is_err());
        assert!(seal(&mut unnamed, "cell", "pool", &signer).is_err());
        commitment.manifest = Bytes::from_static(&[3; 32]);
        assert!(verify(&commitment, &signer.slot()).is_err());
    }
}
