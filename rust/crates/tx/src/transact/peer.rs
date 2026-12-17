//! A [`GuardedWrite`] as one node forwards it to the node holding its database's writer: its canonical request, and the
//! fingerprint the writer decides it under where that is not the canonical request's own digest.
//! A client admission tag travels with its canonical commitment to the owner that can commit the event, and the
//! admitting Permit's recorded evidence travels from the authenticated node that admitted the write.
//! A session write's fingerprint is the digest of the operations its client sent, so that a resend resolved afresh
//! is answered the decided attempt's outcome; the canonical request leaves it out, and so must not travel alone.

use rtdb_format::log_record::RecordFacts;
use prost::Message;
use rtdb_value::error::{Anomaly, Result};

use super::{ClientAdmission, ClientAdmissionTag, GuardedWrite, Receipt, outcome};

const DOMAIN: &[u8] = b"rtdb.v1/forwarded-transact/3\0";

/// `request` for a peer to decode with [`decode`].
pub fn encode(request: &GuardedWrite) -> Result<Vec<u8>> {
    let canonical = request.canonical_request()?;
    let mut bytes = Vec::with_capacity(DOMAIN.len() + 33 + canonical.as_bytes().len());
    bytes.extend_from_slice(DOMAIN);
    match request.request_digest {
        Some(digest) => { bytes.push(1); bytes.extend_from_slice(&digest); }
        None => bytes.push(0),
    }
    match &request.client_admission_tag {
        None => bytes.push(0),
        Some(ClientAdmission::Payload(tag)) => {
            bytes.push(1);
            let len = u16::try_from(tag.payload().len()).map_err(|_| invalid())?;
            bytes.extend_from_slice(&len.to_be_bytes());
            bytes.extend_from_slice(tag.payload());
        }
        Some(ClientAdmission::Commitment(_)) => return Err(invalid()),
    }
    match &request.write_admission {
        None => bytes.push(0),
        Some(admission) => {
            bytes.push(1);
            let len = u16::try_from(admission.encoded().len()).map_err(|_| invalid())?;
            bytes.extend_from_slice(&len.to_be_bytes());
            bytes.extend_from_slice(admission.encoded());
        }
    }
    bytes.extend_from_slice(canonical.as_bytes());
    Ok(bytes)
}

/// The request [`encode`] encoded, fingerprint included.
pub fn decode(bytes: &[u8]) -> Result<GuardedWrite> {
    let rest = bytes.strip_prefix(DOMAIN).ok_or_else(invalid)?;
    let (digest, tail) = match rest.split_first() {
        Some((0, tail)) => (None, tail),
        Some((1, rest)) => {
            let (digest, tail) = rest.split_first_chunk().ok_or_else(invalid)?;
            (Some(*digest), tail)
        }
        _ => return Err(invalid()),
    };
    let (tag, tail) = match tail.split_first() {
        Some((0, tail)) => (None, tail),
        Some((1, rest)) => {
            let (len, rest) = rest.split_first_chunk().ok_or_else(invalid)?;
            let (payload, tail) = rest.split_at_checked(usize::from(u16::from_be_bytes(*len))).ok_or_else(invalid)?;
            (Some(ClientAdmission::Payload(ClientAdmissionTag::from_versioned(ClientAdmissionTag::VERSION, payload)?)), tail)
        }
        _ => return Err(invalid()),
    };
    let (admission, canonical) = match tail.split_first() {
        Some((0, canonical)) => (None, canonical),
        Some((1, rest)) => {
            let (len, rest) = rest.split_first_chunk().ok_or_else(invalid)?;
            let (encoded, canonical) = rest.split_at_checked(usize::from(u16::from_be_bytes(*len))).ok_or_else(invalid)?;
            let decoded = rtdb_wire::admission::decode_write_admission(encoded).map_err(|_| invalid())?;
            let recorded_tag = decoded.client_tag.as_ref().map(ClientAdmissionTag::try_from).transpose()?;
            if recorded_tag.as_ref().map(ClientAdmissionTag::commitment) != tag.as_ref().map(ClientAdmission::digest) {
                return Err(invalid());
            }
            (Some(rtdb_format::event::EventAdmission::from_encoded(encoded)?), canonical)
        }
        _ => return Err(invalid()),
    };
    if tag.is_some() && admission.is_none() { return Err(invalid()); }
    let mut request = GuardedWrite::decode_canonical_request(canonical)?;
    if request.client_admission_digest() != tag.as_ref().map(ClientAdmission::digest) { return Err(invalid()); }
    request.client_admission_tag = tag;
    request.write_admission = admission;
    request.request_digest = digest;
    Ok(request)
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FORWARDED_TRANSACTION, "The forwarded transaction is not a peer encoding")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transact::{Effects, Window};

    fn request(digest: Option<[u8; 32]>) -> GuardedWrite {
        GuardedWrite {
            key: rtdb_value::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap(), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
            otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: digest, request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
        }
    }

    #[test]
    fn a_forwarded_request_keeps_its_fingerprint_and_its_canonical_request() {
        for digest in [Some([3; 32]), None] {
            let sent = request(digest);
            let received = decode(&encode(&sent).unwrap()).unwrap();
            assert_eq!(received.request_digest, digest);
            assert_eq!(received.canonical_request().unwrap(), sent.canonical_request().unwrap());
        }
    }

    fn provenance() -> rtdb_domain::admission::PermitProvenance {
        use rtdb_domain::{admission::{AuthorityPosition, PermitOrigin, PermitProvenance}, names::CellName, tenant::TenantSelector};
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        PermitProvenance::recorded(&realm, PermitProvenance::VERSION, AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 3).unwrap(),
            PermitOrigin::Capability { actor: TenantSelector::Local { realm: realm.clone(), subject: "writer".into(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }, member: [4; 32] }).unwrap()
    }

    #[test]
    fn forwarded_client_admission_tag_must_match_its_commitment() {
        let tag = ClientAdmissionTag::from_versioned(1, &[0xff, 0, 0xa5]).unwrap();
        let sent = request(None).with_client_admission_tag(Some(tag)).with_permit_provenance(Some(provenance())).unwrap();
        let mut encoded = encode(&sent).unwrap();
        let received = decode(&encoded).unwrap();
        assert_eq!(received.client_admission_tag, sent.client_admission_tag);
        assert_eq!(received.write_admission, sent.write_admission);
        assert_eq!(received.canonical_request().unwrap(), sent.canonical_request().unwrap());
        encoded[DOMAIN.len() + 4] ^= 0x80;
        assert!(decode(&encoded).is_err());
        let commitment = sent.canonical_request().unwrap().decode().unwrap();
        assert!(encode(&commitment).is_err());
    }

    #[test]
    fn a_forwarded_tag_without_the_admitting_permit_evidence_is_refused() {
        let tag = ClientAdmissionTag::from_versioned(1, &[7]).unwrap();
        assert!(request(None).with_client_admission_tag(Some(tag.clone())).with_permit_provenance(None).is_err());
        let mut unrecorded = request(None);
        unrecorded.client_admission_tag = Some(ClientAdmission::Payload(tag.clone()));
        assert!(decode(&encode(&unrecorded).unwrap()).is_err());
        let other = request(None).with_client_admission_tag(Some(ClientAdmissionTag::from_versioned(1, &[8]).unwrap()))
            .with_permit_provenance(Some(provenance())).unwrap();
        let mut swapped = request(None).with_client_admission_tag(Some(tag));
        swapped.write_admission = other.write_admission;
        assert!(decode(&encode(&swapped).unwrap()).is_err());
    }

    #[test]
    fn a_forwarded_untagged_write_keeps_its_permit_evidence() {
        let sent = request(None).with_permit_provenance(Some(provenance())).unwrap();
        assert_eq!(decode(&encode(&sent).unwrap()).unwrap().write_admission, sent.write_admission);
    }

    #[test]
    fn bytes_that_are_not_a_peer_encoding_are_refused() {
        let canonical = request(None).canonical_request().unwrap();
        assert_eq!(decode(canonical.as_bytes()).unwrap_err().code.name, "rtdb/forwarded-transaction");
        let mut truncated = DOMAIN.to_vec();
        truncated.extend_from_slice(&[1, 2, 3]);
        assert_eq!(decode(&truncated).unwrap_err().code.name, "rtdb/forwarded-transaction");
    }
}
