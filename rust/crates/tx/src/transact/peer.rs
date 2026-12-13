//! A [`GuardedWrite`] as one node forwards it to the node holding its database's writer: its canonical request, and the
//! fingerprint the writer decides it under where that is not the canonical request's own digest.
//! A session write's fingerprint is the digest of the operations its client sent, so that a resend resolved afresh
//! is answered the decided attempt's outcome; the canonical request leaves it out, and so must not travel alone.

use rtdb_format::log_record::RecordFacts;
use prost::Message;
use rtdb_value::error::{Anomaly, Result};

use super::{GuardedWrite, Receipt, outcome};

const DOMAIN: &[u8] = b"rtdb.v1/forwarded-transact/1\0";

/// `request` for a peer to decode with [`decode`].
pub fn encode(request: &GuardedWrite) -> Result<Vec<u8>> {
    let canonical = request.canonical_request()?;
    let mut bytes = Vec::with_capacity(DOMAIN.len() + 33 + canonical.as_bytes().len());
    bytes.extend_from_slice(DOMAIN);
    match request.request_digest {
        Some(digest) => { bytes.push(1); bytes.extend_from_slice(&digest); }
        None => bytes.push(0),
    }
    bytes.extend_from_slice(canonical.as_bytes());
    Ok(bytes)
}

/// The request [`encode`] encoded, fingerprint included.
pub fn decode(bytes: &[u8]) -> Result<GuardedWrite> {
    let rest = bytes.strip_prefix(DOMAIN).ok_or_else(invalid)?;
    let (digest, canonical) = match rest.split_first() {
        Some((0, canonical)) => (None, canonical),
        Some((1, rest)) if rest.len() >= 32 => {
            let (digest, canonical) = rest.split_at(32);
            (Some(<[u8; 32]>::try_from(digest).map_err(|_| invalid())?), canonical)
        }
        _ => return Err(invalid()),
    };
    let mut request = GuardedWrite::decode_canonical_request(canonical)?;
    request.request_digest = digest;
    Ok(request)
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FORWARDED_TRANSACTION, "The forwarded transaction is not a peer encoding")
}

/// A decided receipt on the peer stream uses the transaction family's receipt encoding.
pub fn encode_receipt(receipt: &Receipt) -> Result<Vec<u8>> {
    Ok(outcome::with_extension(receipt, outcome::receipt(receipt)?.encode_to_vec()))
}

pub fn decode_receipt(bytes: &[u8], facts: &dyn RecordFacts) -> Result<Receipt> {
    let (extension, bytes) = outcome::split_extension(bytes, facts)?;
    let mut receipt = outcome::receipt_of(Some(crate::family::decode(bytes)?))?;
    if let Some(extension) = &extension {
        facts.validate_receipt_extension(extension, receipt.basis.position())?;
    }
    receipt.extension = extension;
    Ok(receipt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transact::{Effects, Window};

    fn request(digest: Option<[u8; 32]>) -> GuardedWrite {
        GuardedWrite {
            key: vec![7; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
            otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: digest, request_memory: None, anchor: Default::default(),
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

    #[test]
    fn bytes_that_are_not_a_peer_encoding_are_refused() {
        let canonical = request(None).canonical_request().unwrap();
        assert_eq!(decode(canonical.as_bytes()).unwrap_err().code.name, "rtdb/forwarded-transaction");
        let mut truncated = DOMAIN.to_vec();
        truncated.extend_from_slice(&[1, 2, 3]);
        assert_eq!(decode(&truncated).unwrap_err().code.name, "rtdb/forwarded-transaction");
    }
}
