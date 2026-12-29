//! A [`GuardedWrite`] as one node forwards it to the node holding its database's writer: its canonical request, and the
//! fingerprint the writer decides it under where that is not the canonical request's own digest.
//! A session write's fingerprint is the digest of the operations its client sent, so that a resend resolved afresh
//! is answered the decided attempt's outcome; the canonical request leaves it out, and so must not travel alone.

#[allow(clippy::indexing_slicing, dead_code, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod part;
#[path = "peer_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod peer_step;

use rtdb_value::error::{Anomaly, Result};

use super::{GuardedWrite};

const DOMAIN: &[u8] = b"rtdb.v1/forwarded-transact/4\0";

/// `request` for a peer to decode with [`decode`].
pub fn encode(request: &GuardedWrite) -> Result<Vec<u8>> {
    let canonical = request.canonical_request()?;
    let capacity = peer_step::reserve(DOMAIN.len(), canonical.as_bytes().len()).ok_or_else(invalid)?;
    let mut bytes = Vec::with_capacity(capacity);
    bytes.extend_from_slice(DOMAIN);
    bytes = peer_step::put_digest(bytes, request.request_digest);
    bytes.extend_from_slice(canonical.as_bytes());
    Ok(bytes)
}

/// The request [`encode`] encoded, fingerprint included.
pub fn decode(bytes: &[u8]) -> Result<GuardedWrite> {
    let rest = bytes.strip_prefix(DOMAIN).ok_or_else(invalid)?;
    let (digest, canonical) = read_digest(rest)?;
    let mut request = GuardedWrite::decode_canonical_request(canonical)?;
    request.request_digest = digest;
    Ok(request)
}

fn read_digest(bytes: &[u8]) -> Result<(Option<[u8; 32]>, &[u8])> {
    let (&marker, rest) = bytes.split_first().ok_or_else(invalid)?;
    if !peer_step::digest_frame(marker, bytes.len()).ok_or_else(invalid)? {
        return Ok((None, rest));
    }
    let (digest, tail) = rest.split_first_chunk().ok_or_else(invalid)?;
    Ok((Some(*digest), tail))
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
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap(), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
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
    fn a_digest_consumes_exactly_its_frame_and_rejects_unknown_markers() {
        assert_eq!(read_digest(&[0, 9]).unwrap(), (None, &[9][..]));
        let mut bytes = vec![1; 33];
        assert!(read_digest(&bytes[..32]).is_err());
        bytes.push(9);
        assert_eq!(read_digest(&bytes).unwrap(), (Some([1; 32]), &[9][..]));
        bytes[0] = 2;
        assert!(read_digest(&bytes).is_err());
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
