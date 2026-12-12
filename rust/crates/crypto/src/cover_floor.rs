//! Signed all-seat archive coverage from a custody installation's aggregator.

use std::sync::Arc;

use minicbor::{Decoder, Encoder};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use sha2::{Digest, Sha256};

use crate::{
    PublicKey,
    signed::{Signable, Signed},
};

/// The authenticated installation and custody binding supplied with the aggregator key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoverDomain(pub [u8; 32]);

/// The aggregator's root minimum, authenticated under the coverage signing domain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoverFloor {
    pub c: u64,
    pub domain: CoverDomain,
    pub root_min_digest: [u8; 32],
}

impl Signable for CoverFloor {
    const DOMAIN: &'static str = "rtdb.custody/cover-floor/v1";
    const MAX_PAYLOAD_BYTES: usize = 78;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoded = Encoder::new(Vec::new());
        encoded
            .array(3)
            .and_then(|out| {
                out.u64(self.c)?
                    .bytes(&self.domain.0)?
                    .bytes(&self.root_min_digest)
            })
            .expect("Vec write");
        encoded.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoded = Decoder::new(bytes);
        if decoded.array().ok()? != Some(3) {
            return None;
        }
        let c = decoded.u64().ok()?;
        let domain = CoverDomain(decoded.bytes().ok()?.try_into().ok()?);
        let root_min_digest = decoded.bytes().ok()?.try_into().ok()?;
        (decoded.position() == bytes.len()).then_some(Self {
            c,
            domain,
            root_min_digest,
        })
    }
}

/// The synchronous admission port for the configured custody aggregator key and domain.
#[derive(Clone, Debug)]
pub struct CoverFloorVerifier {
    domain: CoverDomain,
    key: PublicKey,
}

impl CoverFloorVerifier {
    pub fn new(domain: CoverDomain, key: PublicKey) -> Self {
        Self { domain, key }
    }

    pub fn admit(&self, witness: &[u8]) -> Result<VerifiedCoverFloor> {
        let floor = verify(&self.key, witness)?;
        if floor.domain != self.domain {
            return Err(floor_unwitnessed());
        }
        let record = RecordedCoverFloor {
            witness_digest: witness_digest(&self.key, witness),
            signed_floor: witness.to_vec(),
            verifier_spki: self.key.spki().to_vec(),
        };
        Ok(VerifiedCoverFloor {
            floor,
            record: Arc::new(record),
        })
    }
}

/// Evidence stored at admission in authenticated owner history.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedCoverFloor {
    pub witness_digest: [u8; 32],
    pub signed_floor: Vec<u8>,
    pub verifier_spki: Vec<u8>,
}

/// A positive root minimum whose signed witness passed admission or authenticated replay.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedCoverFloor {
    floor: CoverFloor,
    record: Arc<RecordedCoverFloor>,
}

impl VerifiedCoverFloor {
    pub fn floor(&self) -> &CoverFloor {
        &self.floor
    }

    pub fn recorded(&self) -> &RecordedCoverFloor {
        &self.record
    }

    /// Use only with a record from an authenticated owner entry or checkpoint.
    /// History authenticates the originally admitted verifier SPKI along with the witness digest.
    pub fn replay_authenticated(record: RecordedCoverFloor) -> Result<Self> {
        let key = PublicKey::from_spki(&record.verifier_spki).map_err(|_| floor_unwitnessed())?;
        let floor = verify(&key, &record.signed_floor)?;
        if witness_digest(&key, &record.signed_floor) != record.witness_digest {
            return Err(floor_unwitnessed());
        }
        Ok(Self {
            floor,
            record: Arc::new(record),
        })
    }
}

pub fn floor_unwitnessed() -> Anomaly {
    Anomaly::from_code(
        Kind::Incorrect(IncorrectKind::EdepFloorUnwitnessed).code(),
        "A positive erasure dependency floor requires its admitted custody coverage witness",
    )
}

fn verify(key: &PublicKey, witness: &[u8]) -> Result<CoverFloor> {
    let floor = Signed::<CoverFloor>::from_bytes(witness)
        .and_then(|signed| signed.verify(key))
        .map_err(|_| floor_unwitnessed())?;
    if floor.c == 0 {
        return Err(floor_unwitnessed());
    }
    Ok(floor)
}

fn witness_digest(key: &PublicKey, signed_floor: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.custody/recorded-cover-floor/v1\0");
    digest.update(key.digest());
    digest.update(signed_floor);
    digest.finalize().into()
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};

    use crate::SignatureAlgorithm;

    use super::*;

    #[test]
    fn cover_floor_admission_binds_the_domain_and_replay_uses_the_recorded_key() -> Result<()> {
        let pair = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
        let key = PublicKey::from_raw(SignatureAlgorithm::Ed25519, pair.public_key().as_ref())?;
        let floor = CoverFloor {
            c: 1,
            domain: CoverDomain([3; 32]),
            root_min_digest: [5; 32],
        };
        let prepared = Signed::prepare(&floor, key.algorithm())?;
        let signature = pair.sign(prepared.signing_bytes());
        let signed = prepared.attach(signature.as_ref().try_into().unwrap())?;
        let unwitnessed = Kind::Incorrect(IncorrectKind::EdepFloorUnwitnessed);

        let foreign = CoverFloorVerifier::new(CoverDomain([4; 32]), key.clone());
        assert!(
            foreign
                .admit(signed.as_bytes())
                .unwrap_err()
                .is(&unwitnessed)
        );
        let admitted =
            CoverFloorVerifier::new(floor.domain, key.clone()).admit(signed.as_bytes())?;
        assert_eq!(admitted.floor(), &floor);
        assert_eq!(admitted.recorded().verifier_spki.as_slice(), key.spki());

        let rotated = Ed25519KeyPair::from_seed_unchecked(&[8; 32]).unwrap();
        let rotated =
            PublicKey::from_raw(SignatureAlgorithm::Ed25519, rotated.public_key().as_ref())?;
        let verifier = CoverFloorVerifier::new(floor.domain, rotated);
        assert!(
            verifier
                .admit(signed.as_bytes())
                .unwrap_err()
                .is(&unwitnessed)
        );
        assert_eq!(
            VerifiedCoverFloor::replay_authenticated(admitted.recorded().clone())?,
            admitted
        );

        let mut bad_digest = admitted.recorded().clone();
        bad_digest.witness_digest[0] ^= 1;
        assert!(
            VerifiedCoverFloor::replay_authenticated(bad_digest)
                .unwrap_err()
                .is(&unwitnessed)
        );

        let mut bad_signature = admitted.recorded().clone();
        *bad_signature.signed_floor.last_mut().unwrap() ^= 1;
        bad_signature.witness_digest = witness_digest(&key, &bad_signature.signed_floor);
        assert!(
            VerifiedCoverFloor::replay_authenticated(bad_signature)
                .unwrap_err()
                .is(&unwitnessed)
        );
        Ok(())
    }
}
