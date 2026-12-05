//! The erasable inner payload of a log frame.

use bytes::Bytes;
use keyhome::Keyring;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use rtdb_types::frame_header::{ForkBirth, FrameHeader, hiding_digest, record_leaf};
use rtdb_types::kernel::UnitSeal;
use rtdb_types::page_layout::{Chunk, ChunkOf, PageLayout};
use rtdb_types::store::{Error, ObjectKey};
use zeroize::Zeroizing;

use crate::storage::crypt::random_key;
use crate::unit::{self, SealingKeyring};

pub struct RecordPayload(Zeroizing<Vec<u8>>);

impl RecordPayload {
    pub fn new(plaintext: &[u8]) -> Result<Self> {
        let salt = random_key()?;
        let mut bytes = Zeroizing::new(Vec::with_capacity(salt.len() + plaintext.len()));
        bytes.extend_from_slice(salt.as_ref());
        bytes.extend_from_slice(plaintext);
        Ok(Self(bytes))
    }

    pub fn plaintext(&self) -> &[u8] {
        &self.0[32..]
    }

    pub fn header(&self, recorded_micros: i64, birth: Option<ForkBirth>) -> FrameHeader {
        FrameHeader { recorded_micros, digest: self.digest(), birth }
    }

    pub fn leaf(&self) -> [u8; 32] {
        record_leaf(self.salt(), self.plaintext())
    }

    fn salt(&self) -> &[u8; 32] {
        self.0.first_chunk::<32>().expect("record payload contains its salt")
    }

    fn digest(&self) -> [u8; 32] {
        hiding_digest(self.salt(), self.plaintext())
    }

    pub fn seal(&self, keyring: &impl SealingKeyring, seal: UnitSeal, name: &ObjectKey) -> Result<Bytes> {
        let length = u32::try_from(self.0.len()).map_err(|_| invalid_payload())?;
        let layout = PageLayout::new(vec![vec![Chunk { length, of: ChunkOf::Page }]])?;
        unit::seal(keyring, seal, name, &layout, self.0.as_ref())?.map_err(|_| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.log/record-key-lease", "The log record key lease expired")
        })
    }

    /// The caller checks the position-bound proof against the signed batch before opening.
    /// A successor seals this verified value under its new key, preserving the original salt.
    pub fn open(
        keyring: &Keyring, name: &ObjectKey, bytes: &[u8], header: &FrameHeader, commit: &[u8; 32],
    ) -> Result<Option<Self>> {
        let bytes = match unit::open(keyring, name, bytes) {
            Ok(bytes) => bytes,
            Err(Error::KeyPunctured { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if bytes.len() < 32 { return Err(invalid_payload()); }
        let payload = Self(Zeroizing::new(bytes.to_vec()));
        if header.digest != payload.digest() || header.commitment(&payload.leaf())? != *commit {
            return Err(Anomaly::fault("rtdb.log/plain-commitment", "The decrypted record differs from its signed plaintext commitment"));
        }
        Ok(Some(payload))
    }
}

fn invalid_payload() -> Anomaly {
    Anomaly::fault("rtdb.log/record-payload", "Invalid erasable log record payload")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_types::kernel::LineageId;

    fn coordinate(ordinal: u16) -> (UnitSeal, ObjectKey) {
        (UnitSeal { lineage: LineageId([2; 16]), keyring: [3; 16], object: ordinal },
            ObjectKey::new(format!("test-record/{ordinal}")).unwrap())
    }

    #[test]
    fn puncturing_a_record_unmakes_its_salt_and_a_successor_preserves_survivor_commitments() {
        let mut keys = Keyring::new().unwrap();
        let successor = Keyring::new().unwrap();
        let mut batch = Vec::new();
        for (ordinal, bytes) in [b"first".as_slice(), b"erased", b"last"].into_iter().enumerate() {
            let payload = RecordPayload::new(bytes).unwrap();
            let header = payload.header(10 + ordinal as i64, None);
            let leaf = payload.leaf();
            let commit = header.commitment(&leaf).unwrap();
            let (seal, name) = coordinate(ordinal as u16);
            let stored = payload.seal(&keys, seal, &name).unwrap();
            assert!(!stored.windows(32).any(|window| window == payload.salt()));
            batch.push((seal, name, stored, header, commit, leaf));
        }

        keys.puncture_page(keyhome::Leaf { object: 1, page: 0 }).unwrap();
        for (seal, name, bytes, header, commit, leaf) in batch {
            let payload = RecordPayload::open(&keys, &name, &bytes, &header, &commit).unwrap();
            if seal.object == 1 {
                assert!(payload.is_none());
            } else {
                let payload = payload.unwrap();
                let stored = payload.seal(&successor, UnitSeal { keyring: [4; 16], ..seal }, &name).unwrap();
                let moved = RecordPayload::open(&successor, &name, &stored, &header, &commit).unwrap().unwrap();
                assert_eq!(moved.salt(), payload.salt());
                assert_eq!(moved.leaf(), leaf);
                assert_eq!(header.commitment(&moved.leaf()).unwrap(), commit);
            }
        }
    }

    #[test]
    fn valid_ciphertext_that_opens_a_different_commitment_is_refused() {
        let keys = Keyring::new().unwrap();
        let payload = RecordPayload::new(b"actual").unwrap();
        let header = payload.header(11, None);
        let (seal, name) = coordinate(0);
        let bytes = payload.seal(&keys, seal, &name).unwrap();
        let wrong = header.commitment(&record_leaf(payload.salt(), b"claimed")).unwrap();
        assert_eq!(RecordPayload::open(&keys, &name, &bytes, &header, &wrong).err().unwrap().code, "rtdb.log/plain-commitment");
    }
}
