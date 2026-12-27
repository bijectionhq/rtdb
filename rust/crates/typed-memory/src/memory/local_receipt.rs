//! Exact evidence of a single embedded writer. The host supplies the
//! commitment to the frame's private contents, never its writer or clock.
//! This attests neither a hosted quorum nor a physical log position.
use super::{MemoryDatabase, MemoryReceipt, Recorded};
use rtdb_crypto::local::LocalKey;

const FRAME: &[u8] = b"rtdb/local-frame/v1\0";
const PURGE: &[u8] = b"rtdb/local-purge/v1\0";

pub struct Envelope {
    pub reading: Option<i64>,
    pub writer: [u8; 32],
    pub seal: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Writer {
    pub database: [u8; 16],
    pub public: [u8; 32],
}

impl Writer {
    fn message(self, position: u64, body: &[u8]) -> Vec<u8> {
        [FRAME, &self.database, &self.public, &position.to_be_bytes(), body].concat()
    }

    /// The caller pins this writer independently of the supplied envelope.
    pub fn open(self, position: u64, seal: &[u8]) -> Option<(i64, [u8; 32])> {
        let (kind, stamp, digest) = self.verify(position, seal)?;
        (kind == 0).then_some((stamp, digest))
    }

    /// A marker proves the surviving cap's reading, even an untimed
    /// genesis. This cannot substitute for evidence of the marker's commit.
    pub fn open_restore(self, position: u64, seal: &[u8]) -> Option<(Option<i64>, [u8; 32])> {
        let (kind, stamp, digest) = self.verify(position, seal)?;
        match kind {
            1 => Some((Some(stamp), digest)),
            2 if stamp == 0 => Some((None, digest)),
            _ => None,
        }
    }

    fn verify(self, position: u64, seal: &[u8]) -> Option<(u8, i64, [u8; 32])> {
        let (body, signature) = seal.split_at_checked(41)?;
        let (&kind, fields) = body.split_first()?;
        let (stamp, digest) = fields.split_at_checked(8)?;
        if position == 0 || signature.len() != 64 ||
            !LocalKey::verify(&self.public, &self.message(position, body), signature)
        {
            return None;
        }
        Some((kind, i64::from_be_bytes(stamp.try_into().ok()?), digest.try_into().ok()?))
    }

    pub fn verify_purge(self, encoded: &[u8], signature: &[u8]) -> bool {
        LocalKey::verify(&self.public, &[PURGE, &self.database, encoded].concat(), signature)
    }
}

impl MemoryDatabase {
    fn local_key(&self) -> LocalKey { LocalKey::derive(&self.key, &self.id) }

    pub fn local_writer(&self) -> Writer {
        Writer { database: self.id, public: self.local_key().public() }
    }

    /// Never sign an inherited frame, a birth gap or a guessed coordinate.
    /// A replay can outlive row history, in which case the retained decision
    /// itself must still carry this version and this writer's clock.
    pub fn local_commit(&self, position: u64, digest: [u8; 32]) -> Option<Envelope> {
        if position < self.first_frame_position()? || position > self.head { return None; }
        let time = if let Some(retained) = self.retained_stamp(position) {
            retained.system_time
        } else if position < self.retained_floor().0 {
            self.receipts.values().find_map(|receipt| match receipt {
                MemoryReceipt::Comparable { recorded: Recorded::Applied { head, .. }, .. }
                    if head.cut.through.0 == position => self.recorded_cut(*head).map(|cut| cut.system_time),
                _ => None,
            })?
        } else {
            return None;
        };
        Some(self.local_envelope(position, 0, Some(time.0), digest))
    }

    pub fn local_restore(&self, position: u64, digest: [u8; 32]) -> Option<Envelope> {
        if position < self.first_frame_position()? || position > self.head { return None; }
        let link = self.restore_history().find(|link| link.marker.0 == position && link.marker_commit.is_some())?;
        let cap = link.cap_time.map(|t| t.0);
        Some(self.local_envelope(position, if cap.is_some() { 1 } else { 2 }, cap, digest))
    }

    fn local_envelope(&self, position: u64, kind: u8, reading: Option<i64>, digest: [u8; 32]) -> Envelope {
        let key = self.local_key();
        let writer = Writer { database: self.id, public: key.public() };
        let mut seal = [[kind].as_slice(), &reading.unwrap_or_default().to_be_bytes(), &digest].concat();
        let signature = key.sign(&writer.message(position, &seal));
        seal.extend(signature);
        Envelope { reading, writer: writer.public, seal }
    }

    /// The host encodes its own custody fields. A purge attestation can
    /// never be opened as a frame, even under the same writer.
    pub fn attest_local_purge(&self, encoded: &[u8]) -> Vec<u8> {
        self.local_key().sign(&[PURGE, &self.id, encoded].concat())
    }
}
