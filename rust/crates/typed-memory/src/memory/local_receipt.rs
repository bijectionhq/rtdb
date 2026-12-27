//! Exact evidence of a single embedded writer. The database selects
//! the coordinate, native decision identity, writer and clock.
//! This attests neither a hosted quorum nor a physical log position.
use std::collections::{BTreeMap, BTreeSet};

use super::{DatabaseId, Head, MemoryDatabase, MemoryReceipt, Recorded, RetainedReceipt, State, purge};
use rtdb_value::{coord::Version, retry_identity::RetryIdentity, timestamp::Timestamp, unit_digest::UnitDigest};
use rtdb_typed::purge::{ErasureState, PurgeReport};
use rtdb_crypto::local::LocalKey;

const FRAME: &[u8] = b"rtdb/local-frame/v2\0";
const PURGE: &[u8] = b"rtdb/local-purge/v2\0";

/// The original writer, position, clock, decision and retry horizon.
/// This observation of a comparable receipt grants no signing authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeldFrame {
    pub head: Head,
    pub digest: [u8; 32],
    pub horizon: Option<Timestamp>,
}

pub struct Envelope {
    pub digest: [u8; 32],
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

    fn purge_message(self, id: &[u8; 16], status: &ErasureState) -> Option<Vec<u8>> {
        let ErasureState::Purged { erased, requested_at, observed, target, erase_by, evidence } = status else { return None };
        if erased.basis.database_id() != self.database ||
            !matches!(evidence.report_at(*erased, *requested_at, *observed), Some(PurgeReport::Volatile(_)))
        { return None; }
        let body = bincode::serialize(&(erased, requested_at, observed, target, erase_by, evidence)).ok()?;
        Some([PURGE, &self.database, id, &body].concat())
    }

    pub fn verify_purge(self, id: &[u8; 16], status: &ErasureState, signature: &[u8]) -> bool {
        self.purge_message(id, status).is_some_and(|message| LocalKey::verify(&self.public, &message, signature))
    }
}

impl MemoryDatabase {
    fn local_key(&self) -> LocalKey { LocalKey::derive(&self.key, &self.id) }

    pub fn local_writer(&self) -> Writer {
        Writer { database: self.id, public: self.local_key().public() }
    }

    /// Includes the writer database even for a birth whose ancestry came from its parent.
    fn local_digest(&self, position: u64, state: &State) -> [u8; 32] {
        if let Some(marker) = self.local_restore_digest(position) { return marker; }
        *rtdb_crypto::symmetric::hkdf_sha256::<32>(&[], &self.key, &[
            b"rtdb/local-decision/v1\0", &self.id, &position.to_be_bytes(),
            &state.incarnation.to_be_bytes(), &state.ancestry.0,
        ]).expect("a digest has a length that the derivation admits")
    }

    pub fn local_head_digest(&self) -> [u8; 32] { self.local_digest(self.head, &self.state) }

    /// The rewind commits to the complete native link. The cap and commit
    /// readings have distinct signatures even after row history expires.
    pub fn local_restore_digest(&self, position: u64) -> Option<[u8; 32]> {
        let i = self.restores.binary_search_by_key(&position, |link| link.marker.0).ok()?;
        let link = self.restores[i];
        let time = link.marker_commit?;
        let digest = rtdb_crypto::symmetric::hkdf_sha256::<32>(&[], &self.key, &[
            b"rtdb/local-rewind/v1\0", &self.id, &position.to_be_bytes(),
            &link.cap.0.to_be_bytes(), &[u8::from(link.cap_time.is_some())],
            &link.cap_time.map_or(0, |time| time.0).to_be_bytes(), &time.0.to_be_bytes(),
        ]).ok()?;
        Some(*digest)
    }

    /// Open a retained frame directly from the native decision at this position.
    /// No inherited version or displaced interval is locally signable.
    pub fn local_retained_frame(&self, position: u64) -> Option<(i64, [u8; 32])> {
        if position == 0 || position < self.first_frame_position()? { return None; }
        let retained = self.retained_stamp(position)?;
        Some((retained.system_time.0, self.local_digest(position, &self.history.get(&position)?.state)))
    }

    /// Comparable decisions and retained entries are parts of one image.
    /// For an inherited receipt the family has already checked the writer.
    /// For a collected frame only the authenticated receipt can remain.
    pub(super) fn receipt_agrees(&self, receipt: &MemoryReceipt) -> bool {
        let MemoryReceipt::Comparable { commitment, recorded, .. } = receipt else { return true };
        let (Recorded::Applied { head, .. } | Recorded::Refused { head, .. }) = recorded;
        let pos = head.cut.through.0;
        if head.time.is_none() { return false; }
        let local = self.first_frame_position().is_some_and(|first| first <= pos);
        if local && self.recorded_cut(*head).is_none() { return false; }
        self.history.get(&pos).is_none_or(|entry| {
            entry.state.time == head.time && (!local || self.local_digest(pos, &entry.state) == *commitment)
        })
    }

    /// Comparable applied receipts can survive row collection. Inherited
    /// commitments are available for reconciliation but never local signing.
    /// No receipt key or application data leaves the database.
    pub fn retained_applied_frames(&self) -> BTreeMap<Version, HeldFrame> {
        let family = self.erasures.lock().expect("memory erase ledger");
        let own = DatabaseId(self.id);
        let closed = family.closed_units(own);
        self.receipts.iter().filter_map(|(key, receipt)| {
            let frame = self.applied_frame(key, receipt, &family, &closed)?;
            Some((receipt.position(), frame))
        }).collect()
    }

    fn applied_frame(
        &self, key: &RetryIdentity, receipt: &MemoryReceipt,
        family: &purge::Family, closed: &BTreeSet<UnitDigest>,
    ) -> Option<HeldFrame> {
        if key.expired(self.retention.witnessed_lower()) { return None; }
        let MemoryReceipt::Comparable { commitment, recorded: Recorded::Applied { head, .. }, .. } = receipt else { return None };
        let visible = receipt.read(closed, |folded, since| family.reached_since(DatabaseId(self.id), folded, since));
        if matches!(visible, RetainedReceipt::Redacted { .. }) { return None; }
        Some(HeldFrame { head: *head, digest: *commitment, horizon: key.horizon() })
    }

    /// Never sign an inherited frame, a birth gap or a guessed coordinate.
    fn local_decision(&self, position: u64) -> Option<(i64, [u8; 32])> {
        if position == 0 || position < self.first_frame_position()? || position > self.head { return None; }
        if position >= self.retained_floor().0 { return self.local_retained_frame(position); }
        let (key, receipt) = self.receipts.iter().find(|(_, receipt)| receipt.position().0 == position)?;
        let family = self.erasures.lock().expect("memory erase ledger");
        let frame = self.applied_frame(key, receipt, &family, &family.closed_units(DatabaseId(self.id)))?;
        self.recorded_cut(frame.head).map(|cut| (cut.system_time.0, frame.digest))
    }

    pub fn local_commit(&self, position: u64) -> Option<Envelope> {
        let (time, digest) = self.local_decision(position)?;
        Some(self.local_envelope(position, 0, Some(time), digest))
    }

    pub fn local_restore(&self, position: u64) -> Option<Envelope> {
        if position < self.first_frame_position()? || position > self.head { return None; }
        let digest = self.local_restore_digest(position)?;
        let link = self.restore_history().find(|link| link.marker.0 == position)?;
        let cap = link.cap_time.map(|t| t.0);
        Some(self.local_envelope(position, if cap.is_some() { 1 } else { 2 }, cap, digest))
    }

    fn local_envelope(&self, position: u64, kind: u8, reading: Option<i64>, digest: [u8; 32]) -> Envelope {
        let key = self.local_key();
        let writer = Writer { database: self.id, public: key.public() };
        let mut seal = [[kind].as_slice(), &reading.unwrap_or_default().to_be_bytes(), &digest].concat();
        let signature = key.sign(&writer.message(position, &seal));
        seal.extend(signature);
        Envelope { digest, reading, writer: writer.public, seal }
    }

    /// Sign only the engine's own completed purge, never host-supplied bytes.
    pub fn attest_local_purge(&self, id: &[u8; 16], durable: bool) -> Option<(ErasureState, Vec<u8>)> {
        let status = if durable { self.durable_erase_status(id) } else { self.erase_status(id) }.ok()?;
        let message = self.local_writer().purge_message(id, &status)?;
        Some((status, self.local_key().sign(&message)))
    }
}
