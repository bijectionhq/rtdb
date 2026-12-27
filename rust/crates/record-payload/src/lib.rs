//! The erasable inner payload of a log frame, sealed as a unit of its database so that a puncture erases it.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use bytes::Bytes;
#[cfg(test)]
use rtdb_keys::keyrings::Keyring;
use rtdb_value::error::{Anomaly, Result};
use rtdb_history::lineage::{ForkBirthProof, fork_filter_digest, fork_filter_salt};
use rtdb_history::fork_scope::ForkScopeFilter;
use rtdb_frame_evidence::frame_header::{FrameAddress, FrameHeader, RestoredControlFields, RestoredRecordOpening, hiding_digest, record_leaf, restore_digest, restore_open_salt};
use rtdb_keys::names::UnitSeal;
use rtdb_format::page_layout::{Chunk, ChunkOf, PageLayout};
use rtdb_blob::{error::Error, key::ObjectKey};
use zeroize::Zeroizing;

use rtdb_unit_store::unit::{self, SealingKeyring};

pub mod errors;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_payload_step;
use record_payload_step::Framing;

// Keep one puncturable page. A second authenticated chunk separates the salt from an LZ4 block.
const MAX_COMPRESSED_INPUT: usize = 16 << 20;
const EXTRA_CHUNK_BUDGET: usize = 32;

pub struct RecordPayload(Zeroizing<Vec<u8>>);

impl RecordPayload {
    fn new(plaintext: &[u8], entropy: &dyn logkeeper_effects::Entropy) -> Result<Self> {
        let mut salt = Zeroizing::new([0; 32]);
        entropy.fill_bytes(&mut *salt).map_err(|_| rtdb_value::errors::entropy_failed())?;
        Ok(Self::with_salt(&salt, plaintext))
    }

    fn with_salt(salt: &[u8; 32], plaintext: &[u8]) -> Self {
        let mut bytes = Zeroizing::new(Vec::with_capacity(salt.len() + plaintext.len()));
        bytes.extend_from_slice(salt);
        bytes.extend_from_slice(plaintext);
        Self(bytes)
    }

    #[allow(clippy::expect_used, reason = "Each constructor puts the 32 bytes of the salt first.")]
    fn parts(&self) -> (&[u8; 32], &[u8]) {
        self.0.split_first_chunk().expect("a record payload begins with its salt")
    }

    pub fn plaintext(&self) -> &[u8] {
        self.parts().1
    }

    pub fn restore_open_salt(&self) -> [u8; 32] {
        restore_open_salt(self.salt())
    }

    pub fn restore_digest(&self, fields: &RestoredControlFields) -> Result<[u8; 32]> {
        restore_digest(&self.restore_open_salt(), fields)
    }

    pub fn restored_opening(&self, fields: RestoredControlFields) -> Result<RestoredRecordOpening> {
        if !fields.valid() {
            return Err(invalid_payload());
        }
        let salt = self.restore_open_salt();
        debug_assert_ne!(salt, *self.salt());
        Ok(RestoredRecordOpening { fields, salt })
    }

    pub fn fork_filter_salt(&self) -> [u8; 32] {
        fork_filter_salt(self.salt())
    }

    pub fn fork_filter_digest(&self, filter: &ForkScopeFilter) -> Result<[u8; 32]> {
        fork_filter_digest(&fork_filter_salt(self.salt()), filter)
    }

    pub fn leaf(&self) -> [u8; 32] {
        record_leaf(self.salt(), self.plaintext())
    }

    fn salt(&self) -> &[u8; 32] {
        self.parts().0
    }

    pub fn digest(&self) -> [u8; 32] {
        hiding_digest(self.salt(), self.plaintext())
    }

    fn compressed(&self) -> Option<Zeroizing<Vec<u8>>> {
        let body = self.plaintext();
        if !record_payload_step::compressible(body.len(), MAX_COMPRESSED_INPUT) { return None; }
        let room = record_payload_step::wire_length(lz4_flex::block::get_maximum_output_size(body.len()))?;
        let mut wire = Zeroizing::new(vec![0; room]);
        let (salt, rest) = wire.split_at_mut(32);
        let (length, block) = rest.split_at_mut(4);
        salt.copy_from_slice(self.salt());
        length.copy_from_slice(&(body.len() as u32).to_le_bytes());
        // A payload that does not compress is stored as it is.
        let size = lz4_flex::block::compress_into(body, block).ok()?;
        if !record_payload_step::saves_space(size, EXTRA_CHUNK_BUDGET, body.len()) { return None; }
        wire.truncate(record_payload_step::wire_length(size)?);
        Some(wire)
    }

    fn decode(chunks: usize, bytes: &[u8]) -> Result<Self> {
        let (salt, body) = bytes.split_first_chunk::<32>().ok_or_else(invalid_payload)?;
        match record_payload_step::framing(chunks).ok_or_else(invalid_payload)? {
            Framing::Plain => Ok(Self::with_salt(salt, body)),
            Framing::Compressed => Self::decompressed(salt, body),
        }
    }

    /// The payload of a compressed body, which states its plain length before its block.
    fn decompressed(salt: &[u8; 32], body: &[u8]) -> Result<Self> {
        let (stated, block) = body.split_first_chunk::<4>().ok_or_else(invalid_payload)?;
        let size = record_payload_step::body_length(u32::from_le_bytes(*stated), body.len(), MAX_COMPRESSED_INPUT)
            .ok_or_else(invalid_payload)?;
        let mut raw = Zeroizing::new(vec![0; record_payload_step::salted_length(size).ok_or_else(invalid_payload)?]);
        let (raw_salt, raw_body) = raw.split_at_mut(32);
        raw_salt.copy_from_slice(salt);
        let written = lz4_flex::block::decompress_into(block, raw_body).map_err(|_| invalid_payload())?;
        if !record_payload_step::is_whole(written, size) { return Err(invalid_payload()); }
        Ok(Self(raw))
    }

    fn seal(&self, keyring: &impl SealingKeyring, seal: UnitSeal, name: &ObjectKey) -> Result<Bytes> {
        let compressed = self.compressed();
        let chunk = |length| Chunk { length, of: ChunkOf::Page };
        let (wire, page) = match &compressed {
            Some(data) => (data, vec![chunk(32), chunk((data.len() - 32) as u32)]),
            None => (&self.0, vec![chunk(u32::try_from(self.0.len()).map_err(|_| invalid_payload())?)]),
        };
        let layout = PageLayout::new(vec![page])?;
        unit::seal(keyring, seal, name, &layout, wire)?.map_err(|_| expired_lease())
    }

    fn unseal(keyring: &impl SealingKeyring, name: &ObjectKey, bytes: &[u8]) -> Result<Option<Self>> {
        let framing = unit::UnitHeader::parse(name, bytes)?;
        let bytes = match unit::open_with_header(unit::Opening::Fresh(keyring), name, &framing, bytes) {
            Ok(bytes) => bytes,
            Err(Error::KeyPunctured { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Self::decode(framing.chunk_count(), &bytes).map(Some)
    }

    fn open(
        keyring: &impl SealingKeyring, name: &ObjectKey, bytes: &[u8], header: &FrameHeader, commit: &[u8; 32],
    ) -> Result<Option<Self>> {
        let Some(payload) = Self::unseal(keyring, name, bytes)? else { return Ok(None); };
        if header.digest() != payload.digest() || header.commitment(&payload.leaf())? != *commit {
            return Err(Anomaly::from_code(rtdb_frame_evidence::errors::PLAIN_COMMITMENT, "The decrypted record differs from its signed plaintext commitment"));
        }
        Ok(Some(payload))
    }
}

fn expired_lease() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_KEY_LEASE, "The log record key lease expired")
}

fn invalid_payload() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_PAYLOAD, "Invalid erasable log record payload")
}

/// The keyring unit a log frame's payload is sealed as: its database, stream, version and ordinal, never its log position
/// (SHARD-v1 §3 step 4, §11 F3). The name is the unit's associated data, so a payload opens only at the coordinates it
/// was sealed at, and its puncture erases that frame alone.
pub fn record_object(database: uuid::Uuid, address: FrameAddress) -> Result<ObjectKey> {
    let FrameAddress { stream, version, ordinal } = address;
    Ok(ObjectKey::new(format!("log-records/{}/{stream:08x}/{:016x}/{ordinal:08x}", database.simple(), version.0))?)
}

struct StagedForkFilter {
    salt: [u8; 32],
    filter: ForkScopeFilter,
}

// Keep each long-lived record writer's ordinal index bounded.
const RECORDS_PER_KEYRING: u16 = 4096;

struct RecordPublication {
    keys: std::sync::Arc<rtdb_keys::keyrings::PublicationKeys>,
    assignments: u16,
}

#[derive(Clone)]
pub struct RecordKeys {
    keys: std::sync::Arc<rtdb_keys::keyrings::UnitKeyrings>,
    lineage: rtdb_keys::names::LineageId,
    publication: std::sync::Arc<parking_lot::Mutex<RecordPublication>>,
    database: uuid::Uuid,
}

impl RecordKeys {
    pub fn new(keys: std::sync::Arc<rtdb_keys::keyrings::UnitKeyrings>, lineage: rtdb_keys::names::LineageId, database: uuid::Uuid) -> Self {
        let publication = RecordPublication {
            keys: std::sync::Arc::new(rtdb_keys::keyrings::PublicationKeys::new(keys.clone(), lineage)),
            assignments: 0,
        };
        Self { keys, lineage, publication: std::sync::Arc::new(parking_lot::Mutex::new(publication)), database }
    }

    pub fn payload(&self, plaintext: &[u8]) -> Result<RecordPayload> {
        RecordPayload::new(plaintext, self.keys.entropy().as_ref())
    }

    pub fn database(&self) -> uuid::Uuid { self.database }

    pub async fn seal(&self, address: FrameAddress, payload: &RecordPayload) -> Result<Bytes> {
        let name = record_object(self.database, address)?;
        for attempt in 0..2 {
            let publication = {
                let mut active = self.publication.lock();
                self.count_record(&mut active);
                active.keys.clone()
            };
            let assigned = publication.assign(&name).await?;
            match payload.seal(&assigned, assigned.seal, &name) {
                Ok(bytes) => return Ok(bytes),
                Err(error) if record_payload_step::seals_again(attempt, error.code == crate::errors::RECORD_KEY_LEASE) => {
                    self.replace_expired(&publication);
                }
                Err(error) => return Err(error),
            }
        }
        Err(expired_lease())
    }

    fn fresh_publication(&self) -> std::sync::Arc<rtdb_keys::keyrings::PublicationKeys> {
        std::sync::Arc::new(rtdb_keys::keyrings::PublicationKeys::new(self.keys.clone(), self.lineage))
    }

    /// Counts one more record under the active keyring, or under a new one where that has sealed as many as it may.
    fn count_record(&self, active: &mut RecordPublication) {
        if record_payload_step::is_spent(active.assignments, RECORDS_PER_KEYRING) {
            active.keys = self.fresh_publication();
        }
        active.assignments = record_payload_step::assigned_after(active.assignments, RECORDS_PER_KEYRING);
    }

    /// Takes a new keyring in the place of `expired`, unless another record has replaced it already.
    fn replace_expired(&self, expired: &std::sync::Arc<rtdb_keys::keyrings::PublicationKeys>) {
        let mut active = self.publication.lock();
        if std::sync::Arc::ptr_eq(&active.keys, expired) {
            active.keys = self.fresh_publication();
            active.assignments = 0;
        }
    }

    pub async fn stage_fork_filter(&self, address: FrameAddress, filter: &ForkScopeFilter) -> Result<([u8; 32], Bytes)> {
        let payload = self.payload(&filter.split_bytes()?)?;
        Ok((payload.fork_filter_digest(filter)?, self.seal(address, &payload).await?))
    }

    pub async fn open_staged_fork_filter(&self, address: FrameAddress, sealed: &[u8]) -> Result<Option<ForkBirthProof>> {
        let name = record_object(self.database, address)?;
        let seal = self.unit_seal(&name, sealed)?;
        let keys = self.keys.fresh_assignment(&name, seal).await?;
        Self::open_staged(&keys, &name, sealed)
    }

    /// The staged selection and committed birth share a leaf so record puncture erases both ciphertexts.
    pub async fn seal_fork_birth(
        &self, address: FrameAddress, filter: &ForkScopeFilter, staged: &[u8], plain: &[u8],
    ) -> Result<(RecordPayload, Bytes)> {
        let name = record_object(self.database, address)?;
        let seal = self.unit_seal(&name, staged)?;
        let assigned = self.keys.fresh_assignment(&name, seal).await?;
        let opening = Self::open_staged_raw(&assigned, &name, staged)?.ok_or_else(invalid_payload)?;
        if &opening.filter != filter { return Err(invalid_payload()); }
        let payload = RecordPayload::with_salt(&opening.salt, plain);
        let sealed = payload.seal(&assigned, seal, &name)?;
        Ok((payload, sealed))
    }

    fn open_staged_raw(keys: &impl SealingKeyring, name: &ObjectKey, sealed: &[u8]) -> Result<Option<StagedForkFilter>> {
        let Some(payload) = RecordPayload::unseal(keys, name, sealed)? else { return Ok(None); };
        Ok(Some(StagedForkFilter {
            salt: *payload.salt(),
            filter: ForkScopeFilter::from_split_bytes(payload.plaintext())?,
        }))
    }

    fn open_staged(keys: &impl SealingKeyring, name: &ObjectKey, sealed: &[u8]) -> Result<Option<ForkBirthProof>> {
        let Some(staged) = Self::open_staged_raw(keys, name, sealed)? else { return Ok(None); };
        Ok(Some(ForkBirthProof::new(staged.filter, fork_filter_salt(&staged.salt))))
    }

    /// Opens an unpunctured payload after the caller has checked the commitment against the signed batch.
    pub async fn open(&self, address: FrameAddress, header: &FrameHeader, commit: &[u8; 32], bytes: &[u8]) -> Result<Option<RecordPayload>> {
        let name = record_object(self.database, address)?;
        let seal = self.unit_seal(&name, bytes)?;
        let keys = match self.keys.fresh_assignment(&name, seal).await {
            Ok(keys) => keys,
            Err(Error::KeyPunctured { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        RecordPayload::open(&keys, &name, bytes, header, commit)
    }

    pub async fn puncture(&self, address: FrameAddress, bytes: &[u8]) -> Result<()> {
        let name = record_object(self.database, address)?;
        let seal = self.unit_seal(&name, bytes)?;
        Ok(self.keys.puncture_object(&name, seal).await?)
    }

    fn unit_seal(&self, name: &ObjectKey, bytes: &[u8]) -> Result<UnitSeal> {
        let header = unit::UnitHeader::parse(name, bytes)?;
        if !record_payload_step::is_record(header.seal.lineage == self.lineage, header.page_count()) { return Err(invalid_payload()); }
        Ok(header.seal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestRing(Keyring);

    impl SealingKeyring for TestRing {
        fn current(&self) -> Option<&Keyring> { Some(&self.0) }
    }

    #[test]
    fn a_payload_is_refused_where_no_salt_can_be_drawn() {
        struct Refuse;
        impl logkeeper_effects::Entropy for Refuse {
            fn fill_bytes(&self, _: &mut [u8]) -> std::result::Result<(), logkeeper_effects::EntropyFailed> {
                Err(logkeeper_effects::EntropyFailed)
            }
        }
        assert!(RecordPayload::new(b"body", &Refuse).is_err());
    }

    #[test]
    fn authenticated_chunk_count_distinguishes_raw_and_compressed_records() {
        let keys = TestRing(Keyring::new(rtdb_effects::system::entropy().as_ref()).unwrap());
        let name = ObjectKey::new("~objects/a/0").unwrap();
        let seal = UnitSeal { lineage: rtdb_keys::names::LineageId([3; 16]), keyring: [4; 16], object: 2 };
        for (body, chunks) in [(vec![], 1), (vec![0, 1], 1), (vec![1, 0], 1), (vec![7; 8192], 2)] {
            let payload = RecordPayload::with_salt(&[9; 32], &body);
            let sealed = payload.seal(&keys, seal, &name).unwrap();
            let header = unit::UnitHeader::parse(&name, &sealed).unwrap();
            assert_eq!(header.page_count(), 1);
            assert_eq!(header.chunk_count(), chunks);
            let wire = unit::open(&keys, &name, &sealed).unwrap();
            if chunks == 1 { assert_eq!(wire.as_ref(), payload.0.as_slice()); }
            else { assert!(sealed.len() < body.len()); }
            let opened = RecordPayload::unseal(&keys, &name, &sealed).unwrap().unwrap();
            assert_eq!(opened.plaintext(), body);
            assert_eq!(opened.digest(), payload.digest());
            assert_eq!(opened.leaf(), payload.leaf());
        }
    }

    #[test]
    fn rejects_invalid_record_framing_and_inconsistent_lz4_lengths() {
        let mut wire = RecordPayload::with_salt(&[0; 32], &[42; 4096]).compressed().unwrap();
        assert!(RecordPayload::decode(3, &wire).is_err());
        assert!(RecordPayload::decode(2, &wire[..35]).is_err());
        for size in [0u32, 4095, 4097, u32::MAX] {
            wire[32..36].copy_from_slice(&size.to_le_bytes());
            assert!(RecordPayload::decode(2, &wire).is_err());
        }
    }
}
