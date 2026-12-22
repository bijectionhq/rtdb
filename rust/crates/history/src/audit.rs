//! Keyless offline verification for opt-in read audit proofs (Item #6).
//!
//! **Cryptographic-erasure law.** No unsalted plaintext hash ever enters un-erased catalog pages or
//! `FrameHeader`s. Every row leaf, page commitment, and directory commitment is salted with a 32-byte
//! salt stored strictly inside the erasure-puncturable unit (the sealed `PageDirectory` for persisted
//! runs, or the sealed log record for live-tail rows). When a unit is cryptographically erased, its
//! salt is destroyed with the ciphertext, leaving un-erased commitments computationally hiding.
//!
//! **Zero overhead when disabled.** Normal reads never construct or transmit any type in this module.

use logkeeper_contract::IdentityVerifier;
use sha2::{Digest as _, Sha256};

use crate::{
    certificate::{Invalid, SealedFrame},
    fence_evidence::{FenceClaim, FencedCheckpoint},
    frame_header::{audit_row_salt, verify_record_opening},
    merkle::{self, Hash, RangeProof, TreeRoot},
};

/// Domain separator for a salted row leaf inside a persisted page or live batch Merkle tree.
pub const AUDIT_ROW_DOMAIN: &[u8] = b"rtdb/audit-row/v1\0";
/// Domain separator for a page leaf inside a `PageDirectory`'s audit Merkle tree.
pub const AUDIT_PAGE_DOMAIN: &[u8] = b"rtdb/audit-page/v1\0";
/// Domain separator for the salted `PageDirectory` commitment stored in `Publication.File.dir_commitment`.
pub const AUDIT_DIR_DOMAIN: &[u8] = b"rtdb/audit-dir/v1\0";

/// Protobuf field tag for `optional bytes dir_commitment = 13` in `rtdb.fold.catalog.Publication.File`:
/// `(13 << 3) | 2 = 0x6a`, followed by length `32 = 0x20`.
pub const PUBLICATION_DIR_COMMITMENT_PREFIX: [u8; 2] = [(13 << 3) | 2, 32];

/// Canonical row byte format version.
pub const CANONICAL_ROW_VERSION: u8 = 1;

/// Computes the salted RFC 6962 leaf hash of one canonical row at `row_index`.
pub fn audit_row_leaf(salt: &[u8; 32], row_index: u32, canonical_row_bytes: &[u8]) -> Hash {
    let mut payload = Vec::with_capacity(32 + 4 + canonical_row_bytes.len());
    payload.extend_from_slice(salt);
    payload.extend_from_slice(&row_index.to_be_bytes());
    payload.extend_from_slice(canonical_row_bytes);
    merkle::leaf_hash(AUDIT_ROW_DOMAIN, &payload)
}

/// Computes the RFC 6962 leaf hash of one page entry inside a `PageDirectory`'s audit tree.
pub fn audit_page_leaf(page_index: u32, page_digest: &[u8; 32], page_salt: &[u8; 32], row_root: &TreeRoot) -> Hash {
    let mut payload = Vec::with_capacity(4 + 32 + 32 + 40);
    payload.extend_from_slice(&page_index.to_be_bytes());
    payload.extend_from_slice(page_digest);
    payload.extend_from_slice(page_salt);
    row_root.encode_into(&mut payload);
    merkle::leaf_hash(AUDIT_PAGE_DOMAIN, &payload)
}

/// Computes the salted commitment to a `PageDirectory`'s audit Merkle tree (`dir_tree`).
/// Stored in `Publication.File.dir_commitment`; hiding whenever `dir_salt` is erased.
pub fn audit_dir_commitment(dir_salt: &[u8; 32], dir_tree: &TreeRoot) -> Hash {
    let mut hash = Sha256::new_with_prefix(AUDIT_DIR_DOMAIN);
    hash.update(dir_salt);
    hash.update(dir_tree.root);
    hash.update(dir_tree.size.to_be_bytes());
    hash.finalize().into()
}

/// SHA-256 of arbitrary catalog page bytes.
pub fn catalog_page_digest(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}

/// Canonical deterministic encoder for a row's logical contents, shared across storage flush (`rtdb-format`),
/// serving (`rtdb-database`), and client offline audit verification (`rtdb-adapter-api`).
///
/// Unification rules ensuring storage `EventBatch` (which carries no `TableDef`) and wire `Row`
/// produce byte-for-byte identical canonical bytes:
/// - `Binary` and `Id` both use tag `6`.
/// - `Point { lon, lat }` encodes identically to `Struct` with sorted fields `"lat"` (F64) and `"lon"` (F64).
/// - Null declared columns and null struct fields are omitted.
/// - `ValidTime::ALWAYS` / `Interval::ALL` encode as `(valid_from = i64::MIN, valid_to = None)`.
/// - `_units` are deduplicated and sorted lexicographically.
#[derive(Clone, Debug, Default)]
pub struct CanonicalRowEncoder {
    bytes: Vec<u8>,
}

const VALUE_TAG_NULL: u8 = 0;
const VALUE_TAG_BOOL: u8 = 1;
const VALUE_TAG_INT64: u8 = 2;
const VALUE_TAG_FLOAT64: u8 = 3;
const VALUE_TAG_DECIMAL: u8 = 4;
const VALUE_TAG_UTF8: u8 = 5;
const VALUE_TAG_BINARY: u8 = 6;
const VALUE_TAG_TIMESTAMP: u8 = 7;
const VALUE_TAG_FLOAT32: u8 = 8;
const VALUE_TAG_LIST: u8 = 9;
const VALUE_TAG_STRUCT: u8 = 10;

impl CanonicalRowEncoder {
    pub fn new() -> Self {
        Self { bytes: vec![CANONICAL_ROW_VERSION] }
    }

    pub fn write_header(
        &mut self,
        id: &[u8],
        place: &[u8],
        units: &[&[u8]],
        valid_from: i64,
        valid_to: Option<i64>,
        expires: Option<i64>,
        origin: u64,
    ) {
        self.write_bytes(id);
        self.write_bytes(place);
        let mut sorted_units: Vec<&[u8]> = units.to_vec();
        sorted_units.sort_unstable();
        sorted_units.dedup();
        self.write_u32(sorted_units.len());
        for unit in sorted_units {
            self.write_bytes(unit);
        }
        self.bytes.extend_from_slice(&valid_from.to_be_bytes());
        self.write_opt_i64(valid_to);
        self.write_opt_i64(expires);
        self.bytes.extend_from_slice(&origin.to_be_bytes());
    }

    pub fn write_column_count(&mut self, count: usize) {
        self.write_u32(count);
    }

    pub fn write_column_name(&mut self, name: &str) {
        self.write_bytes(name.as_bytes());
    }

    pub fn write_null(&mut self) {
        self.bytes.push(VALUE_TAG_NULL);
    }

    pub fn write_bool(&mut self, value: bool) {
        self.bytes.push(VALUE_TAG_BOOL);
        self.bytes.push(u8::from(value));
    }

    pub fn write_i64(&mut self, value: i64) {
        self.bytes.push(VALUE_TAG_INT64);
        self.bytes.extend_from_slice(&value.to_be_bytes());
    }

    pub fn write_f64(&mut self, value: f64) {
        self.bytes.push(VALUE_TAG_FLOAT64);
        let bits = if value.is_nan() { f64::NAN.to_bits() } else { value.to_bits() };
        self.bytes.extend_from_slice(&bits.to_be_bytes());
    }

    pub fn write_f32(&mut self, value: f32) {
        self.bytes.push(VALUE_TAG_FLOAT32);
        let bits = if value.is_nan() { f32::NAN.to_bits() } else { value.to_bits() };
        self.bytes.extend_from_slice(&bits.to_be_bytes());
    }

    pub fn write_decimal(&mut self, scale: u8, unscaled: i128) {
        self.bytes.push(VALUE_TAG_DECIMAL);
        self.bytes.push(scale);
        self.bytes.extend_from_slice(&unscaled.to_be_bytes());
    }

    pub fn write_utf8(&mut self, value: &str) {
        self.bytes.push(VALUE_TAG_UTF8);
        self.write_bytes(value.as_bytes());
    }

    pub fn write_binary(&mut self, value: &[u8]) {
        self.bytes.push(VALUE_TAG_BINARY);
        self.write_bytes(value);
    }

    pub fn write_timestamp(&mut self, micros: i64) {
        self.bytes.push(VALUE_TAG_TIMESTAMP);
        self.bytes.extend_from_slice(&micros.to_be_bytes());
    }

    pub fn write_vector(&mut self, values: &[f32]) {
        self.bytes.push(VALUE_TAG_LIST);
        self.write_u32(values.len());
        for &value in values {
            self.write_f32(value);
        }
    }

    pub fn write_point(&mut self, lon: f64, lat: f64) {
        self.begin_struct(2);
        self.write_column_name("lat");
        self.write_f64(lat);
        self.write_column_name("lon");
        self.write_f64(lon);
    }

    pub fn begin_list(&mut self, len: usize) {
        self.bytes.push(VALUE_TAG_LIST);
        self.write_u32(len);
    }

    pub fn begin_struct(&mut self, len: usize) {
        self.bytes.push(VALUE_TAG_STRUCT);
        self.write_u32(len);
    }

    pub fn finish(self) -> Vec<u8> {
        self.bytes
    }

    fn write_u32(&mut self, len: usize) {
        let len = u32::try_from(len).expect("canonical row length fits u32");
        self.bytes.extend_from_slice(&len.to_be_bytes());
    }

    fn write_bytes(&mut self, data: &[u8]) {
        self.write_u32(data.len());
        self.bytes.extend_from_slice(data);
    }

    fn write_opt_i64(&mut self, value: Option<i64>) {
        match value {
            None => self.bytes.push(0),
            Some(v) => {
                self.bytes.push(1);
                self.bytes.extend_from_slice(&v.to_be_bytes());
            }
        }
    }
}

/// Optional opening of a sealed log record's salt and plaintext against its `SealedFrame` opening.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordOpening {
    pub record_salt: [u8; 32],
    pub record_plaintext: Vec<u8>,
    /// Byte offset inside `record_plaintext` where a 32-byte commitment (e.g., `top_digest`) appears.
    pub commitment_offset: Option<u32>,
}

/// Keyless proof linking a `PageDirectory`'s salted `dir_commitment` through `Publication.File`,
/// `LeafPage`, `TablePage`, `TopPage`, and optionally an authenticated `RootPublish` `SealedFrame`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogPathProof {
    pub file_descriptor_bytes: Vec<u8>,
    /// Byte offset in `file_descriptor_bytes` of `[0x6a, 0x20] || dir_commitment`.
    pub dir_commitment_offset: u32,
    pub leaf_page_bytes: Vec<u8>,
    /// Byte offset in `leaf_page_bytes` where `file_descriptor_bytes` appears.
    pub file_in_leaf_offset: u32,
    pub table_page_bytes: Vec<u8>,
    /// Byte offset in `table_page_bytes` where `sha256(leaf_page_bytes)` appears.
    pub leaf_digest_in_table_offset: u32,
    pub top_page_bytes: Vec<u8>,
    /// Byte offset in `top_page_bytes` where `sha256(table_page_bytes)` appears.
    pub table_digest_in_top_offset: u32,
    pub top_digest: [u8; 32],
    /// Optional `RootPublish` frame committing to `top_digest` at or before the read cut.
    pub root_publish_frame: Option<Box<SealedFrame>>,
    /// Optional opening of the `RootPublish` log record containing `top_digest`.
    pub root_publish_opening: Option<RecordOpening>,
}

/// Proof that a returned persisted row is included at `row_index` in `page_index` of an authenticated
/// `PageDirectory` reachable from a catalog root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageRowProof {
    pub row_index: u32,
    pub page_salt: [u8; 32],
    pub row_root: TreeRoot,
    pub row_proof: RangeProof,
    pub page_index: u32,
    pub page_digest: [u8; 32],
    pub dir_salt: [u8; 32],
    pub dir_tree: TreeRoot,
    pub dir_proof: RangeProof,
    pub catalog_path: CatalogPathProof,
}

/// Proof that a returned live-tail row is included in the authenticated `_origin` log frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveRowProof {
    pub row_index: u32,
    pub row_salt: [u8; 32],
    pub row_root: TreeRoot,
    pub row_proof: RangeProof,
    pub origin_frame: Box<SealedFrame>,
    /// Optional opening of the originating log record, binding `row_salt == audit_row_salt(&record_salt)`.
    pub record_opening: Option<RecordOpening>,
}

/// Per-row audit proof: either backed by a persisted run's `PageDirectory` + catalog path, or by a live-tail frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowAuditProof {
    Persisted(PageRowProof),
    Live(LiveRowProof),
}

/// One returned row's coordinates and its corresponding audit proof.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexedRowAuditProof {
    pub answer_index: u32,
    pub row_ordinal: u32,
    pub proof: RowAuditProof,
}

/// Optional keeper quorum anchor verifying a fenced checkpoint bound to a writer epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuorumAnchor {
    pub claim: FenceClaim,
    pub writer_epoch: u64,
    pub checkpoint_bytes: Vec<u8>,
}

/// Full opt-in audit evidence attached to a `ReadPage` when `require_audit_proof = true`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadAuditEvidence {
    pub cut_frame: Option<Box<SealedFrame>>,
    pub quorum_anchor: Option<QuorumAnchor>,
    pub row_proofs: Vec<IndexedRowAuditProof>,
}

/// One returned row supplied by the client to [`verify_read_audit`].
#[derive(Clone, Copy, Debug)]
pub struct ReturnedRowAudit<'a> {
    pub answer_index: u32,
    pub row_ordinal: u32,
    pub origin_version: u64,
    pub canonical_bytes: &'a [u8],
}

/// Summary established by keyless offline audit verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedAudit {
    pub cut_version: u64,
    pub cut_at: u64,
    pub database: [u8; 16],
    pub verified_rows: usize,
    pub persisted_rows: usize,
    pub live_rows: usize,
    pub quorum_verified: bool,
}

fn contains_at(haystack: &[u8], offset: u32, needle: &[u8]) -> bool {
    let start = offset as usize;
    let Some(end) = start.checked_add(needle.len()) else { return false };
    haystack.get(start..end) == Some(needle)
}

fn verify_catalog_path(
    path: &CatalogPathProof,
    expected_dir_commitment: &[u8; 32],
    database: [u8; 16],
    cut_version: u64,
) -> Result<(), Invalid> {
    let mut field = [0u8; 34];
    field[..2].copy_from_slice(&PUBLICATION_DIR_COMMITMENT_PREFIX);
    field[2..].copy_from_slice(expected_dir_commitment);
    if !contains_at(&path.file_descriptor_bytes, path.dir_commitment_offset, &field) {
        return Err(Invalid::Seal);
    }
    if path.file_descriptor_bytes.is_empty()
        || !contains_at(&path.leaf_page_bytes, path.file_in_leaf_offset, &path.file_descriptor_bytes)
    {
        return Err(Invalid::Seal);
    }
    let leaf_digest = catalog_page_digest(&path.leaf_page_bytes);
    if !contains_at(&path.table_page_bytes, path.leaf_digest_in_table_offset, &leaf_digest) {
        return Err(Invalid::Seal);
    }
    let table_digest = catalog_page_digest(&path.table_page_bytes);
    if !contains_at(&path.top_page_bytes, path.table_digest_in_top_offset, &table_digest) {
        return Err(Invalid::Seal);
    }
    if catalog_page_digest(&path.top_page_bytes) != path.top_digest {
        return Err(Invalid::Seal);
    }
    if let Some(frame) = &path.root_publish_frame {
        let opened = frame.open()?;
        if opened.database != database {
            return Err(Invalid::Identity);
        }
        if opened.version > cut_version {
            return Err(Invalid::Seal);
        }
        if let Some(opening) = &path.root_publish_opening {
            if !verify_record_opening(&frame.opening, &opening.record_salt, &opening.record_plaintext) {
                return Err(Invalid::Seal);
            }
            if let Some(offset) = opening.commitment_offset
                && !contains_at(&opening.record_plaintext, offset, &path.top_digest)
            {
                return Err(Invalid::Seal);
            }
        }
    } else if path.root_publish_opening.is_some() {
        return Err(Invalid::Malformed);
    }
    Ok(())
}

/// Pure keyless offline verifier for an audited read reply.
///
/// Verifies every returned row's canonical bytes against its salted Merkle inclusion proof,
/// `PageDirectory` commitment, catalog page chain (`LeafPage` -> `TablePage` -> `TopPage`),
/// `RootPublish` / `_origin` `SealedFrame` signatures, cut anchor `SealedFrame`, and optional
/// keeper quorum `FencedCheckpoint` without any storage keys or network access.
pub fn verify_read_audit(
    evidence: &ReadAuditEvidence,
    database: [u8; 16],
    cut_version: u64,
    returned_rows: &[ReturnedRowAudit<'_>],
    keepers: Option<&dyn IdentityVerifier>,
) -> Result<VerifiedAudit, Invalid> {
    let cut_at = if cut_version > 0 {
        let frame = evidence.cut_frame.as_deref().ok_or(Invalid::Downgrade)?;
        let opened = frame.open()?;
        if opened.database != database {
            return Err(Invalid::Identity);
        }
        if opened.version != cut_version {
            return Err(Invalid::SingleLog);
        }
        opened.at
    } else if let Some(frame) = evidence.cut_frame.as_deref() {
        let opened = frame.open()?;
        if opened.database != database {
            return Err(Invalid::Identity);
        }
        if opened.version != 0 {
            return Err(Invalid::SingleLog);
        }
        opened.at
    } else {
        0
    };

    let quorum_verified = if let Some(anchor) = &evidence.quorum_anchor {
        if anchor.claim.database != database {
            return Err(Invalid::Identity);
        }
        let fenced = FencedCheckpoint::bind(anchor.claim, anchor.writer_epoch, &anchor.checkpoint_bytes)?;
        if let Some(verifier) = keepers {
            fenced
                .into_checkpoint()
                .verify_evidence(verifier)
                .map_err(|_| Invalid::Seal)?;
            true
        } else {
            false
        }
    } else {
        false
    };

    if evidence.row_proofs.len() != returned_rows.len() {
        return Err(Invalid::Downgrade);
    }

    let mut persisted_rows = 0usize;
    let mut live_rows = 0usize;

    for (indexed, row) in evidence.row_proofs.iter().zip(returned_rows.iter()) {
        if indexed.answer_index != row.answer_index || indexed.row_ordinal != row.row_ordinal {
            return Err(Invalid::Malformed);
        }
        match &indexed.proof {
            RowAuditProof::Persisted(proof) => {
                if proof.row_proof.first != u64::from(proof.row_index) {
                    return Err(Invalid::Seal);
                }
                let row_leaf = audit_row_leaf(&proof.page_salt, proof.row_index, row.canonical_bytes);
                if !proof.row_proof.verifies(&[row_leaf], &proof.row_root) {
                    return Err(Invalid::Seal);
                }
                if proof.dir_proof.first != u64::from(proof.page_index) {
                    return Err(Invalid::Seal);
                }
                let page_leaf = audit_page_leaf(proof.page_index, &proof.page_digest, &proof.page_salt, &proof.row_root);
                if !proof.dir_proof.verifies(&[page_leaf], &proof.dir_tree) {
                    return Err(Invalid::Seal);
                }
                let dir_commitment = audit_dir_commitment(&proof.dir_salt, &proof.dir_tree);
                verify_catalog_path(&proof.catalog_path, &dir_commitment, database, cut_version)?;
                persisted_rows += 1;
            }
            RowAuditProof::Live(proof) => {
                let opened = proof.origin_frame.open()?;
                if opened.database != database {
                    return Err(Invalid::Identity);
                }
                if opened.version != row.origin_version || opened.version > cut_version {
                    return Err(Invalid::Seal);
                }
                if proof.row_proof.first != u64::from(proof.row_index) {
                    return Err(Invalid::Seal);
                }
                let row_leaf = audit_row_leaf(&proof.row_salt, proof.row_index, row.canonical_bytes);
                if !proof.row_proof.verifies(&[row_leaf], &proof.row_root) {
                    return Err(Invalid::Seal);
                }
                if let Some(opening) = &proof.record_opening {
                    if !verify_record_opening(&proof.origin_frame.opening, &opening.record_salt, &opening.record_plaintext) {
                        return Err(Invalid::Seal);
                    }
                    if audit_row_salt(&opening.record_salt) != proof.row_salt {
                        return Err(Invalid::Seal);
                    }
                    if let Some(offset) = opening.commitment_offset
                        && !contains_at(&opening.record_plaintext, offset, &proof.row_root.root)
                    {
                        return Err(Invalid::Seal);
                    }
                }
                live_rows += 1;
            }
        }
    }

    Ok(VerifiedAudit {
        cut_version,
        cut_at,
        database,
        verified_rows: returned_rows.len(),
        persisted_rows,
        live_rows,
        quorum_verified,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, hiding_digest, record_leaf};
    use logkeeper_contract::{
        BatchSeal, CellId, DbId, DbRef, DomainId, FeedKey, IdentitySignature, KeeperId, LOG_FORMAT, Lsn, Member,
        NodeId, PlainBatch, PoolId, PoolName, Predecessor, SegmentGenesis, Signer, Zone, chain_base, plain_root,
    };
    use rtdb_value::timestamp::Timestamp;

    fn test_db() -> [u8; 16] {
        [0x42; 16]
    }

    fn make_sealed_frame(
        database: [u8; 16],
        version: u64,
        record_salt: [u8; 32],
        record_plaintext: &[u8],
    ) -> SealedFrame {
        let signer = Signer::from_seed(&[1; 32]);
        let db_id = DbId(u128::from_be_bytes(database));
        let genesis = SegmentGenesis {
            writer_binding: IdentitySignature::new(Vec::new(), logkeeper_contract::ED25519, Vec::new()).unwrap(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            db: DbRef {
                cell: CellId::new("test-cell").unwrap(),
                pool: PoolId::new(DomainId::new("domain").unwrap(), PoolName::new("test-pool").unwrap()),
                db: db_id,
            },
            feed_key: FeedKey::for_database(db_id),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3)
                .map(|n| Member { keeper: KeeperId(n), zone: Zone::new(format!("euw1-az{n}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(n)) })
                .collect(),
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        };
        let digest = hiding_digest(&record_salt, record_plaintext);
        let leaf = record_leaf(&record_salt, record_plaintext);
        let header = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(),
            idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(Timestamp(1_700_000_000_000_000)),
            coordinates: FrameCoordinates::aligned(0),
            digest,
            commitment: None,
        });
        let opening = FrameOpening { header, record_leaf: leaf };
        let commit = opening.commitment().unwrap();
        let at = Lsn(version);
        let root = plain_root(at, [commit].into_iter()).unwrap();
        let chain = chain_base(genesis.id());
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), at, Lsn(version - 1), chain, chain, root, at);
        let path = PlainBatch::new(seal, vec![commit]).unwrap().path(at).unwrap();
        SealedFrame { genesis, seal, opening, path }
    }

    fn canonical_sample_row(id: &[u8], value: i64, origin: u64) -> Vec<u8> {
        let mut enc = CanonicalRowEncoder::new();
        enc.write_header(id, b"place-a", &[b"u1"], i64::MIN, None, None, origin);
        enc.write_column_count(1);
        enc.write_column_name("v");
        enc.write_i64(value);
        enc.finish()
    }

    fn build_persisted_proof(
        database: [u8; 16],
        cut_version: u64,
        row_bytes: &[u8],
    ) -> PageRowProof {
        let page_salt = [0x11; 32];
        let row0 = canonical_sample_row(b"r0", 10, 1);
        let leaves = vec![
            audit_row_leaf(&page_salt, 0, &row0),
            audit_row_leaf(&page_salt, 1, row_bytes),
        ];
        let row_root = TreeRoot::of(&leaves);
        let row_proof = RangeProof::prove(&leaves, 1, 1).unwrap();

        let page_digest = [0x22; 32];
        let page_leaf = audit_page_leaf(0, &page_digest, &page_salt, &row_root);
        let dir_tree = TreeRoot::of(&[page_leaf]);
        let dir_proof = RangeProof::prove(&[page_leaf], 0, 1).unwrap();
        let dir_salt = [0x33; 32];
        let dir_commitment = audit_dir_commitment(&dir_salt, &dir_tree);

        let mut file_descriptor_bytes = vec![0x08, 0x01];
        let dir_commitment_offset = file_descriptor_bytes.len() as u32;
        file_descriptor_bytes.extend_from_slice(&PUBLICATION_DIR_COMMITMENT_PREFIX);
        file_descriptor_bytes.extend_from_slice(&dir_commitment);

        let mut leaf_page_bytes = b"LEAF-HDR".to_vec();
        let file_in_leaf_offset = leaf_page_bytes.len() as u32;
        leaf_page_bytes.extend_from_slice(&file_descriptor_bytes);

        let leaf_digest = catalog_page_digest(&leaf_page_bytes);
        let mut table_page_bytes = b"TBL-HDR".to_vec();
        let leaf_digest_in_table_offset = table_page_bytes.len() as u32;
        table_page_bytes.extend_from_slice(&leaf_digest);

        let table_digest = catalog_page_digest(&table_page_bytes);
        let mut top_page_bytes = b"TOP-HDR".to_vec();
        let table_digest_in_top_offset = top_page_bytes.len() as u32;
        top_page_bytes.extend_from_slice(&table_digest);
        let top_digest = catalog_page_digest(&top_page_bytes);

        let root_salt = [0x44; 32];
        let mut root_plaintext = b"ROOT-PUBLISH:".to_vec();
        let commitment_offset = root_plaintext.len() as u32;
        root_plaintext.extend_from_slice(&top_digest);
        let root_frame = make_sealed_frame(database, cut_version - 1, root_salt, &root_plaintext);

        PageRowProof {
            row_index: 1,
            page_salt,
            row_root,
            row_proof,
            page_index: 0,
            page_digest,
            dir_salt,
            dir_tree,
            dir_proof,
            catalog_path: CatalogPathProof {
                file_descriptor_bytes,
                dir_commitment_offset,
                leaf_page_bytes,
                file_in_leaf_offset,
                table_page_bytes,
                leaf_digest_in_table_offset,
                top_page_bytes,
                table_digest_in_top_offset,
                top_digest,
                root_publish_frame: Some(Box::new(root_frame)),
                root_publish_opening: Some(RecordOpening {
                    record_salt: root_salt,
                    record_plaintext: root_plaintext,
                    commitment_offset: Some(commitment_offset),
                }),
            },
        }
    }

    fn build_live_proof(database: [u8; 16], origin_version: u64, row_bytes: &[u8]) -> LiveRowProof {
        let record_salt = [0x55; 32];
        let row_salt = audit_row_salt(&record_salt);
        let leaf = audit_row_leaf(&row_salt, 0, row_bytes);
        let row_root = TreeRoot::of(&[leaf]);
        let row_proof = RangeProof::prove(&[leaf], 0, 1).unwrap();
        let mut record_plaintext = b"LIVE-TX:".to_vec();
        let commitment_offset = record_plaintext.len() as u32;
        record_plaintext.extend_from_slice(&row_root.root);
        let origin_frame = make_sealed_frame(database, origin_version, record_salt, &record_plaintext);
        LiveRowProof {
            row_index: 0,
            row_salt,
            row_root,
            row_proof,
            origin_frame: Box::new(origin_frame),
            record_opening: Some(RecordOpening {
                record_salt,
                record_plaintext,
                commitment_offset: Some(commitment_offset),
            }),
        }
    }

    #[test]
    fn verifies_persisted_and_live_rows_keyless_offline() {
        let db = test_db();
        let cut_version = 5;
        let persisted_row = canonical_sample_row(b"r1", 42, 2);
        let live_row = canonical_sample_row(b"r2", 99, 5);
        let cut_frame = make_sealed_frame(db, cut_version, [0x77; 32], b"cut-record");
        let evidence = ReadAuditEvidence {
            cut_frame: Some(Box::new(cut_frame)),
            quorum_anchor: None,
            row_proofs: vec![
                IndexedRowAuditProof {
                    answer_index: 0,
                    row_ordinal: 0,
                    proof: RowAuditProof::Persisted(build_persisted_proof(db, cut_version, &persisted_row)),
                },
                IndexedRowAuditProof {
                    answer_index: 0,
                    row_ordinal: 1,
                    proof: RowAuditProof::Live(build_live_proof(db, 5, &live_row)),
                },
            ],
        };
        let rows = [
            ReturnedRowAudit { answer_index: 0, row_ordinal: 0, origin_version: 2, canonical_bytes: &persisted_row },
            ReturnedRowAudit { answer_index: 0, row_ordinal: 1, origin_version: 5, canonical_bytes: &live_row },
        ];
        let verified = verify_read_audit(&evidence, db, cut_version, &rows, None).unwrap();
        assert_eq!(verified.cut_version, 5);
        assert_eq!(verified.verified_rows, 2);
        assert_eq!(verified.persisted_rows, 1);
        assert_eq!(verified.live_rows, 1);
        assert!(!verified.quorum_verified);
    }

    #[test]
    fn rejects_tampering_at_every_layer() {
        let db = test_db();
        let cut_version = 5;
        let persisted_row = canonical_sample_row(b"r1", 42, 2);
        let live_row = canonical_sample_row(b"r2", 99, 5);
        let cut_frame = make_sealed_frame(db, cut_version, [0x77; 32], b"cut-record");
        let base = ReadAuditEvidence {
            cut_frame: Some(Box::new(cut_frame)),
            quorum_anchor: None,
            row_proofs: vec![
                IndexedRowAuditProof {
                    answer_index: 0,
                    row_ordinal: 0,
                    proof: RowAuditProof::Persisted(build_persisted_proof(db, cut_version, &persisted_row)),
                },
                IndexedRowAuditProof {
                    answer_index: 0,
                    row_ordinal: 1,
                    proof: RowAuditProof::Live(build_live_proof(db, 5, &live_row)),
                },
            ],
        };
        let rows = [
            ReturnedRowAudit { answer_index: 0, row_ordinal: 0, origin_version: 2, canonical_bytes: &persisted_row },
            ReturnedRowAudit { answer_index: 0, row_ordinal: 1, origin_version: 5, canonical_bytes: &live_row },
        ];

        // 1. Tampered returned row byte
        let mut bad_row = persisted_row.clone();
        *bad_row.last_mut().unwrap() ^= 1;
        let bad_rows = [
            ReturnedRowAudit { canonical_bytes: &bad_row, ..rows[0] },
            rows[1],
        ];
        assert!(verify_read_audit(&base, db, cut_version, &bad_rows, None).is_err());

        // 2. Tampered row index
        let mut bad = base.clone();
        if let RowAuditProof::Persisted(p) = &mut bad.row_proofs[0].proof {
            p.row_index = 0;
        }
        assert!(verify_read_audit(&bad, db, cut_version, &rows, None).is_err());

        // 3. Tampered page digest
        let mut bad = base.clone();
        if let RowAuditProof::Persisted(p) = &mut bad.row_proofs[0].proof {
            p.page_digest[0] ^= 1;
        }
        assert!(verify_read_audit(&bad, db, cut_version, &rows, None).is_err());

        // 4. Tampered catalog leaf page
        let mut bad = base.clone();
        if let RowAuditProof::Persisted(p) = &mut bad.row_proofs[0].proof {
            p.catalog_path.leaf_page_bytes[0] ^= 1;
        }
        assert!(verify_read_audit(&bad, db, cut_version, &rows, None).is_err());

        // 5. Tampered catalog table page
        let mut bad = base.clone();
        if let RowAuditProof::Persisted(p) = &mut bad.row_proofs[0].proof {
            p.catalog_path.table_page_bytes[0] ^= 1;
        }
        assert!(verify_read_audit(&bad, db, cut_version, &rows, None).is_err());

        // 6. Tampered catalog top page
        let mut bad = base.clone();
        if let RowAuditProof::Persisted(p) = &mut bad.row_proofs[0].proof {
            p.catalog_path.top_page_bytes[0] ^= 1;
        }
        assert!(verify_read_audit(&bad, db, cut_version, &rows, None).is_err());

        // 7. Tampered cut frame seal
        let mut bad = base.clone();
        bad.cut_frame.as_mut().unwrap().seal.signature.0[0] ^= 1;
        assert!(verify_read_audit(&bad, db, cut_version, &rows, None).is_err());

        // 8. Tampered live origin frame seal
        let mut bad = base.clone();
        if let RowAuditProof::Live(l) = &mut bad.row_proofs[1].proof {
            l.origin_frame.seal.signature.0[0] ^= 1;
        }
        assert!(verify_read_audit(&bad, db, cut_version, &rows, None).is_err());

        // 9. Missing proof count (downgrade)
        let mut bad = base.clone();
        bad.row_proofs.pop();
        assert_eq!(verify_read_audit(&bad, db, cut_version, &rows, None), Err(Invalid::Downgrade));
    }

    #[test]
    fn salted_commitments_hide_identical_plaintext_under_fresh_salts() {
        let row = canonical_sample_row(b"secret", 7, 1);
        let l1 = audit_row_leaf(&[1; 32], 0, &row);
        let l2 = audit_row_leaf(&[2; 32], 0, &row);
        assert_ne!(l1, l2);
        let t1 = TreeRoot::of(&[l1]);
        let c1 = audit_dir_commitment(&[3; 32], &t1);
        let c2 = audit_dir_commitment(&[4; 32], &t1);
        assert_ne!(c1, c2);
    }
}
