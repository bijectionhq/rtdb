//! Offline check of the proofs of an audited read. No server sends such proofs today: it refuses the request for them.
//!
//! The check answers only when every returned row is bound to a frame whose writer the cell certified. What a proof lacks is
//! no field that may be absent: an opening, its offset and the frame that published a root are parts of the types here.
//!
//! What an accepted answer shows: each row was written, or stood in a published file, at or before the cut. It does not show
//! that a row is still current or that none is missing, and it names neither the table nor the request.
//!
//! What stays open: the sender names the place of a root inside a record. A user who can put 32 chosen bytes into a record
//! can therefore let them stand for a root.
//!
//! Every row leaf, page commitment and directory commitment is salted, and the salt lies in the unit that an erase destroys.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod placed;

use bound_step::{
    Shows, anchor_for_database, anchor_holds, canonical_f32_bits, canonical_f64_bits, catalog_path_links_ok,
    frame_shows, proof_starts_at, proves_every_row, row_matches_slot,
};
use placed::contains_at;
use logkeeper_contract::EvidenceVerifier;
use rtdb_value::codec::image;
use sha2::{Digest as _, Sha256};

use {crate::{certificate::{Invalid, OpenedFrame, SealedFrame}, fence_evidence::{FenceClaim, VerifiedFence}, frame_header::{audit_row_salt, verify_record_opening}, writer_evidence::admit_segment}, rtdb_history::merkle::{self, Hash, RangeProof, TreeRoot, stored::{DirectoryCommitment, PageLeaf, RowLeaf}}};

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
    let mut payload = image(&RowLeaf { salt: *salt, row: row_index });
    payload.extend_from_slice(canonical_row_bytes);
    merkle::leaf_hash(AUDIT_ROW_DOMAIN, &payload)
}

/// Computes the RFC 6962 leaf hash of one page entry inside a `PageDirectory`'s audit tree.
pub fn audit_page_leaf(page_index: u32, page_digest: &[u8; 32], page_salt: &[u8; 32], row_root: &TreeRoot) -> Hash {
    let leaf = PageLeaf { page: page_index, digest: *page_digest, salt: *page_salt, rows: *row_root };
    merkle::leaf_hash(AUDIT_PAGE_DOMAIN, &image(&leaf))
}

/// Computes the salted commitment to a `PageDirectory`'s audit Merkle tree (`dir_tree`).
/// Stored in `Publication.File.dir_commitment`; hiding whenever `dir_salt` is erased.
pub fn audit_dir_commitment(dir_salt: &[u8; 32], dir_tree: &TreeRoot) -> Hash {
    let mut hash = Sha256::new_with_prefix(AUDIT_DIR_DOMAIN);
    hash.update(image(&DirectoryCommitment { salt: *dir_salt, pages: *dir_tree }));
    hash.finalize().into()
}

/// SHA-256 of arbitrary catalog page bytes.
pub fn catalog_page_digest(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}

/// Canonical deterministic encoder for a row's logical contents. A stored row, which carries no table definition, and a row
/// of an answer give the same bytes:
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
        let bits = canonical_f64_bits(value.to_bits(), value.is_nan(), f64::NAN.to_bits());
        self.bytes.extend_from_slice(&bits.to_be_bytes());
    }

    pub fn write_f32(&mut self, value: f32) {
        self.bytes.push(VALUE_TAG_FLOAT32);
        let bits = canonical_f32_bits(value.to_bits(), value.is_nan(), f32::NAN.to_bits());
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

    #[allow(clippy::expect_used, reason = "No value RTDB stores holds 4 GiB or 2^32 members, and a wrapped length would let two rows share one digest.")]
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

/// The salt and the plaintext of a log record, which open its frame, and the place of a commitment in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordOpening {
    pub record_salt: [u8; 32],
    pub record_plaintext: Vec<u8>,
    /// Byte offset inside `record_plaintext` where the 32-byte commitment stands.
    pub commitment_offset: u32,
}

/// Keyless proof linking a `PageDirectory`'s salted `dir_commitment` through `Publication.File`,
/// `LeafPage`, `TablePage` and `TopPage` to the frame that published the root.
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
    /// The frame whose record holds `top_digest`, at or before the read cut.
    pub root_publish_frame: Box<SealedFrame>,
    pub root_publish_opening: RecordOpening,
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
    /// Opens the record of the origin, which gives `row_salt` and holds the root of `row_root`.
    pub record_opening: RecordOpening,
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

/// A fence of a keeper quorum that closed the segment of the cut at or after the cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuorumAnchor {
    pub claim: FenceClaim,
    pub checkpoint_bytes: Vec<u8>,
}

/// The proofs of the rows of one page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadAuditEvidence {
    pub cut_frame: Box<SealedFrame>,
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

/// What the caller knows without the answer: the cell and the database it asked, and who certifies the writers and keepers of
/// that cell.
#[derive(Clone, Copy)]
pub struct AuditScope<'a> {
    pub cell: &'a str,
    pub database: [u8; 16],
    pub identities: &'a dyn EvidenceVerifier,
}

/// Every returned row is proved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub struct VerifiedAudit {
    pub database: [u8; 16],
    pub cut_version: u64,
    /// The log position of the cut.
    pub cut_at: u64,
    /// The identity of the certified writer that signed the cut.
    pub writer: [u8; 32],
    /// A keeper quorum holds the cut. Without it, that the cut was committed is the writer's word.
    pub quorum_holds_cut: bool,
}

/// Opens `frame`: its seal holds it, its segment is of the caller's cell and database under a certified writer, and its version
/// is the one that it must have.
fn open_frame(frame: &SealedFrame, shows: Shows, scope: AuditScope<'_>, cut_version: u64) -> Result<OpenedFrame, Invalid> {
    let opened = frame.open()?;
    let named = &frame.genesis.log_ref;
    admit_segment(
        scope.cell.as_bytes(), &scope.database, named.cluster.as_str().as_bytes(), &named.log.0.to_be_bytes(), Invalid::Identity,
        || frame.verify_writer(scope.identities),
    )?;
    if !frame_shows(shows, opened.version, cut_version) {
        return Err(if shows == Shows::Cut { Invalid::SingleLog } else { Invalid::Seal });
    }
    Ok(opened)
}

/// Whether `opening` opens the record of `frame` and `commitment` stands in it.
fn record_holds(frame: &SealedFrame, opening: &RecordOpening, commitment: &Hash) -> bool {
    verify_record_opening(&frame.opening, &opening.record_salt, &opening.record_plaintext)
        && contains_at(&opening.record_plaintext, opening.commitment_offset, commitment)
}

fn verify_catalog_path(
    path: &CatalogPathProof,
    expected_dir_commitment: &[u8; 32],
    scope: AuditScope<'_>,
    cut_version: u64,
) -> Result<(), Invalid> {
    let mut field = [0u8; 34];
    field[..2].copy_from_slice(&PUBLICATION_DIR_COMMITMENT_PREFIX);
    field[2..].copy_from_slice(expected_dir_commitment);
    let leaf_digest = catalog_page_digest(&path.leaf_page_bytes);
    let table_digest = catalog_page_digest(&path.table_page_bytes);
    if !catalog_path_links_ok(
        contains_at(&path.file_descriptor_bytes, path.dir_commitment_offset, &field),
        !path.file_descriptor_bytes.is_empty(),
        contains_at(&path.leaf_page_bytes, path.file_in_leaf_offset, &path.file_descriptor_bytes),
        contains_at(&path.table_page_bytes, path.leaf_digest_in_table_offset, &leaf_digest),
        contains_at(&path.top_page_bytes, path.table_digest_in_top_offset, &table_digest),
        catalog_page_digest(&path.top_page_bytes) == path.top_digest,
    ) {
        return Err(Invalid::Seal);
    }
    open_frame(&path.root_publish_frame, Shows::Root, scope, cut_version)?;
    if !record_holds(&path.root_publish_frame, &path.root_publish_opening, &path.top_digest) {
        return Err(Invalid::Seal);
    }
    Ok(())
}

/// Whether a quorum holds the cut that `frame` signs at `at`. An anchor that does not is refused, and is never left out of
/// the answer unsaid.
fn anchored(anchor: Option<&QuorumAnchor>, frame: &SealedFrame, at: u64, scope: AuditScope<'_>) -> Result<bool, Invalid> {
    let Some(anchor) = anchor else { return Ok(false) };
    if !anchor_for_database(&anchor.claim.database, &scope.database) {
        return Err(Invalid::Identity);
    }
    let fence = VerifiedFence::verify(
        scope.cell, scope.identities, anchor.claim, anchor.claim.writer_epoch, &anchor.checkpoint_bytes,
    )?;
    let (closed, through) = fence.anchor();
    if !anchor_holds(closed, through, frame.genesis.id().0, at) {
        return Err(Invalid::Seal);
    }
    Ok(true)
}

/// Checks that every one of `returned_rows` is proved, for an answer of `scope` at `cut_version`. An answer without a row has
/// nothing to prove and is refused.
pub fn verify_read_audit(
    evidence: &ReadAuditEvidence,
    scope: AuditScope<'_>,
    cut_version: u64,
    returned_rows: &[ReturnedRowAudit<'_>],
) -> Result<VerifiedAudit, Invalid> {
    if !proves_every_row(returned_rows.len(), evidence.row_proofs.len()) {
        return Err(Invalid::Downgrade);
    }
    let cut = open_frame(&evidence.cut_frame, Shows::Cut, scope, cut_version)?;
    let quorum_holds_cut = anchored(evidence.quorum_anchor.as_ref(), &evidence.cut_frame, cut.at, scope)?;

    for (indexed, row) in evidence.row_proofs.iter().zip(returned_rows.iter()) {
        if !row_matches_slot(indexed.answer_index, indexed.row_ordinal, row.answer_index, row.row_ordinal) {
            return Err(Invalid::Malformed);
        }
        match &indexed.proof {
            RowAuditProof::Persisted(proof) => {
                if !proof_starts_at(proof.row_proof.first, proof.row_index) {
                    return Err(Invalid::Seal);
                }
                let row_leaf = audit_row_leaf(&proof.page_salt, proof.row_index, row.canonical_bytes);
                if !proof.row_proof.verifies(&[row_leaf], &proof.row_root) {
                    return Err(Invalid::Seal);
                }
                if !proof_starts_at(proof.dir_proof.first, proof.page_index) {
                    return Err(Invalid::Seal);
                }
                let page_leaf = audit_page_leaf(proof.page_index, &proof.page_digest, &proof.page_salt, &proof.row_root);
                if !proof.dir_proof.verifies(&[page_leaf], &proof.dir_tree) {
                    return Err(Invalid::Seal);
                }
                let dir_commitment = audit_dir_commitment(&proof.dir_salt, &proof.dir_tree);
                verify_catalog_path(&proof.catalog_path, &dir_commitment, scope, cut_version)?;
            }
            RowAuditProof::Live(proof) => {
                open_frame(&proof.origin_frame, Shows::Origin(row.origin_version), scope, cut_version)?;
                if !proof_starts_at(proof.row_proof.first, proof.row_index) {
                    return Err(Invalid::Seal);
                }
                let row_leaf = audit_row_leaf(&proof.row_salt, proof.row_index, row.canonical_bytes);
                if !proof.row_proof.verifies(&[row_leaf], &proof.row_root) {
                    return Err(Invalid::Seal);
                }
                if audit_row_salt(&proof.record_opening.record_salt) != proof.row_salt
                    || !record_holds(&proof.origin_frame, &proof.record_opening, &proof.row_root.root)
                {
                    return Err(Invalid::Seal);
                }
            }
        }
    }

    Ok(VerifiedAudit {
        database: scope.database,
        cut_version,
        cut_at: cut.at,
        writer: evidence.cut_frame.genesis.writer,
        quorum_holds_cut,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, hiding_digest, record_leaf};
    use {logkeeper_contract::{
    BatchSeal, Caller, ClusterId, Checkpoint, CheckpointEvidence, LogId, LogRef, ScopeId, ED25519, FenceCertificate,
    IdentitySignature, IdentitySigner, IdentityVerifier, KeeperId, LOG_FORMAT, Lsn, Member, NO_ROOT, NodeId, PlainBatch, GroupId,
    OwnerGroup, PositionState, Role, SignKind, SignedPosition, Signer, StoreIncarnation, ZERO_NONCE, Zone, chain_base, plain_root,
    verify_signature,
}, logkeeper_law::ClockBounds, logkeeper_proto::{Predecessor, SegmentGenesis}};
    use rtdb_value::timestamp::Timestamp;

    fn test_db() -> [u8; 16] {
        [0x42; 16]
    }

    fn owner() -> GroupId {
        GroupId::new(ScopeId::new("domain").unwrap(), OwnerGroup::new("test-pool").unwrap())
    }

    /// A node identity that signs with a key of its own.
    struct Identity {
        node: NodeId,
        key: Signer,
    }

    impl IdentitySigner for Identity {
        fn node(&self) -> NodeId { self.node }

        fn sign(&self, kind: SignKind, bytes: &[u8]) -> std::io::Result<IdentitySignature> {
            IdentitySignature::new(logkeeper_contract::SignerCredential::RawPublicKey(self.key.public_key()), ED25519, self.key.sign(kind, bytes).to_vec())
        }
    }

    fn writer(seed: u8) -> Identity { Identity { node: NodeId(1), key: Signer::from_seed(&[seed; 32]) } }

    fn keeper(id: u8) -> Identity { Identity { node: NodeId(u128::from(id)), key: Signer::from_seed(&[0x60 + id; 32]) } }

    /// The authority of the cell: it certified the writer of seed 1 and three keepers.
    struct Cell;

    fn signed_by(key: &Signer, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> bool {
        signature.scheme == ED25519
            && <&[u8; 64]>::try_from(signature.signature()).is_ok_and(|value| verify_signature(&key.public_key(), kind, bytes, value))
    }

    impl IdentityVerifier for Cell {
        fn verify_identity(&self, id: KeeperId, _: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Zone> {
            let known = (1..=3).find(|n| id == KeeperId(u128::from(*n)))?;
            signed_by(&keeper(known).key, kind, bytes, signature).then(|| Zone::new(format!("euw1-az{known}")).unwrap())
        }

        fn verify_keeper_node(&self, _: KeeperId, _: &ClusterId, _: u64, _: SignKind, _: &[u8], _: &IdentitySignature) -> bool { false }

        fn verify_caller(&self, _: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Caller> {
            signed_by(&writer(1).key, kind, bytes, signature).then(|| Caller {
                key: [1; 32], node: NodeId(1), cluster: ClusterId::new("test-cell").unwrap(), role: Role::Writer(owner()),
            })
        }

        fn snapshot(&self) -> Option<std::sync::Arc<dyn IdentityVerifier>> { None }
    }

    impl EvidenceVerifier for Cell {
        fn now(&self) -> &dyn IdentityVerifier { self }

        fn unchanging(&self) -> Option<std::sync::Arc<dyn EvidenceVerifier>> { None }

        fn kept_identity(&self, id: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Zone> {
            self.verify_identity(id, at_ms, kind, bytes, signature)
        }

        fn kept_keeper_node(
            &self, id: KeeperId, cluster: &ClusterId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
        ) -> bool {
            self.verify_keeper_node(id, cluster, at_ms, kind, bytes, signature)
        }

        fn kept_caller(&self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Caller> {
            self.verify_caller(at_ms, kind, bytes, signature)
        }
    }

    fn scope() -> AuditScope<'static> { AuditScope { cell: "test-cell", database: test_db(), identities: &Cell } }

    fn make_sealed_frame(database: [u8; 16], version: u64, record_salt: [u8; 32], record_plaintext: &[u8]) -> SealedFrame {
        signed_frame(1, 1, database, version, record_salt, record_plaintext)
    }

    /// A frame of the segment `nonce`, whose genesis the identity of `seed` signs.
    fn signed_frame(
        seed: u8,
        nonce: u128,
        database: [u8; 16],
        version: u64,
        record_salt: [u8; 32],
        record_plaintext: &[u8],
    ) -> SealedFrame {
        let signer = Signer::from_seed(&[seed; 32]);
        let log = LogId(u128::from_be_bytes(database));
        let mut genesis = SegmentGenesis {
            writer_binding: IdentitySignature::new(logkeeper_contract::SignerCredential::CertChain(Vec::new()), logkeeper_contract::ED25519, Vec::new()).unwrap(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref: LogRef {
                cluster: ClusterId::new("test-cell").unwrap(),
                owner: owner(),
                log,
            },
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty { opaque_root_digest: [0x11; 32] },
            members: (1..=3)
                .map(|n| Member { keeper: KeeperId(n), zone: Zone::new(format!("euw1-az{n}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(n)) })
                .collect(),
            nonce,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        };
        genesis.writer_binding = genesis.binding().sign(&writer(seed)).unwrap();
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
                root_publish_frame: Box::new(root_frame),
                root_publish_opening: RecordOpening {
                    record_salt: root_salt,
                    record_plaintext: root_plaintext,
                    commitment_offset,
                },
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
            record_opening: RecordOpening {
                record_salt,
                record_plaintext,
                commitment_offset,
            },
        }
    }

    const CUT: u64 = 5;

    struct Answer {
        evidence: ReadAuditEvidence,
        persisted: Vec<u8>,
        live: Vec<u8>,
    }

    impl Answer {
        /// One persisted row and one live row at the cut, each bound.
        fn honest() -> Self {
            let (persisted, live) = (canonical_sample_row(b"r1", 42, 2), canonical_sample_row(b"r2", 99, CUT));
            let proof = |row_ordinal, proof| IndexedRowAuditProof { answer_index: 0, row_ordinal, proof };
            let evidence = ReadAuditEvidence {
                cut_frame: Box::new(make_sealed_frame(test_db(), CUT, [0x77; 32], b"cut-record")),
                quorum_anchor: None,
                row_proofs: vec![
                    proof(0, RowAuditProof::Persisted(build_persisted_proof(test_db(), CUT, &persisted))),
                    proof(1, RowAuditProof::Live(build_live_proof(test_db(), CUT, &live))),
                ],
            };
            Self { evidence, persisted, live }
        }

        fn persisted(&mut self) -> &mut PageRowProof {
            let RowAuditProof::Persisted(proof) = &mut self.evidence.row_proofs[0].proof else { panic!("the first row is persisted") };
            proof
        }

        fn live(&mut self) -> &mut LiveRowProof {
            let RowAuditProof::Live(proof) = &mut self.evidence.row_proofs[1].proof else { panic!("the second row is live") };
            proof
        }

        fn check(&self, scope: AuditScope<'_>) -> Result<VerifiedAudit, Invalid> {
            let rows = [
                ReturnedRowAudit { answer_index: 0, row_ordinal: 0, origin_version: 2, canonical_bytes: &self.persisted },
                ReturnedRowAudit { answer_index: 0, row_ordinal: 1, origin_version: CUT, canonical_bytes: &self.live },
            ];
            verify_read_audit(&self.evidence, scope, CUT, &rows)
        }
    }

    fn edited(edit: impl FnOnce(&mut Answer)) -> Result<VerifiedAudit, Invalid> {
        let mut answer = Answer::honest();
        edit(&mut answer);
        answer.check(scope())
    }

    #[test]
    fn a_page_whose_every_row_is_bound_verifies_offline() {
        let verified = Answer::honest().check(scope()).unwrap();
        assert_eq!(verified, VerifiedAudit {
            database: test_db(), cut_version: CUT, cut_at: CUT, writer: [1; 32], quorum_holds_cut: false,
        });
    }

    #[test]
    fn an_edit_at_any_layer_is_refused() {
        assert!(edited(|answer| *answer.persisted.last_mut().unwrap() ^= 1).is_err());
        assert!(edited(|answer| *answer.live.last_mut().unwrap() ^= 1).is_err());
        assert!(edited(|answer| answer.persisted().row_index = 0).is_err());
        assert!(edited(|answer| answer.persisted().page_digest[0] ^= 1).is_err());
        assert!(edited(|answer| answer.persisted().catalog_path.leaf_page_bytes[0] ^= 1).is_err());
        assert!(edited(|answer| answer.persisted().catalog_path.table_page_bytes[0] ^= 1).is_err());
        assert!(edited(|answer| answer.persisted().catalog_path.top_page_bytes[0] ^= 1).is_err());
        assert!(edited(|answer| answer.evidence.cut_frame.seal.signature.0[0] ^= 1).is_err());
        assert!(edited(|answer| answer.live().origin_frame.seal.signature.0[0] ^= 1).is_err());
        assert!(edited(|answer| answer.persisted().catalog_path.root_publish_frame.seal.signature.0[0] ^= 1).is_err());
    }

    #[test]
    fn a_frame_signed_with_the_senders_own_key_is_refused_wherever_it_stands() {
        let forged = |frame: &mut SealedFrame, version, salt, plaintext: &[u8]| {
            *frame = signed_frame(2, 1, test_db(), version, salt, plaintext);
            assert!(frame.open().is_ok(), "the forged frame agrees with its own key");
        };
        let refused = Err(Invalid::Writer);
        assert_eq!(edited(|answer| forged(&mut answer.evidence.cut_frame, CUT, [0x77; 32], b"cut-record")), refused);
        assert_eq!(edited(|answer| {
            let proof = answer.live();
            forged(&mut proof.origin_frame, CUT, proof.record_opening.record_salt, &proof.record_opening.record_plaintext);
        }), refused);
        assert_eq!(edited(|answer| {
            let path = &mut answer.persisted().catalog_path;
            forged(&mut path.root_publish_frame, CUT - 1, path.root_publish_opening.record_salt, &path.root_publish_opening.record_plaintext);
        }), refused);
    }

    #[test]
    fn historical_admission_requires_the_requested_identity_and_a_certified_writer() {
        use crate::writer_evidence::WriterSegment;

        let genesis = make_sealed_frame(test_db(), CUT, [0x77; 32], b"cut-record").genesis;
        let segment = genesis.id().0.to_be_bytes();
        let bytes = genesis.bytes();
        let admit = |cell: &str, db, id| WriterSegment::decode_history(cell, db, id, &bytes, &Cell);
        assert_eq!(admit(scope().cell, test_db(), segment).unwrap().pool(), "test-pool");
        assert_eq!(admit("foreign", test_db(), segment).err(), Some(Invalid::Identity));
        assert_eq!(admit(scope().cell, [9; 16], segment).err(), Some(Invalid::Identity));
        assert_eq!(admit(scope().cell, test_db(), [0; 16]).err(), Some(Invalid::Identity));

        let forged = signed_frame(2, 1, test_db(), CUT, [0x77; 32], b"cut-record").genesis;
        let id = forged.id().0.to_be_bytes();
        assert_eq!(WriterSegment::decode_history(scope().cell, test_db(), id, &forged.bytes(), &Cell).err(), Some(Invalid::Writer));
    }

    #[test]
    fn a_segment_of_another_replication_policy_is_not_told_as_invalid() {
        let mut frame = make_sealed_frame(test_db(), CUT, [0x77; 32], b"cut-record");
        assert_eq!(frame.verify_writer(&Cell), Ok(()));
        frame.genesis.members.truncate(2);
        assert_eq!(frame.verify_writer(&Cell), Err(Invalid::Writer), "no policy has two members");
        frame.genesis.members.truncate(1);
        let refused = frame.verify_writer(&Cell).unwrap_err();
        assert_eq!((refused, refused.anomaly().code), (Invalid::OtherReplication, crate::errors::REPLICATION_DIFFERS));
    }

    #[test]
    fn another_cell_or_database_does_not_answer_for_this_one() {
        let answer = Answer::honest();
        assert_eq!(answer.check(AuditScope { cell: "elsewhere", ..scope() }), Err(Invalid::Identity));
        assert_eq!(answer.check(AuditScope { database: [9; 16], ..scope() }), Err(Invalid::Identity));
    }

    #[test]
    fn an_opening_must_hold_the_root_at_its_offset_and_give_the_salt() {
        assert_eq!(edited(|answer| answer.live().record_opening.commitment_offset += 1), Err(Invalid::Seal));
        assert_eq!(edited(|answer| answer.live().record_opening.record_plaintext[0] ^= 1), Err(Invalid::Seal));
        assert_eq!(edited(|answer| answer.live().record_opening.record_salt[0] ^= 1), Err(Invalid::Seal));
        assert_eq!(edited(|answer| answer.persisted().catalog_path.root_publish_opening.commitment_offset += 1), Err(Invalid::Seal));
    }

    #[test]
    fn a_frame_after_the_cut_or_of_another_version_is_refused() {
        assert_eq!(edited(|answer| {
            let opening = answer.live().record_opening.clone();
            *answer.live().origin_frame = make_sealed_frame(test_db(), CUT - 1, opening.record_salt, &opening.record_plaintext);
        }), Err(Invalid::Seal));
        assert_eq!(edited(|answer| {
            let opening = answer.persisted().catalog_path.root_publish_opening.clone();
            *answer.persisted().catalog_path.root_publish_frame =
                make_sealed_frame(test_db(), CUT + 1, opening.record_salt, &opening.record_plaintext);
        }), Err(Invalid::Seal));
        assert_eq!(edited(|answer| {
            *answer.evidence.cut_frame = make_sealed_frame(test_db(), CUT - 1, [0x77; 32], b"cut-record");
        }), Err(Invalid::SingleLog));
    }

    #[test]
    fn a_page_without_a_row_or_with_a_row_without_a_proof_is_never_verified() {
        assert_eq!(edited(|answer| { answer.evidence.row_proofs.pop(); }), Err(Invalid::Downgrade));
        let mut empty = Answer::honest().evidence;
        empty.row_proofs.clear();
        assert_eq!(verify_read_audit(&empty, scope(), CUT, &[]), Err(Invalid::Downgrade));
    }

    /// A fence of two keepers that closed the segment of `frame` at `through`.
    fn anchor(frame: &SealedFrame, through: u64) -> QuorumAnchor {
        let (segment, chain) = (frame.genesis.id(), [0x5c; 32]);
        let fenced = |id: u8| SignedPosition::sign(
            &keeper(id), StoreIncarnation::volatile(KeeperId(u128::from(id))), segment, PositionState::Fenced, Lsn(through), chain,
            100_000, ClockBounds::DEFAULT, ZERO_NONCE,
        ).unwrap();
        let checkpoint = Checkpoint {
            log_ref: frame.genesis.log_ref.clone(), through: Lsn(through), chain, opaque_root_digest: NO_ROOT,
            evidence: CheckpointEvidence::Sealed {
                genesis: frame.genesis.header(), fence_certificate: FenceCertificate { replies: vec![fenced(1), fenced(2)] }, tip: None,
            },
        };
        QuorumAnchor {
            claim: FenceClaim { database: frame.genesis.log_ref.log.0.to_be_bytes(), writer_epoch: 7, through, chain },
            checkpoint_bytes: checkpoint.bytes(),
        }
    }

    #[test]
    fn an_anchor_counts_only_for_the_segment_of_the_cut_and_past_it() {
        let with = |anchor: QuorumAnchor| edited(|answer| answer.evidence.quorum_anchor = Some(anchor));
        let cut = Answer::honest().evidence.cut_frame;
        for through in [CUT, CUT + 3] {
            assert!(with(anchor(&cut, through)).unwrap().quorum_holds_cut);
        }
        assert_eq!(with(anchor(&cut, CUT - 1)), Err(Invalid::Seal), "the fence ends before the cut");
        let other_segment = signed_frame(1, 2, test_db(), CUT, [0x77; 32], b"cut-record");
        assert_eq!(with(anchor(&other_segment, CUT)), Err(Invalid::Seal));
        let other_database = make_sealed_frame([9; 16], CUT, [0x77; 32], b"cut-record");
        assert_eq!(with(anchor(&other_database, CUT)), Err(Invalid::Identity));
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
