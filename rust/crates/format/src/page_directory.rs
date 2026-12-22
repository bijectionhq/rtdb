use std::{io::{Read, Seek, SeekFrom}, sync::Arc};

use arrow_buffer::Buffer;
use base64::{Engine, engine::general_purpose::STANDARD};
use rtdb_history::{
    audit::{CanonicalRowEncoder, audit_dir_commitment, audit_page_leaf, audit_row_leaf},
    merkle::{Hash as MerkleHash, RangeProof, TreeRoot},
};
use sha2::{Digest, Sha256};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{logical::TimeUnit, timestamp::Timestamp, value::Value};
use {rtdb_value::error::{Anomaly, Result}, rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN as DIGEST_LEN, frame_digest}};

use crate::{
    batch::EventBatch,
    event::{StoredEvent, StoredOperation, written_basis},
    frame_step::frame_is,
    ipc::PageDecoder,
    zone_map::{
        CompiledLabelLattice, CompiledZoneMapQuery, IndexedPage, IndexedZoneMaps, PAGE_ZONE_MAP_LEN, PageDirectoryZoneMaps, PageZoneMap,
        ZoneMapDecision, ZoneMapFilter, ZoneMapQuery, derive_zone_map_salt,
    },
};

const MAGIC: &[u8; 8] = b"RTDBDIR1";
const MAGIC_V2: &[u8; 8] = b"RTDBDIR2";
const MAGIC_V3: &[u8; 8] = b"RTDBDIR3";
const HEADER_LEN: usize = 20;
const PAGE_AUDIT_ENTRY_LEN: usize = 32 + 40;
const V3_SECTION_AUDIT: u8 = 0x01;
const V3_SECTION_ZONE_MAPS: u8 = 0x02;
const V3_KNOWN_SECTIONS: u8 = V3_SECTION_AUDIT | V3_SECTION_ZONE_MAPS;

/// Salted per-page audit commitment stored strictly inside the erasure-puncturable `PageDirectory`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageAuditEntry {
    pub page_salt: [u8; 32],
    pub row_root: TreeRoot,
}

/// Salted audit commitments for every page of a published run.
/// Lives inside the sealed `PageDirectory` so cryptographic erasure of the metadata unit destroys all salts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageDirectoryAudit {
    pub dir_salt: [u8; 32],
    pub pages: Vec<PageAuditEntry>,
}

/// Persisted page and directory proof fields extracted from a `PageDirectory` during an opt-in audited read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageAuditProofParts {
    pub page_salt: [u8; 32],
    pub row_root: TreeRoot,
    pub row_proof: RangeProof,
    pub page_digest: [u8; DIGEST_LEN],
    pub dir_salt: [u8; 32],
    pub dir_tree: TreeRoot,
    pub dir_proof: RangeProof,
}

/// Derives a domain-separated per-page audit salt from an erasure-puncturable run salt.
pub fn derive_page_salt(unit_salt: &[u8; 32], page_index: u32) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(b"rtdb/audit-page-salt/v1\0");
    hash.update(unit_salt);
    hash.update(page_index.to_be_bytes());
    hash.finalize().into()
}

/// Derives a domain-separated directory commitment salt from an erasure-puncturable run salt.
pub fn derive_dir_salt(unit_salt: &[u8; 32]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(b"rtdb/audit-dir-salt/v1\0");
    hash.update(unit_salt);
    hash.finalize().into()
}

/// Computes the canonical audit row bytes of a decoded [`StoredEvent`], matching the client-side
/// canonical encoding in `rtdb-adapter-api`.
pub fn canonical_stored_event_bytes(event: &StoredEvent) -> Vec<u8> {
    let mut encoder = CanonicalRowEncoder::new();
    let origin = written_basis(event)
        .map(|basis| basis.position())
        .unwrap_or_else(|| event.header().version().transaction_version().0.max(0) as u64);
    let valid_from = event.valid_time.lower().0;
    let valid_to = (event.valid_time.upper() != Timestamp::MAX).then_some(event.valid_time.upper().0);

    let StoredOperation::Put(cells) = &event.operation else {
        encoder.write_header(&event.iid.0, &[], &[], valid_from, valid_to, None, origin);
        encoder.write_column_count(0);
        return encoder.finish();
    };

    let raw_key = match cells.get("_id") {
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => bytes.as_slice(),
        _ => event.entity_key.as_deref().unwrap_or(&event.iid.0),
    };
    let (place_from_key, id) = rtdb_value::place::split_key(raw_key).unwrap_or((&[], raw_key));
    let place = match cells.get("_place") {
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => bytes.as_slice(),
        _ => place_from_key,
    };
    let mut units: Vec<Vec<u8>> = Vec::new();
    if let Some(Value::List(list) | Value::FixedSizeList(list)) = cells.get("_units") {
        for item in list.iter() {
            if let Value::Binary(bytes) | Value::FixedSizeBinary(bytes) = item.as_ref() {
                units.push(bytes.clone());
            }
        }
    }
    let unit_refs: Vec<&[u8]> = units.iter().map(Vec::as_slice).collect();
    let expires = match cells.get("_expires") {
        Some(Value::Timestamp { value, unit, .. }) => unit.rescale_ticks(*value, TimeUnit::Microsecond).ok(),
        _ => None,
    };
    encoder.write_header(id, place, &unit_refs, valid_from, valid_to, expires, origin);

    let mut declared: Vec<(&str, &Value)> = cells
        .iter()
        .filter(|(name, value)| !name.starts_with('_') && !matches!(value, Value::Null | Value::Undefined))
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    declared.sort_unstable_by(|left, right| left.0.cmp(right.0));
    encoder.write_column_count(declared.len());
    for (name, value) in declared {
        encoder.write_column_name(name);
        encode_stored_value(&mut encoder, value);
    }
    encoder.finish()
}

fn encode_stored_value(encoder: &mut CanonicalRowEncoder, value: &Value) {
    match value {
        Value::Null | Value::Undefined => encoder.write_null(),
        Value::Bool(v) => encoder.write_bool(*v),
        Value::I8(v) => encoder.write_i64(i64::from(*v)),
        Value::I16(v) => encoder.write_i64(i64::from(*v)),
        Value::I32(v) => encoder.write_i64(i64::from(*v)),
        Value::I64(v) => encoder.write_i64(*v),
        Value::U8(v) => encoder.write_i64(i64::from(*v)),
        Value::U16(v) => encoder.write_i64(i64::from(*v)),
        Value::U32(v) => encoder.write_i64(i64::from(*v)),
        Value::U64(v) => encoder.write_i64(*v as i64),
        Value::F32(v) => encoder.write_f32(*v),
        Value::F64(v) => encoder.write_f64(*v),
        Value::Decimal(dec) => {
            let mut buf = [0u8; 16];
            let raw = dec.unscaled.as_slice();
            let copy_len = raw.len().min(16);
            let fill = if raw.first().is_some_and(|b| b & 0x80 != 0) { 0xff } else { 0x00 };
            buf.fill(fill);
            buf[16 - copy_len..].copy_from_slice(&raw[raw.len() - copy_len..]);
            let unscaled = i128::from_be_bytes(buf);
            let scale = u8::try_from(dec.scale).unwrap_or(0);
            encoder.write_decimal(scale, unscaled);
        }
        Value::Utf8(v) | Value::Uri(v) => encoder.write_utf8(v),
        Value::Binary(v) | Value::FixedSizeBinary(v) => encoder.write_binary(v),
        Value::Uuid(v) => encoder.write_binary(v),
        Value::Timestamp { value, unit, .. } => {
            let micros = unit.rescale_ticks(*value, TimeUnit::Microsecond).unwrap_or(*value);
            encoder.write_timestamp(micros);
        }
        Value::List(items) | Value::FixedSizeList(items) => {
            encoder.begin_list(items.len());
            for item in items.iter() {
                encode_stored_value(encoder, item.as_ref());
            }
        }
        Value::Struct(fields) => {
            let non_null: Vec<(&String, &Value)> = fields
                .iter()
                .filter(|(_, v)| !matches!(v, Value::Null | Value::Undefined))
                .collect();
            encoder.begin_struct(non_null.len());
            for (name, val) in non_null {
                encoder.write_column_name(name);
                encode_stored_value(encoder, val);
            }
        }
        other => {
            encoder.write_utf8(&format!("{other:?}"));
        }
    }
}

/// Computes the canonical audit row bytes of row `row` in an [`EventBatch`].
pub fn canonical_event_batch_row_bytes(events: &EventBatch, row: usize) -> Result<Vec<u8>> {
    Ok(canonical_stored_event_bytes(&events.read_event(row)?))
}

/// Computes all salted row leaves for one decoded [`EventBatch`] under `page_salt`.
pub fn event_batch_audit_leaves(events: &EventBatch, page_salt: &[u8; 32]) -> Result<Vec<MerkleHash>> {
    let mut leaves = Vec::with_capacity(events.len());
    for row in 0..events.len() {
        let canonical = canonical_event_batch_row_bytes(events, row)?;
        let row_index = u32::try_from(row).map_err(|_| invalid("Audit row index exceeds u32"))?;
        leaves.push(audit_row_leaf(page_salt, row_index, &canonical));
    }
    Ok(leaves)
}

/// The schema, physical page locations, frame digests, optional salted audit commitments,
/// and optional salted per-page zone maps of one published run.
pub struct PageDirectory {
    footer_start: u64,
    footer: Vec<u8>,
    digests: Vec<[u8; DIGEST_LEN]>,
    audit: Option<PageDirectoryAudit>,
    zone_maps: Option<IndexedZoneMaps>,
    charge: Arc<MemoryReservation>,
}

impl PageDirectory {
    pub fn capture(reader: &mut (impl Read + Seek), memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::capture_with(reader, memory, |reader, length, buffer| {
            let mut digest = Sha256::new();
            read_frame(reader, length, buffer, |bytes| digest.update(bytes))?;
            Ok(digest.finalize().into())
        })
    }

    fn capture_with<R: Read + Seek>(
        reader: &mut R, memory: &Arc<MemoryBudget>,
        mut digest: impl FnMut(&mut R, u64, &mut [u8]) -> Result<[u8; DIGEST_LEN]>,
    ) -> Result<Self> {
        let file_size = reader.seek(SeekFrom::End(0)).map_err(invalid)?;
        let trailer_start = file_size.checked_sub(10).ok_or_else(|| invalid("Run has no IPC trailer"))?;
        reader.seek(SeekFrom::Start(trailer_start)).map_err(invalid)?;
        let mut trailer = [0; 10];
        reader.read_exact(&mut trailer).map_err(invalid)?;
        let (footer_start, footer_length) = footer_layout(trailer_start, trailer)?;
        let charge = memory.reserve(allocation_bound(footer_length)?)?;
        let mut footer = vec![0; footer_length];
        reader.seek(SeekFrom::Start(footer_start)).map_err(invalid)?;
        reader.read_exact(&mut footer).map_err(invalid)?;
        let mut buffer = [0; 8192];
        Self::from_footer(footer_start, footer, charge, |range| {
            reader.seek(SeekFrom::Start(range.start)).map_err(invalid)?;
            digest(reader, range.end - range.start, &mut buffer)
        })
    }

    /// Captures the exact page directory of a finished Arrow file held in memory.
    pub fn capture_bytes(data: &[u8], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let trailer_start = data.len().checked_sub(10).ok_or_else(|| invalid("Run has no IPC trailer"))?;
        let trailer = data[trailer_start..].try_into().map_err(invalid)?;
        let (footer_start, footer_length) = footer_layout(u64::try_from(trailer_start).map_err(invalid)?, trailer)?;
        let footer_offset = usize::try_from(footer_start).map_err(invalid)?;
        let charge = memory.reserve(allocation_bound(footer_length)?)?;
        let footer = data[footer_offset..trailer_start].to_vec();
        Self::from_footer(footer_start, footer, charge, |range| {
            let start = usize::try_from(range.start).map_err(invalid)?;
            let end = usize::try_from(range.end).map_err(invalid)?;
            let frame = data.get(start..end).ok_or_else(|| invalid("Arrow frame exceeds its file"))?;
            Ok(frame_digest([frame]))
        })
    }

    /// Captures the page directory together with salted per-page row Merkle roots computed once at flush/compaction.
    /// `unit_salt` MUST be a 32-byte erasure-puncturable salt scoped to this published run.
    pub fn capture_bytes_with_audit(
        data: &[u8],
        unit_salt: &[u8; 32],
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut directory = Self::capture_bytes(data, memory)?;
        let decoder = decoder(&directory.footer, directory.footer_start)?;
        let dir_salt = derive_dir_salt(unit_salt);
        let mut pages = Vec::with_capacity(decoder.page_count());
        for page in 0..decoder.page_count() {
            let range = decoder.page_range(page)?;
            let start = usize::try_from(range.start).map_err(invalid)?;
            let end = usize::try_from(range.end).map_err(invalid)?;
            let frame = data.get(start..end).ok_or_else(|| invalid("Arrow frame exceeds its file"))?;
            let page_index = u32::try_from(page).map_err(|_| invalid("Page index exceeds u32"))?;
            let page_salt = derive_page_salt(unit_salt, page_index);
            let batch = decoder.decode_page(page, Buffer::from_slice_ref(frame))?;
            let row_root = match EventBatch::new(batch) {
                Ok(events) => TreeRoot::of(&event_batch_audit_leaves(&events, &page_salt)?),
                Err(_) => TreeRoot::of(&[audit_row_leaf(&page_salt, 0, frame)]),
            };
            pages.push(PageAuditEntry { page_salt, row_root });
        }
        directory.audit = Some(PageDirectoryAudit { dir_salt, pages });
        Ok(directory)
    }

    /// Captures the page directory with salted audit commitments from a seekable reader.
    pub fn capture_with_audit(
        reader: &mut (impl Read + Seek),
        unit_salt: &[u8; 32],
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut bytes = Vec::new();
        reader.seek(SeekFrom::Start(0)).map_err(invalid)?;
        reader.read_to_end(&mut bytes).map_err(invalid)?;
        Self::capture_bytes_with_audit(&bytes, unit_salt, memory)
    }

    /// Captures the page directory together with salted per-page zone maps computed once at flush/compaction.
    /// `unit_salt` MUST be a 32-byte erasure-puncturable salt scoped to this published run.
    pub fn capture_bytes_with_zone_maps(
        data: &[u8],
        unit_salt: &[u8; 32],
        label_column: Option<&str>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut directory = Self::capture_bytes(data, memory)?;
        let decoder = decoder(&directory.footer, directory.footer_start)?;
        let zone_map_salt = derive_zone_map_salt(unit_salt);
        let mut pages = Vec::with_capacity(decoder.page_count());
        for page in 0..decoder.page_count() {
            let range = decoder.page_range(page)?;
            let start = usize::try_from(range.start).map_err(invalid)?;
            let end = usize::try_from(range.end).map_err(invalid)?;
            let frame = data.get(start..end).ok_or_else(|| invalid("Arrow frame exceeds its file"))?;
            let batch = decoder.decode_page(page, Buffer::from_slice_ref(frame))?;
            let zm = match EventBatch::new(batch) {
                Ok(events) => PageZoneMap::indexed_batch(&events, &zone_map_salt, label_column)?,
                Err(_) => IndexedPage::conservative(zone_map_salt),
            };
            pages.push(zm);
        }
        directory.zone_maps = Some(IndexedZoneMaps::from_indexed(zone_map_salt, pages)?);
        Ok(directory)
    }

    /// Captures the page directory together with both salted audit commitments and salted per-page zone maps.
    /// `unit_salt` MUST be a 32-byte erasure-puncturable salt scoped to this published run.
    pub fn capture_bytes_with_audit_and_zone_maps(
        data: &[u8],
        unit_salt: &[u8; 32],
        label_column: Option<&str>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut directory = Self::capture_bytes(data, memory)?;
        let decoder = decoder(&directory.footer, directory.footer_start)?;
        let dir_salt = derive_dir_salt(unit_salt);
        let zone_map_salt = derive_zone_map_salt(unit_salt);
        let mut audit_pages = Vec::with_capacity(decoder.page_count());
        let mut zm_pages = Vec::with_capacity(decoder.page_count());
        for page in 0..decoder.page_count() {
            let range = decoder.page_range(page)?;
            let start = usize::try_from(range.start).map_err(invalid)?;
            let end = usize::try_from(range.end).map_err(invalid)?;
            let frame = data.get(start..end).ok_or_else(|| invalid("Arrow frame exceeds its file"))?;
            let page_index = u32::try_from(page).map_err(|_| invalid("Page index exceeds u32"))?;
            let page_salt = derive_page_salt(unit_salt, page_index);
            let batch = decoder.decode_page(page, Buffer::from_slice_ref(frame))?;
            let (row_root, zm) = match EventBatch::new(batch) {
                Ok(events) => (
                    TreeRoot::of(&event_batch_audit_leaves(&events, &page_salt)?),
                    PageZoneMap::indexed_batch(&events, &zone_map_salt, label_column)?,
                ),
                Err(_) => (
                    TreeRoot::of(&[audit_row_leaf(&page_salt, 0, frame)]),
                    IndexedPage::conservative(zone_map_salt),
                ),
            };
            audit_pages.push(PageAuditEntry { page_salt, row_root });
            zm_pages.push(zm);
        }
        directory.audit = Some(PageDirectoryAudit { dir_salt, pages: audit_pages });
        directory.zone_maps = Some(IndexedZoneMaps::from_indexed(zone_map_salt, zm_pages)?);
        Ok(directory)
    }

    /// Captures the page directory with salted per-page zone maps from a seekable reader.
    pub fn capture_with_zone_maps(
        reader: &mut (impl Read + Seek),
        unit_salt: &[u8; 32],
        label_column: Option<&str>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut bytes = Vec::new();
        reader.seek(SeekFrom::Start(0)).map_err(invalid)?;
        reader.read_to_end(&mut bytes).map_err(invalid)?;
        Self::capture_bytes_with_zone_maps(&bytes, unit_salt, label_column, memory)
    }

    /// Captures the page directory with both salted audit commitments and salted per-page zone maps from a seekable reader.
    pub fn capture_with_audit_and_zone_maps(
        reader: &mut (impl Read + Seek),
        unit_salt: &[u8; 32],
        label_column: Option<&str>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut bytes = Vec::new();
        reader.seek(SeekFrom::Start(0)).map_err(invalid)?;
        reader.read_to_end(&mut bytes).map_err(invalid)?;
        Self::capture_bytes_with_audit_and_zone_maps(&bytes, unit_salt, label_column, memory)
    }

    fn from_footer(
        footer_start: u64, footer: Vec<u8>, charge: Arc<MemoryReservation>,
        mut digest_frame: impl FnMut(std::ops::Range<u64>) -> Result<[u8; DIGEST_LEN]>,
    ) -> Result<Self> {
        let decoder = decoder(&footer, footer_start)?;
        let mut digests = Vec::with_capacity(decoder.page_count());
        for page in 0..decoder.page_count() {
            digests.push(digest_frame(decoder.page_range(page)?)?);
        }
        Ok(Self { footer_start, footer, digests, audit: None, zone_maps: None, charge })
    }

    /// Attaches salted audit commitments for every page of this directory.
    pub fn with_audit(mut self, audit: PageDirectoryAudit) -> Result<Self> {
        if audit.pages.len() != self.digests.len() {
            return Err(invalid("Page audit entry count differs from page count"));
        }
        self.audit = Some(audit);
        Ok(self)
    }

    /// Attaches salted per-page zone maps for every page of this directory.
    pub fn with_zone_maps(mut self, zone_maps: IndexedZoneMaps) -> Result<Self> {
        if zone_maps.maps.pages.len() != self.digests.len() {
            return Err(invalid("Page zone map count differs from page count"));
        }
        self.zone_maps = Some(zone_maps);
        Ok(self)
    }

    pub fn audit(&self) -> Option<&PageDirectoryAudit> {
        self.audit.as_ref()
    }

    pub fn zone_maps(&self) -> Option<&PageDirectoryZoneMaps> {
        self.zone_maps.as_ref().map(IndexedZoneMaps::maps)
    }

    pub fn zone_map(&self, page: usize) -> Option<&PageZoneMap> {
        self.zone_maps.as_ref().and_then(|zms| zms.maps.pages.get(page))
    }

    pub fn zone_map_salt(&self) -> Option<&[u8; 32]> {
        self.zone_maps.as_ref().map(|zms| &zms.maps.zone_map_salt)
    }

    /// Evaluates whether `page` may match `filter` in O(1) time.
    /// Legacy directories (`RTDBDIR1`/`RTDBDIR2`) without zone maps conservatively return [`ZoneMapDecision::MayMatch`].
    pub fn evaluate_zone_map(&self, page: usize, filter: &ZoneMapFilter<'_>) -> ZoneMapDecision {
        let Some(zms) = &self.zone_maps else {
            return ZoneMapDecision::MayMatch;
        };
        let Some(zm) = zms.maps.pages.get(page) else {
            return ZoneMapDecision::MayMatch;
        };
        zm.evaluate(Some(&zms.maps.zone_map_salt), filter)
    }

    /// Returns true iff `page` may match `filter` (conservatively `true` when zone maps are absent).
    pub fn may_match_zone_map(&self, page: usize, filter: &ZoneMapFilter<'_>) -> bool {
        self.evaluate_zone_map(page, filter).may_match()
    }

    /// Compiles a salt-independent [`ZoneMapQuery`] once against this directory's `zone_map_salt`.
    /// Returns `None` for legacy `RTDBDIR1`/`RTDBDIR2` directories without zone maps.
    pub fn compile_zone_map_query(&self, query: &ZoneMapQuery) -> Option<CompiledZoneMapQuery> {
        self.zone_maps.as_ref().map(|zms| zms.compile(query))
    }

    /// Evaluates a pre-compiled [`CompiledZoneMapQuery`] against `page` using one mask intersection for compact labels.
    /// Legacy directories without zone maps conservatively return [`ZoneMapDecision::MayMatch`].
    pub fn evaluate_compiled_zone_map_query(
        &self,
        page: usize,
        compiled: &CompiledZoneMapQuery,
    ) -> ZoneMapDecision {
        let Some(zms) = &self.zone_maps else {
            return ZoneMapDecision::MayMatch;
        };
        if let Some(next) = zms.maps.pages.get(page.saturating_add(2)) {
            crate::probe::prefetch_read_l1(next);
        }
        zms.evaluate(page, compiled)
    }

    /// Evaluate distinct page numbers in physical order and scatter decisions to request order.
    pub fn evaluate_pages(&self, pages: &[usize], compiled: &CompiledZoneMapQuery) -> Vec<ZoneMapDecision> {
        if pages.windows(2).all(|pair| pair[0] < pair[1]) {
            return pages.iter().map(|&page| self.evaluate_compiled_zone_map_query(page, compiled)).collect();
        }
        let order = crate::probe::permutation(pages);
        let mut decisions = vec![ZoneMapDecision::MayMatch; pages.len()];
        for group in order.chunk_by(|&a, &b| pages[a] == pages[b]) {
            let decision = self.evaluate_compiled_zone_map_query(pages[group[0]], compiled);
            for &index in group { decisions[index] = decision; }
        }
        decisions
    }

    /// Evaluates a salt-independent [`ZoneMapQuery`] against `page`.
    /// Legacy directories (`RTDBDIR1`/`RTDBDIR2`) conservatively return [`ZoneMapDecision::MayMatch`].
    pub fn evaluate_zone_map_query(&self, page: usize, query: &ZoneMapQuery) -> ZoneMapDecision {
        let Some(zms) = &self.zone_maps else {
            return ZoneMapDecision::MayMatch;
        };
        zms.evaluate(page, &zms.compile(query))
    }

    /// Returns true iff `page` may match `query` (conservatively `true` when zone maps are absent).
    pub fn may_match_zone_map_query(&self, page: usize, query: &ZoneMapQuery) -> bool {
        self.evaluate_zone_map_query(page, query).may_match()
    }

    /// The RFC 6962 Merkle tree over all page audit entries in this directory, if audit metadata is present.
    pub fn dir_tree(&self) -> Option<TreeRoot> {
        let audit = self.audit.as_ref()?;
        let leaves = self.page_audit_leaves(audit).ok()?;
        Some(TreeRoot::of(&leaves))
    }

    /// The salted commitment stored in `Publication.File.dir_commitment`, if audit metadata is present.
    pub fn dir_commitment(&self) -> Option<[u8; 32]> {
        let audit = self.audit.as_ref()?;
        let tree = self.dir_tree()?;
        Some(audit_dir_commitment(&audit.dir_salt, &tree))
    }

    fn page_audit_leaves(&self, audit: &PageDirectoryAudit) -> Result<Vec<MerkleHash>> {
        if audit.pages.len() != self.digests.len() {
            return Err(invalid("Page audit entry count differs from page count"));
        }
        let mut leaves = Vec::with_capacity(audit.pages.len());
        for (page, (digest, entry)) in self.digests.iter().zip(audit.pages.iter()).enumerate() {
            let page_index = u32::try_from(page).map_err(|_| invalid("Page index exceeds u32"))?;
            leaves.push(audit_page_leaf(page_index, digest, &entry.page_salt, &entry.row_root));
        }
        Ok(leaves)
    }

    /// Builds the persisted row + directory Merkle proof parts for `(page, row_index)` from precomputed `row_leaves`.
    /// Returns `Ok(None)` when this directory was written without audit commitments (`RTDBDIR1`).
    pub fn page_audit_proof(
        &self,
        page: usize,
        row_leaves: &[MerkleHash],
        row_index: u32,
    ) -> Result<Option<PageAuditProofParts>> {
        let Some(audit) = &self.audit else { return Ok(None); };
        let entry = audit.pages.get(page).ok_or_else(|| invalid("Page is outside the published audit directory"))?;
        let page_digest = self.digest(page)?;
        let row_proof = RangeProof::prove(row_leaves, u64::from(row_index), 1)
            .ok_or_else(|| invalid("Audit row index is outside the page's row tree"))?;
        let computed_root = TreeRoot::of(row_leaves);
        if computed_root != entry.row_root {
            return Err(invalid("Page rows disagree with the published audit row root"));
        }
        let dir_leaves = self.page_audit_leaves(audit)?;
        let dir_tree = TreeRoot::of(&dir_leaves);
        let dir_proof = RangeProof::prove(&dir_leaves, page as u64, 1)
            .ok_or_else(|| invalid("Page index is outside the directory audit tree"))?;
        Ok(Some(PageAuditProofParts {
            page_salt: entry.page_salt,
            row_root: entry.row_root,
            row_proof,
            page_digest,
            dir_salt: audit.dir_salt,
            dir_tree,
            dir_proof,
        }))
    }

    pub(crate) fn encode(&self) -> Result<String> {
        let mut bytes = Vec::with_capacity(self.encoded_len()?);
        self.encode_into(&mut bytes)?;
        Ok(STANDARD.encode(bytes))
    }

    pub(crate) fn encoded_len(&self) -> Result<usize> {
        let mut total = self.digests.len().checked_mul(DIGEST_LEN)
            .and_then(|bytes| bytes.checked_add(self.footer.len()))
            .and_then(|bytes| bytes.checked_add(HEADER_LEN))
            .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))?;
        if self.zone_maps.is_some() {
            total = total.checked_add(1)
                .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))?;
        }
        if let Some(audit) = &self.audit {
            total = audit.pages.len().checked_mul(PAGE_AUDIT_ENTRY_LEN)
                .and_then(|bytes| bytes.checked_add(32))
                .and_then(|bytes| bytes.checked_add(total))
                .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))?;
        }
        if let Some(zms) = &self.zone_maps {
            total = zms.maps.pages.len().checked_mul(PAGE_ZONE_MAP_LEN)
                .and_then(|bytes| bytes.checked_add(zms.lattice.encoded_len()?))
                .and_then(|bytes| bytes.checked_add(32))
                .and_then(|bytes| bytes.checked_add(total))
                .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))?;
        }
        Ok(total)
    }

    pub fn encode_into(&self, bytes: &mut Vec<u8>) -> Result<()> {
        let footer_length = u32::try_from(self.footer.len()).map_err(invalid)?;
        let magic = if self.zone_maps.is_some() {
            MAGIC_V3
        } else if self.audit.is_some() {
            MAGIC_V2
        } else {
            MAGIC
        };
        bytes.extend_from_slice(magic);
        bytes.extend_from_slice(&self.footer_start.to_le_bytes());
        bytes.extend_from_slice(&footer_length.to_le_bytes());
        bytes.extend_from_slice(&self.footer);
        for digest in &self.digests { bytes.extend_from_slice(digest); }
        if self.zone_maps.is_some() {
            let mut section_flags = V3_SECTION_ZONE_MAPS;
            if self.audit.is_some() {
                section_flags |= V3_SECTION_AUDIT;
            }
            bytes.push(section_flags);
        }
        if let Some(audit) = &self.audit {
            if audit.pages.len() != self.digests.len() {
                return Err(invalid("Page audit entry count differs from page count"));
            }
            bytes.extend_from_slice(&audit.dir_salt);
            for entry in &audit.pages {
                bytes.extend_from_slice(&entry.page_salt);
                entry.row_root.encode_into(bytes);
            }
        }
        if let Some(zms) = &self.zone_maps {
            if zms.maps.pages.len() != self.digests.len() {
                return Err(invalid("Page zone map count differs from page count"));
            }
            bytes.extend_from_slice(&zms.maps.zone_map_salt);
            for zm in &zms.maps.pages {
                zm.encode_into(bytes);
            }
            zms.lattice.encode(bytes)?;
        }
        Ok(())
    }

    pub(crate) fn decode(
        encoded: &str, reserve: impl FnOnce(usize) -> Result<Arc<MemoryReservation>>,
    ) -> Result<(Self, PageDecoder)> {
        let charge = reserve(allocation_bound(encoded.len())?)?;
        let bytes = STANDARD.decode(encoded).map_err(invalid)?;
        Self::decode_bytes(&bytes, charge)
    }

    pub fn open(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<(Self, PageDecoder)> {
        Self::decode_bytes(bytes, memory.reserve(allocation_bound(bytes.len())?)?)
    }

    pub(crate) fn decode_bytes(bytes: &[u8], charge: Arc<MemoryReservation>) -> Result<(Self, PageDecoder)> {
        let Some(header) = bytes.get(..HEADER_LEN) else {
            return Err(invalid("Unknown page directory format"));
        };
        enum FormatVersion { V1, V2, V3 }
        let version = if header.starts_with(MAGIC) {
            FormatVersion::V1
        } else if header.starts_with(MAGIC_V2) {
            FormatVersion::V2
        } else if header.starts_with(MAGIC_V3) {
            FormatVersion::V3
        } else {
            return Err(invalid("Unknown page directory format"));
        };
        let footer_start = u64::from_le_bytes(header[8..16].try_into().expect("directory header width"));
        let footer_length = u32::from_le_bytes(header[16..20].try_into().expect("directory header width")) as usize;
        let footer_end = HEADER_LEN.checked_add(footer_length).ok_or_else(|| invalid("Run directory length overflow"))?;
        let footer = bytes.get(HEADER_LEN..footer_end).ok_or_else(|| invalid("Run directory is truncated"))?;
        let decoder = decoder(footer, footer_start)?;
        let digest_bytes = decoder.page_count().checked_mul(DIGEST_LEN)
            .ok_or_else(|| invalid("Frame digest length overflow"))?;
        let tail = &bytes[footer_end..];
        let (digest_slice, mut rest) = tail.split_at_checked(digest_bytes)
            .ok_or_else(|| invalid("Frame digest count differs from page count"))?;

        let (has_audit, has_zone_maps) = match version {
            FormatVersion::V1 => (false, false),
            FormatVersion::V2 => (true, false),
            FormatVersion::V3 => {
                let (&flags, after_flags) = rest.split_first()
                    .ok_or_else(|| invalid("V3 page directory section flags truncated"))?;
                if (flags & !V3_KNOWN_SECTIONS) != 0 {
                    return Err(invalid("Unknown V3 page directory section flags"));
                }
                rest = after_flags;
                ((flags & V3_SECTION_AUDIT) != 0, (flags & V3_SECTION_ZONE_MAPS) != 0)
            }
        };

        let audit = if has_audit {
            let (dir_salt, after_salt) = rest.split_first_chunk::<32>()
                .ok_or_else(|| invalid("Audit page directory is truncated"))?;
            let expected = decoder.page_count().checked_mul(PAGE_AUDIT_ENTRY_LEN)
                .ok_or_else(|| invalid("Audit page directory length overflow"))?;
            let (mut entries_bytes, after_audit) = after_salt.split_at_checked(expected)
                .ok_or_else(|| invalid("Audit page entry count differs from page count"))?;
            rest = after_audit;
            let mut pages = Vec::with_capacity(decoder.page_count());
            for _ in 0..decoder.page_count() {
                let (page_salt, after_page_salt) = entries_bytes.split_first_chunk::<32>()
                    .ok_or_else(|| invalid("Audit page entry is truncated"))?;
                entries_bytes = after_page_salt;
                let row_root = TreeRoot::take(&mut entries_bytes)
                    .ok_or_else(|| invalid("Audit page row root is invalid"))?;
                pages.push(PageAuditEntry { page_salt: *page_salt, row_root });
            }
            Some(PageDirectoryAudit { dir_salt: *dir_salt, pages })
        } else {
            None
        };

        let zone_maps = if has_zone_maps {
            let (zone_map_salt, after_salt) = rest.split_first_chunk::<32>()
                .ok_or_else(|| invalid("Zone map page directory is truncated"))?;
            let expected = decoder.page_count().checked_mul(PAGE_ZONE_MAP_LEN)
                .ok_or_else(|| invalid("Zone map page directory length overflow"))?;
            let (mut zm_bytes, after_zm) = after_salt.split_at_checked(expected)
                .ok_or_else(|| invalid("Zone map page count differs from page count"))?;
            rest = after_zm;
            let mut pages = Vec::with_capacity(decoder.page_count());
            for _ in 0..decoder.page_count() {
                let (entry_bytes, after_entry) = zm_bytes.split_first_chunk::<PAGE_ZONE_MAP_LEN>()
                    .ok_or_else(|| invalid("Zone map page entry is truncated"))?;
                zm_bytes = after_entry;
                pages.push(PageZoneMap::decode(entry_bytes)?);
            }
            let lattice = CompiledLabelLattice::decode(&mut rest, &pages)?;
            Some(IndexedZoneMaps { maps: PageDirectoryZoneMaps { zone_map_salt: *zone_map_salt, pages }, lattice })
        } else {
            None
        };

        if !rest.is_empty() {
            return Err(invalid("Trailing bytes in page directory"));
        }
        footer_start.checked_add(footer_length as u64).and_then(|length| length.checked_add(10))
            .ok_or_else(|| invalid("Run file length overflow"))?;
        Ok((Self {
            footer_start, footer: footer.to_vec(),
            digests: digest_slice.chunks_exact(DIGEST_LEN).map(|digest| digest.try_into().expect("digest width")).collect(),
            audit,
            zone_maps,
            charge,
        }, decoder))
    }

    /// This directory with each named page's digest replaced: a patched page's, which keeps its frame's place and
    /// length.
    pub fn patched(&self, digests: impl IntoIterator<Item = (usize, [u8; DIGEST_LEN])>) -> Result<Self> {
        let mut patched = Self {
            footer_start: self.footer_start, footer: self.footer.clone(), digests: self.digests.clone(),
            audit: None, zone_maps: None, charge: Arc::clone(&self.charge),
        };
        for (page, digest) in digests {
            *patched.digests.get_mut(page).ok_or_else(|| invalid("A patched page is outside the published directory"))? = digest;
        }
        Ok(patched)
    }

    /// Replaces both digests and audit entries for patched pages, updating `dir_salt` for cryptographic erasure.
    pub fn patched_with_audit(
        &self,
        updates: impl IntoIterator<Item = (usize, [u8; DIGEST_LEN], PageAuditEntry)>,
        new_dir_salt: [u8; 32],
    ) -> Result<Self> {
        let mut audit = self.audit.clone().ok_or_else(|| invalid("Cannot patch audit entries without existing audit metadata"))?;
        let mut patched = Self {
            footer_start: self.footer_start, footer: self.footer.clone(), digests: self.digests.clone(),
            audit: None, zone_maps: None, charge: Arc::clone(&self.charge),
        };
        for (page, digest, entry) in updates {
            *patched.digests.get_mut(page).ok_or_else(|| invalid("A patched page is outside the published directory"))? = digest;
            *audit.pages.get_mut(page).ok_or_else(|| invalid("A patched page is outside the published audit directory"))? = entry;
        }
        audit.dir_salt = new_dir_salt;
        patched.audit = Some(audit);
        Ok(patched)
    }

    pub(crate) fn page_count(&self) -> usize { self.digests.len() }

    pub fn file_size(&self) -> u64 { self.footer_start + self.footer.len() as u64 + 10 }

    pub fn digest(&self, page: usize) -> Result<[u8; DIGEST_LEN]> {
        self.digests.get(page).copied().ok_or_else(|| invalid("Page is outside the published directory"))
    }

    pub fn verify(&self, page: usize, bytes: &[u8]) -> Result<()> {
        verify_frame(&self.digests, page, bytes)
    }

    pub(crate) fn digests(&self) -> &[[u8; DIGEST_LEN]] { &self.digests }

    pub fn serialization_bound(&self) -> Result<usize> {
        self.encoded_len()?.checked_mul(8)
            .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))
    }

    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.charge }
}

/// Refuses the bytes of `page` unless `published` records their digest there.
pub(crate) fn verify_frame(published: &[[u8; DIGEST_LEN]], page: usize, bytes: &[u8]) -> Result<()> {
    if page >= published.len() { return Err(invalid("Page is outside the published directory")); }
    if !frame_is(published, page, &frame_digest([bytes])) {
        return Err(Anomaly::from_code(crate::errors::FRAME_DIGEST, "Arrow frame differs from its published digest"));
    }
    Ok(())
}

fn footer_layout(trailer_start: u64, trailer: [u8; 10]) -> Result<(u64, usize)> {
    let length = arrow_ipc::reader::read_footer_length(trailer).map_err(invalid)?;
    let start = trailer_start.checked_sub(length as u64).ok_or_else(|| invalid("Run footer exceeds the file"))?;
    Ok((start, length))
}

fn read_frame(mut reader: impl Read, mut remaining: u64, buffer: &mut [u8], mut feed: impl FnMut(&[u8])) -> Result<()> {
    while remaining != 0 {
        let length = remaining.min(buffer.len() as u64) as usize;
        reader.read_exact(&mut buffer[..length]).map_err(invalid)?;
        feed(&buffer[..length]);
        remaining -= length as u64;
    }
    Ok(())
}

fn decoder(footer: &[u8], footer_start: u64) -> Result<PageDecoder> {
    let decoder = PageDecoder::from_footer(footer, footer_start, None)?;
    if decoder.dictionary_count() != 0 { return Err(invalid("Run frames require an independently decodable schema")); }
    let mut end = 0;
    for page in 0..decoder.page_count() {
        let range = decoder.page_range(page)?;
        if range.is_empty() || range.start < end { return Err(invalid("Run page ranges overlap or are empty")); }
        end = range.end;
    }
    Ok(decoder)
}

fn allocation_bound(encoded_bytes: usize) -> Result<usize> {
    encoded_bytes.checked_mul(16).and_then(|bytes| bytes.checked_add(65_536))
        .ok_or_else(|| invalid("Page directory allocation exceeds addressable memory"))
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::PAGE_DIRECTORY, message.to_string())
}

#[cfg(test)]
mod tests {
    use std::{io::Cursor, sync::Arc};

    use arrow_array::{Int64Array, RecordBatch};
    use rtdb_budget::memory::MemoryBudget;

    use super::PageDirectory;
    use crate::ipc::write_file;

    #[test]
    fn published_directory_detects_changed_frame_bytes() {
        let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![17])) as arrow_array::ArrayRef)]).unwrap();
        let mut data = write_file(&batch.schema(), &[batch.clone(), batch]).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let published = PageDirectory::capture(&mut Cursor::new(data.as_slice()), &memory).unwrap();
        let slices = PageDirectory::capture_bytes(&data, &memory).unwrap();
        assert_eq!(slices.encode().unwrap(), published.encode().unwrap());
        let (directory, decoder) = PageDirectory::decode(&published.encode().unwrap(), |bound| memory.reserve(bound)).unwrap();
        let frame = decoder.page_range(1).unwrap();
        let frame = frame.start as usize..frame.end as usize;
        assert_eq!(directory.file_size(), data.len() as u64);
        directory.verify(1, &data[frame.clone()]).unwrap();
        data[frame.end - 1] ^= 1;
        assert_eq!(directory.verify(1, &data[frame]).unwrap_err().code.name, "rtdb.format/frame-digest");
    }

    #[test]
    fn a_file_held_to_its_directory_reads_no_changed_page_and_no_other_layout() {
        let page = |value| RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![value])) as arrow_array::ArrayRef)]).unwrap();
        let (first, second) = (page(17), page(18));
        let mut data = write_file(&first.schema(), &[first.clone(), second.clone()]).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let captured = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let (directory, published) = PageDirectory::decode(&captured.encode().unwrap(), |bound| memory.reserve(bound)).unwrap();
        let open = |data: &[u8]| crate::ipc::ArrowFile::open(data.into(), None).unwrap();

        let mut file = open(&data);
        file.hold_to(&directory, &published, &memory).unwrap();
        assert_eq!(file.read_page(0).unwrap(), first);
        assert_eq!(file.read_page(1).unwrap(), second);

        let end = published.page_range(1).unwrap().end as usize;
        let changed = data[..end].iter().rposition(|byte| *byte == 18).unwrap();
        data[changed] = 19;
        assert_eq!(open(&data).read_page(1).unwrap(), page(19), "without the directory the changed page reads as any other");
        let mut file = open(&data);
        file.hold_to(&directory, &published, &memory).unwrap();
        assert_eq!(file.read_page(0).unwrap(), first);
        assert_eq!(file.read_page(1).unwrap_err().code.name, "rtdb.format/frame-digest");

        let shorter = write_file(&first.schema(), &[first]).unwrap();
        assert_eq!(open(&shorter).hold_to(&directory, &published, &memory).unwrap_err().code.name, crate::errors::PAGE_DIRECTORY.name);
    }

    #[test]
    fn page_directory_slice_capture_matches_stream_for_large_frames() {
        let array = Arc::new(Int64Array::from_iter_values(0..4096)) as arrow_array::ArrayRef;
        let batch = RecordBatch::try_from_iter([("value", array)]).unwrap();
        let data = write_file(&batch.schema(), &[batch.clone(), batch]).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let streamed = PageDirectory::capture(&mut Cursor::new(data.as_slice()), &memory).unwrap();
        let slices = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let encoded = slices.encode().unwrap();
        assert_eq!(encoded, streamed.encode().unwrap());
        let (_, decoder) = PageDirectory::decode(&encoded, |bound| memory.reserve(bound)).unwrap();
        let range = decoder.page_range(0).unwrap();
        assert!(range.end - range.start > 8192);
    }

    #[test]
    fn page_directory_slice_capture_rejects_invalid_trailers_and_frames() {
        let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![17])) as arrow_array::ArrayRef)]).unwrap();
        let data = write_file(&batch.schema(), &[batch]).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let trailer_start = data.len() - 10;
        let (footer_start, _) = super::footer_layout(trailer_start as u64, data[trailer_start..].try_into().unwrap()).unwrap();
        let no_frames = [&data[..8], &data[footer_start as usize..]].concat();
        let mut bad_magic = data.clone();
        *bad_magic.last_mut().unwrap() ^= 1;
        for invalid in [&data[..9], &bad_magic, &no_frames] {
            assert!(PageDirectory::capture_bytes(invalid, &memory).is_err());
            assert!(PageDirectory::capture(&mut Cursor::new(invalid), &memory).is_err());
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn page_directory_slice_capture_reserves_before_building_the_directory() {
        let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![17])) as arrow_array::ArrayRef)]).unwrap();
        let data = write_file(&batch.schema(), &[batch]).unwrap();
        let memory = MemoryBudget::new(1);
        let error = PageDirectory::capture_bytes(&data, &memory).err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn page_directory_v2_audit_round_trips_and_verifies_salted_proofs() {
        let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![17, 19])) as arrow_array::ArrayRef)]).unwrap();
        let data = write_file(&batch.schema(), &[batch.clone(), batch]).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let salt_a = [0x11; 32];
        let salt_b = [0x22; 32];
        let dir_a = PageDirectory::capture_bytes_with_audit(&data, &salt_a, &memory).unwrap();
        let dir_b = PageDirectory::capture_bytes_with_audit(&data, &salt_b, &memory).unwrap();

        assert!(dir_a.audit().is_some());
        assert_ne!(dir_a.dir_commitment(), dir_b.dir_commitment());

        let mut encoded = Vec::new();
        dir_a.encode_into(&mut encoded).unwrap();
        assert!(encoded.starts_with(super::MAGIC_V2));
        let (reopened, decoder) = PageDirectory::open(&encoded, &memory).unwrap();
        assert_eq!(reopened.audit(), dir_a.audit());
        assert_eq!(reopened.dir_commitment(), dir_a.dir_commitment());

        let range = decoder.page_range(1).unwrap();
        let frame = &data[range.start as usize..range.end as usize];
        let page_salt = reopened.audit().unwrap().pages[1].page_salt;
        let leaf = super::audit_row_leaf(&page_salt, 0, frame);
        let proof = reopened.page_audit_proof(1, &[leaf], 0).unwrap().unwrap();
        assert!(proof.row_proof.verifies(&[leaf], &proof.row_root));
        let page_leaf = super::audit_page_leaf(1, &proof.page_digest, &proof.page_salt, &proof.row_root);
        assert!(proof.dir_proof.verifies(&[page_leaf], &proof.dir_tree));
        assert_eq!(
            Some(super::audit_dir_commitment(&proof.dir_salt, &proof.dir_tree)),
            reopened.dir_commitment()
        );
        // RTDBDIR2 legacy directory has no zone maps and conservatively admits every page.
        assert!(reopened.zone_maps().is_none());
        assert!(reopened.may_match_zone_map(
            0,
            &crate::zone_map::ZoneMapFilter::unrestricted().with_clearance(0),
        ));
    }

    #[test]
    fn page_directory_v3_zone_maps_and_audit_round_trip_and_prune() {
        use rtdb_value::{
            id::Iid,
            ordered::StructFields,
            time::Interval,
            timestamp::Timestamp,
            unit_digest::UnitDigest,
            value::Value,
        };
        use crate::{
            batch::build_event_batch,
            event::{StoredEvent, StoredOperation},
            zone_map::{ClosedUnitsFilter, ValidTimeRange, ZoneMapDecision, ZoneMapFilter, label_bit},
        };

        let make_ev = |id: u8, valid: (i64, i64), label: &[u8], unit: &[u8]| StoredEvent {
            admission: None,
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([id; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![id])),
                ("label".into(), Value::Binary(label.to_vec())),
                ("_units".into(), Value::List(vec![Value::Binary(unit.to_vec())].into())),
            ])),
            recency: None,
        };
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("label".into(), Value::Binary(Vec::new()).logical_type()),
            ("_units".into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
        ]);
        let page0 = build_event_batch(&[make_ev(1, (100, 200), b"alpha", b"u-alpha")], Some(fields.clone()), None).unwrap();
        let page1 = build_event_batch(&[make_ev(2, (500, 600), b"beta", b"u-beta")], Some(fields), None).unwrap();
        let data = write_file(&page0.schema(), &[page0, page1]).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let unit_salt = [0x33; 32];

        // Zone-maps-only RTDBDIR3
        let dir_zm = PageDirectory::capture_bytes_with_zone_maps(&data, &unit_salt, Some("label"), &memory).unwrap();
        let mut enc_zm = Vec::new();
        dir_zm.encode_into(&mut enc_zm).unwrap();
        assert!(enc_zm.starts_with(super::MAGIC_V3));
        assert_eq!(enc_zm.len(), dir_zm.encoded_len().unwrap());
        let (reopened_zm, _) = PageDirectory::open(&enc_zm, &memory).unwrap();
        assert!(reopened_zm.audit().is_none());
        assert_eq!(reopened_zm.zone_maps(), dir_zm.zone_maps());

        // Combined audit + zone-maps RTDBDIR3
        let dir_both = PageDirectory::capture_bytes_with_audit_and_zone_maps(&data, &unit_salt, Some("label"), &memory).unwrap();
        let mut enc_both = Vec::new();
        dir_both.encode_into(&mut enc_both).unwrap();
        assert!(enc_both.starts_with(super::MAGIC_V3));
        assert_eq!(enc_both.len(), dir_both.encoded_len().unwrap());
        let (reopened_both, _) = PageDirectory::open(&enc_both, &memory).unwrap();
        assert_eq!(reopened_both.audit(), dir_both.audit());
        assert_eq!(reopened_both.zone_maps(), dir_both.zone_maps());

        let zm_salt = reopened_both.zone_map_salt().unwrap();
        let alpha_only = ZoneMapFilter::unrestricted().with_clearance(label_bit(zm_salt, b"alpha"));
        assert_eq!(reopened_both.evaluate_zone_map(0, &alpha_only), ZoneMapDecision::MayMatch);
        // Valid-time window only hitting page 1
        let window_p1 = ZoneMapFilter::unrestricted().with_valid_range(ValidTimeRange::half_open(550, 560).unwrap());
        assert_eq!(reopened_both.evaluate_zone_map(0, &window_p1), ZoneMapDecision::SkipValidTime);
        assert_eq!(reopened_both.evaluate_zone_map(1, &window_p1), ZoneMapDecision::MayMatch);

        let query = crate::zone_map::ZoneMapQuery::unrestricted()
            .with_valid_range(ValidTimeRange::half_open(550, 560).unwrap());
        let compiled = reopened_both.compile_zone_map_query(&query).unwrap();
        for pages in [vec![], vec![0], vec![0, 1], vec![1, usize::MAX, 0, 1, 0]] {
            let expected: Vec<_> = pages.iter().map(|&p| reopened_both.evaluate_zone_map_query(p, &query)).collect();
            assert_eq!(reopened_both.evaluate_pages(&pages, &compiled), expected);
        }

        // Closed erasure unit skipping page 0 only
        let closed_alpha = [UnitDigest::of(b"u-alpha").0];
        let closed_filter = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed_alpha));
        assert_eq!(reopened_both.evaluate_zone_map(0, &closed_filter), ZoneMapDecision::SkipAllErased);
        assert_eq!(reopened_both.evaluate_zone_map(1, &closed_filter), ZoneMapDecision::MayMatch);
    }
}
