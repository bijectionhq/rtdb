use std::{io::{Read, Seek, SeekFrom}, ops::Range, sync::Arc};

use arrow_buffer::Buffer;
use base64::{Engine, engine::general_purpose::STANDARD};
use rtdb_history::merkle::TreeRoot;
use sha2::{Digest, Sha256};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_value::error::{Anomaly, Result}, rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN as DIGEST_LEN, frame_digest}};

use crate::{
    arrow_tail::{TAIL_BYTES, TailFault, footer_in, footer_place},
    batch::EventBatch,
    field,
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

/// The salted root over the rows of one page, as a directory may store it. No build writes one, and nothing checks a row
/// against it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageAuditEntry {
    pub page_salt: [u8; 32],
    pub row_root: TreeRoot,
}

/// The row roots of every page of a run with the salt of the directory. They lie inside the sealed directory, so that the
/// erasure of the metadata unit takes the salts with it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageDirectoryAudit {
    pub dir_salt: [u8; 32],
    pub pages: Vec<PageAuditEntry>,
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
        let trailer_start = file_size.checked_sub(TAIL_BYTES as u64).ok_or_else(|| invalid(TailFault::Short))?;
        reader.seek(SeekFrom::Start(trailer_start)).map_err(invalid)?;
        let mut trailer = [0; TAIL_BYTES];
        reader.read_exact(&mut trailer).map_err(invalid)?;
        let Range { start: footer_start, end } = footer_place(file_size, trailer).map_err(invalid)?;
        let footer_length = usize::try_from(end - footer_start).map_err(invalid)?;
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
        let place = footer_in(data).map_err(invalid)?;
        let charge = memory.reserve(allocation_bound(place.len())?)?;
        let footer = data.get(place.clone()).ok_or_else(|| invalid("Arrow footer passes its file"))?.to_vec();
        Self::from_footer(place.start as u64, footer, charge, |range| {
            let start = usize::try_from(range.start).map_err(invalid)?;
            let end = usize::try_from(range.end).map_err(invalid)?;
            let frame = data.get(start..end).ok_or_else(|| invalid("Arrow frame exceeds its file"))?;
            Ok(frame_digest([frame]))
        })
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
        let decoder = decoder(&directory.footer, directory.footer_start, invalid)?;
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

    fn from_footer(
        footer_start: u64, footer: Vec<u8>, charge: Arc<MemoryReservation>,
        mut digest_frame: impl FnMut(Range<u64>) -> Result<[u8; DIGEST_LEN]>,
    ) -> Result<Self> {
        let decoder = decoder(&footer, footer_start, invalid)?;
        let mut digests = Vec::with_capacity(decoder.page_count());
        for page in 0..decoder.page_count() {
            digests.push(digest_frame(decoder.page_range(page)?)?);
        }
        Ok(Self { footer_start, footer, digests, audit: None, zone_maps: None, charge })
    }

    /// Attaches salted per-page zone maps for every page of this directory.
    pub fn with_zone_maps(mut self, zone_maps: IndexedZoneMaps) -> Result<Self> {
        if zone_maps.maps.pages.len() != self.digests.len() {
            return Err(invalid("Page zone map count differs from page count"));
        }
        self.zone_maps = Some(zone_maps);
        Ok(self)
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
    #[cfg(test)]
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
        if pages.is_sorted_by(|page, next| page < next) {
            return pages.iter().map(|&page| self.evaluate_compiled_zone_map_query(page, compiled)).collect();
        }
        let mut decisions = vec![ZoneMapDecision::MayMatch; pages.len()];
        let mut decided = None;
        for index in crate::probe::permutation(pages) {
            let (Some(&page), Some(slot)) = (pages.get(index), decisions.get_mut(index)) else { continue };
            let decision = match decided {
                Some((last, decision)) if last == page => decision,
                _ => self.evaluate_compiled_zone_map_query(page, compiled),
            };
            decided = Some((page, decision));
            *slot = decision;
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
        let bytes = STANDARD.decode(encoded).map_err(damaged)?;
        Self::decode_bytes(&bytes, charge)
    }

    pub fn open(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<(Self, PageDecoder)> {
        Self::decode_bytes(bytes, memory.reserve(allocation_bound(bytes.len())?)?)
    }

    pub(crate) fn decode_bytes(bytes: &[u8], charge: Arc<MemoryReservation>) -> Result<(Self, PageDecoder)> {
        let Some(header) = bytes.get(..HEADER_LEN) else {
            return Err(damaged("Unknown page directory format"));
        };
        enum FormatVersion { V1, V2, V3 }
        let version = if header.starts_with(MAGIC) {
            FormatVersion::V1
        } else if header.starts_with(MAGIC_V2) {
            FormatVersion::V2
        } else if header.starts_with(MAGIC_V3) {
            FormatVersion::V3
        } else {
            return Err(damaged("Unknown page directory format"));
        };
        let mut place = header.get(8..).unwrap_or_default();
        let (Some(footer_start), Some(footer_length)) = (field::u64_le(&mut place), field::u32_le(&mut place)) else {
            return Err(damaged("Unknown page directory format"));
        };
        let footer_length = footer_length as usize;
        let footer_end = HEADER_LEN.checked_add(footer_length).ok_or_else(|| damaged("Run directory length overflow"))?;
        let footer = bytes.get(HEADER_LEN..footer_end).ok_or_else(|| damaged("Run directory is truncated"))?;
        let decoder = decoder(footer, footer_start, damaged).map_err(|error| crate::errors::CORRUPT_PAGE_DIRECTORY.stored(error))?;
        let digest_bytes = decoder.page_count().checked_mul(DIGEST_LEN)
            .ok_or_else(|| damaged("Frame digest length overflow"))?;
        let mut rest = bytes.get(footer_end..).unwrap_or_default();
        let digest_slice = field::take(&mut rest, digest_bytes)
            .ok_or_else(|| damaged("Frame digest count differs from page count"))?;

        let (has_audit, has_zone_maps) = match version {
            FormatVersion::V1 => (false, false),
            FormatVersion::V2 => (true, false),
            FormatVersion::V3 => {
                let [flags] = field::array(&mut rest)
                    .ok_or_else(|| damaged("V3 page directory section flags truncated"))?;
                if (flags & !V3_KNOWN_SECTIONS) != 0 {
                    return Err(damaged("Unknown V3 page directory section flags"));
                }
                ((flags & V3_SECTION_AUDIT) != 0, (flags & V3_SECTION_ZONE_MAPS) != 0)
            }
        };

        let audit = if has_audit {
            let dir_salt = field::array(&mut rest)
                .ok_or_else(|| damaged("Audit page directory is truncated"))?;
            let expected = decoder.page_count().checked_mul(PAGE_AUDIT_ENTRY_LEN)
                .ok_or_else(|| damaged("Audit page directory length overflow"))?;
            let mut entries = field::take(&mut rest, expected)
                .ok_or_else(|| damaged("Audit page entry count differs from page count"))?;
            let mut pages = Vec::with_capacity(decoder.page_count());
            for _ in 0..decoder.page_count() {
                let page_salt = field::array(&mut entries)
                    .ok_or_else(|| damaged("Audit page entry is truncated"))?;
                let row_root = TreeRoot::take(&mut entries)
                    .ok_or_else(|| damaged("Audit page row root is invalid"))?;
                pages.push(PageAuditEntry { page_salt, row_root });
            }
            Some(PageDirectoryAudit { dir_salt, pages })
        } else {
            None
        };

        let zone_maps = if has_zone_maps {
            let zone_map_salt = field::array(&mut rest)
                .ok_or_else(|| damaged("Zone map page directory is truncated"))?;
            let expected = decoder.page_count().checked_mul(PAGE_ZONE_MAP_LEN)
                .ok_or_else(|| damaged("Zone map page directory length overflow"))?;
            let mut entries = field::take(&mut rest, expected)
                .ok_or_else(|| damaged("Zone map page count differs from page count"))?;
            let mut pages = Vec::with_capacity(decoder.page_count());
            for _ in 0..decoder.page_count() {
                let entry = field::array(&mut entries)
                    .ok_or_else(|| damaged("Zone map page entry is truncated"))?;
                pages.push(PageZoneMap::decode(&entry)?);
            }
            let lattice = CompiledLabelLattice::decode(&mut rest, &pages)?;
            Some(IndexedZoneMaps { maps: PageDirectoryZoneMaps { zone_map_salt, pages }, lattice })
        } else {
            None
        };

        if !rest.is_empty() {
            return Err(damaged("Trailing bytes in page directory"));
        }
        footer_start.checked_add(footer_length as u64).and_then(|length| length.checked_add(10))
            .ok_or_else(|| damaged("Run file length overflow"))?;
        Ok((Self {
            footer_start, footer: footer.to_vec(),
            digests: digest_slice.as_chunks::<DIGEST_LEN>().0.to_vec(),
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
        return Err(crate::errors::FRAME_DIGEST.because("Arrow frame differs from its published digest"));
    }
    Ok(())
}

fn read_frame(mut reader: impl Read, mut remaining: u64, buffer: &mut [u8], mut feed: impl FnMut(&[u8])) -> Result<()> {
    while remaining != 0 {
        let length = remaining.min(buffer.len() as u64) as usize;
        let (chunk, _) = buffer.split_at_mut(length);
        reader.read_exact(chunk).map_err(invalid)?;
        feed(chunk);
        remaining -= length as u64;
    }
    Ok(())
}

/// The pages of a footer. `refuse` tells a stored footer from that of a file that is being written.
fn decoder(footer: &[u8], footer_start: u64, refuse: fn(&'static str) -> Anomaly) -> Result<PageDecoder> {
    let decoder = PageDecoder::from_footer(footer, footer_start, None)?;
    if decoder.dictionary_count() != 0 { return Err(refuse("Run frames require an independently decodable schema")); }
    let mut end = 0;
    for page in 0..decoder.page_count() {
        let range = decoder.page_range(page)?;
        if range.is_empty() || range.start < end { return Err(refuse("Run page ranges overlap or are empty")); }
        end = range.end;
    }
    Ok(decoder)
}

fn allocation_bound(encoded_bytes: usize) -> Result<usize> {
    encoded_bytes.checked_mul(16).and_then(|bytes| bytes.checked_add(65_536))
        .ok_or_else(|| invalid("Page directory allocation exceeds addressable memory"))
}

fn damaged(error: impl std::fmt::Display) -> Anomaly { crate::errors::CORRUPT_PAGE_DIRECTORY.because(error) }

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::PAGE_DIRECTORY, message.to_string())
}

#[cfg(test)]
mod tests {
    use std::{io::Cursor, sync::Arc};

    use arrow_array::{Int64Array, RecordBatch};
    use rtdb_budget::memory::MemoryBudget;

    use super::PageDirectory;
    use crate::{arrow_tail::footer_in, ipc::write_file};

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
        assert_eq!(directory.verify(1, &data[frame]).unwrap_err().code, crate::errors::FRAME_DIGEST.code());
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
        assert_eq!(open(&shorter).hold_to(&directory, &published, &memory).unwrap_err().code, crate::errors::CORRUPT_PAGE_DIRECTORY.code());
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
        let no_frames = [&data[..8], &data[footer_in(&data).unwrap().start..]].concat();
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

    fn row_roots(pages: u8) -> super::PageDirectoryAudit {
        let page = |page| super::PageAuditEntry { page_salt: [page; 32], row_root: super::TreeRoot::of(&[[page; 32]]) };
        super::PageDirectoryAudit { dir_salt: [0x11; 32], pages: (0..pages).map(page).collect() }
    }

    #[test]
    fn page_directory_v2_reads_back_the_row_roots_it_stores() {
        let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![17, 19])) as arrow_array::ArrayRef)]).unwrap();
        let data = write_file(&batch.schema(), &[batch.clone(), batch]).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let mut directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        directory.audit = Some(row_roots(2));

        let mut encoded = Vec::new();
        directory.encode_into(&mut encoded).unwrap();
        assert!(encoded.starts_with(super::MAGIC_V2));
        assert_eq!(encoded.len(), directory.encoded_len().unwrap());
        let (reopened, _) = PageDirectory::open(&encoded, &memory).unwrap();
        assert_eq!(reopened.audit, directory.audit);
        encoded.pop();
        assert!(PageDirectory::open(&encoded, &memory).is_err());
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
        assert!(reopened_zm.audit.is_none());
        assert_eq!(reopened_zm.zone_maps(), dir_zm.zone_maps());

        // Combined audit + zone-maps RTDBDIR3
        let mut dir_both = PageDirectory::capture_bytes_with_zone_maps(&data, &unit_salt, Some("label"), &memory).unwrap();
        dir_both.audit = Some(row_roots(2));
        let mut enc_both = Vec::new();
        dir_both.encode_into(&mut enc_both).unwrap();
        assert!(enc_both.starts_with(super::MAGIC_V3));
        assert_eq!(enc_both.len(), dir_both.encoded_len().unwrap());
        let (reopened_both, _) = PageDirectory::open(&enc_both, &memory).unwrap();
        assert_eq!(reopened_both.audit, dir_both.audit);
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
