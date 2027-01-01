use crate::page_directory_step;

use std::{io::{Read, Seek, SeekFrom}, ops::Range, sync::Arc};

use arrow_buffer::Buffer;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use rtdb_storage_encoding::merkle::TreeRoot;
use sha2::{Digest, Sha256};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::field,
    rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN as DIGEST_LEN, frame_digest},
};

use crate::{
    batch::EventBatch,
    published_frames::verify_frame,
    ipc::{ArrowFile, PageDecoder},
    zone_map::{
        CompiledLabelLattice, CompiledZoneMapQuery, IndexedPage, IndexedZoneMaps, PAGE_ZONE_MAP_LEN, PageDirectoryZoneMaps, PageZoneMap,
        ZoneMapDecision, ZoneMapFilter, ZoneMapQuery, derive_zone_map_salt,
    },
};
use rtdb_ipc::{arrow_tail::{TAIL_BYTES, TailFault, footer_in, footer_place}, file_block::page_after};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sections;
mod writer;

pub use writer::PageFileWriter;

use parts::{Misread, Salted, read_head, read_parts};
use sections::{Format, Sections, encoded_flags, format_of};

const MAGIC: &[u8; 8] = b"RTDBDIR1";
const MAGIC_V2: &[u8; 8] = b"RTDBDIR2";
const MAGIC_V3: &[u8; 8] = b"RTDBDIR3";
const HEADER_LEN: usize = 20;
const PAGE_AUDIT_ENTRY_LEN: usize = 32 + 40;

const _: () = assert!(u64::from_le_bytes(*MAGIC) == parts::FIRST);
const _: () = assert!(u64::from_le_bytes(*MAGIC_V2) == parts::SECOND);
const _: () = assert!(u64::from_le_bytes(*MAGIC_V3) == parts::THIRD);
const _: () = assert!(parts::DIGEST == DIGEST_LEN && parts::ROOT == PAGE_AUDIT_ENTRY_LEN && parts::SUMMARY == PAGE_ZONE_MAP_LEN);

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
    footer: Bytes,
    digests: Arc<Vec<[u8; DIGEST_LEN]>>,
    audit: Option<PageDirectoryAudit>,
    zone_maps: Option<IndexedZoneMaps>,
    charge: Arc<MemoryReservation>,
}

impl ArrowFile {
    /// Holds every page read from here on to the digest `directory` records of it. `footer` is the directory's own copy of
    /// the file's footer. A file whose footer names another schema or other blocks is refused.
    pub fn hold_to(&mut self, directory: &PageDirectory, footer: &PageDecoder, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.hold_frames(&directory.digests, footer, memory)
    }
}

impl PageDirectory {
    pub fn capture(reader: &mut (impl Read + Seek), memory: &Arc<MemoryBudget>) -> Result<Self> {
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
        let decoder = decoder(&footer, footer_start, invalid)?;
        let digests = read_frames(reader, decoder.page_count(), |page| decoder.page_range(page))?;
        Ok(Self { footer_start, footer: footer.into(), digests: Arc::new(digests), audit: None, zone_maps: None, charge })
    }

    /// Captures the exact page directory of a finished Arrow file held in memory.
    pub fn capture_bytes(data: &[u8], memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::capture_bytes_and_decoder(data, memory).map(|(directory, _)| directory)
    }

    fn capture_bytes_and_decoder(data: &[u8], memory: &Arc<MemoryBudget>) -> Result<(Self, PageDecoder)> {
        let place = footer_in(data).map_err(invalid)?;
        let charge = memory.reserve(allocation_bound(place.len())?)?;
        let footer_start = page_directory_step::data_end(&place);
        let footer = data.get(place).ok_or_else(|| invalid("Arrow footer passes its file"))?;
        Self::from_footer(footer_start, Bytes::copy_from_slice(footer), charge, |range| {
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
        let (mut directory, decoder) = Self::capture_bytes_and_decoder(data, memory)?;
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
        footer_start: u64, footer: Bytes, charge: Arc<MemoryReservation>,
        mut digest_frame: impl FnMut(Range<u64>) -> Result<[u8; DIGEST_LEN]>,
    ) -> Result<(Self, PageDecoder)> {
        let decoder = decoder(&footer, footer_start, invalid)?;
        let mut digests = Vec::with_capacity(decoder.page_count());
        for page in 0..decoder.page_count() {
            digests.push(digest_frame(decoder.page_range(page)?)?);
        }
        let directory = Self { footer_start, footer, digests: Arc::new(digests), audit: None, zone_maps: None, charge };
        Ok((directory, decoder))
    }

    /// Attaches salted per-page zone maps for every page of this directory.
    pub fn with_zone_maps(mut self, zone_maps: IndexedZoneMaps) -> Result<Self> {
        if !page_directory_step::entries_cover_pages(zone_maps.maps.pages.len(), self.digests.len()) {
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
        if let Some(next) = zms.maps.pages.get(page_directory_step::prefetch_page(page)) {
            rtdb_budget::prefetch::prefetch_read_l1(next);
        }
        zms.evaluate(page, compiled)
    }

    /// Evaluate distinct page numbers in physical order and scatter decisions to request order.
    pub fn evaluate_pages(&self, pages: &[usize], compiled: &CompiledZoneMapQuery) -> Vec<ZoneMapDecision> {
        if pages.is_sorted_by(|page, next| page_directory_step::ordered_pair(*page, *next)) {
            return pages.iter().map(|&page| self.evaluate_compiled_zone_map_query(page, compiled)).collect();
        }
        let mut decisions = vec![ZoneMapDecision::MayMatch; pages.len()];
        let mut decided = None;
        for index in crate::probe::permutation(pages) {
            let (Some(&page), Some(slot)) = (pages.get(index), decisions.get_mut(index)) else { continue };
            let decision = match decided {
                Some((last, decision)) if page_directory_step::reuse_decision(last, page) => decision,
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
            .and_then(|bytes| page_directory_step::section_flags(bytes, self.zone_maps.is_some()))
            .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))?;
        if let Some(audit) = &self.audit {
            total = audit.pages.len().checked_mul(PAGE_AUDIT_ENTRY_LEN)
                .and_then(|bytes| page_directory_step::salted_section(total, bytes))
                .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))?;
        }
        if let Some(zms) = &self.zone_maps {
            total = zms.maps.pages.len().checked_mul(PAGE_ZONE_MAP_LEN)
                .and_then(|bytes| bytes.checked_add(zms.lattice.encoded_len()?))
                .and_then(|bytes| page_directory_step::salted_section(total, bytes))
                .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))?;
        }
        Ok(total)
    }

    pub fn encode_into(&self, bytes: &mut Vec<u8>) -> Result<()> {
        let footer_length = u32::try_from(self.footer.len()).map_err(invalid)?;
        let sections = Sections { audit: self.audit.is_some(), zone_maps: self.zone_maps.is_some() };
        let format = format_of(sections);
        bytes.extend_from_slice(match format { Format::V1 => MAGIC, Format::V2 => MAGIC_V2, Format::V3 => MAGIC_V3 });
        bytes.extend_from_slice(&self.footer_start.to_le_bytes());
        bytes.extend_from_slice(&footer_length.to_le_bytes());
        bytes.extend_from_slice(&self.footer);
        bytes.extend_from_slice(self.digests.as_flattened());
        if let Some(flags) = encoded_flags(sections) { bytes.push(flags); }
        self.encode_sections(bytes)
    }

    fn encode_sections(&self, bytes: &mut Vec<u8>) -> Result<()> {
        if let Some(audit) = &self.audit {
            if !page_directory_step::entries_cover_pages(audit.pages.len(), self.digests.len()) {
                return Err(invalid("Page audit entry count differs from page count"));
            }
            bytes.extend_from_slice(&audit.dir_salt);
            for entry in &audit.pages {
                bytes.extend_from_slice(&entry.page_salt);
                entry.row_root.encode_into(bytes);
            }
        }
        if let Some(zms) = &self.zone_maps {
            if !page_directory_step::entries_cover_pages(zms.maps.pages.len(), self.digests.len()) {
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
        let bytes = STANDARD.decode(encoded).map_err(|error| damaged(error.to_string()))?;
        Self::decode_bytes(&bytes, charge)
    }

    pub fn open(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<(Self, PageDecoder)> {
        Self::decode_bytes(bytes, memory.reserve(allocation_bound(bytes.len())?)?)
    }

    fn decode_bytes(bytes: &[u8], charge: Arc<MemoryReservation>) -> Result<(Self, PageDecoder)> {
        let mut rest = bytes;
        let head = read_head(&mut rest).map_err(misread)?;
        let decoder = decoder(head.footer, head.footer_start, damaged).map_err(|error| crate::errors::CORRUPT_PAGE_DIRECTORY.stored(error))?;
        let parts = read_parts(&mut rest, head.format, decoder.page_count()).map_err(misread)?;
        Self::from_parts(head, decoder, parts, rest, charge)
    }

    fn from_parts(
        head: parts::Head<'_>, decoder: PageDecoder, parts: parts::Parts<'_>, mut rest: &[u8], charge: Arc<MemoryReservation>,
    ) -> Result<(Self, PageDecoder)> {
        let audit = match parts.audit {
            Some(Salted { salt: dir_salt, mut entries }) => {
                let mut pages = Vec::with_capacity(decoder.page_count());
                for _ in 0..decoder.page_count() {
                    let page_salt = field::array(&mut entries)
                        .ok_or_else(|| damaged("Audit page entry is truncated"))?;
                    let row_root = TreeRoot::take(&mut entries)
                        .ok_or_else(|| damaged("Audit page row root is invalid"))?;
                    pages.push(PageAuditEntry { page_salt, row_root });
                }
                Some(PageDirectoryAudit { dir_salt, pages })
            }
            None => None,
        };
        let zone_maps = match parts.zone_maps {
            Some(Salted { salt: zone_map_salt, mut entries }) => {
                let pages = PageZoneMap::decode_all(&mut entries, decoder.page_count())?;
                let lattice = CompiledLabelLattice::decode(&mut rest, &pages)?;
                Some(IndexedZoneMaps { maps: PageDirectoryZoneMaps { zone_map_salt, pages }, lattice })
            }
            None => None,
        };
        if !page_directory_step::directory_complete(rest.len()) {
            return Err(damaged("Trailing bytes in page directory"));
        }
        Ok((Self {
            footer_start: head.footer_start, footer: Bytes::copy_from_slice(head.footer),
            digests: Arc::new(parts.digests.as_chunks::<DIGEST_LEN>().0.to_vec()),
            audit,
            zone_maps,
            charge,
        }, decoder))
    }

    /// This directory with each named page's digest replaced: a patched page's, which keeps its frame's place and
    /// length.
    pub fn patched(&self, digests: impl IntoIterator<Item = (usize, [u8; DIGEST_LEN])>) -> Result<Self> {
        let mut edits = digests.into_iter().peekable();
        let mut digests = Arc::clone(&self.digests);
        if edits.peek().is_some() {
            let entries = Arc::make_mut(&mut digests);
            for (page, digest) in edits {
                *entries.get_mut(page).ok_or_else(|| invalid("A patched page is outside the published directory"))? = digest;
            }
        }
        Ok(Self {
            footer_start: self.footer_start, footer: self.footer.clone(), digests,
            audit: None, zone_maps: None, charge: Arc::clone(&self.charge),
        })
    }

    pub(crate) fn page_count(&self) -> usize { self.digests.len() }

    pub fn file_size(&self) -> u64 { self.footer_start + self.footer.len() as u64 + 10 }

    pub fn digest(&self, page: usize) -> Result<[u8; DIGEST_LEN]> {
        self.digests.get(page).copied().ok_or_else(|| invalid("Page is outside the published directory"))
    }

    pub fn verify(&self, page: usize, bytes: &[u8]) -> Result<()> {
        verify_frame(&self.digests, page, bytes)
    }

    pub fn serialization_bound(&self) -> Result<usize> {
        page_directory_step::serialization_bytes(self.encoded_len()?)
            .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))
    }

    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.charge }
}

/// The decoder has checked every range is nonempty and ordered.
/// A read may span page boundaries, but neither a gap nor the end of the last frame.
fn read_frames(
    reader: &mut (impl Read + Seek), pages: usize, range: impl Fn(usize) -> Result<Range<u64>>,
) -> Result<Vec<[u8; DIGEST_LEN]>> {
    let mut buffer = [0; 8192];
    let mut digests = Vec::with_capacity(pages);
    let mut through = 0;
    let mut ready = 0..0;
    for page in 0..pages {
        let frame = range(page)?;
        if page_directory_step::starts_run(frame.start, through) {
            reader.seek(SeekFrom::Start(frame.start)).map_err(invalid)?;
            through = frame.end;
            for following in page + 1..pages {
                let next = range(following)?;
                if !page_directory_step::extends_run(through, next.start) { break; }
                through = next.end;
            }
        }
        let mut hash = Sha256::new();
        let mut position = frame.start;
        while position < frame.end {
            if ready.is_empty() {
                let length = page_directory_step::frame_chunk(through - position, buffer.len());
                let (chunk, _) = buffer.split_at_mut(length);
                reader.read_exact(chunk).map_err(invalid)?;
                ready = 0..length;
            }
            let count = page_directory_step::frame_chunk(frame.end - position, ready.len());
            let (_, unread) = buffer.split_at(ready.start);
            let (part, _) = unread.split_at(count);
            hash.update(part);
            ready.start += count;
            position += count as u64;
        }
        digests.push(hash.finalize().into());
    }
    Ok(digests)
}

/// The pages of a footer. `refuse` tells a stored footer from that of a file that is being written.
fn decoder(footer: &[u8], footer_start: u64, refuse: fn(&'static str) -> Anomaly) -> Result<PageDecoder> {
    independent_pages(PageDecoder::from_footer(footer, footer_start, None)?, refuse)
}

fn independent_pages(decoder: PageDecoder, refuse: fn(&'static str) -> Anomaly) -> Result<PageDecoder> {
    if !page_directory_step::independent_frames(decoder.dictionary_count()) { return Err(refuse("Run frames require an independently decodable schema")); }
    let mut end = 0;
    for page in 0..decoder.page_count() {
        end = page_after(end, &decoder.page_range(page)?).ok_or_else(|| refuse("Run page ranges overlap or are empty"))?;
    }
    Ok(decoder)
}

/// A run index must count the blocks before it can reserve the schema and block vectors.
/// Keep the verified footer tied to the bytes from which that count was taken.
pub(crate) struct DirectoryInventory<'a> {
    head: parts::Head<'a>,
    footer: rtdb_arrow_ipc::Footer<'a>,
    rest: &'a [u8],
    pages: usize,
}

impl<'a> DirectoryInventory<'a> {
    pub(crate) fn read(mut bytes: &'a [u8]) -> Result<Self> {
        let head = read_head(&mut bytes).map_err(misread)?;
        let footer = rtdb_arrow_ipc::root_as_footer(head.footer).map_err(|_| damaged("Invalid page directory footer"))?;
        let pages = footer.recordBatches().ok_or_else(|| damaged("Arrow footer has no record-batch inventory"))?.len();
        Ok(Self { head, footer, rest: bytes, pages })
    }

    pub(crate) fn page_count(&self) -> usize { self.pages }

    pub(crate) fn decode(mut self, charge: Arc<MemoryReservation>) -> Result<(PageDirectory, PageDecoder)> {
        let decoder = PageDecoder::from_parsed_footer(self.footer, self.head.footer_start, None)
            .and_then(|decoder| independent_pages(decoder, damaged))
            .map_err(|error| crate::errors::CORRUPT_PAGE_DIRECTORY.stored(error))?;
        let parts = read_parts(&mut self.rest, self.head.format, decoder.page_count()).map_err(misread)?;
        PageDirectory::from_parts(self.head, decoder, parts, self.rest, charge)
    }
}

pub(crate) fn allocation_bound(encoded_bytes: usize) -> Result<usize> {
    page_directory_step::allocation_bytes(encoded_bytes)
        .ok_or_else(|| invalid("Page directory allocation exceeds addressable memory"))
}

fn misread(why: Misread) -> Anomaly { damaged(why.reason()) }

fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_PAGE_DIRECTORY.says(message) }

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::PAGE_DIRECTORY, message.to_string())
}

#[cfg(test)]
mod tests {
    use std::{io::Cursor, sync::Arc};

    use arrow_array::{Int64Array, RecordBatch};
    use rtdb_budget::memory::MemoryBudget;

    use super::PageDirectory;
    use rtdb_ipc::{arrow_tail::footer_in, write_file};

    #[test]
    fn published_directory_detects_changed_frame_bytes() {
        let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![17])) as arrow_array::ArrayRef)]).unwrap();
        let mut data = write_file(&batch.schema(), &[batch.clone(), batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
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
        let mut data = write_file(&first.schema(), &[first.clone(), second.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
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

        let shorter = write_file(&first.schema(), &[first], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        assert_eq!(open(&shorter).hold_to(&directory, &published, &memory).unwrap_err().code, crate::errors::CORRUPT_PAGE_DIRECTORY.code());
    }

    #[test]
    fn readers_share_the_inventory_under_their_own_charge_and_patches_keep_it_immutable() {
        let memory = MemoryBudget::new(1 << 24);
        let batch = RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef)]).unwrap();
        let file = write_file(&batch.schema(), &[batch.clone(), batch.clone()], &memory).unwrap();
        let directory = PageDirectory::capture_bytes(&file, &memory).unwrap();
        let (directory, decoder) = PageDirectory::decode(&directory.encode().unwrap(), |n| memory.reserve(n)).unwrap();
        let mut reader = crate::ipc::ArrowFile::open(file.into(), None).unwrap();
        let bytes = 2 * super::DIGEST_LEN;
        assert!(reader.hold_to(&directory, &decoder, &MemoryBudget::new(bytes - 1)).is_err());
        assert_eq!(Arc::strong_count(&directory.digests), 1);
        let admission = MemoryBudget::new(bytes);
        reader.hold_to(&directory, &decoder, &admission).unwrap();
        assert_eq!(Arc::strong_count(&directory.digests), 2);
        assert_eq!(admission.used_bytes(), bytes);
        let same = directory.patched([]).unwrap();
        assert!(Arc::ptr_eq(&same.digests, &directory.digests));
        let patched = directory.patched([(0, [1; 32]), (0, [2; 32])]).unwrap();
        assert_eq!(patched.footer.as_ptr(), directory.footer.as_ptr());
        assert!(!Arc::ptr_eq(&patched.digests, &directory.digests));
        assert_eq!(patched.digest(0).unwrap(), [2; 32]);
        assert_eq!(patched.digest(1).unwrap(), directory.digest(1).unwrap());
        let mut encoded = Vec::new();
        patched.encode_into(&mut encoded).unwrap();
        let start = super::HEADER_LEN + patched.footer.len();
        assert_eq!(&encoded[start..start + super::DIGEST_LEN], &[2; 32]);
        assert_eq!(&encoded[start + super::DIGEST_LEN..], &directory.digest(1).unwrap());
        assert!(directory.patched([(2, [0; 32])]).is_err());
        drop((same, patched, directory, decoder));
        assert_eq!(reader.read_page(0).unwrap(), batch);
        drop(reader);
        assert_eq!(admission.used_bytes(), 0);
    }

    #[test]
    fn adjacent_frames_share_reads_but_never_a_digest_or_a_gap() {
        use std::io::{self, Read, Seek, SeekFrom};
        use rtdb_columnar::frame_digest::frame_digest;

        struct Counted<'a> {
            source: Cursor<&'a [u8]>,
            seeks: Vec<u64>,
            reads: Vec<usize>,
        }
        impl Seek for Counted<'_> {
            fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
                let at = self.source.seek(to)?;
                self.seeks.push(at);
                Ok(at)
            }
        }
        impl Read for Counted<'_> {
            fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
                self.reads.push(bytes.len());
                self.source.read(bytes)
            }
        }

        let data: Vec<u8> = (0..17_000).map(|i| (i % 251) as u8).collect();
        let frames = [4u64..100, 100..8196, 8196..8200, 8200..16_400, 16_500..16_502, 16_502..16_514];
        let range = |page: usize| Ok(frames[page].clone());
        let mut reader = Counted { source: Cursor::new(data.as_slice()), seeks: Vec::new(), reads: Vec::new() };
        let digests = super::read_frames(&mut reader, frames.len(), range).unwrap();
        assert_eq!(reader.seeks, [4, 16_500]);
        assert_eq!(reader.reads, [8192, 8192, 12, 14]);
        assert_eq!(digests.len(), frames.len());
        for (frame, digest) in frames.iter().zip(digests) {
            assert_eq!(digest, frame_digest([&data[frame.start as usize..frame.end as usize]]));
        }
        assert!(super::read_frames(&mut Cursor::new(&data[..16_513]), frames.len(), range).is_err());
    }

    #[test]
    fn zone_map_capture_uses_the_same_validated_ranges_and_frame_digests() {
        let memory = MemoryBudget::new(1 << 24);
        let page = |v| RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![v])) as arrow_array::ArrayRef)]).unwrap();
        let pages = [page(42i64), page(0i64), page(-7i64)];
        let data = write_file(&pages[0].schema(), &pages, &memory).unwrap();
        let (plain, decoder) = PageDirectory::capture_bytes_and_decoder(&data, &memory).unwrap();
        let indexed = PageDirectory::capture_bytes_with_zone_maps(&data, &[8; 32], None, &memory).unwrap();
        assert_eq!(indexed.file_size(), plain.file_size());
        assert_eq!(decoder.page_count(), pages.len());
        for i in 0..pages.len() {
            let frame = decoder.page_range(i).unwrap();
            indexed.verify(i, &data[frame.start as usize..frame.end as usize]).unwrap();
            assert_eq!(indexed.digest(i).unwrap(), plain.digest(i).unwrap());
            assert!(indexed.zone_map(i).is_some());
        }
    }

    #[test]
    fn page_directory_slice_capture_matches_stream_for_large_frames() {
        let array = Arc::new(Int64Array::from_iter_values(0..4096)) as arrow_array::ArrayRef;
        let batch = RecordBatch::try_from_iter([("value", array)]).unwrap();
        let data = write_file(&batch.schema(), &[batch.clone(), batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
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
        let data = write_file(&batch.schema(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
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
        let data = write_file(&batch.schema(), &[batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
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
    fn a_measured_directory_borrows_the_footer_and_checks_every_section_on_decode() {
        let memory = MemoryBudget::new(1 << 24);
        let batch = RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![42])) as arrow_array::ArrayRef)]).unwrap();
        let data = write_file(&batch.schema(), &[batch.clone(), batch], &memory).unwrap();
        let mut directory = PageDirectory::capture_bytes_with_zone_maps(&data, &[8; 32], None, &memory).unwrap();
        directory.audit = Some(row_roots(2));
        let mut bytes = Vec::new();
        directory.encode_into(&mut bytes).unwrap();
        let decode = |bytes: &[u8]| {
            let view = super::DirectoryInventory::read(bytes)?;
            assert_eq!(view.page_count(), 2);
            assert_eq!(view.head.footer.as_ptr(), bytes[super::HEADER_LEN..].as_ptr());
            view.decode(memory.reserve(super::allocation_bound(bytes.len())?)?)
        };
        let (opened, decoder) = decode(&bytes).unwrap();
        assert_eq!(decoder.page_count(), 2);
        assert_eq!(opened.encode().unwrap(), directory.encode().unwrap());
        let digests = super::HEADER_LEN + directory.footer.len();
        for end in [digests, digests + 2 * super::DIGEST_LEN, bytes.len() - 1] {
            let expected = PageDirectory::open(&bytes[..end], &memory).err().unwrap();
            assert_eq!(decode(&bytes[..end]).err().unwrap(), expected);
        }
        bytes.push(0);
        assert!(decode(&bytes).is_err());
        bytes[super::HEADER_LEN..digests].fill(255);
        assert!(super::DirectoryInventory::read(&bytes).is_err());
        drop(bytes);
        assert_eq!(opened.digest(1).unwrap(), directory.digest(1).unwrap());
    }

    #[test]
    fn page_directory_v2_reads_back_the_row_roots_it_stores() {
        let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![17, 19])) as arrow_array::ArrayRef)]).unwrap();
        let data = write_file(&batch.schema(), &[batch.clone(), batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let mut directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        directory.audit = Some(row_roots(2));

        let mut encoded = Vec::new();
        directory.encode_into(&mut encoded).unwrap();
        assert!(encoded.starts_with(super::MAGIC_V2));
        assert_eq!(encoded.len(), directory.encoded_len().unwrap());
        let (reopened, _) = PageDirectory::open(&encoded, &memory).unwrap();
        assert_eq!(reopened.audit, directory.audit);
        for count in [1, 3] {
            directory.audit = Some(row_roots(count));
            assert!(directory.encode_into(&mut Vec::new()).is_err());
        }
        encoded.pop();
        assert!(PageDirectory::open(&encoded, &memory).is_err());
        // RTDBDIR2 legacy directory has no zone maps and conservatively admits every page.
        assert!(reopened.zone_maps().is_none());
        assert!(reopened.may_match_zone_map(
            0,
            &crate::zone_map::ZoneMapFilter::unrestricted().with_scope_mask(0),
        ));
    }

    #[test]
    fn page_directory_v3_zone_maps_and_audit_round_trip_and_prune() {
        use rtdb_storage_encoding::{id::Iid, key_id::KeyId, zone_label::label_bit};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::{time::Interval, timestamp::Timestamp}};
        use crate::{
            batch::build_event_batch,
            event::{StoredEvent, StoredOperation},
            zone_map::{ClosedUnitsFilter, ValidTimeRange, ZoneMapDecision, ZoneMapFilter},
        };

        let make_ev = |id: u8, valid: (i64, i64), label: &[u8], unit: &[u8]| StoredEvent {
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
        let data = write_file(&page0.schema(), &[page0, page1], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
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
        let mut short = reopened_zm;
        short.zone_maps.as_mut().unwrap().maps.pages.pop();
        assert!(short.encode_into(&mut Vec::new()).is_err());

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
        let patched = reopened_both.patched([(1, [7; 32])]).unwrap();
        assert!(patched.audit.is_none());
        assert!(patched.zone_maps().is_none());

        let zm_salt = reopened_both.zone_map_salt().unwrap();
        let alpha_only = ZoneMapFilter::unrestricted().with_scope_mask(label_bit(zm_salt, b"alpha"));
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
        let closed_alpha = [KeyId::of(b"u-alpha").0];
        let closed_filter = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed_alpha));
        assert_eq!(reopened_both.evaluate_zone_map(0, &closed_filter), ZoneMapDecision::SkipAllErased);
        assert_eq!(reopened_both.evaluate_zone_map(1, &closed_filter), ZoneMapDecision::MayMatch);
    }
}
