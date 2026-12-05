use std::{io::{Read, Seek, SeekFrom}, sync::Arc};

use base64::{Engine, engine::general_purpose::STANDARD};
use page_sha2::{Digest, Sha256};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_value::error::{Anomaly, Result}, rtdb_columnar::frame_digest::{FRAME_DIGEST_LEN as DIGEST_LEN, frame_digest}};

use crate::ipc::PageDecoder;

const MAGIC: &[u8; 8] = b"RTDBDIR1";
const HEADER_LEN: usize = 20;

/// The schema, physical page locations and frame digests of one published run.
pub struct PageDirectory {
    footer_start: u64,
    footer: Vec<u8>,
    digests: Vec<[u8; DIGEST_LEN]>,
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

    #[cfg(feature = "checkpoint-bench")]
    pub fn capture_legacy_for_benchmark(reader: &mut (impl Read + Seek), memory: &Arc<MemoryBudget>) -> Result<Self> {
        use sha2::{Digest as _, Sha256 as LegacySha256};

        Self::capture_with(reader, memory, |reader, length, buffer| {
            let mut digest = LegacySha256::new();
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

    fn from_footer(
        footer_start: u64, footer: Vec<u8>, charge: Arc<MemoryReservation>,
        mut digest_frame: impl FnMut(std::ops::Range<u64>) -> Result<[u8; DIGEST_LEN]>,
    ) -> Result<Self> {
        let decoder = decoder(&footer, footer_start)?;
        let mut digests = Vec::with_capacity(decoder.page_count());
        for page in 0..decoder.page_count() {
            digests.push(digest_frame(decoder.page_range(page)?)?);
        }
        Ok(Self { footer_start, footer, digests, charge })
    }

    pub(crate) fn encode(&self) -> Result<String> {
        let mut bytes = Vec::with_capacity(self.encoded_len()?);
        self.encode_into(&mut bytes)?;
        Ok(STANDARD.encode(bytes))
    }

    pub(crate) fn encoded_len(&self) -> Result<usize> {
        self.digests.len().checked_mul(DIGEST_LEN)
            .and_then(|bytes| bytes.checked_add(self.footer.len()))
            .and_then(|bytes| bytes.checked_add(HEADER_LEN))
            .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))
    }

    pub fn encode_into(&self, bytes: &mut Vec<u8>) -> Result<()> {
        let footer_length = u32::try_from(self.footer.len()).map_err(invalid)?;
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&self.footer_start.to_le_bytes());
        bytes.extend_from_slice(&footer_length.to_le_bytes());
        bytes.extend_from_slice(&self.footer);
        for digest in &self.digests { bytes.extend_from_slice(digest); }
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
        let Some(header) = bytes.get(..HEADER_LEN).filter(|header| header.starts_with(MAGIC)) else {
            return Err(invalid("Unknown page directory format"));
        };
        let footer_start = u64::from_le_bytes(header[8..16].try_into().expect("directory header width"));
        let footer_length = u32::from_le_bytes(header[16..20].try_into().expect("directory header width")) as usize;
        let footer_end = HEADER_LEN.checked_add(footer_length).ok_or_else(|| invalid("Run directory length overflow"))?;
        let footer = bytes.get(HEADER_LEN..footer_end).ok_or_else(|| invalid("Run directory is truncated"))?;
        let decoder = decoder(footer, footer_start)?;
        let digests = &bytes[footer_end..];
        if decoder.page_count().checked_mul(DIGEST_LEN) != Some(digests.len()) {
            return Err(invalid("Frame digest count differs from page count"));
        }
        footer_start.checked_add(footer_length as u64).and_then(|length| length.checked_add(10))
            .ok_or_else(|| invalid("Run file length overflow"))?;
        Ok((Self {
            footer_start, footer: footer.to_vec(),
            digests: digests.chunks_exact(DIGEST_LEN).map(|digest| digest.try_into().expect("digest width")).collect(),
            charge,
        }, decoder))
    }

    /// This directory with each named page's digest replaced: a patched page's, which keeps its frame's place and
    /// length.
    pub fn patched(&self, digests: impl IntoIterator<Item = (usize, [u8; DIGEST_LEN])>) -> Result<Self> {
        let mut patched = Self {
            footer_start: self.footer_start, footer: self.footer.clone(), digests: self.digests.clone(), charge: Arc::clone(&self.charge),
        };
        for (page, digest) in digests {
            *patched.digests.get_mut(page).ok_or_else(|| invalid("A patched page is outside the published directory"))? = digest;
        }
        Ok(patched)
    }

    pub fn file_size(&self) -> u64 { self.footer_start + self.footer.len() as u64 + 10 }

    pub fn digest(&self, page: usize) -> Result<[u8; DIGEST_LEN]> {
        self.digests.get(page).copied().ok_or_else(|| invalid("Page is outside the published directory"))
    }

    pub fn verify(&self, page: usize, bytes: &[u8]) -> Result<()> {
        if self.digest(page)? != frame_digest([bytes]) {
            return Err(Anomaly::fault("rtdb.format/frame-digest", "Arrow frame differs from its published digest"));
        }
        Ok(())
    }

    pub fn serialization_bound(&self) -> Result<usize> {
        self.encoded_len()?.checked_mul(8)
            .ok_or_else(|| invalid("Page directory serialization exceeds addressable memory"))
    }

    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.charge }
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
    Anomaly::incorrect("rtdb.format/page-directory", message.to_string())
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
        #[cfg(feature = "checkpoint-bench")]
        {
            let legacy = PageDirectory::capture_legacy_for_benchmark(&mut Cursor::new(data.as_slice()), &memory).unwrap();
            assert_eq!(legacy.encode().unwrap(), published.encode().unwrap());
        }
        let (directory, decoder) = PageDirectory::decode(&published.encode().unwrap(), |bound| memory.reserve(bound)).unwrap();
        let frame = decoder.page_range(1).unwrap();
        let frame = frame.start as usize..frame.end as usize;
        assert_eq!(directory.file_size(), data.len() as u64);
        directory.verify(1, &data[frame.clone()]).unwrap();
        data[frame.end - 1] ^= 1;
        assert_eq!(directory.verify(1, &data[frame]).unwrap_err().code, "rtdb.format/frame-digest");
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
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        assert_eq!(memory.used_bytes(), 0);
    }
}
