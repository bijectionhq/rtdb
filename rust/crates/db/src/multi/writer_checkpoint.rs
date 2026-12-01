use std::{ops::Range, sync::Arc};

use bytes::Bytes;
use prost::Message;
use rtdb_format::journal::ObjectId;
use rtdb_storage::{FrameRange, ObjectKey, ObjectStore, ReadPriority, cache::BufferPool, sealing::cipher::{Cipher, SEALED_OVERHEAD}};
use rtdb_tx::transact::checkpoint_pages::{CheckpointKey, CheckpointValue, decode_cbor};
use rtdb_types::{Anomaly, MemoryBudget, MemoryReservation, PhysicalObjectVersion, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const PAGE_BYTES: usize = 64 << 10;
const FANOUT: usize = 64;
const MAX_DEPTH: usize = 16;

#[derive(Clone, Message)]
pub(super) struct Directory {
    #[prost(uint64, tag = "1")]
    length: u64,
    #[prost(message, optional, tag = "2")]
    control: Option<PageRef>,
    #[prost(message, optional, tag = "3")]
    root: Option<PageRef>,
    #[prost(uint64, tag = "4")]
    expanded_length: u64,
}

#[derive(Clone, Message, Serialize, Deserialize)]
struct PageRef {
    #[prost(uint64, tag = "1")]
    offset: u64,
    #[prost(uint32, tag = "2")]
    length: u32,
    #[prost(bytes, tag = "3")]
    digest: Vec<u8>,
    #[prost(uint32, tag = "4")]
    #[serde(default, rename = "plain", skip_serializing_if = "is_zero")]
    expanded_length: u32,
}

fn is_zero(number: &u32) -> bool { *number == 0 }

impl PageRef {
    fn range(&self, length: u64) -> Result<Range<u64>> {
        let end = self.offset.checked_add(u64::from(self.length))
            .filter(|end| *end <= length)
            .ok_or_else(|| invalid("Checkpoint page exceeds its pack"))?;
        if self.length as usize <= SEALED_OVERHEAD || self.digest.len() != 32 {
            return Err(invalid("Invalid checkpoint page descriptor"));
        }
        Ok(self.offset..end)
    }

    fn open(&self, cipher: &Cipher, bytes: &[u8]) -> Result<Bytes> {
        if bytes.len() != self.length as usize || Sha256::digest(bytes)[..] != self.digest {
            return Err(invalid("Checkpoint page differs from its authenticated reference"));
        }
        let plain = cipher.open(&associated(self.offset), bytes)?;
        if self.expanded_length == 0 { return Ok(plain); }
        let length = self.expanded_length as usize;
        let decoded = zstd::bulk::decompress(&plain, length).map_err(invalid)?;
        if decoded.len() != length {
            return Err(invalid("Writer checkpoint page differs from its declared decoded length"));
        }
        Ok(Bytes::from(decoded))
    }

    fn plain_length(&self) -> u64 {
        if self.expanded_length == 0 {
            u64::from(self.length).saturating_sub(SEALED_OVERHEAD as u64)
        } else {
            u64::from(self.expanded_length)
        }
    }
}

enum Page {
    Leaf(Vec<(CheckpointKey, CheckpointValue)>),
    Branch(Vec<(CheckpointKey, PageRef)>),
}

impl Page {
    fn read(bytes: &[u8]) -> Result<Self> {
        let (tag, body) = bytes.split_first().ok_or_else(|| invalid("Empty checkpoint page"))?;
        match tag {
            0 => {
                let rows: Vec<(CheckpointKey, CheckpointValue)> = decode(body)?;
                if rows.is_empty() || rows.len() > FANOUT || !rows.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    return Err(invalid("Unordered checkpoint leaf"));
                }
                Ok(Self::Leaf(rows))
            }
            1 => {
                let children: Vec<(CheckpointKey, PageRef)> = decode(body)?;
                if children.is_empty() || children.len() > FANOUT || !children.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    return Err(invalid("Unordered checkpoint branch"));
                }
                Ok(Self::Branch(children))
            }
            _ => Err(invalid("Unknown writer checkpoint page")),
        }
    }

    fn last_key(&self) -> &CheckpointKey {
        match self {
            Self::Leaf(entries) => &entries.last().expect("verified leaf").0,
            Self::Branch(children) => &children.last().expect("verified branch").0,
        }
    }

    fn require_bounds(&self, lower: Option<&CheckpointKey>, upper: Option<&CheckpointKey>) -> Result<()> {
        let first = match self {
            Self::Leaf(entries) => &entries[0].0,
            Self::Branch(children) => &children[0].0,
        };
        if lower.is_some_and(|lower| first <= lower) || upper.is_some_and(|upper| self.last_key() != upper) {
            return Err(invalid("Checkpoint page differs from its parent key bounds"));
        }
        Ok(())
    }
}

pub(super) struct Builder<'a> {
    cipher: &'a Cipher,
    bytes: Vec<u8>,
    expanded_length: u64,
    compressor: zstd::bulk::Compressor<'static>,
    leaf: Vec<(CheckpointKey, CheckpointValue)>,
    leaf_bytes: usize,
    leaves: Vec<(CheckpointKey, PageRef)>,
    memory: Arc<MemoryBudget>,
    charge: Arc<MemoryReservation>,
}

impl<'a> Builder<'a> {
    pub(super) fn new(cipher: &'a Cipher, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self {
            cipher, bytes: Vec::new(), expanded_length: 0,
            compressor: zstd::bulk::Compressor::new(1).map_err(invalid)?,
            leaf: Vec::new(), leaf_bytes: 0, leaves: Vec::new(),
            memory: Arc::clone(memory), charge: memory.reserve(0)?,
        })
    }

    pub(super) fn push(&mut self, key: CheckpointKey, value: CheckpointValue) -> Result<()> {
        let previous = self.leaf.last().map(|(key, _)| key)
            .or_else(|| self.leaves.last().map(|(key, _)| key));
        if previous.is_some_and(|previous| previous >= &key) {
            return Err(invalid("Unordered writer checkpoint facts"));
        }
        let mut size = CountBytes(0);
        ciborium::into_writer(&(&key, &value), &mut size).map_err(invalid)?;
        let bytes = size.0;
        if !self.leaf.is_empty()
            && (self.leaf.len() >= FANOUT || self.leaf_bytes.saturating_add(bytes) > PAGE_BYTES)
        {
            self.flush_leaf()?;
        }
        self.leaf_bytes = self.leaf_bytes.saturating_add(bytes);
        self.leaf.push((key, value));
        Ok(())
    }

    fn flush_leaf(&mut self) -> Result<()> {
        if let Some((key, _)) = self.leaf.last() {
            let key = key.clone();
            let entries = std::mem::take(&mut self.leaf);
            let page = self.encode_page(0, &entries)?;
            self.leaves.push((key, page));
        }
        self.leaf_bytes = 0;
        Ok(())
    }

    pub(super) fn finish(mut self, control: &[u8]) -> Result<(Directory, Bytes)> {
        self.flush_leaf()?;
        let mut level = std::mem::take(&mut self.leaves);
        while level.len() > 1 {
            let mut parents = Vec::with_capacity(level.len().div_ceil(FANOUT));
            for children in level.chunks(FANOUT) {
                let key = children.last().expect("nonempty checkpoint branch").0.clone();
                parents.push((key, self.encode_page(1, children)?));
            }
            level = parents;
        }
        let root = level.pop().map(|(_, root)| root);
        let control = self.append(control, 0)?;
        let length = self.bytes.len() as u64;
        Ok((Directory { length, control: Some(control), root, expanded_length: self.expanded_length },
            Bytes::from_owner(ChargedPack { bytes: self.bytes, _charge: self.charge })))
    }

    fn encode_page(&mut self, tag: u8, value: &(impl Serialize + ?Sized)) -> Result<PageRef> {
        let mut size = CountBytes(1);
        ciborium::into_writer(value, &mut size).map_err(invalid)?;
        let _scratch = self.memory.reserve(size.0)?;
        let mut bytes = Vec::with_capacity(size.0);
        bytes.push(tag);
        ciborium::into_writer(value, &mut bytes).map_err(invalid)?;
        let _output = self.memory.reserve(zstd::zstd_safe::compress_bound(bytes.len()))?;
        let compressed = self.compressor.compress(&bytes).map_err(invalid)?;
        if compressed.len() >= bytes.len() { return self.append(&bytes, 0); }
        self.append(&compressed, u32::try_from(bytes.len()).map_err(invalid)?)
    }

    fn append(&mut self, encoded: &[u8], expanded_length: u32) -> Result<PageRef> {
        let offset = self.bytes.len();
        let size = encoded.len().checked_add(SEALED_OVERHEAD).ok_or_else(|| invalid("Checkpoint page is too large"))?;
        let length = u32::try_from(size).map_err(invalid)?;
        let scratch = self.memory.reserve(size)?;
        let sealed = self.cipher.seal(&associated(offset as u64), encoded)?;
        let end = offset.checked_add(size).ok_or_else(|| invalid("Checkpoint pack is too large"))?;
        if end > self.bytes.capacity() {
            let capacity = end.max(self.bytes.capacity().saturating_mul(2));
            Arc::get_mut(&mut self.charge).expect("checkpoint build owns its charge").grow_to(capacity)?;
            self.bytes.try_reserve_exact(capacity - self.bytes.len()).map_err(invalid)?;
        }
        self.bytes.extend_from_slice(&sealed);
        drop(scratch);
        let reference = PageRef { offset: offset as u64, length, digest: Sha256::digest(&sealed).to_vec(), expanded_length };
        self.expanded_length = self.expanded_length.checked_add(reference.plain_length())
            .ok_or_else(|| invalid("Checkpoint pack decoded size overflow"))?;
        Ok(reference)
    }
}

struct CountBytes(usize);

impl std::io::Write for CountBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.checked_add(bytes.len()).ok_or_else(|| std::io::Error::other("Checkpoint page is too large"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

struct ChargedPack {
    bytes: Vec<u8>,
    _charge: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for ChargedPack {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

pub(super) struct Reader {
    directory: Directory,
    cipher: Cipher,
    key: ObjectKey,
    store: Arc<BufferPool>,
    object_length: u64,
    version: Option<PhysicalObjectVersion>,
    report_prepared_reads: bool,
    projected_incarnation: Option<[u8; 16]>,
}

impl Reader {
    pub(super) fn new(directory: Directory, cipher: Cipher, id: ObjectId, store: Arc<BufferPool>) -> Result<Self> {
        directory.check()?;
        let object_length = directory.length;
        Ok(Self { directory, cipher, key: ObjectKey::new(id.to_string())?, store, object_length, version: None,
            report_prepared_reads: false, projected_incarnation: None })
    }

    pub(super) fn for_prepared(mut self, length: u64, version: Option<PhysicalObjectVersion>) -> Result<Self> {
        if length < self.directory.length { return Err(invalid("Writer pages exceed the prepared object")); }
        self.object_length = length;
        self.version = version;
        self.report_prepared_reads = true;
        Ok(self)
    }

    pub(super) fn for_incarnation(mut self, incarnation: [u8; 16]) -> Self {
        self.projected_incarnation = Some(incarnation);
        self
    }

    pub(super) async fn lookup(
        &self, keys: &[CheckpointKey], memory: &Arc<MemoryBudget>,
    ) -> Result<Vec<(CheckpointKey, CheckpointValue, Arc<MemoryReservation>)>> {
        let Some(root) = &self.directory.root else { return Ok(Vec::new()); };
        if keys.is_empty() { return Ok(Vec::new()); }
        let mut pending = vec![(root.clone(), None, None, keys, 1)];
        let mut found = Vec::new();
        let mut pages = 0;
        let mut bytes = 0;
        let started = std::time::Instant::now();
        while let Some((reference, lower, upper, keys, depth)) = pending.pop() {
            if depth > MAX_DEPTH { return Err(invalid("Writer checkpoint index exceeds its maximum depth")); }
            let range = reference.range(self.directory.length)?;
            let digest = reference.digest.as_slice().try_into().map_err(invalid)?;
            let decoded = usize::try_from(self.directory.page_plain_length(&reference)?).map_err(invalid)?;
            let charge = memory.reserve(decoded.max(reference.length as usize).saturating_mul(8).saturating_add(4096))?;
            let body = self.store.scan_frame(&self.key, self.object_length, self.version.as_ref(),
                FrameRange { range, digest }, ReadPriority::Interactive, memory).await?;
            let opened = Page::read(&reference.open(&self.cipher, body.as_slice())?)?;
            opened.require_bounds(lower.as_ref(), upper.as_ref())?;
            pages += 1;
            bytes += u64::from(reference.length);
            match opened {
                Page::Leaf(entries) => {
                    found.extend(entries.into_iter().filter(|(key, _)| keys.binary_search(key).is_ok())
                        .map(|(key, value)| (key, value, Arc::clone(&charge))));
                }
                Page::Branch(children) => {
                    let mut lower = lower;
                    let mut remaining = keys;
                    for (upper, child) in children {
                        let count = remaining.partition_point(|key| key <= &upper);
                        let (selected, rest) = remaining.split_at(count);
                        if !selected.is_empty() {
                            child.range(reference.offset)?;
                            pending.push((child, lower, Some(upper.clone()), selected, depth + 1));
                        }
                        if rest.is_empty() { break; }
                        lower = Some(upper);
                        remaining = rest;
                    }
                }
            }
        }
        tracing::debug!(target: "rtdb_db::recovery", pages, bytes, elapsed_micros = started.elapsed().as_micros(),
            "Read authenticated writer checkpoint pages");
        if self.report_prepared_reads {
            tracing::info!(target: "rtdb::recovery", pages, bytes, "Read prepared writer pages");
        }
        if let Some(incarnation) = self.projected_incarnation {
            for (_, value, _) in &mut found {
                match value {
                    CheckpointValue::Receipt(receipt) => receipt.rebase(incarnation),
                    CheckpointValue::Entity(history) => history.rebase(incarnation),
                    _ => (),
                }
            }
        }
        Ok(found)
    }
}

pub(crate) struct Complete {
    directory: Directory,
    cipher: Cipher,
    bytes: Bytes,
    _charge: Arc<MemoryReservation>,
}

impl Complete {
    pub(super) async fn read(
        directory: Directory, cipher: Cipher, id: ObjectId, store: &dyn ObjectStore, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Self::read_observed(directory, cipher, id, store, memory, None).await
    }

    pub(super) async fn read_observed(
        directory: Directory, cipher: Cipher, id: ObjectId, store: &dyn ObjectStore, memory: &Arc<MemoryBudget>,
        version: Option<&PhysicalObjectVersion>,
    ) -> Result<Self> {
        directory.check()?;
        let size = usize::try_from(directory.length).map_err(invalid)?;
        let decoded = usize::try_from(directory.decode_limit()).map_err(invalid)?;
        let charge = memory.reserve(size.max(decoded).checked_mul(3).ok_or_else(|| invalid("Checkpoint pack is too large"))?)?;
        let key = ObjectKey::new(id.to_string())?;
        let bytes = if let Some(version) = version {
            let observed = store.observe_fresh_exact(&key, size).await?;
            if observed.version.as_ref() != Some(version) { return Err(invalid("Writer checkpoint provider version changed")); }
            observed.value
        } else {
            store.get(&key).await?
        };
        if bytes.len() != size || Sha256::digest(&bytes)[..] != id.digest {
            return Err(invalid("Writer checkpoint pack differs from its manifest"));
        }
        Self::from_bytes(directory, cipher, bytes, charge)
    }

    pub(super) fn from_bytes(directory: Directory, cipher: Cipher, bytes: Bytes, charge: Arc<MemoryReservation>) -> Result<Self> {
        directory.check()?;
        if bytes.len() as u64 != directory.length { return Err(invalid("Writer pages have a different length")); }
        Ok(Self { directory, cipher, bytes, _charge: charge })
    }

    pub(crate) fn control(&self) -> Result<Bytes> {
        self.open(self.directory.control.as_ref().expect("verified directory"))
    }

    pub(crate) fn entries(&self) -> impl Iterator<Item = Result<(CheckpointKey, CheckpointValue)>> {
        let mut pages = self.directory.root.iter().cloned().map(|page| (page, None, 1)).collect::<Vec<_>>();
        let mut entries = Vec::<(CheckpointKey, CheckpointValue)>::new().into_iter();
        let mut previous = None;
        let mut remaining = self.directory.decode_limit() - self.directory.control.as_ref().expect("verified directory").plain_length();
        std::iter::from_fn(move || loop {
            if let Some((key, value)) = entries.next() {
                if previous.as_ref().is_some_and(|previous| previous >= &key) {
                    pages.clear();
                    entries = Vec::new().into_iter();
                    return Some(Err(invalid("Overlapping writer checkpoint leaves")));
                }
                previous = Some(key.clone());
                return Some(Ok((key, value)));
            }
            let (page, upper, depth) = pages.pop()?;
            let result = (|| {
                if depth > MAX_DEPTH { return Err(invalid("Writer checkpoint index exceeds its maximum depth")); }
                remaining = remaining.checked_sub(self.directory.page_plain_length(&page)?)
                    .ok_or_else(|| invalid("Writer checkpoint pages exceed the pack's decoded length"))?;
                Page::read(&self.open(&page)?)
            })();
            match result.and_then(|opened| { opened.require_bounds(None, upper.as_ref())?; Ok(opened) }) {
                Ok(Page::Leaf(rows)) => entries = rows.into_iter(),
                Ok(Page::Branch(children)) => {
                    pages.extend(children.into_iter().rev().map(|(key, page)| (page, Some(key), depth + 1)));
                }
                Err(error) => { pages.clear(); return Some(Err(error)); }
            }
        })
    }

    fn open(&self, page: &PageRef) -> Result<Bytes> {
        let range = page.range(self.directory.length)?;
        page.open(&self.cipher, &self.bytes[range.start as usize..range.end as usize])
    }
}

impl Directory {
    pub(super) fn length(&self) -> u64 { self.length }

    pub(super) fn decode_limit(&self) -> u64 {
        if self.expanded_length == 0 { self.length } else { self.expanded_length }
    }

    fn page_plain_length(&self, page: &PageRef) -> Result<u64> {
        let length = page.plain_length();
        if length > self.decode_limit()
            || page.expanded_length != 0 && (self.expanded_length == 0 || length <= u64::from(page.length).saturating_sub(SEALED_OVERHEAD as u64))
        {
            return Err(invalid("Invalid writer checkpoint page decoded length"));
        }
        Ok(length)
    }

    pub(super) fn check(&self) -> Result<()> {
        let control = self.control.as_ref().ok_or_else(|| invalid("Writer checkpoint has no control page"))?;
        if control.range(self.length)?.end != self.length {
            return Err(invalid("Writer checkpoint control must end the pack"));
        }
        self.page_plain_length(control)?;
        if let Some(root) = &self.root {
            root.range(control.offset)?;
            self.page_plain_length(root)?;
        }
        Ok(())
    }
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    decode_cbor(bytes).map_err(invalid)
}

fn associated(offset: u64) -> String { format!("rtdb.writer-checkpoint/page/{offset}") }

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb/writer-checkpoint", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_types::Timestamp;

    #[test]
    fn writer_checkpoint_leaf_compression_preserves_the_authenticated_facts() {
        let cipher = Cipher::new(&[5; 32]).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut builder = Builder::new(&cipher, &memory).unwrap();
        for position in 1..=FANOUT as u64 {
            builder.push(CheckpointKey::Time(position), CheckpointValue::Time(Timestamp(42))).unwrap();
        }
        let (directory, ciphertext) = builder.finish(b"control").unwrap();
        let mut root = directory.root.unwrap();
        let range = root.range(directory.length).unwrap();
        let encoded = &ciphertext[range.start as usize..range.end as usize];
        assert!(root.plain_length() > 2 * u64::from(root.length));
        let Page::Leaf(entries) = Page::read(&root.open(&cipher, encoded).unwrap()).unwrap() else { panic!("expected a leaf") };
        assert_eq!(entries.len(), FANOUT);
        for (index, (key, value)) in entries.into_iter().enumerate() {
            assert_eq!(key, CheckpointKey::Time(index as u64 + 1));
            assert!(matches!(value, CheckpointValue::Time(Timestamp(42))));
        }
        root.expanded_length -= 1;
        assert!(root.open(&cipher, encoded).is_err());
    }
}
