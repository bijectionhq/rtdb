use std::{io::{Read, Seek, SeekFrom, Write}, sync::Arc};

use page_sha2::{Digest, Sha256};
use rtdb_columnar::MemoryReservation;
use rtdb_types::{Anomaly, Result, Timestamp};

use crate::{
    ipc::PageDecoder,
    log::proto,
    metadata::MetadataNode,
    page_directory::{PageDirectory, frame_digest},
};

pub(crate) const MAGIC: &[u8; 8] = b"RTDBIDX1";
const HEADER_LENGTH: usize = 20;
const ALIGNMENT: usize = 8;
const ABSENT_CHILD: u32 = u32::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunIndexRef {
    pub prefix_length: u32,
    pub prefix_sha256: [u8; 32],
    pub sha256: [u8; 32],
}

impl RunIndexRef {
    pub fn verify_prefix(&self, bytes: &[u8], length: u64) -> Result<()> {
        self.validate_length(length)?;
        if bytes.len() != self.prefix_length as usize || frame_digest([bytes]) != self.prefix_sha256 {
            return Err(Anomaly::fault("rtdb.format/run-index-prefix", "Run index prefix differs from its publication"));
        }
        Ok(())
    }

    pub fn validate_length(&self, length: u64) -> Result<()> {
        if (self.prefix_length as usize) < HEADER_LENGTH || u64::from(self.prefix_length) >= length {
            return Err(invalid("Run index prefix is outside its published length"));
        }
        Ok(())
    }

    pub fn verify(&self, reader: &mut (impl Read + Seek), length: u64) -> Result<()> {
        self.validate_length(length)?;
        if reader.seek(SeekFrom::End(0)).map_err(invalid)? != length {
            return Err(invalid("Run index differs from its published length"));
        }
        reader.seek(SeekFrom::Start(0)).map_err(invalid)?;
        let mut hasher = Sha256::new();
        let mut buffer = [0u8; 8192];
        loop {
            let read = reader.read(&mut buffer).map_err(invalid)?;
            if read == 0 { break; }
            hasher.update(&buffer[..read]);
        }
        reader.seek(SeekFrom::Start(0)).map_err(invalid)?;
        let digest: [u8; 32] = hasher.finalize().into();
        if digest != self.sha256 {
            return Err(Anomaly::fault("rtdb.format/run-index-digest", "Run index differs from its published digest"));
        }
        Ok(())
    }
}

impl TryFrom<&proto::RunIndex> for RunIndexRef {
    type Error = Anomaly;

    fn try_from(index: &proto::RunIndex) -> Result<Self> {
        Ok(Self {
            prefix_length: index.prefix_length.unwrap_or_default(),
            prefix_sha256: index.prefix_sha256.as_deref().unwrap_or_default().try_into().map_err(invalid)?,
            sha256: index.sha256.as_deref().unwrap_or_default().try_into().map_err(invalid)?,
        })
    }
}

impl From<RunIndexRef> for proto::RunIndex {
    fn from(index: RunIndexRef) -> Self {
        Self {
            prefix_length: Some(index.prefix_length),
            prefix_sha256: Some(index.prefix_sha256.to_vec()),
            sha256: Some(index.sha256.to_vec()),
        }
    }
}

pub struct PointDirectory {
    nodes: Vec<PointNode>,
    pub pages: Arc<PageDirectory>,
    pub decoder: Arc<PageDecoder>,
}

#[derive(Debug)]
pub enum PointNode {
    Nil,
    IidBranch([Option<usize>; 4]),
    RecencyBranch(Vec<(Timestamp, usize)>),
    Leaf { page: usize, rows: usize },
}

impl PointDirectory {
    pub fn nodes(&self) -> &[PointNode] { &self.nodes }
    pub fn root_index(&self) -> Option<usize> { self.nodes.len().checked_sub(1) }
    pub fn reservation(&self) -> &Arc<MemoryReservation> { self.pages.reservation() }

    pub fn allocation_bound(length: usize) -> Result<usize> {
        length.checked_mul(52).and_then(|bytes| bytes.checked_add(65_536))
            .ok_or_else(|| invalid("Run index prefix allocation exceeds addressable memory"))
    }

    pub(crate) fn metadata_inventory_bound(&self) -> Result<usize> {
        self.nodes.iter().try_fold(0usize, |bytes, node| {
            let extra = match node {
                PointNode::Nil => 0,
                PointNode::IidBranch(_) => std::mem::size_of::<[Option<usize>; 4]>(),
                PointNode::RecencyBranch(children) => std::mem::size_of_val(children.as_slice()),
                PointNode::Leaf { .. } => 256,
            };
            bytes.checked_add(std::mem::size_of::<MetadataNode>() + extra)
                .ok_or_else(|| invalid("Run index statistics inventory exceeds addressable memory"))
        })
    }

    pub(crate) fn encode(nodes: &[MetadataNode], pages: &PageDirectory) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&[0; 4]);
        put_u32(&mut bytes, nodes.len())?;
        put_u32(&mut bytes, pages.encoded_len()?)?;
        pages.encode_into(&mut bytes)?;
        for node in nodes {
            match node {
                MetadataNode::Nil => bytes.push(0),
                MetadataNode::IidBranch(children) => {
                    bytes.push(1);
                    for child in children {
                        match child {
                            Some(child) => put_u32(&mut bytes, *child)?,
                            None => bytes.extend_from_slice(&ABSENT_CHILD.to_le_bytes()),
                        }
                    }
                }
                MetadataNode::RecencyBranch(children) => {
                    bytes.push(2);
                    put_u32(&mut bytes, children.len())?;
                    for (upper, child) in children {
                        bytes.extend_from_slice(&upper.0.to_le_bytes());
                        put_u32(&mut bytes, *child)?;
                    }
                }
                MetadataNode::Leaf { data_page_index, columns } => {
                    bytes.push(3);
                    put_u32(&mut bytes, *data_page_index)?;
                    let rows = columns.statistics()?.root_column("_iid").and_then(|iid| iid.count())
                        .ok_or_else(|| invalid("Run leaf has no physical IID count"))?;
                    put_u32(&mut bytes, usize::try_from(rows).map_err(invalid)?)?;
                }
            }
        }
        bytes.resize(bytes.len().next_multiple_of(ALIGNMENT), 0);
        let length = u32::try_from(bytes.len()).map_err(invalid)?;
        bytes[8..12].copy_from_slice(&length.to_le_bytes());
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8], charge: Arc<MemoryReservation>) -> Result<Self> {
        let header = bytes.get(..HEADER_LENGTH).ok_or_else(|| invalid("Run index header is truncated"))?;
        if !header.starts_with(MAGIC) || prefix_length(header)? != bytes.len() {
            return Err(invalid("Invalid run index prefix header"));
        }
        let mut header = &header[12..];
        let node_count = take_u32(&mut header)? as usize;
        let directory_length = take_u32(&mut header)? as usize;
        let (directory, mut topology) = bytes[HEADER_LENGTH..].split_at_checked(directory_length)
            .ok_or_else(|| invalid("Run index directory is truncated"))?;
        let (pages, decoder) = PageDirectory::decode_bytes(directory, charge)?;
        if node_count > topology.len() {
            return Err(invalid("Run index node count exceeds the topology"));
        }
        let mut nodes = Vec::with_capacity(node_count);
        let mut seen_pages = vec![false; decoder.page_count()];
        let mut referenced = vec![false; node_count];
        for parent in 0..node_count {
            let mut child = |raw: u32| {
                let child = raw as usize;
                if child >= parent || referenced[child] {
                    return Err(invalid("Run index child must precede its parent and have one parent"));
                }
                referenced[child] = true;
                Ok(child)
            };
            let node = match take::<1>(&mut topology)?[0] {
                0 => PointNode::Nil,
                1 => {
                    let mut children = [None; 4];
                    for slot in &mut children {
                        let raw = take_u32(&mut topology)?;
                        if raw != ABSENT_CHILD { *slot = Some(child(raw)?); }
                    }
                    PointNode::IidBranch(children)
                }
                2 => {
                    let count = take_u32(&mut topology)? as usize;
                    if count > topology.len() / 12 {
                        return Err(invalid("Run index recency count exceeds the topology"));
                    }
                    let mut edges = Vec::with_capacity(count);
                    for _ in 0..count {
                        let upper = Timestamp(i64::from_le_bytes(take(&mut topology)?));
                        if edges.last().is_some_and(|(earlier, _)| *earlier > upper) {
                            return Err(invalid("Run index recency ceilings must be nondecreasing"));
                        }
                        edges.push((upper, child(take_u32(&mut topology)?)?));
                    }
                    PointNode::RecencyBranch(edges)
                }
                3 => {
                    let page = take_u32(&mut topology)? as usize;
                    let rows = take_u32(&mut topology)? as usize;
                    let seen = seen_pages.get_mut(page).ok_or_else(|| invalid("Run index leaf names an absent page"))?;
                    if *seen { return Err(invalid("Run index contains multiple leaves for a page")); }
                    *seen = true;
                    PointNode::Leaf { page, rows }
                }
                _ => return Err(invalid("Unknown run index node")),
            };
            nodes.push(node);
        }
        if topology.len() >= ALIGNMENT || topology.iter().any(|byte| *byte != 0) || seen_pages.contains(&false)
            || referenced.iter().take(node_count.saturating_sub(1)).any(|seen| !*seen)
        {
            return Err(invalid("Run index does not cover its topology and pages"));
        }
        Ok(Self { nodes, pages: Arc::new(pages), decoder: Arc::new(decoder) })
    }
}

pub(crate) fn prefix_length(header: &[u8]) -> Result<usize> {
    let length = u32::from_le_bytes(header.get(8..12).ok_or_else(|| invalid("Run index header is truncated"))?.try_into().map_err(invalid)?) as usize;
    if length < HEADER_LENGTH || !length.is_multiple_of(ALIGNMENT) { return Err(invalid("Run index prefix has an invalid length")); }
    Ok(length)
}

pub(crate) struct IndexWriter<W> {
    inner: W,
    digest: Sha256,
}

impl<W: Write> IndexWriter<W> {
    pub(crate) fn new(inner: W) -> Self { Self { inner, digest: Sha256::new() } }
    pub(crate) fn finish(self) -> (W, [u8; 32]) { (self.inner, self.digest.finalize().into()) }
}

impl<W: Write> Write for IndexWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(bytes)?;
        self.digest.update(&bytes[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> { self.inner.flush() }
}

pub(crate) struct StatisticsReader<R> {
    inner: R,
    offset: u64,
}

impl<R: Read + Seek> StatisticsReader<R> {
    pub(crate) fn new(mut inner: R, offset: u64) -> std::io::Result<Self> {
        inner.seek(SeekFrom::Start(offset))?;
        Ok(Self { inner, offset })
    }
}

impl<R: Read> Read for StatisticsReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> { self.inner.read(buffer) }
}

impl<R: Seek> Seek for StatisticsReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let pos = match pos {
            SeekFrom::Start(position) => SeekFrom::Start(self.offset.checked_add(position).ok_or_else(seek_error)?),
            pos => pos,
        };
        self.inner.seek(pos)?.checked_sub(self.offset).ok_or_else(seek_error)
    }
}

fn seek_error() -> std::io::Error { std::io::Error::from(std::io::ErrorKind::InvalidInput) }

fn put_u32(bytes: &mut Vec<u8>, value: usize) -> Result<()> {
    bytes.extend_from_slice(&u32::try_from(value).map_err(invalid)?.to_le_bytes());
    Ok(())
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (head, tail) = bytes.split_at_checked(N).ok_or_else(|| invalid("Run index topology is truncated"))?;
    *bytes = tail;
    head.try_into().map_err(invalid)
}

fn take_u32(bytes: &mut &[u8]) -> Result<u32> { Ok(u32::from_le_bytes(take(bytes)?)) }

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("rtdb.format/run-index", error.to_string())
}
