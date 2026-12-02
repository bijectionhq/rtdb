use std::{
    collections::{BTreeMap, BTreeSet, HashMap, btree_map::Entry},
    future::Future,
    ops::Range,
    pin::Pin,
    sync::{Arc, LazyLock},
};

use arrow_array::{
    Array, BinaryArray, FixedSizeBinaryArray, RecordBatch, UInt64Array,
    builder::{BinaryBuilder, FixedSizeBinaryBuilder},
};
use arrow_buffer::Buffer;
use arrow_ipc::{
    MetadataVersion,
    reader::{read_footer_length, read_record_batch},
    writer::FileWriter,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_types::{Anomaly, AnomalyCategory, BlockIndex, Result};
use sha2::{Digest, Sha256};
use uuid::{Uuid, Variant};

use crate::keys::PhysicalObjectName;

pub const MAX_LEAF_ROWS: usize = 2048;
pub const MAX_FANOUT: usize = 64;
const MAX_HEIGHT: u8 = 64;
const MAX_PAGE_BYTES: u64 = 128 << 20;
const PAGE_GENERATION: &str = "rtdb.cow-tree.generation";
const ROOT_MAGIC: &[u8; 8] = b"RTDBCOW1";
const ALLOCATED_ROOT_MAGIC: &[u8; 8] = b"RTDBCOW2";
const ALLOCATION_BYTES: usize = 24;

#[derive(Clone, Copy, Debug)]
pub enum PageGeneration {
    Block(BlockIndex),
    Attempt(Uuid),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageDigest(pub [u8; 32]);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootRef {
    pub address: PageAddress,
    pub digest: PageDigest,
    pub length: u64,
    pub height: u8,
    pub summary: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum PageAddress {
    Digest,
    Allocated(PhysicalObjectName),
}

impl RootRef {
    /// Constructs a reference to a page stored at its digest-based address.
    pub fn legacy(digest: PageDigest, length: u64, height: u8, summary: Vec<u8>) -> Self {
        Self {
            address: PageAddress::Digest,
            digest,
            length,
            height,
            summary,
        }
    }

    pub fn object_key(&self, prefix: &str) -> String {
        match self.address {
            PageAddress::Digest => page_key(prefix, self.digest),
            PageAddress::Allocated(name) => name.to_string(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        match self.address {
            PageAddress::Digest => bytes.extend_from_slice(ROOT_MAGIC),
            PageAddress::Allocated(name) => {
                bytes.extend_from_slice(ALLOCATED_ROOT_MAGIC);
                bytes.extend_from_slice(&encode_allocation(name));
            }
        }
        bytes.extend_from_slice(&self.digest.0);
        bytes.extend_from_slice(&self.length.to_be_bytes());
        bytes.push(self.height);
        bytes.extend_from_slice(&self.summary);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (address, fields) = if let Some(fields) = bytes.strip_prefix(ROOT_MAGIC) {
            (PageAddress::Digest, fields)
        } else if let Some(fields) = bytes.strip_prefix(ALLOCATED_ROOT_MAGIC) {
            let (allocation, fields) = fields
                .split_at_checked(ALLOCATION_BYTES)
                .ok_or_else(|| invalid("Truncated page allocation address"))?;
            (
                PageAddress::Allocated(decode_allocation(allocation)?),
                fields,
            )
        } else {
            return Err(invalid("Invalid root encoding"));
        };
        if fields.len() < 41 {
            return Err(invalid("Truncated page reference"));
        }
        let root = Self {
            address,
            digest: PageDigest(fields[..32].try_into().expect("digest width")),
            length: u64::from_be_bytes(fields[32..40].try_into().expect("length width")),
            height: fields[40],
            summary: fields[41..].to_vec(),
        };
        root.validate()?;
        Ok(root)
    }

    fn validate(&self) -> Result<()> {
        validate_reference(self.height, self.length)
    }
}

fn encode_allocation(name: PhysicalObjectName) -> [u8; ALLOCATION_BYTES] {
    let mut bytes = [0; ALLOCATION_BYTES];
    bytes[..16].copy_from_slice(name.incarnation.as_bytes());
    bytes[16..].copy_from_slice(&name.sequence.to_be_bytes());
    bytes
}

fn decode_allocation(bytes: &[u8]) -> Result<PhysicalObjectName> {
    let bytes: &[u8; ALLOCATION_BYTES] = bytes
        .try_into()
        .map_err(|_| invalid("Invalid page allocation address width"))?;
    let incarnation = Uuid::from_bytes(bytes[..16].try_into().expect("incarnation width"));
    if incarnation.get_variant() != Variant::RFC4122 || incarnation.get_version_num() != 4 {
        return Err(invalid("Invalid page allocation incarnation"));
    }
    Ok(PhysicalObjectName {
        incarnation,
        sequence: u64::from_be_bytes(bytes[16..].try_into().expect("sequence width")),
    })
}

fn validate_reference(height: u8, length: u64) -> Result<()> {
    if height > MAX_HEIGHT || !(1..=MAX_PAGE_BYTES).contains(&length) {
        return Err(invalid("Page reference exceeds the tree limits"));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

pub enum Edit {
    Put(Row),
    Delete(Vec<u8>),
}

impl Edit {
    fn key(&self) -> &[u8] {
        match self {
            Self::Put(row) => &row.key,
            Self::Delete(key) => key,
        }
    }
}

pub trait Summary: Send + Sync {
    fn leaf(&self, rows: &[Row]) -> Vec<u8>;
    fn branch(&self, children: &[&[u8]]) -> Vec<u8>;
}

pub struct NoSummary;

impl Summary for NoSummary {
    fn leaf(&self, _: &[Row]) -> Vec<u8> {
        Vec::new()
    }
    fn branch(&self, _: &[&[u8]]) -> Vec<u8> {
        Vec::new()
    }
}

#[async_trait::async_trait]
pub trait PageStore: Send + Sync {
    async fn get(&self, digest: PageDigest, length: u64) -> Result<Bytes>;
    async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()>;

    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        match page.address {
            PageAddress::Digest => self.get(page.digest, page.length).await,
            PageAddress::Allocated(_) => Err(Anomaly::unsupported(
                "rtdb.storage/allocated-pages",
                "The page store cannot read allocated pages",
            )),
        }
    }

    /// Commits the allocation and its child edges before writing the immutable page bytes.
    async fn put_allocated(
        &self,
        _reference: &RootRef,
        _bytes: Bytes,
    ) -> Result<PhysicalObjectName> {
        Err(Anomaly::unsupported(
            "rtdb.storage/allocated-pages",
            "The page store cannot publish allocated pages",
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Edge {
    first: Vec<u8>,
    last: Vec<u8>,
    root: RootRef,
}

enum Page {
    Leaf(Vec<Row>),
    Branch(Vec<Edge>),
}

impl Page {
    fn fences(&self) -> (&[u8], &[u8]) {
        match self {
            Self::Leaf(rows) => (&rows[0].key, &rows[rows.len() - 1].key),
            Self::Branch(children) => (&children[0].first, &children[children.len() - 1].last),
        }
    }
}

fn schema(height: u8, allocated: bool) -> &'static SchemaRef {
    static LEAF: LazyLock<SchemaRef> = LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Binary, false),
            Field::new("value", DataType::Binary, false),
        ]))
    });
    static BRANCH: LazyLock<SchemaRef> = LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("first_key", DataType::Binary, false),
            Field::new("last_key", DataType::Binary, false),
            Field::new("digest", DataType::FixedSizeBinary(32), false),
            Field::new("length", DataType::UInt64, false),
            Field::new("summary", DataType::Binary, false),
        ]))
    });
    static ALLOCATED_BRANCH: LazyLock<SchemaRef> = LazyLock::new(|| {
        let mut fields = BRANCH.fields().to_vec();
        fields.push(Arc::new(Field::new("allocation", DataType::Binary, false)));
        Arc::new(Schema::new(fields))
    });
    match (height, allocated) {
        (0, _) => &LEAF,
        (_, false) => &BRANCH,
        _ => &ALLOCATED_BRANCH,
    }
}

fn binary<'a>(values: impl Iterator<Item = &'a [u8]>) -> BinaryArray {
    let mut builder = BinaryBuilder::new();
    for value in values {
        builder.append_value(value);
    }
    builder.finish()
}

fn encode(page: &Page, height: u8, generation: Option<PageGeneration>) -> Result<Bytes> {
    let mut allocated = false;
    let columns: Vec<Arc<dyn Array>> = match page {
        Page::Leaf(rows) => vec![
            Arc::new(binary(rows.iter().map(|row| row.key.as_slice()))),
            Arc::new(binary(rows.iter().map(|row| row.value.as_slice()))),
        ],
        Page::Branch(children) => {
            let mut digests = FixedSizeBinaryBuilder::with_capacity(children.len(), 32);
            for child in children {
                digests.append_value(child.root.digest.0).map_err(invalid)?;
            }
            let mut columns: Vec<Arc<dyn Array>> = vec![
                Arc::new(binary(children.iter().map(|child| child.first.as_slice()))),
                Arc::new(binary(children.iter().map(|child| child.last.as_slice()))),
                Arc::new(digests.finish()),
                Arc::new(UInt64Array::from_iter_values(
                    children.iter().map(|child| child.root.length),
                )),
                Arc::new(binary(
                    children.iter().map(|child| child.root.summary.as_slice()),
                )),
            ];
            allocated = children
                .iter()
                .any(|child| matches!(child.root.address, PageAddress::Allocated(_)));
            if allocated {
                let mut allocations = BinaryBuilder::new();
                for child in children {
                    match child.root.address {
                        PageAddress::Digest => allocations.append_value(&[]),
                        PageAddress::Allocated(name) => {
                            allocations.append_value(encode_allocation(name))
                        }
                    }
                }
                columns.push(Arc::new(allocations.finish()));
            }
            columns
        }
    };
    let schema = match generation {
        Some(generation) => Arc::new(schema(height, allocated).as_ref().clone().with_metadata(
            std::collections::HashMap::from([(
                PAGE_GENERATION.to_owned(),
                match generation {
                    PageGeneration::Block(block) => block.0.to_string(),
                    PageGeneration::Attempt(attempt) => attempt.to_string(),
                },
            )]),
        )),
        None => Arc::clone(schema(height, allocated)),
    };
    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(invalid)?;
    let mut bytes = Vec::new();
    {
        let mut writer = FileWriter::try_new(&mut bytes, &schema).map_err(invalid)?;
        writer.write(&batch).map_err(invalid)?;
        writer.finish().map_err(invalid)?;
    }
    Ok(bytes.into())
}

enum DecodedPage {
    Leaf(LeafRows),
    Branch(BranchRows),
}

impl DecodedPage {
    fn fences(&self) -> (&[u8], &[u8]) {
        match self {
            Self::Leaf(rows) => (rows.keys.value(0), rows.keys.value(rows.keys.len() - 1)),
            Self::Branch(rows) => (rows.firsts.value(0), rows.lasts.value(rows.lasts.len() - 1)),
        }
    }
}

struct LeafRows {
    keys: BinaryArray,
    values: BinaryArray,
}

impl LeafRows {
    fn lower_bound(&self, key: &[u8]) -> usize {
        let (mut start, mut end) = (0, self.keys.len());
        while start < end {
            let mid = start + (end - start) / 2;
            if self.keys.value(mid) < key {
                start = mid + 1;
            } else {
                end = mid;
            }
        }
        start
    }

    fn into_rows(self, range: Option<&Range<Vec<u8>>>) -> Vec<Row> {
        let indices = range.map_or(0..self.keys.len(), |range| {
            self.lower_bound(&range.start)..self.lower_bound(&range.end)
        });
        indices
            .map(|row| Row {
                key: self.keys.value(row).to_vec(),
                value: self.values.value(row).to_vec(),
            })
            .collect()
    }
}

struct BranchRows {
    firsts: BinaryArray,
    lasts: BinaryArray,
    digests: FixedSizeBinaryArray,
    lengths: UInt64Array,
    summaries: BinaryArray,
    addresses: Option<Vec<PageAddress>>,
    child_height: u8,
}

impl BranchRows {
    fn into_edges(self, range: Option<&Range<Vec<u8>>>) -> Vec<Edge> {
        (0..self.firsts.len())
            .filter_map(|row| {
                let (first, last) = (self.firsts.value(row), self.lasts.value(row));
                if range.is_some_and(|range| {
                    last < range.start.as_slice() || first >= range.end.as_slice()
                }) {
                    return None;
                }
                Some(Edge {
                    first: first.to_vec(),
                    last: last.to_vec(),
                    root: RootRef {
                        address: self
                            .addresses
                            .as_ref()
                            .map_or(PageAddress::Digest, |addresses| addresses[row]),
                        digest: PageDigest(
                            self.digests.value(row).try_into().expect("digest width"),
                        ),
                        length: self.lengths.value(row),
                        height: self.child_height,
                        summary: self.summaries.value(row).to_vec(),
                    },
                })
            })
            .collect()
    }
}

fn decode_batch(bytes: Buffer, height: u8) -> Result<RecordBatch> {
    let footer_end = bytes
        .len()
        .checked_sub(10)
        .ok_or_else(|| invalid("Arrow file is shorter than its footer"))?;
    let footer_length = read_footer_length(
        bytes[footer_end..]
            .try_into()
            .expect("Arrow footer tail width"),
    )
    .map_err(invalid)?;
    let footer_start = footer_end
        .checked_sub(footer_length)
        .ok_or_else(|| invalid("Arrow footer exceeds its file"))?;
    let footer = arrow_ipc::root_as_footer(&bytes[footer_start..footer_end]).map_err(invalid)?;
    let ipc_schema = footer
        .schema()
        .ok_or_else(|| invalid("Arrow footer has no schema"))?;
    if !ipc_schema.endianness().equals_to_target_endianness() {
        return Err(invalid("Arrow file endianness differs from the host"));
    }
    let blocks = footer
        .recordBatches()
        .ok_or_else(|| invalid("Arrow footer has no record batches"))?;
    let field_count = ipc_schema.fields().map_or(0, |fields| fields.len());
    let legacy = schema(height, false).fields();
    let allocated = schema(height, true).fields();
    let expected = if field_count == legacy.len() {
        legacy
    } else if field_count == allocated.len() {
        allocated
    } else {
        return Err(invalid("Unexpected Arrow page layout"));
    };
    let actual = Arc::new(arrow_ipc::convert::fb_to_schema(ipc_schema));
    if actual.fields() != expected
        || blocks.len() != 1
        || footer
            .dictionaries()
            .is_some_and(|dictionaries| !dictionaries.is_empty())
        || (!actual.metadata().is_empty()
            && (actual.metadata().len() != 1
                || !actual
                    .metadata()
                    .get(PAGE_GENERATION)
                    .is_some_and(|generation| {
                        generation.parse::<i64>().is_ok() || Uuid::parse_str(generation).is_ok()
                    })))
    {
        return Err(invalid("Unexpected Arrow page layout"));
    }
    let block = blocks.get(0);
    let start = usize::try_from(block.offset()).map_err(invalid)?;
    let metadata_length = usize::try_from(block.metaDataLength()).map_err(invalid)?;
    let body_length = usize::try_from(block.bodyLength()).map_err(invalid)?;
    let body_start = start
        .checked_add(metadata_length)
        .ok_or_else(|| invalid("Arrow block offset overflow"))?;
    if start < 8
        || body_start
            .checked_add(body_length)
            .is_none_or(|end| end > footer_start)
    {
        return Err(invalid("Arrow block exceeds its file's data region"));
    }
    let metadata = &bytes[start..body_start];
    let prefix = if metadata.starts_with(&[0xff; 4]) {
        4
    } else {
        0
    };
    let length = metadata
        .get(prefix..prefix + 4)
        .ok_or_else(|| invalid("Arrow block has a truncated prefix"))?;
    let length = usize::try_from(i32::from_le_bytes(
        length.try_into().expect("Arrow prefix width"),
    ))
    .map_err(invalid)?;
    let header = metadata[prefix + 4..]
        .get(..length)
        .ok_or_else(|| invalid("Arrow block header exceeds its metadata"))?;
    let message = arrow_ipc::root_as_message(header).map_err(invalid)?;
    if (footer.version() != MetadataVersion::V1 && message.version() != footer.version())
        || usize::try_from(message.bodyLength()).ok() != Some(body_length)
    {
        return Err(invalid("Arrow block differs from its footer"));
    }
    let batch = message
        .header_as_record_batch()
        .ok_or_else(|| invalid("Missing Arrow batch"))?;
    let max_rows = if height == 0 {
        MAX_LEAF_ROWS
    } else {
        MAX_FANOUT
    };
    if !usize::try_from(batch.length()).is_ok_and(|rows| (1..=max_rows).contains(&rows))
        || batch
            .variadicBufferCounts()
            .is_some_and(|counts| !counts.is_empty())
    {
        return Err(invalid("Invalid Arrow page rows"));
    }
    for buffer in batch.buffers().into_iter().flatten() {
        let offset = usize::try_from(buffer.offset()).map_err(invalid)?;
        let length = usize::try_from(buffer.length()).map_err(invalid)?;
        if offset
            .checked_add(length)
            .is_none_or(|end| end > body_length)
        {
            return Err(invalid("Arrow buffer exceeds its message body"));
        }
    }
    let body = bytes.slice_with_length(body_start, body_length);
    read_record_batch(
        &body,
        batch,
        actual,
        &HashMap::new(),
        None,
        &message.version(),
    )
    .map_err(invalid)
}

fn decode(bytes: Bytes, height: u8) -> Result<DecodedPage> {
    let batch = decode_batch(Buffer::from(bytes), height)?;
    let count = batch.num_rows();
    if batch
        .columns()
        .iter()
        .any(|column| column.null_count() != 0)
    {
        return Err(invalid("Invalid Arrow page rows"));
    }
    let binary = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("validated binary column")
    };
    if height == 0 {
        let (keys, values) = (binary(0), binary(1));
        if (1..count).any(|row| keys.value(row - 1) >= keys.value(row)) {
            return Err(invalid("Leaf keys are out of order"));
        }
        return Ok(DecodedPage::Leaf(LeafRows {
            keys: keys.clone(),
            values: values.clone(),
        }));
    }
    let (firsts, lasts, summaries) = (binary(0), binary(1), binary(4));
    let digests = batch
        .column(2)
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .expect("validated digest column");
    let lengths = batch
        .column(3)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("validated length column");
    let addresses = if batch.num_columns() == 6 {
        let allocations = binary(5);
        Some(
            (0..count)
                .map(|row| {
                    let allocation = allocations.value(row);
                    if allocation.is_empty() {
                        Ok(PageAddress::Digest)
                    } else {
                        Ok(PageAddress::Allocated(decode_allocation(allocation)?))
                    }
                })
                .collect::<Result<Vec<_>>>()?,
        )
    } else {
        None
    };
    let child_height = height - 1;
    for row in 0..count {
        let (first, last) = (firsts.value(row), lasts.value(row));
        if first > last || (row > 0 && lasts.value(row - 1) >= first) {
            return Err(invalid("Branch fences overlap or are out of order"));
        }
        validate_reference(child_height, lengths.value(row))?;
    }
    Ok(DecodedPage::Branch(BranchRows {
        firsts: firsts.clone(),
        lasts: lasts.clone(),
        digests: digests.clone(),
        lengths: lengths.clone(),
        summaries: summaries.clone(),
        addresses,
        child_height,
    }))
}

async fn load(
    store: &dyn PageStore,
    root: &RootRef,
    edge: Option<&Edge>,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<(DecodedPage, Option<Arc<MemoryReservation>>)> {
    root.validate()?;
    let charge = memory
        .map(|memory| {
            memory.reserve(
                (root.length as usize)
                    .saturating_mul(4)
                    .saturating_add(4096),
            )
        })
        .transpose()?;
    let page = decode_referenced(store.get_page(root).await?, root)?;
    if let Some(edge) = edge
        && page.fences() != (edge.first.as_slice(), edge.last.as_slice())
    {
        return Err(invalid("Child contents differ from their branch fences"));
    }
    Ok((page, charge))
}

fn decode_referenced(bytes: Bytes, root: &RootRef) -> Result<DecodedPage> {
    if bytes.len() as u64 != root.length || digest(&bytes) != root.digest {
        return Err(invalid("Page digest or length differs from its reference"));
    }
    decode(bytes, root.height)
}

/// Returns immediate child references from a page that matches the recorded length, digest and height.
pub fn page_children(bytes: Bytes, root: &RootRef) -> Result<Vec<RootRef>> {
    root.validate()?;
    match decode_referenced(bytes, root)? {
        DecodedPage::Leaf(_) => Ok(Vec::new()),
        DecodedPage::Branch(children) => Ok(children
            .into_edges(None)
            .into_iter()
            .map(|edge| edge.root)
            .collect()),
    }
}

fn digest(bytes: &[u8]) -> PageDigest {
    PageDigest(Sha256::digest(bytes).into())
}

/// The digest of a page stored under a table's `owner` tree, as `page_key` names it.
pub fn table_page_digest(key: &str, owner: &str) -> Option<PageDigest> {
    let (slug, file) = key
        .strip_prefix("tables/")?
        .split_once(&format!("/{owner}/pages/"))?;
    crate::keys::TableSlug::recorded(slug).ok()?;
    let hex = file.strip_suffix(".arrow")?;
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    let mut hash = [0; 32];
    for (i, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(PageDigest(hash))
}

pub fn page_key(prefix: &str, digest: PageDigest) -> String {
    use std::fmt::Write;
    let mut key = format!("{prefix}/pages/");
    for byte in digest.0 {
        write!(key, "{byte:02x}").expect("writing to a string succeeds");
    }
    key.push_str(".arrow");
    key
}

struct Writer<'a> {
    store: &'a dyn PageStore,
    summary: &'a dyn Summary,
    memory: &'a Arc<MemoryBudget>,
    written: BTreeSet<PageDigest>,
    writes: PageWrites,
    admit_leaf_edits: bool,
}

#[derive(Clone, Copy)]
enum PageWrites {
    Digest(Option<PageGeneration>),
    Allocated,
}

impl Writer<'_> {
    async fn write(&mut self, page: Page, height: u8, old: Option<&RootRef>) -> Result<Edge> {
        let (estimated, summary) = match &page {
            Page::Leaf(rows) => (
                rows.iter()
                    .map(|r| r.key.len() + r.value.len() + 32)
                    .sum::<usize>(),
                self.summary.leaf(rows),
            ),
            Page::Branch(children) => (
                children
                    .iter()
                    .map(|e| e.first.len() + e.last.len() + e.root.summary.len() + 80)
                    .sum::<usize>(),
                self.summary.branch(
                    &children
                        .iter()
                        .map(|e| e.root.summary.as_slice())
                        .collect::<Vec<_>>(),
                ),
            ),
        };
        if estimated as u64 > MAX_PAGE_BYTES {
            return Err(invalid("Page exceeds maximum encoded size"));
        }
        let _charge = self
            .memory
            .reserve(estimated.saturating_mul(3).saturating_add(4096))?;
        let generation = match self.writes {
            PageWrites::Digest(generation) => generation,
            PageWrites::Allocated => None,
        };
        let bytes = encode(&page, height, generation)?;
        let mut root = RootRef::legacy(digest(&bytes), bytes.len() as u64, height, summary);
        root.validate()?;
        match self.writes {
            PageWrites::Digest(_) => {
                if old.is_none_or(|old| {
                    old.address != PageAddress::Digest || old.digest != root.digest
                }) && !self.written.contains(&root.digest)
                {
                    self.store.put(root.digest, bytes).await?;
                    self.written.insert(root.digest);
                }
            }
            PageWrites::Allocated => {
                root.address =
                    PageAddress::Allocated(self.store.put_allocated(&root, bytes).await?);
            }
        }
        let (first, last) = page.fences();
        Ok(Edge {
            first: first.to_vec(),
            last: last.to_vec(),
            root,
        })
    }

    async fn leaves(&mut self, mut rows: Vec<Row>, old: Option<&RootRef>) -> Result<Vec<Edge>> {
        let mut children = Vec::new();
        let width = split_width(rows.len(), MAX_LEAF_ROWS);
        while rows.len() > width {
            let rest = rows.split_off(width);
            children.push(self.write(Page::Leaf(rows), 0, old).await?);
            rows = rest;
        }
        if !rows.is_empty() {
            children.push(self.write(Page::Leaf(rows), 0, old).await?);
        }
        Ok(children)
    }

    async fn branches(
        &mut self,
        mut children: Vec<Edge>,
        height: u8,
        old: Option<&RootRef>,
    ) -> Result<Vec<Edge>> {
        let mut parents = Vec::new();
        let width = split_width(children.len(), MAX_FANOUT);
        while children.len() > width {
            let rest = children.split_off(width);
            parents.push(self.write(Page::Branch(children), height, old).await?);
            children = rest;
        }
        if !children.is_empty() {
            parents.push(self.write(Page::Branch(children), height, old).await?);
        }
        Ok(parents)
    }

    fn merge_leaf(
        &self,
        rows: Vec<Row>,
        edits: &[Edit],
    ) -> Result<(Vec<Row>, Option<Arc<MemoryReservation>>)> {
        let scratch = self
            .admit_leaf_edits
            .then(|| {
                let bytes = edits.iter().fold(
                    rows.len().saturating_mul(2 * size_of::<Row>()),
                    |bytes, edit| {
                        bytes
                            .saturating_add(2 * size_of::<Row>())
                            .saturating_add(match edit {
                                Edit::Put(row) => row.key.len().saturating_add(row.value.len()),
                                Edit::Delete(_) => 0,
                            })
                    },
                );
                self.memory.reserve(bytes)
            })
            .transpose()?;
        Ok((merge(rows, edits), scratch))
    }

    fn rewrite<'a>(
        &'a mut self,
        root: &'a RootRef,
        edge: Option<&'a Edge>,
        edits: &'a [Edit],
        top: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Edge>>> + Send + 'a>> {
        Box::pin(async move {
            let (page, _charge) = load(self.store, root, edge, Some(self.memory)).await?;
            let children = match page {
                DecodedPage::Branch(children) => children.into_edges(None),
                DecodedPage::Leaf(rows) => {
                    let (rows, _merge) = self.merge_leaf(rows.into_rows(None), edits)?;
                    return self.leaves(rows, Some(root)).await;
                }
            };
            let mut updated = Vec::new();
            let mut remaining = edits;
            let mut children = children.into_iter().peekable();
            while let Some(child) = children.next() {
                let end = children.peek().map_or(remaining.len(), |next| {
                    remaining.partition_point(|edit| edit.key() < next.first.as_slice())
                });
                let (touching, rest) = remaining.split_at(end);
                remaining = rest;
                if touching.is_empty() {
                    updated.push(child);
                    continue;
                }
                if child.root.height == 0
                    && touching.iter().any(|edit| matches!(edit, Edit::Delete(_)))
                {
                    let (DecodedPage::Leaf(rows), _left) =
                        load(self.store, &child.root, Some(&child), Some(self.memory)).await?
                    else {
                        unreachable!()
                    };
                    let (mut rows, _merge) = self.merge_leaf(rows.into_rows(None), touching)?;
                    if !rows.is_empty()
                        && rows.len() < MAX_LEAF_ROWS / 2
                        && let Some(next) = children.peek()
                        && remaining.is_empty()
                    {
                        let (DecodedPage::Leaf(right), _right) =
                            load(self.store, &next.root, Some(next), Some(self.memory)).await?
                        else {
                            unreachable!()
                        };
                        if rows.len() + right.keys.len() <= MAX_LEAF_ROWS {
                            rows.extend(right.into_rows(None));
                            children.next();
                            updated.extend(self.leaves(rows, None).await?);
                            continue;
                        }
                    }
                    updated.extend(self.leaves(rows, Some(&child.root)).await?);
                } else {
                    updated.extend(
                        self.rewrite(&child.root, Some(&child), touching, false)
                            .await?,
                    );
                }
            }
            if top && updated.len() <= 1 {
                return Ok(updated);
            }
            self.branches(updated, root.height, Some(root)).await
        })
    }
}

fn split_width(count: usize, max: usize) -> usize {
    count.div_ceil(count.div_ceil(max).max(1))
}

fn merge(rows: Vec<Row>, edits: &[Edit]) -> Vec<Row> {
    let mut merged = Vec::with_capacity(rows.len().saturating_add(edits.len()));
    let mut rows = rows.into_iter().peekable();
    for edit in edits {
        while rows
            .peek()
            .is_some_and(|row| row.key.as_slice() < edit.key())
        {
            merged.push(rows.next().expect("one existing row was present"));
        }
        if rows
            .peek()
            .is_some_and(|row| row.key.as_slice() == edit.key())
        {
            rows.next();
        }
        if let Edit::Put(row) = edit {
            merged.push(row.clone());
        }
    }
    merged.extend(rows);
    merged
}

pub async fn apply(
    store: &dyn PageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
) -> Result<(Option<RootRef>, Vec<PageDigest>)> {
    apply_with_generation(store, base, edits, summary, memory, None).await
}

/// The generation distinguishes rewritten pages from pages with identical rows in earlier generations.
pub async fn apply_with_generation(
    store: &dyn PageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
    generation: Option<PageGeneration>,
) -> Result<(Option<RootRef>, Vec<PageDigest>)> {
    apply_edits(
        store,
        base,
        edits,
        None,
        summary,
        memory,
        PageWrites::Digest(generation),
    )
    .await
}

/// Applies sorted edits whose key, value and vector allocations are already admitted.
pub async fn apply_admitted_with_generation(
    store: &dyn PageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Arc<MemoryReservation>,
    summary: &dyn Summary,
    generation: PageGeneration,
) -> Result<(Option<RootRef>, Vec<PageDigest>)> {
    let memory = Arc::clone(input.budget());
    apply_edits(
        store,
        base,
        edits,
        Some(input),
        summary,
        &memory,
        PageWrites::Digest(Some(generation)),
    )
    .await
}

pub async fn apply_allocated(
    store: &dyn PageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<RootRef>> {
    let (root, _) = apply_edits(
        store,
        base,
        edits,
        None,
        summary,
        memory,
        PageWrites::Allocated,
    )
    .await?;
    require_allocated_root(root)
}

/// Applies sorted edits under an existing admission and gives each written page a fresh address.
pub async fn apply_admitted_allocated(
    store: &dyn PageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Arc<MemoryReservation>,
    summary: &dyn Summary,
) -> Result<Option<RootRef>> {
    let memory = Arc::clone(input.budget());
    let (root, _) = apply_edits(
        store,
        base,
        edits,
        Some(input),
        summary,
        &memory,
        PageWrites::Allocated,
    )
    .await?;
    require_allocated_root(root)
}

fn require_allocated_root(root: Option<RootRef>) -> Result<Option<RootRef>> {
    if root
        .as_ref()
        .is_some_and(|root| root.address == PageAddress::Digest)
    {
        return Err(invalid(
            "Rebuild the digest-addressed directory before publishing an allocated root",
        ));
    }
    Ok(root)
}

async fn apply_edits(
    store: &dyn PageStore,
    base: Option<&RootRef>,
    edits: Vec<Edit>,
    input: Option<Arc<MemoryReservation>>,
    summary: &dyn Summary,
    memory: &Arc<MemoryBudget>,
    writes: PageWrites,
) -> Result<(Option<RootRef>, Vec<PageDigest>)> {
    if edits.is_empty() {
        return Ok((base.cloned(), Vec::new()));
    }
    if matches!(writes, PageWrites::Digest(_))
        && base.is_some_and(|root| root.address != PageAddress::Digest)
    {
        return Err(invalid(
            "An allocated directory must keep using allocated pages",
        ));
    }
    if edits.windows(2).any(|pair| pair[0].key() >= pair[1].key()) {
        return Err(invalid("Edits must be strictly ordered by key"));
    }
    let admit_leaf_edits = input.is_some();
    let workspace = if let Some(input) = &input {
        let retained = edits.iter().fold(
            edits.capacity().saturating_mul(size_of::<Edit>()),
            |bytes, edit| {
                bytes.saturating_add(match edit {
                    Edit::Put(row) => row.key.capacity().saturating_add(row.value.capacity()),
                    Edit::Delete(key) => key.capacity(),
                })
            },
        );
        if retained > input.bytes() {
            return Err(invalid("Edits exceed their received allocation"));
        }
        edits.iter().fold(4096usize, |bytes, edit| {
            bytes
                .saturating_add(128)
                .saturating_add(edit.key().len().saturating_mul(2))
                .saturating_add(if base.is_none() {
                    2 * size_of::<Row>()
                } else {
                    0
                })
        })
    } else {
        edits
            .iter()
            .fold(4096usize, |bytes, edit| {
                bytes
                    .saturating_add(128)
                    .saturating_add(edit.key().len())
                    .saturating_add(match edit {
                        Edit::Put(row) => row.value.len(),
                        Edit::Delete(_) => 0,
                    })
            })
            .saturating_mul(2)
    };
    let _workspace = memory.reserve(workspace)?;
    let mut writer = Writer {
        store,
        summary,
        memory,
        written: BTreeSet::new(),
        writes,
        admit_leaf_edits,
    };
    let mut edges = if let Some(base) = base {
        let edges = writer.rewrite(base, None, &edits, true).await?;
        drop(edits);
        edges
    } else {
        let rows = edits
            .into_iter()
            .filter_map(|edit| match edit {
                Edit::Put(row) => Some(row),
                Edit::Delete(_) => None,
            })
            .collect();
        writer.leaves(rows, None).await?
    };
    drop(input);
    while edges.len() > 1 {
        let height = edges[0].root.height + 1;
        edges = writer.branches(edges, height, None).await?;
    }
    Ok((
        edges.pop().map(|edge| edge.root),
        writer.written.into_iter().collect(),
    ))
}

pub async fn scan(
    store: &dyn PageStore,
    root: &RootRef,
    range: Range<Vec<u8>>,
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<Row>> {
    scan_where(store, root, range, &|_| true, memory).await
}

pub async fn scan_where(
    store: &dyn PageStore,
    root: &RootRef,
    range: Range<Vec<u8>>,
    admit: &(dyn Fn(&[u8]) -> bool + Send + Sync),
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    let mut charge = memory.reserve(0)?;
    visit(store, root, range, admit, memory, |row| {
        let allocation = Arc::get_mut(&mut charge).expect("unpublished rows own their reservation");
        allocation.grow_to(
            allocation
                .bytes()
                .saturating_add(128)
                .saturating_add(row.key.len())
                .saturating_add(row.value.len()),
        )?;
        rows.push(row);
        Ok(true)
    })
    .await?;
    Ok(rows)
}

pub async fn visit(
    store: &dyn PageStore,
    root: &RootRef,
    range: Range<Vec<u8>>,
    admit: &(dyn Fn(&[u8]) -> bool + Send + Sync),
    memory: &Arc<MemoryBudget>,
    mut row: impl FnMut(Row) -> Result<bool> + Send,
) -> Result<()> {
    if range.start >= range.end || !admit(&root.summary) {
        return Ok(());
    }
    visit_page(store, root, None, &range, admit, memory, &mut row).await?;
    Ok(())
}

fn visit_page<'a, F: FnMut(Row) -> Result<bool> + Send + 'a>(
    store: &'a dyn PageStore,
    root: &'a RootRef,
    edge: Option<&'a Edge>,
    range: &'a Range<Vec<u8>>,
    admit: &'a (dyn Fn(&[u8]) -> bool + Send + Sync),
    memory: &'a Arc<MemoryBudget>,
    row: &'a mut F,
) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>> {
    Box::pin(async move {
        let (page, _charge) = load(store, root, edge, Some(memory)).await?;
        match page {
            DecodedPage::Leaf(rows) => {
                // Release the page owner's storage reservation before the visitor does its own admission.
                for value in rows.into_rows(Some(range)) {
                    if !row(value)? {
                        return Ok(false);
                    }
                }
            }
            DecodedPage::Branch(children) => {
                // Child fetches may need the cache reservation released by consuming the branch.
                let children = children.into_edges(Some(range));
                for child in children.iter().filter(|child| admit(&child.root.summary)) {
                    if !visit_page(store, &child.root, Some(child), range, admit, memory, row)
                        .await?
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    })
}

pub async fn reachable(store: &dyn PageStore, root: &RootRef) -> Result<Vec<PageDigest>> {
    walk_digests(store, root, false).await
}

/// The pages of a partly retired root that are still stored; a prior pass may have released some of its subtrees.
pub async fn reachable_present(store: &dyn PageStore, root: &RootRef) -> Result<Vec<PageDigest>> {
    walk_digests(store, root, true).await
}

pub async fn reachable_references(store: &dyn PageStore, root: &RootRef) -> Result<Vec<RootRef>> {
    let referenced = walk(
        store,
        root,
        false,
        |page| Ok((page.address, page.digest, page.length, page.height)),
        |page| page,
    )
    .await?;
    Ok(referenced.into_values().collect())
}

async fn walk_digests(
    store: &dyn PageStore,
    root: &RootRef,
    skip_released: bool,
) -> Result<Vec<PageDigest>> {
    let referenced = walk(store, root, skip_released, legacy_digest, |_| ()).await?;
    Ok(referenced.into_keys().collect())
}

fn legacy_digest(page: &RootRef) -> Result<PageDigest> {
    if page.address == PageAddress::Digest {
        return Ok(page.digest);
    }
    Err(invalid(
        "An allocated page requires its recorded object address",
    ))
}

async fn walk<Key: Ord, Output>(
    store: &dyn PageStore,
    root: &RootRef,
    skip_released: bool,
    key: impl Fn(&RootRef) -> Result<Key>,
    project: impl Fn(RootRef) -> Output,
) -> Result<BTreeMap<Key, Output>> {
    let mut visited = BTreeMap::new();
    let mut pending = vec![(root.clone(), None)];
    while let Some((reference, edge)) = pending.pop() {
        let Entry::Vacant(entry) = visited.entry(key(&reference)?) else {
            continue;
        };
        let (page, _) = match load(store, &reference, edge.as_ref(), None).await {
            Ok(loaded) => loaded,
            Err(error) if skip_released && error.category == AnomalyCategory::NotFound => continue,
            Err(error) => return Err(error),
        };
        if let DecodedPage::Branch(children) = page {
            pending.extend(
                children
                    .into_edges(None)
                    .into_iter()
                    .map(|edge| (edge.root.clone(), Some(edge))),
            );
        }
        entry.insert(project(reference));
    }
    Ok(visited)
}

pub async fn retirement_order(
    store: &dyn PageStore,
    root: &RootRef,
    protected: &BTreeSet<PageDigest>,
) -> Result<Vec<PageDigest>> {
    let mut seen = BTreeSet::new();
    let mut pending = vec![(root.clone(), None, false)];
    let mut pages = Vec::new();
    while let Some((reference, edge, expanded)) = pending.pop() {
        let digest = legacy_digest(&reference)?;
        if expanded {
            pages.push(digest);
            continue;
        }
        if protected.contains(&digest) || !seen.insert(digest) {
            continue;
        }
        match load(store, &reference, edge.as_ref(), None).await {
            Ok((DecodedPage::Branch(children), _)) => {
                pending.push((reference, None, true));
                pending.extend(
                    children
                        .into_edges(None)
                        .into_iter()
                        .map(|edge| (edge.root.clone(), Some(edge), false)),
                );
            }
            Ok((DecodedPage::Leaf(_), _)) => pages.push(digest),
            // A prior pass releases descendants before their parent.
            Err(error) if error.category == AnomalyCategory::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(pages)
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.format/cow-tree", message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Pages(Mutex<BTreeMap<PageDigest, Bytes>>);

    #[async_trait::async_trait]
    impl PageStore for Pages {
        async fn get(&self, digest: PageDigest, _: u64) -> Result<Bytes> {
            self.0.lock().unwrap().get(&digest).cloned().ok_or_else(|| {
                Anomaly::new(AnomalyCategory::NotFound, "test/missing", "Page missing")
            })
        }
        async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()> {
            self.0.lock().unwrap().insert(digest, bytes);
            Ok(())
        }
    }

    #[derive(Default)]
    struct AllocatedPages {
        legacy: Pages,
        allocated: Mutex<BTreeMap<PhysicalObjectName, Bytes>>,
        next: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl PageStore for AllocatedPages {
        async fn get(&self, digest: PageDigest, length: u64) -> Result<Bytes> {
            self.legacy.get(digest, length).await
        }

        async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()> {
            self.legacy.put(digest, bytes).await
        }

        async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
            match page.address {
                PageAddress::Digest => self.get(page.digest, page.length).await,
                PageAddress::Allocated(name) => self
                    .allocated
                    .lock()
                    .unwrap()
                    .get(&name)
                    .cloned()
                    .ok_or_else(|| {
                        Anomaly::new(AnomalyCategory::NotFound, "test/missing", "Page missing")
                    }),
            }
        }

        async fn put_allocated(
            &self,
            reference: &RootRef,
            bytes: Bytes,
        ) -> Result<PhysicalObjectName> {
            for child in page_children(bytes.clone(), reference)? {
                self.get_page(&child).await?;
            }
            let name = PhysicalObjectName {
                incarnation: Uuid::from_u128(0x00000000_0000_4000_8000_000000000001),
                sequence: self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            };
            assert!(self.allocated.lock().unwrap().insert(name, bytes).is_none());
            Ok(name)
        }
    }

    #[test]
    fn allocated_reference_rejects_an_address_outside_the_default_producer_space() {
        let mut bytes = ALLOCATED_ROOT_MAGIC.to_vec();
        bytes.extend_from_slice(&[0; ALLOCATION_BYTES]);
        bytes.extend_from_slice(&[1; 32]);
        bytes.extend_from_slice(&64u64.to_be_bytes());
        bytes.push(0);
        assert!(RootRef::decode(&bytes).is_err());
    }

    #[tokio::test]
    async fn allocated_pages_with_equal_bytes_retire_independently() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let first = apply_allocated(&store, None, vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap()
            .unwrap();
        let second = apply_allocated(&store, None, vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.digest, second.digest);
        assert_ne!(first.address, second.address);
        let PageAddress::Allocated(old) = first.address else {
            panic!("the first page needs an address")
        };
        store.allocated.lock().unwrap().remove(&old).unwrap();
        assert!(scan(&store, &first, key(0)..key(1), &memory).await.is_err());
        assert_eq!(
            scan(&store, &second, key(0)..key(1), &memory)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn allocated_writes_refuse_an_untouched_legacy_root() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(1 << 20);
        let (legacy, _) = apply(&store, None, vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap();
        assert!(
            apply_allocated(&store, legacy.as_ref(), Vec::new(), &NoSummary, &memory)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn allocated_branch_records_both_legacy_and_allocated_children() {
        let store = AllocatedPages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (base, _) = apply(
            &store,
            None,
            (0..=MAX_LEAF_ROWS).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let base = base.unwrap();
        let root = apply_allocated(&store, Some(&base), vec![put(0)], &NoSummary, &memory)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(RootRef::decode(&root.encode()).unwrap(), root);
        let children = page_children(store.get_page(&root).await.unwrap(), &root).unwrap();
        assert!(matches!(children[0].address, PageAddress::Allocated(_)));
        assert_eq!(children[1].address, PageAddress::Digest);
        assert_eq!(reachable_references(&store, &root).await.unwrap().len(), 3);
        assert!(reachable(&store, &root).await.is_err());
        assert!(
            retirement_order(&store, &root, &BTreeSet::new())
                .await
                .is_err()
        );
        assert_eq!(
            scan(&store, &root, key(0)..key(MAX_LEAF_ROWS + 1), &memory)
                .await
                .unwrap()
                .len(),
            MAX_LEAF_ROWS + 1
        );
    }

    struct Maximum;
    impl Summary for Maximum {
        fn leaf(&self, rows: &[Row]) -> Vec<u8> {
            rows.iter().map(|row| &row.value).max().unwrap().clone()
        }
        fn branch(&self, children: &[&[u8]]) -> Vec<u8> {
            children.iter().max().unwrap().to_vec()
        }
    }
    fn key(i: usize) -> Vec<u8> {
        (i as u32).to_be_bytes().to_vec()
    }
    fn put(i: usize) -> Edit {
        Edit::Put(Row {
            key: key(i),
            value: key(i),
        })
    }

    #[tokio::test]
    async fn reclamation_page_edges_require_authenticated_page_bytes() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, written) = apply(
            &store,
            None,
            (0..=MAX_LEAF_ROWS).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let bytes = store.get(root.digest, root.length).await.unwrap();
        let children = page_children(bytes.clone(), &root).unwrap();
        let mut closure = BTreeSet::from([root.digest]);
        assert_eq!(children.len(), 2);
        for child in children {
            let bytes = store.get(child.digest, child.length).await.unwrap();
            assert!(page_children(bytes, &child).unwrap().is_empty());
            closure.insert(child.digest);
        }
        assert_eq!(closure.into_iter().collect::<Vec<_>>(), written);

        assert!(page_children(bytes.slice(1..), &root).is_err());
        let mut corrupt = bytes.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        assert!(page_children(corrupt.clone().into(), &root).is_err());
        let mut malformed = root;
        malformed.digest = digest(&corrupt);
        assert!(page_children(corrupt.into(), &malformed).is_err());
    }

    #[tokio::test]
    async fn leaf_cells_borrow_the_file_and_owned_scan_results_require_admission() {
        let store = Pages::default();
        let page = Page::Leaf(
            (0..4)
                .map(|i| Row {
                    key: key(i),
                    value: key(i + 10),
                })
                .collect(),
        );
        let bytes = encode(&page, 0, None).unwrap();
        let root = RootRef::legacy(digest(&bytes), bytes.len() as u64, 0, Vec::new());
        store.put(root.digest, bytes.clone()).await.unwrap();
        let address = bytes.as_ptr() as usize;
        let file = address..address + bytes.len();
        let DecodedPage::Leaf(leaf) = decode(bytes.clone(), 0).unwrap() else {
            panic!("expected a leaf")
        };
        assert!(file.contains(&(leaf.keys.value(1).as_ptr() as usize)));
        assert!(file.contains(&(leaf.values.value(1).as_ptr() as usize)));
        assert_eq!(
            leaf.into_rows(Some(&(key(1)..key(3)))),
            [
                Row {
                    key: key(1),
                    value: key(11)
                },
                Row {
                    key: key(2),
                    value: key(12)
                },
            ]
        );
        let page_only = MemoryBudget::new(bytes.len() * 4 + 4096);
        assert!(
            scan(&store, &root, key(1)..key(3), &page_only)
                .await
                .is_err()
        );
        assert_eq!(page_only.used_bytes(), 0);
    }

    #[test]
    fn a_retained_file_rejects_a_batch_header_that_exceeds_its_metadata() {
        let page = Page::Leaf(vec![Row {
            key: key(0),
            value: key(1),
        }]);
        let mut bytes = encode(&page, 0, None).unwrap().to_vec();
        let tail = bytes.len() - 10;
        let footer_length = read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
        let footer = arrow_ipc::root_as_footer(&bytes[tail - footer_length..tail]).unwrap();
        let start = footer.recordBatches().unwrap().get(0).offset() as usize;
        assert_eq!(&bytes[start..start + 4], &[0xff; 4]);
        bytes[start + 4..start + 8].copy_from_slice(&i32::MAX.to_le_bytes());
        assert!(decode(bytes.into(), 0).is_err());
    }

    #[tokio::test]
    async fn range_pruning_and_updates_reuse_untouched_pages() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let count = 3 * MAX_LEAF_ROWS;
        let (root, written) = apply(
            &store,
            None,
            (0..count).map(put).collect(),
            &Maximum,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        assert_eq!(root, RootRef::decode(&root.encode()).unwrap());
        assert_eq!(written, reachable(&store, &root).await.unwrap());
        let cutoff = key(count - MAX_LEAF_ROWS);
        let exact = scan(&store, &root, cutoff.clone()..key(count), &memory)
            .await
            .unwrap();
        assert_eq!(exact.len(), MAX_LEAF_ROWS);
        assert_eq!(
            scan_where(
                &store,
                &root,
                key(0)..key(count),
                &|summary| summary >= cutoff.as_slice(),
                &memory
            )
            .await
            .unwrap(),
            exact
        );
        let (next, written) = apply(
            &store,
            Some(&root),
            vec![Edit::Put(Row {
                key: key(0),
                value: key(11),
            })],
            &Maximum,
            &memory,
        )
        .await
        .unwrap();
        let next = next.unwrap();
        let old_pages = reachable(&store, &root).await.unwrap();
        let new_pages = reachable(&store, &next).await.unwrap();
        assert_eq!(written.len(), 2);
        assert_eq!(
            new_pages
                .iter()
                .filter(|page| old_pages.contains(page))
                .count(),
            2
        );
        assert_eq!(
            scan(&store, &root, key(0)..key(1), &memory).await.unwrap()[0].value,
            key(0)
        );
        assert_eq!(
            scan(&store, &next, key(0)..key(1), &memory).await.unwrap()[0].value,
            key(11)
        );
    }

    #[tokio::test]
    async fn deletes_merge_leaves_and_remove_an_empty_root() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, _) = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        assert_eq!(root.height, 1);
        let (root, _) = apply(
            &store,
            Some(&root),
            vec![Edit::Delete(key(0)), Edit::Delete(key(1))],
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        assert_eq!(root.height, 0);
        let (root, _) = apply(
            &store,
            Some(&root),
            (2..MAX_LEAF_ROWS + 1)
                .map(|i| Edit::Delete(key(i)))
                .collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        assert!(root.is_none());
    }

    #[tokio::test]
    async fn a_tampered_child_is_rejected_when_walked() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, pages) = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let child = pages.into_iter().find(|page| *page != root.digest).unwrap();
        let mut held = store.0.lock().unwrap().get(&child).unwrap().to_vec();
        held[0] ^= 1;
        store.0.lock().unwrap().insert(child, held.into());
        assert!(reachable(&store, &root).await.is_err());
        assert!(
            scan(&store, &root, key(0)..key(MAX_LEAF_ROWS + 1), &memory)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_partly_released_root_reports_only_its_remaining_pages() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, _) = apply(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let pages = reachable(&store, &root).await.unwrap();
        let released = *pages.iter().find(|page| **page != root.digest).unwrap();
        store.0.lock().unwrap().remove(&released);
        assert!(reachable(&store, &root).await.is_err());
        let present = reachable_present(&store, &root).await.unwrap();
        assert_eq!(
            present,
            pages
                .into_iter()
                .filter(|page| *page != released)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn retirement_skips_shared_pages_and_can_resume_after_a_leaf_is_released() {
        let store = Pages::default();
        let memory = MemoryBudget::new(16 << 20);
        let (root, _) = apply_with_generation(
            &store,
            None,
            (0..MAX_LEAF_ROWS + 1).map(put).collect(),
            &NoSummary,
            &memory,
            Some(PageGeneration::Block(BlockIndex(1))),
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let (next, _) = apply_with_generation(
            &store,
            Some(&root),
            vec![Edit::Put(Row {
                key: key(0),
                value: key(42),
            })],
            &NoSummary,
            &memory,
            Some(PageGeneration::Block(BlockIndex(2))),
        )
        .await
        .unwrap();
        let next = next.unwrap();
        let held = reachable(&store, &next)
            .await
            .unwrap()
            .into_iter()
            .collect();
        let order = retirement_order(&store, &root, &held).await.unwrap();
        assert_eq!(order.len(), 2);
        assert_eq!(*order.last().unwrap(), root.digest);
        store.0.lock().unwrap().remove(&order[0]);
        assert!(reachable(&store, &root).await.is_err());
        assert_eq!(
            retirement_order(&store, &root, &held).await.unwrap(),
            [root.digest]
        );
        assert_eq!(reachable(&store, &next).await.unwrap().len(), 3);
    }
}
