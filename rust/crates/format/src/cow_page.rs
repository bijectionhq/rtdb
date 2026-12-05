use std::{
    collections::HashMap,
    ops::Range,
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
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};
use uuid::{Uuid, Variant};

use rtdb_columnar::object_keys::PhysicalObjectName;

pub const MAX_LEAF_ROWS: usize = 2048;
pub const MAX_FANOUT: usize = 64;
const MAX_HEIGHT: u8 = 64;
pub const MAX_PAGE_BYTES: u64 = 128 << 20;
const PAGE_SALT: &str = "rtdb.cow-tree.salt";
const ROOT_MAGIC: &[u8; 8] = b"RTDBCOW1";
const ALLOCATED_ROOT_MAGIC: &[u8; 8] = b"RTDBCOW2";
const ALLOCATION_BYTES: usize = 24;
pub const COW_TREE_ERROR: &str = "rtdb.format/cow-tree";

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

    pub fn validate(&self) -> Result<()> {
        validate_reference(self.height, self.length)
    }
}

fn encode_allocation(name: PhysicalObjectName) -> [u8; ALLOCATION_BYTES] {
    let mut bytes = [0; ALLOCATION_BYTES];
    bytes[..16].copy_from_slice(name.database_id.as_bytes());
    bytes[16..].copy_from_slice(&name.sequence.to_be_bytes());
    bytes
}

fn decode_allocation(bytes: &[u8]) -> Result<PhysicalObjectName> {
    let bytes: &[u8; ALLOCATION_BYTES] = bytes
        .try_into()
        .map_err(|_| invalid("Invalid page allocation address width"))?;
    let database_id = Uuid::from_bytes(bytes[..16].try_into().expect("database id width"));
    if database_id.get_variant() != Variant::RFC4122 || database_id.get_version_num() != 4 {
        return Err(invalid("Invalid page allocation database id"));
    }
    Ok(PhysicalObjectName {
        database_id,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    pub first: Vec<u8>,
    pub last: Vec<u8>,
    pub root: RootRef,
}

pub enum Page {
    Leaf(Vec<Row>),
    Branch(Vec<Edge>),
}

impl Page {
    pub fn fences(&self) -> (&[u8], &[u8]) {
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

pub fn encode(page: &Page, height: u8, salt: Option<Uuid>) -> Result<Bytes> {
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
    let schema = match salt {
        Some(salt) => Arc::new(schema(height, allocated).as_ref().clone().with_metadata(
            std::collections::HashMap::from([(PAGE_SALT.to_owned(), salt.to_string())]),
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

pub enum DecodedPage {
    Leaf(LeafRows),
    Branch(BranchRows),
}

impl DecodedPage {
    pub fn fences(&self) -> (&[u8], &[u8]) {
        match self {
            Self::Leaf(rows) => (rows.keys.value(0), rows.keys.value(rows.keys.len() - 1)),
            Self::Branch(rows) => (rows.firsts.value(0), rows.lasts.value(rows.lasts.len() - 1)),
        }
    }
}

pub struct LeafRows {
    keys: BinaryArray,
    values: BinaryArray,
}

impl LeafRows {
    pub fn row_count(&self) -> usize {
        self.keys.len()
    }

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

    pub fn into_rows(self, range: Option<&Range<Vec<u8>>>) -> Vec<Row> {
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

pub struct BranchRows {
    firsts: BinaryArray,
    lasts: BinaryArray,
    digests: FixedSizeBinaryArray,
    lengths: UInt64Array,
    summaries: BinaryArray,
    addresses: Option<Vec<PageAddress>>,
    child_height: u8,
}

impl BranchRows {
    pub fn into_edges(self, range: Option<&Range<Vec<u8>>>) -> Vec<Edge> {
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
                    .get(PAGE_SALT)
                    .is_some_and(|salt| Uuid::parse_str(salt).is_ok())))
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

pub fn decode_referenced(bytes: Bytes, root: &RootRef) -> Result<DecodedPage> {
    root.validate()?;
    if bytes.len() as u64 != root.length || digest(&bytes) != root.digest {
        return Err(invalid("Page digest or length differs from its reference"));
    }
    decode(bytes, root.height)
}

/// Returns immediate child references from a page that matches the recorded length, digest and height.
pub fn page_children(bytes: Bytes, root: &RootRef) -> Result<Vec<RootRef>> {
    match decode_referenced(bytes, root)? {
        DecodedPage::Leaf(_) => Ok(Vec::new()),
        DecodedPage::Branch(children) => Ok(children
            .into_edges(None)
            .into_iter()
            .map(|edge| edge.root)
            .collect()),
    }
}

pub fn digest(bytes: &[u8]) -> PageDigest {
    PageDigest(Sha256::digest(bytes).into())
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

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault(COW_TREE_ERROR, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocated_reference_rejects_an_address_outside_the_default_producer_space() {
        let mut bytes = ALLOCATED_ROOT_MAGIC.to_vec();
        bytes.extend_from_slice(&[0; ALLOCATION_BYTES]);
        bytes.extend_from_slice(&[1; 32]);
        bytes.extend_from_slice(&64u64.to_be_bytes());
        bytes.push(0);
        assert!(RootRef::decode(&bytes).is_err());
    }

    fn key(i: usize) -> Vec<u8> {
        (i as u32).to_be_bytes().to_vec()
    }

    #[test]
    fn decoded_leaf_cells_borrow_the_file() {
        let page = Page::Leaf(
            (0..4)
                .map(|i| Row {
                    key: key(i),
                    value: key(i + 10),
                })
                .collect(),
        );
        let bytes = encode(&page, 0, None).unwrap();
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

}
