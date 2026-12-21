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
use uuid::Uuid;

use rtdb_value::object::PhysicalObjectName;

mod reference;
pub use reference::{MAX_PAGE_BYTES, ROOT_REF_FIXED_BYTES};
use reference::{ALLOCATION_BYTES, Invalid, Reference};

pub const MAX_LEAF_ROWS: usize = 2048;
pub const MAX_FANOUT: usize = 64;
pub const COW_TREE_ERROR: &str = "rtdb.format/cow-tree";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageDigest(pub [u8; 32]);

/// Integrity metadata for a page before its storage address is allocated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageDescriptor {
    pub digest: PageDigest,
    pub length: u64,
    pub height: u8,
}

impl PageDescriptor {
    pub fn validate(&self) -> Result<()> {
        validate_reference(self.height, self.length)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootRef {
    pub address: PhysicalObjectName,
    pub digest: PageDigest,
    pub length: u64,
    pub height: u8,
    pub summary: Vec<u8>,
}

impl RootRef {
    pub fn descriptor(&self) -> PageDescriptor {
        PageDescriptor {
            digest: self.digest,
            length: self.length,
            height: self.height,
        }
    }

    pub fn object_key(&self) -> String {
        self.address.to_string()
    }

    pub fn encode(&self) -> Vec<u8> {
        Reference {
            database: *self.address.database_id.as_bytes(),
            sequence: self.address.sequence,
            digest: self.digest.0,
            length: self.length,
            height: self.height,
            summary: &self.summary,
        }
        .encode()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let root = reference::decode(bytes).map_err(invalid_reference)?;
        Ok(Self {
            address: PhysicalObjectName {
                database_id: Uuid::from_bytes(root.database),
                sequence: root.sequence,
            },
            digest: PageDigest(root.digest),
            length: root.length,
            height: root.height,
            summary: root.summary.to_vec(),
        })
    }

    pub fn validate(&self) -> Result<()> {
        validate_reference(self.height, self.length)
    }
}

fn encode_allocation(name: PhysicalObjectName) -> [u8; ALLOCATION_BYTES] {
    reference::allocation(name.database_id.as_bytes(), name.sequence)
}

fn decode_allocation(bytes: &[u8]) -> Result<PhysicalObjectName> {
    let (database, sequence) = reference::open_allocation(bytes).map_err(invalid_reference)?;
    Ok(PhysicalObjectName {
        database_id: Uuid::from_bytes(database),
        sequence,
    })
}

fn invalid_reference(error: Invalid) -> Anomaly {
    invalid(match error {
        Invalid::Magic => "Invalid root encoding",
        Invalid::TruncatedAddress => "Truncated page allocation address",
        Invalid::AddressWidth => "Invalid page allocation address width",
        Invalid::Database => "Invalid page allocation database id",
        Invalid::TruncatedDescriptor => "Truncated page reference",
        Invalid::Limits => "Page reference exceeds the tree limits",
    })
}

fn validate_reference(height: u8, length: u64) -> Result<()> {
    if !reference::in_bounds(height, length) {
        return Err(invalid_reference(Invalid::Limits));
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

fn schema(height: u8) -> &'static SchemaRef {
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
            Field::new("allocation", DataType::Binary, false),
        ]))
    });
    if height == 0 { &LEAF } else { &BRANCH }
}

fn binary<'a>(values: impl Iterator<Item = &'a [u8]>) -> BinaryArray {
    let mut builder = BinaryBuilder::new();
    for value in values {
        builder.append_value(value);
    }
    builder.finish()
}

pub fn encode(page: &Page, height: u8) -> Result<Bytes> {
    let columns: Vec<Arc<dyn Array>> = match page {
        Page::Leaf(rows) => vec![
            Arc::new(binary(rows.iter().map(|row| row.key.as_slice()))),
            Arc::new(binary(rows.iter().map(|row| row.value.as_slice()))),
        ],
        Page::Branch(children) => {
            let mut digests = FixedSizeBinaryBuilder::with_capacity(children.len(), 32);
            let mut allocations = BinaryBuilder::new();
            for child in children {
                digests.append_value(child.root.digest.0).map_err(invalid)?;
                allocations.append_value(encode_allocation(child.root.address));
            }
            vec![
                Arc::new(binary(children.iter().map(|child| child.first.as_slice()))),
                Arc::new(binary(children.iter().map(|child| child.last.as_slice()))),
                Arc::new(digests.finish()),
                Arc::new(UInt64Array::from_iter_values(
                    children.iter().map(|child| child.root.length),
                )),
                Arc::new(binary(
                    children.iter().map(|child| child.root.summary.as_slice()),
                )),
                Arc::new(allocations.finish()),
            ]
        }
    };
    let schema = Arc::clone(schema(height));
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
            if end - start >= 8 {
                for candidate in [start + (mid - start) / 2, mid + (end - mid) / 2] {
                    if let Some(byte) = self.keys.value(candidate).first() {
                        crate::probe::prefetch_read_l1(byte);
                    }
                }
            }
            let stored = self.keys.value(mid);
            let less = match (stored.first_chunk::<16>(), key.first_chunk::<16>()) {
                (Some(a), Some(b)) => crate::probe::compare16(a, b).then_with(|| stored[16..].cmp(&key[16..])).is_lt(),
                _ => stored < key,
            };
            if less {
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
        let end = indices.end;
        indices
            .map(|row| {
                if row + 4 < end {
                    if let Some(byte) = self.keys.value(row + 4).first() {
                        crate::probe::prefetch_read_l1(byte);
                    }
                    if let Some(byte) = self.values.value(row + 4).first() {
                        crate::probe::prefetch_read_l1(byte);
                    }
                }
                Row { key: self.keys.value(row).to_vec(), value: self.values.value(row).to_vec() }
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
    addresses: Vec<PhysicalObjectName>,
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
                        address: self.addresses[row],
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
    let expected = schema(height).fields();
    let actual = Arc::new(arrow_ipc::convert::fb_to_schema(ipc_schema));
    if actual.fields() != expected
        || blocks.len() != 1
        || footer
            .dictionaries()
            .is_some_and(|dictionaries| !dictionaries.is_empty())
        || !actual.metadata().is_empty()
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
    let allocations = binary(5);
    let addresses = (0..count)
        .map(|row| decode_allocation(allocations.value(row)))
        .collect::<Result<Vec<_>>>()?;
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
    decode_described(bytes, root.descriptor())
}

fn decode_described(bytes: Bytes, page: PageDescriptor) -> Result<DecodedPage> {
    page.validate()?;
    if bytes.len() as u64 != page.length || digest(&bytes) != page.digest {
        return Err(invalid("Page digest or length differs from its reference"));
    }
    decode(bytes, page.height)
}

/// Returns immediate child references from a page that matches the recorded length, digest and height.
pub fn page_children(bytes: Bytes, page: PageDescriptor) -> Result<Vec<RootRef>> {
    match decode_described(bytes, page)? {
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

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::COW_TREE, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocated_reference_agrees_with_branch_address() {
        let id = Uuid::from_u128(0x10203040_5060_4780_b090_a0b0c0d0e0f0);
        for database_id in [Uuid::nil(), id] {
            let root = RootRef {
                address: PhysicalObjectName { database_id, sequence: u64::MAX },
                digest: PageDigest([0xab; 32]),
                length: MAX_PAGE_BYTES,
                height: 64,
                summary: vec![0, 255, 0],
            };
            let encoded = root.encode();
            assert_eq!(encoded.len(), ROOT_REF_FIXED_BYTES + root.summary.len());
            assert_eq!(&encoded[..8], b"RTDBCOW2");
            assert_eq!(&encoded[8..32], &encode_allocation(root.address));
            assert_eq!(decode_allocation(&encoded[8..32]).unwrap(), root.address);
            assert_eq!(RootRef::decode(&encoded).unwrap(), root);
        }
    }

    #[test]
    fn root_ref_refuses_legacy_digest_magic() {
        let mut bytes = b"RTDBCOW1".to_vec();
        bytes.extend_from_slice(&[1; 32]);
        bytes.extend_from_slice(&64u64.to_be_bytes());
        bytes.push(0);
        assert!(RootRef::decode(&bytes).is_err());
    }

    #[test]
    fn allocated_reference_rejects_a_malformed_database_id() {
        let mut bytes = reference::MAGIC.to_vec();
        bytes.extend_from_slice(&[1; ALLOCATION_BYTES]);
        bytes.extend_from_slice(&[1; 32]);
        bytes.extend_from_slice(&64u64.to_be_bytes());
        bytes.push(0);
        assert!(RootRef::decode(&bytes).is_err());
    }

    fn key(i: usize) -> Vec<u8> {
        (i as u32).to_be_bytes().to_vec()
    }

    #[test]
    fn prefetched_leaf_ranges_match_scalar_across_shared_prefixes() {
        let keys: Vec<_> = (0..96u8).map(|i| {
            let mut key = vec![i / 32; 16];
            key.push(i * 2);
            key
        }).collect();
        let rows: Vec<_> = keys.iter().map(|key| Row { key: key.clone(), value: key.clone() }).collect();
        let bytes = encode(&Page::Leaf(rows.clone()), 0).unwrap();
        for start in [vec![], vec![0; 16], keys[7].clone(), keys[31].clone(), vec![1; 17], vec![2; 16]] {
            let range = start..keys[88].clone();
            let DecodedPage::Leaf(leaf) = decode(bytes.clone(), 0).unwrap() else { panic!("expected leaf") };
            let expected: Vec<_> = rows.iter().filter(|row| range.contains(&row.key)).cloned().collect();
            assert_eq!(leaf.into_rows(Some(&range)), expected);
        }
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
        let bytes = encode(&page, 0).unwrap();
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
        let mut bytes = encode(&page, 0).unwrap().to_vec();
        let tail = bytes.len() - 10;
        let footer_length = read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
        let footer = arrow_ipc::root_as_footer(&bytes[tail - footer_length..tail]).unwrap();
        let start = footer.recordBatches().unwrap().get(0).offset() as usize;
        assert_eq!(&bytes[start..start + 4], &[0xff; 4]);
        bytes[start + 4..start + 8].copy_from_slice(&i32::MAX.to_le_bytes());
        assert!(decode(bytes.into(), 0).is_err());
    }

}
