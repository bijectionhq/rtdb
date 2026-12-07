use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, Int64Array, NullArray, RecordBatch, UInt64Array,
    builder::FixedSizeBinaryBuilder,
};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, Field, Schema};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedAllocation, FundedBatch};
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::{
    format_error, ipc,
    key::arrow,
    maintenance::cancelled,
    pack::{PackPages, PackSpan},
    projection::RevisionRoots,
    references,
    tree::{Item, Key, Link, Pointer, ReachablePages, Root, Tree},
};

/// The revision directory one pack of a chain reached, and the source rows its replay covered.
pub(super) struct Checkpoint {
    pub through: i64,
    pub scope: u64,
    pub source_rows: i64,
    erase_mask: [u8; 32],
    revisions: Option<Arc<Pointer>>,
    manifest_bytes: u64,
}

impl Checkpoint {
    fn validate(&self, span: PackSpan) -> Result<()> {
        if self.through != span.through
            || self.scope != span.scope
            || self.source_rows != span.source_rows
            || self.erase_mask != span.erase_mask
            || self.through < 0
            || self.scope > self.through as u64 + 1
            || self.source_rows < 0
            || self.revisions.as_ref().is_some_and(|root| !root.exists_by(self.through))
        {
            return Err(format_error("Invalid ordered index checkpoint"));
        }
        Ok(())
    }

    pub fn roots(&self) -> RevisionRoots {
        RevisionRoots {
            archived: self.revisions.clone().map(Link::Stored),
            changes: BTreeMap::new(),
            allocation: None,
        }
    }

    async fn reachable(
        &self,
        tree: &Tree,
        cancellation: &CancellationToken,
    ) -> Result<ReachablePages> {
        let mut pages = ReachablePages::default();
        if let Some(pointer) = &self.revisions {
            tree.mark(Arc::clone(pointer), &mut pages, cancellation)
                .await?;
        }
        Ok(pages)
    }

    pub async fn file_bytes(&self, tree: &Tree, cancellation: &CancellationToken) -> Result<u64> {
        self.reachable(tree, cancellation)
            .await?
            .bytes
            .checked_add(self.manifest_bytes)
            .ok_or_else(|| format_error("Ordered index file bytes overflow"))
    }
}

/// The checkpoint the newest pack of `pages`' chain, covering `span`, records, or `None` over no pack.
pub(super) async fn latest(
    pages: &PackPages,
    span: Option<PackSpan>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<Checkpoint>> {
    let Some(span) = span else { return Ok(None) };
    let Some(bytes) = pages.manifest(memory).await? else { return Ok(None) };
    let size = bytes.len();
    let mut opening = Arc::into_inner(memory.reserve(size.saturating_mul(8).saturating_add(4096))?)
        .expect("a fresh manifest reservation has one owner");
    let retained = opening.split_off(size)?;
    if !bytes.starts_with(&ipc::CONTINUATION) {
        return Err(format_error("An ordered index checkpoint requires Arrow IPC"));
    }
    // A pointer can keep an Arrow fence slice after the manifest is decoded.
    let (backing, backing_owner) = rtdb_columnar::ipc::fund_ipc_body(&Buffer::from(bytes), retained, None);
    let batch = ipc::decode_buffer_funded(&backing, backing_owner.as_ref(), 1, opening.budget())?;
    let mut checkpoint = decode_manifest(batch, backing_owner.as_ref(), &mut opening)?;
    checkpoint.validate(span)?;
    checkpoint.manifest_bytes = size as u64;
    Ok(Some(checkpoint))
}

pub(super) async fn store_roots(
    tree: &Tree,
    block: i64,
    roots: &RevisionRoots,
    cancellation: &CancellationToken,
) -> Result<Root> {
    let _edits = tree.memory.reserve(roots.changes.len().saturating_mul(size_of::<(Key, Option<Item>)>()))?;
    let mut edits = Vec::with_capacity(roots.changes.len());
    let mut written = BTreeMap::new();
    for (&time, root) in &roots.changes {
        if cancellation.is_cancelled() {
            return Err(cancelled());
        }
        let pointer = match root {
            Some(root) => Some(
                tree.persist(root, block, &mut written, cancellation)
                    .await?,
            ),
            None => None,
        };
        edits.push((Key::Revision(time), Some(Item::Revision(pointer))));
    }
    let revisions = tree.edit(roots.archived.clone(), edits).await?;
    let revisions = match revisions {
        Some(root) => {
            // This directory has a different lifetime from pages held in roots.changes.
            let mut directory = BTreeMap::new();
            Some(
                tree.persist(&root, block, &mut directory, cancellation)
                    .await?,
            )
        }
        None => None,
    };
    Ok(revisions.map(Link::Stored))
}

/// The checkpoint at `through` over `archive`, and its encoded manifest, which the pack publishing it carries.
pub(super) fn encode(
    tree: &Tree,
    span: PackSpan,
    archive: Root,
    cancellation: &CancellationToken,
) -> Result<Vec<u8>> {
    let revisions = match archive {
        Some(Link::Stored(pointer)) if pointer.exists_by(span.through) => Some(pointer),
        Some(Link::Stored(_)) => {
            return Err(format_error(
                "Ordered index checkpoint refers to a later block",
            ));
        }
        Some(Link::New(_)) => {
            return Err(format_error(
                "An ordered index checkpoint references unpublished pages",
            ));
        }
        None => None,
    };
    let checkpoint = Checkpoint {
        through: span.through,
        scope: tree.scope,
        source_rows: span.source_rows,
        erase_mask: span.erase_mask,
        revisions,
        manifest_bytes: 0,
    };
    let _scratch = tree.memory.reserve(32 << 10)?;
    let encoded = ipc::encode(&encode_manifest(&checkpoint, &tree.memory)?)?;
    if cancellation.is_cancelled() {
        return Err(cancelled());
    }
    checkpoint.validate(span)?;
    Ok(encoded)
}

fn manifest_fields(revisions: DataType) -> [Field; 6] {
    [
        Field::new("through", DataType::Int64, false),
        Field::new("scope", DataType::UInt64, false),
        Field::new("source_rows", DataType::Int64, false),
        Field::new("checksum", DataType::FixedSizeBinary(32), false),
        Field::new("erase_mask", DataType::FixedSizeBinary(32), false),
        Field::new("revisions", revisions, true),
    ]
}

fn manifest_checksum(checkpoint: &Checkpoint) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    digest.update(b"rtdb-ordered-index-checkpoint");
    digest.update(checkpoint.through.to_le_bytes());
    digest.update(checkpoint.scope.to_le_bytes());
    digest.update(checkpoint.source_rows.to_le_bytes());
    digest.update(checkpoint.erase_mask);
    if let Some(root) = &checkpoint.revisions {
        let (Key::Revision(first), Key::Revision(last)) = (&root.first, &root.last) else {
            return Err(format_error(
                "The checkpoint root must be a revision directory",
            ));
        };
        digest.update([1]);
        digest.update(root.digest.as_bytes());
        digest.update(root.generation.to_le_bytes());
        digest.update((root.size as u64).to_le_bytes());
        digest.update(root.entries.to_le_bytes());
        digest.update(root.measure.count.to_le_bytes());
        digest.update(references::measure_domain_bytes(root.measure.domain));
        digest.update(root.measure.sum);
        for revision in [first, last] {
            digest.update(revision.time.0.to_le_bytes());
            digest.update(revision.transaction.to_le_bytes());
        }
    } else {
        digest.update([0]);
    }
    Ok(digest.finalize().into())
}

fn encode_manifest(checkpoint: &Checkpoint, budget: &Arc<MemoryBudget>) -> Result<RecordBatch> {
    let mut checksum = FixedSizeBinaryBuilder::with_capacity(1, 32);
    checksum
        .append_value(manifest_checksum(checkpoint)?)
        .map_err(format_error)?;
    let mut erase_mask = FixedSizeBinaryBuilder::with_capacity(1, 32);
    erase_mask.append_value(checkpoint.erase_mask).map_err(format_error)?;
    let revisions = match checkpoint.revisions.as_deref() {
        Some(pointer) => ipc::list(references::encode(&[(None, Some(pointer))], budget)?.as_record_batch().clone())?,
        None => Arc::new(NullArray::new(1)) as ArrayRef,
    };
    let schema = Schema::new(manifest_fields(revisions.data_type().clone()).to_vec());
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from(vec![checkpoint.through])),
            Arc::new(UInt64Array::from(vec![checkpoint.scope])),
            Arc::new(Int64Array::from(vec![checkpoint.source_rows])),
            Arc::new(checksum.finish()),
            Arc::new(erase_mask.finish()),
            revisions,
        ],
    )
    .map_err(format_error)
}

fn decode_manifest(
    batch: FundedBatch,
    backing_owner: Option<&Arc<FundedAllocation>>,
    opening: &mut MemoryReservation,
) -> Result<Checkpoint> {
    let invalid = || format_error("Invalid ordered index checkpoint");
    let record = batch.as_record_batch();
    let Some(revisions) = record.columns().get(5) else {
        return Err(invalid());
    };
    let fields = manifest_fields(revisions.data_type().clone());
    if record.num_rows() != 1
        || record.num_columns() != fields.len()
        || record
            .schema_ref()
            .fields()
            .iter()
            .zip(fields)
            .any(|(actual, expected)| actual.as_ref() != &expected)
        || record.columns()[..5]
            .iter()
            .any(|column| column.null_count() != 0)
    {
        return Err(invalid());
    }
    let root = if revisions.data_type() == &DataType::Null {
        None
    } else {
        let mut roots = references::decode_page(
            ipc::unlist_funded(batch.column(5)?)?,
            1,
            backing_owner,
            opening,
        )?;
        let Some((None, Some(root))) = roots.pop() else {
            return Err(invalid());
        };
        Some(root)
    };
    let checkpoint = Checkpoint {
        through: arrow::<Int64Array>(record.column(0).as_ref())?.value(0),
        scope: arrow::<UInt64Array>(record.column(1).as_ref())?.value(0),
        source_rows: arrow::<Int64Array>(record.column(2).as_ref())?.value(0),
        erase_mask: arrow::<FixedSizeBinaryArray>(record.column(4).as_ref())?.value(0).try_into().map_err(format_error)?,
        revisions: root,
        manifest_bytes: 0,
    };
    let checksum = arrow::<FixedSizeBinaryArray>(record.column(3).as_ref())?.value(0);
    if checksum != manifest_checksum(&checkpoint)? {
        return Err(invalid());
    }
    Ok(checkpoint)
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use arrow_array::StringArray;
    use bytes::Bytes;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_store::key::ObjectKey;
    use rtdb_unit_store::ObjectStore;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::{id::Iid, time::Interval, timestamp::Timestamp};

    use crate::{
        key::{Atom, Bucket},
        postings::KeyRow,
        tree::{Address, Cursor, IndexRevision, Span, Spans},
    };

    use super::*;

    #[tokio::test]
    async fn a_checkpoint_published_in_a_pack_reopens_its_revisions_and_page_reads() -> Result<()> {
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let memory = MemoryBudget::new(32 << 20);
        let token = CancellationToken::new();
        let address = Address::new(Iid([1; 16]), Bytes::new());
        let tuple = KeyRow::Fence(Arc::from([Atom::Text("key".into())]));
        let posting = Key::Posting {
            bucket: Bucket { level: 64, start: 0 },
            tuple: tuple.clone(),
            address: address.clone(),
        };
        let span = Span { valid: Interval::ALL, tuple };
        let staging = PackPages::empty();
        let tree = Tree::new(&storage, &staging, &memory, 0, crate::effects::test::RUNTIME).await?;
        let root = tree.edit(
            None,
            vec![
                (posting.clone(), Some(Item::Posting)),
                (Key::Row(address.clone()), Some(Item::Row(Spans::new(
                    vec![span.clone()], memory.reserve(Spans::allocation_bytes(1))?,
                )))),
            ],
        ).await?;
        let revisions = RevisionRoots {
            archived: None,
            changes: (0..129)
                .map(|transaction| (IndexRevision { time: Timestamp(10), transaction }, root.clone()))
                .collect(),
            allocation: None,
        };
        let root = store_roots(&tree, 7, &revisions, &token).await?;
        let span_record = PackSpan { scope: 0, after: -1, through: 7, source_rows: 129, erase_mask: [5; 32] };
        let error = encode(&tree, PackSpan { through: 6, ..span_record }, root.clone(), &token).err().unwrap();
        assert_eq!(error.message.as_deref(), Some("Ordered index checkpoint refers to a later block"));
        let manifest = encode(&tree, span_record, root, &token)?;
        assert!(manifest.starts_with(&ipc::CONTINUATION));

        let mut output = Vec::new();
        let length = staging.write_pack(&mut output, &manifest)?;
        assert_eq!(length, output.len() as u64);
        let store = Arc::clone(storage.object_store());
        let key = ObjectKey::new("test/ordered-checkpoint")?;
        store.put(&key, Bytes::from(output)).await?;
        let pages = PackPages::of_packs(&store, vec![(span_record, key, length)]);
        assert!(latest(&pages, Some(PackSpan { source_rows: 128, ..span_record }), &memory).await.is_err(),
            "a pack record that disagrees with its manifest is refused");
        assert!(latest(&pages, Some(PackSpan { erase_mask: [0; 32], ..span_record }), &memory).await.is_err());
        let reopened = latest(&pages, Some(span_record), &memory).await?.unwrap();
        assert_eq!((reopened.through, reopened.source_rows), (7, 129));
        let reader = Tree::new(&storage, &pages, &memory, reopened.scope, crate::effects::test::RUNTIME).await?;
        assert!(reopened.file_bytes(&reader, &token).await? > reopened.manifest_bytes);
        let wanted = IndexRevision { time: Timestamp(10), transaction: 64 };
        let (revision, root) = reopened.roots().at(&reader, wanted).await?.unwrap();
        assert_eq!(revision, wanted);
        let mut cursor = Cursor::new(root, false);
        let hit = cursor.next(&reader, |_| std::cmp::Ordering::Equal).await?.unwrap();
        let (column, row, _) = hit.plain_column(0, 1).unwrap();
        assert_eq!(arrow::<StringArray>(column.as_ref())?.value(row), "key");
        assert_eq!(hit.into_entry().key, posting);
        let correction = cursor.next(&reader, |_| std::cmp::Ordering::Equal).await?.unwrap().into_entry();
        assert_eq!(correction.key, Key::Row(address.clone()));
        let Item::Row(spans) = correction.item else { panic!("Expected correction spans"); };
        assert_eq!(spans.as_ref(), std::slice::from_ref(&span));
        Ok(())
    }
}
