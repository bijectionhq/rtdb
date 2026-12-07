//! Per-owner Format 16 ordered-index section on the shared packed [`rtdb_fold_persisted::cow_tree`] (Pass K K-06r).
//!
//! Each owner trie builds one self-contained packed `CowTree` storing unresolved `(key_atoms..., iid,
//! system_from, valid_from, valid_to)` entries — no chains, checkpoints, frontiers, valid-time buckets,
//! or cross-trie replay. Pages are read through the node's unified [`BufferPool`] (`Residency`) via
//! [`ResidencyPageReader`], and every page's length and SHA-256 digest are verified before decoding in
//! `rtdb_format::cow_page::decode_referenced`.

use std::{ops::Range, sync::Arc};

use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{EntityIdRef, FundedBatch};
use rtdb_fold_persisted::cow_tree::{self, Edit, NoSummary, PackedPageStore, ResidencyPageReader};
use rtdb_format::{
    batch::EventBatch,
    cow_page::{RootRef, Row},
    event::EventRef,
};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{Anomaly, AnomalyKind, Result},
    id::{Iid, TableRef},
    time::{EventOp, TemporalBounds},
};
use tokio_util::sync::CancellationToken;

use crate::key::{Atom, AtomRef, KeyCodec, Scalar};

/// The single persisted ordered-index format: per-owner unresolved key-sorted packed `CowTree`.
pub const ORDERED_FORMAT_VERSION: u32 = 16;

/// Decoded-page residency kind discriminator for Format 16 ordered-index `CowTree` pages in [`BufferPool`].
pub const DECODED_PAGE_KIND: u16 = 16;

const TRAILER_MAGIC: &[u8; 8] = b"RTDBORDX";
const RECEIPT_MAGIC: &[u8; 8] = b"RTDBOR16";

/// One unresolved event entry decoded from a Format 16 ordered-index `CowTree` leaf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedSectionEntry {
    pub keys: Vec<Atom>,
    pub iid: Iid,
    pub system_from: i64,
    pub valid_from: i64,
    pub valid_to: i64,
}

impl OrderedSectionEntry {
    /// Conservative temporal filter: true iff the unresolved event's intervals overlap `bounds`.
    pub fn meets_bounds(&self, bounds: TemporalBounds) -> bool {
        self.valid_from < bounds.valid_time.upper().0
            && self.valid_to > bounds.valid_time.lower().0
            && self.system_from < bounds.system_time.upper().0
    }
}

/// Opaque receipt stored on `DerivedRecord` for a Format 16 packed ordered-index `CowTree`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedReceipt {
    pub root: Option<RootRef>,
    pub spec_digest: [u8; 32],
}

impl OrderedReceipt {
    pub fn encode(&self) -> Vec<u8> {
        let root_bytes = self.root.as_ref().map(RootRef::encode);
        let extra = root_bytes.as_ref().map_or(0, Vec::len);
        let mut out = Vec::with_capacity(8 + 4 + 32 + 1 + extra);
        out.extend_from_slice(RECEIPT_MAGIC);
        out.extend_from_slice(&ORDERED_FORMAT_VERSION.to_be_bytes());
        out.extend_from_slice(&self.spec_digest);
        match root_bytes {
            None => out.push(0),
            Some(bytes) => {
                out.push(1);
                out.extend_from_slice(&bytes);
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let rest = bytes
            .strip_prefix(RECEIPT_MAGIC)
            .ok_or_else(|| corrupt("Invalid Format 16 ordered-index receipt magic"))?;
        if rest.len() < 4 + 32 + 1 {
            return Err(corrupt("Truncated Format 16 ordered-index receipt"));
        }
        let format = u32::from_be_bytes(rest[0..4].try_into().unwrap());
        if format != ORDERED_FORMAT_VERSION {
            return Err(corrupt(&format!(
                "Unsupported ordered-index receipt format {format}; expected {ORDERED_FORMAT_VERSION}"
            )));
        }
        let spec_digest: [u8; 32] = rest[4..36].try_into().unwrap();
        let root = match rest[36] {
            0 if rest.len() == 37 => None,
            1 => Some(RootRef::decode(&rest[37..])?),
            _ => return Err(corrupt("Malformed Format 16 ordered-index receipt root flag")),
        };
        Ok(Self { root, spec_digest })
    }
}

/// Extracts the indexed column atoms for one put event (`_id` via entity identity, others via Arrow put struct).
pub fn extract_event_atoms<'a>(event: &EventRef<'a>, columns: &[String]) -> Result<Vec<Atom>> {
    let mut atoms = Vec::with_capacity(columns.len());
    for column in columns {
        if column == "_id" {
            let atom = match event.put_identity()? {
                None => Scalar::Null,
                Some(EntityIdRef::Integer(v)) => Scalar::Integer(i128::from(v)),
                Some(EntityIdRef::String(s)) => Scalar::Text(s.to_owned()),
                Some(EntityIdRef::Uuid(u)) => Scalar::Uuid(u),
                Some(EntityIdRef::Binary(b)) => Scalar::Binary(b.to_vec()),
                Some(_) => Scalar::Unordered,
            };
            atoms.push(atom);
            continue;
        }
        let Some(put) = event.put else {
            atoms.push(Scalar::Null);
            continue;
        };
        let Some((pos, field)) = put
            .array
            .fields()
            .iter()
            .enumerate()
            .find(|(_, field)| field.name() == column)
        else {
            atoms.push(Scalar::Null);
            continue;
        };
        let atom = AtomRef::from_arrow(field, put.array.column(pos).as_ref(), put.offset)?;
        atoms.push(atom.owned());
    }
    Ok(atoms)
}

/// Builds a Format 16 packed single-object `CowTree` and its [`OrderedReceipt`] over one owner's event pages.
pub async fn build_packed_ordered_section(
    table: &TableRef,
    columns: &[String],
    spec: &[u8],
    pages: &[(u32, FundedBatch)],
    memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken,
) -> Result<(Vec<u8>, OrderedReceipt)> {
    let mut keys: Vec<Vec<u8>> = Vec::new();
    for (_page_no, owned) in pages {
        if cancellation.is_cancelled() {
            return Err(Anomaly::interrupted(
                "rtdb.ordered-index/cancelled",
                "Ordered index build cancelled",
            ));
        }
        let events = EventBatch::new(owned.as_record_batch().clone())?;
        for row_idx in 0..events.len() {
            if row_idx % 256 == 0 && cancellation.is_cancelled() {
                return Err(Anomaly::interrupted(
                    "rtdb.ordered-index/cancelled",
                    "Ordered index build cancelled",
                ));
            }
            let event = events.borrow_event(row_idx)?;
            let header = event.header();
            if header.op != EventOp::Put {
                continue;
            }
            let atoms = extract_event_atoms(&event, columns)?;
            let refs: Vec<AtomRef<'_>> = atoms.iter().map(Atom::borrowed).collect();
            let encoded_key = KeyCodec::encode_entry_key(
                &refs,
                header.iid,
                header.system_from.0,
                header.valid_time.lower().0,
                header.valid_time.upper().0,
            );
            keys.push(encoded_key);
        }
    }

    keys.sort();
    keys.dedup();
    let edits: Vec<Edit> = keys
        .into_iter()
        .map(|key| {
            Edit::Put(Row {
                key,
                value: Vec::new(),
            })
        })
        .collect();

    let packed = PackedPageStore::default();
    let root = cow_tree::apply(&packed, None, edits, &NoSummary, memory).await?;
    let mut object_bytes = packed.into_bytes();
    object_bytes.extend_from_slice(TRAILER_MAGIC);
    object_bytes.extend_from_slice(&ORDERED_FORMAT_VERSION.to_be_bytes());
    let receipt = OrderedReceipt {
        root,
        spec_digest: KeyCodec::spec_digest(table, columns, spec),
    };
    Ok((object_bytes, receipt))
}

/// Scans entries in `range` from a Format 16 packed ordered-index `CowTree` through node [`BufferPool`].
///
/// When `reverse` is true, entries are returned in descending key order using the Verus-verified
/// [`crate::seek::slot`] index mapping.
pub async fn scan_ordered_section(
    residency: &Arc<BufferPool>,
    object: ObjectKey,
    root: &RootRef,
    column_count: usize,
    range: Range<Vec<u8>>,
    reverse: bool,
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<OrderedSectionEntry>> {
    let reader = ResidencyPageReader::new(Arc::clone(residency), object, DECODED_PAGE_KIND);
    let rows = cow_tree::scan(&reader, root, range, memory).await?;
    let mut entries = Vec::with_capacity(rows.len());
    let mut consumed = 0;
    while let Some(idx) = crate::seek::slot(rows.len(), consumed, reverse) {
        let (keys, iid, system_from, valid_from, valid_to) =
            KeyCodec::decode_entry_key(&rows[idx].key, column_count)?;
        entries.push(OrderedSectionEntry {
            keys,
            iid,
            system_from,
            valid_from,
            valid_to,
        });
        consumed += 1;
    }
    Ok(entries)
}

/// Returns the first entry index whose encoded key is `>= target` using the Verus-verified [`crate::seek::partition`].
pub fn lower_bound_entry(entries: &[OrderedSectionEntry], lead_target: AtomRef<'_>) -> usize {
    crate::seek::partition(entries.len(), |idx| {
        entries[idx]
            .keys
            .first()
            .is_some_and(|atom| atom.borrowed() < lead_target)
    })
}

fn corrupt(message: &str) -> Anomaly {
    Anomaly::fault("rtdb.ordered-index/corrupt-file", message)
        .with_kind(AnomalyKind::CorruptObject)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::event::PageEvent;
    use rtdb_store::ObjectStore as _;
    use rtdb_value::{
        id::EntityId,
        ordered::OrderedMap,
        time::{EventHeader, Interval},
        timestamp::Timestamp,
        value::Value,
    };

    fn make_batch(rows: &[(u8, i64, &str)]) -> FundedBatch {
        let events: Vec<_> = rows
            .iter()
            .enumerate()
            .map(|(idx, &(iid_byte, priority, customer))| {
                let header = EventHeader {
                    iid: Iid([iid_byte; 16]),
                    system_from: Timestamp(10 + idx as i64),
                    valid_time: Interval::from(Timestamp(0)),
                    op: EventOp::Put,
                    position: None,
                    commit_position: None,
                };
                let mut fields = OrderedMap::new();
                fields.insert("customer".to_owned(), Value::Utf8(customer.to_owned()));
                fields.insert("priority".to_owned(), Value::I64(priority));
                PageEvent::put(header, EntityId::Integer(idx as i64), fields)
            })
            .collect();
        FundedBatch::admit_raw(EventBatch::from_events(&events).unwrap().into_record_batch(), &MemoryBudget::new(16 << 20)).unwrap()
    }

    #[tokio::test]
    async fn format_16_ordered_section_round_trips_forward_and_reverse_through_residency() {
        let memory = MemoryBudget::new(16 << 20);
        let table = TableRef::new("public", "orders");
        let columns = vec!["customer".to_owned(), "priority".to_owned(), "_id".to_owned()];
        let spec = vec![1];
        let batch = make_batch(&[(3, 30, "a"), (1, 10, "a"), (2, 20, "b"), (4, 5, "a")]);

        let (bytes, receipt) = build_packed_ordered_section(
            &table,
            &columns,
            &spec,
            &[(0, batch)],
            &memory,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        let decoded_receipt = OrderedReceipt::decode(&receipt.encode()).unwrap();
        assert_eq!(decoded_receipt, receipt);
        assert_eq!(
            decoded_receipt.spec_digest,
            KeyCodec::spec_digest(&table, &columns, &spec)
        );
        let root = decoded_receipt.root.as_ref().expect("non-empty section");

        let store = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let object = ObjectKey::new(
            "tables/orders/artefacts/l00-rc-b01/ordered-index/d1/00000000000000000000000000000001.16",
        )
        .unwrap();
        store.put(&object, bytes.into()).await.unwrap();
        let residency = Arc::new(BufferPool::new(store, 4 << 20, rtdb_effects::system::monotonic()));

        let start = KeyCodec::prefix_bound(&[Scalar::Text("a")]);
        let end = KeyCodec::prefix_successor(&start);
        let forward = scan_ordered_section(
            &residency,
            object.clone(),
            root,
            columns.len(),
            start.clone()..end.clone(),
            false,
            &memory,
        )
        .await
        .unwrap();
        assert_eq!(
            forward.iter().map(|e| e.iid).collect::<Vec<_>>(),
            vec![Iid([4; 16]), Iid([1; 16]), Iid([3; 16])]
        );

        let reverse = scan_ordered_section(
            &residency,
            object,
            root,
            columns.len(),
            start..end,
            true,
            &memory,
        )
        .await
        .unwrap();
        assert_eq!(
            reverse.iter().map(|e| e.iid).collect::<Vec<_>>(),
            vec![Iid([3; 16]), Iid([1; 16]), Iid([4; 16])]
        );
        assert_eq!(lower_bound_entry(&forward, Scalar::Text("a")), 0);
    }

    #[test]
    fn ordered_receipt_refuses_legacy_formats_and_corrupt_magic() {
        let mut legacy = Vec::new();
        legacy.extend_from_slice(RECEIPT_MAGIC);
        legacy.extend_from_slice(&15u32.to_be_bytes());
        legacy.extend_from_slice(&[0u8; 32]);
        legacy.push(0);
        assert!(OrderedReceipt::decode(&legacy).is_err());
        assert!(OrderedReceipt::decode(b"legacy-pack").is_err());
    }
}
