//! The format 5 spatial artefact: one owner's posting keys on the shared packed [`cow_tree`] (Pass K §2, K-14).
//!
//! A build reads one owner's put events and writes one self-contained packed `CowTree` keyed
//! `posting key ‖ iid ‖ system_from ‖ valid_from ‖ valid_to`, one row per covering key of each put's location, the
//! keys `rtdb_lang::spatial::Location::keys` assigns. A null location has no posting: `spatial_match` over it is
//! null, never true. A put whose location the kernel refuses is counted in the receipt instead; a reader then
//! declines, so the exact route reports the refusal.

use std::{collections::BTreeSet, ops::Range, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::FundedBatch;
use rtdb_fold_persisted::{
    cow_tree::{self, Edit, NoSummary, PackedPageStore, PageReader},
    derived::CancelCheck,
};
use rtdb_format::{batch::EventBatch, cow_page::{RootRef, Row}, event::EventRef};
use rtdb_geometry::{GeometryWork, KeyRange};
use rtdb_lang::spatial::{Location, WORK_BYTES, WORK_STEPS};
use rtdb_value::{
    error::{Anomaly, FaultKind, Kind, Result},
    id::{Iid, TableRef},
    time::{EventOp, TemporalBounds},
    value::Value,
};
use sha2::{Digest, Sha256};

/// The single persisted spatial format.
pub const FORMAT_VERSION: u32 = 5;
/// Decoded-page residency kind discriminator for spatial `CowTree` pages.
pub const DECODED_PAGE_KIND: u16 = 19;

const RECEIPT_MAGIC: &[u8; 8] = b"RTDBSPT5";
const TRAILER_MAGIC: &[u8; 8] = b"RTDBSPTX";
const ENTRY_KEY_BYTES: usize = 8 + 16 + 3 * 8;

/// The digest binding a record to its declaration: table, column and opaque spec bytes.
pub fn spec_digest(table: &TableRef, column: &str, spec: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"rtdb/spatial/v5\0");
    for part in [table.schema.as_bytes(), table.table.as_bytes(), column.as_bytes()] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher.update(spec);
    hasher.finalize().into()
}

/// The opaque receipt on a spatial derived record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpatialReceipt {
    pub root: Option<RootRef>,
    pub spec_digest: [u8; 32],
    /// Puts whose location the kernel refuses; a reader declines a partition holding any.
    pub refused: u64,
}

impl SpatialReceipt {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(RECEIPT_MAGIC);
        out.extend_from_slice(&FORMAT_VERSION.to_be_bytes());
        out.extend_from_slice(&self.spec_digest);
        out.extend_from_slice(&self.refused.to_be_bytes());
        match &self.root {
            None => out.push(0),
            Some(root) => {
                out.push(1);
                out.extend_from_slice(&root.encode());
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let rest = bytes.strip_prefix(RECEIPT_MAGIC).ok_or_else(|| corrupt("Invalid spatial receipt magic"))?;
        if rest.len() < 4 + 32 + 8 + 1 {
            return Err(corrupt("Truncated spatial receipt"));
        }
        if u32::from_be_bytes(rest[0..4].try_into().unwrap()) != FORMAT_VERSION {
            return Err(corrupt("Unsupported spatial receipt format"));
        }
        let spec_digest = rest[4..36].try_into().unwrap();
        let refused = u64::from_be_bytes(rest[36..44].try_into().unwrap());
        let root = match rest[44] {
            0 if rest.len() == 45 => None,
            1 => Some(RootRef::decode(&rest[45..])?),
            _ => return Err(corrupt("Malformed spatial receipt root flag")),
        };
        Ok(Self { root, spec_digest, refused })
    }
}

/// One put's posting: the key it covers and the put's version bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Posting {
    pub key: i64,
    pub iid: Iid,
    pub system_from: i64,
    pub valid_from: i64,
    pub valid_to: i64,
}

fn ordered(value: i64) -> [u8; 8] {
    ((value as u64) ^ (1 << 63)).to_be_bytes()
}

fn unordered(bytes: &[u8]) -> i64 {
    (u64::from_be_bytes(bytes.try_into().unwrap()) ^ (1 << 63)) as i64
}

impl Posting {
    /// Conservative temporal filter: whether this version's intervals overlap `bounds`.
    pub fn meets(&self, bounds: TemporalBounds) -> bool {
        self.valid_from < bounds.valid_time.upper().0
            && self.valid_to > bounds.valid_time.lower().0
            && self.system_from < bounds.system_time.upper().0
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(ENTRY_KEY_BYTES);
        out.extend_from_slice(&ordered(self.key));
        out.extend_from_slice(&self.iid.0);
        for value in [self.system_from, self.valid_from, self.valid_to] {
            out.extend_from_slice(&ordered(value));
        }
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != ENTRY_KEY_BYTES {
            return Err(corrupt("Spatial posting key has the wrong length"));
        }
        Ok(Self {
            key: unordered(&bytes[0..8]),
            iid: Iid(bytes[8..24].try_into().unwrap()),
            system_from: unordered(&bytes[24..32]),
            valid_from: unordered(&bytes[32..40]),
            valid_to: unordered(&bytes[40..48]),
        })
    }
}

/// How the spatial kernel reads one stored location.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Keys {
    /// Null: `spatial_match` over it is null, so it never matches.
    Null,
    /// The posting keys of a location the kernel decodes.
    Covering(Vec<i64>),
    /// A location the kernel refuses.
    Refused,
}

/// The posting keys of `column` in a put `event`.
pub fn event_keys(event: &EventRef<'_>, column: &str) -> Result<Keys> {
    let Some((field, array, row)) = event.put_column(column) else { return Ok(Keys::Null) };
    Ok(match rtdb_columnar::read_value(field, array, row)? {
        Value::Null | Value::Undefined => Keys::Null,
        Value::Binary(bytes) => {
            let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
            match Location::decode(&bytes, &mut work).and_then(|location| location.keys(&mut work)) {
                Ok(keys) => Keys::Covering(keys.as_slice().to_vec()),
                Err(_) => Keys::Refused,
            }
        }
        _ => Keys::Refused,
    })
}

/// Builds the format 5 object and its receipt over one owner's event pages.
pub async fn build(
    table: &TableRef,
    column: &str,
    spec: &[u8],
    pages: &[(u32, FundedBatch)],
    memory: &Arc<MemoryBudget>,
    cancellation: &dyn CancelCheck,
) -> Result<(Vec<u8>, SpatialReceipt)> {
    let _work = memory.reserve(WORK_BYTES)?;
    let mut postings = BTreeSet::new();
    let mut refused = 0u64;
    for (_, page) in pages {
        if cancellation.is_cancelled() {
            return Err(cancelled());
        }
        let events = EventBatch::new(page.as_record_batch().clone())?;
        for row in 0..events.len() {
            if row % 256 == 0 && cancellation.is_cancelled() {
                return Err(cancelled());
            }
            let event = events.borrow_event(row)?;
            let header = event.header();
            if header.op != EventOp::Put {
                continue;
            }
            match event_keys(&event, column)? {
                Keys::Null => {}
                Keys::Covering(keys) => postings.extend(keys.into_iter().map(|key| Posting {
                    key,
                    iid: header.iid,
                    system_from: header.system_from.0,
                    valid_from: header.valid_time.lower().0,
                    valid_to: header.valid_time.upper().0,
                })),
                Keys::Refused => refused += 1,
            }
        }
    }
    let _held = memory.reserve(postings.len().saturating_mul(ENTRY_KEY_BYTES))?;
    let edits = postings.iter().map(|posting| Edit::Put(Row { key: posting.encode(), value: Vec::new() })).collect();
    let packed = PackedPageStore::default();
    let root = cow_tree::apply(&packed, None, edits, &NoSummary, memory).await?;
    let mut bytes = packed.into_bytes();
    bytes.extend_from_slice(TRAILER_MAGIC);
    bytes.extend_from_slice(&FORMAT_VERSION.to_be_bytes());
    Ok((bytes, SpatialReceipt { root, spec_digest: spec_digest(table, column, spec), refused }))
}

/// The object key range holding every posting whose key lies in the inclusive `range`.
pub fn scan_range(range: KeyRange) -> Range<Vec<u8>> {
    let start = ordered(range.start).to_vec();
    let end = match range.end.checked_add(1) {
        Some(next) => ordered(next).to_vec(),
        None => vec![u8::MAX; ENTRY_KEY_BYTES + 1],
    };
    start..end
}

/// Whether any of `keys` lies in one of the inclusive `ranges`.
pub fn covered(keys: &[i64], ranges: &[KeyRange]) -> bool {
    keys.iter().any(|key| ranges.iter().any(|range| range.start <= *key && *key <= range.end))
}

/// The postings of one owner's object whose keys lie in `range`, refusing as corrupt any malformed row.
pub async fn scan(pages: &dyn PageReader, root: &RootRef, range: KeyRange, memory: &Arc<MemoryBudget>) -> Result<Vec<Posting>> {
    let rows = cow_tree::scan(pages, root, scan_range(range), memory).await?;
    rows.iter().map(|row| {
        let posting = Posting::decode(&row.key)?;
        if !row.value.is_empty() || posting.key < range.start || posting.key > range.end {
            return Err(corrupt("Spatial posting row is malformed"));
        }
        Ok(posting)
    }).collect()
}

fn cancelled() -> Anomaly {
    Anomaly::interrupted("rtdb.spatial/cancelled", "Spatial build cancelled")
}

pub fn corrupt(message: &str) -> Anomaly {
    Anomaly::fault("rtdb.spatial/corrupt-file", message).with_kind(Kind::Fault(FaultKind::CorruptObject))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::executor::block_on;
    use rtdb_format::{batch::owned_event_batch, event::{StoredEvent, StoredOperation}};
    use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind as GeometryKind};
    use rtdb_lang::spatial::Predicate;
    use rtdb_value::{ordered::StructFields, spatial_geometry::SpatialValue, time::Interval, timestamp::Timestamp};

    fn point(x: f64, y: f64) -> Vec<u8> {
        let wkb = Geometry::new(GeometryKind::Point, Coords::Point([x, y]), GeometrySpace::wgs84_xy()).wkb();
        SpatialValue::Geometry(&wkb).encode().unwrap()
    }

    fn put(iid: u8, geom: Value) -> StoredEvent {
        let mut fields = StructFields::new();
        fields.insert("_id".to_owned(), Value::I64(i64::from(iid)));
        fields.insert("geom".to_owned(), geom);
        StoredEvent {
            position: None,
            origin: None,
            entity_key: None,
            iid: Iid([iid; 16]),
            system_from: Timestamp(10),
            commit_position: 0,
            valid_time: Interval::new(Timestamp(0), Timestamp::MAX).unwrap(),
            operation: StoredOperation::Put(fields),
            recency: None,
        }
    }

    #[test]
    fn receipts_round_trip_and_refuse_other_formats() {
        let receipt = SpatialReceipt { root: None, spec_digest: [3; 32], refused: 1 };
        assert_eq!(SpatialReceipt::decode(&receipt.encode()).unwrap(), receipt);
        let mut legacy = receipt.encode();
        legacy[8..12].copy_from_slice(&4u32.to_be_bytes());
        assert!(SpatialReceipt::decode(&legacy).is_err());
    }

    #[test]
    fn a_built_owner_answers_the_postings_a_region_cover_reaches_and_counts_refused_locations() {
        let memory = MemoryBudget::new(64 << 20);
        let table = TableRef::new("public", "places");
        let events = vec![
            put(1, Value::Binary(point(1.0, 2.0))),
            put(2, Value::Binary(point(100.0, 50.0))),
            put(3, Value::Null),
            put(4, Value::Binary(vec![9, 9, 9])),
        ];
        let batch = owned_event_batch(&events, None, false, &memory).unwrap();
        let (bytes, receipt) = block_on(build(
            &table, "geom", &[1], &[(0, batch)], &memory, &rtdb_fold_persisted::derived::CancelFlag::new(),
        ))
        .unwrap();
        assert_eq!(receipt.refused, 1);
        assert_eq!(receipt.spec_digest, spec_digest(&table, "geom", &[1]));

        let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
        let predicate = Predicate::parse("intersects", None, false).unwrap();
        let region = Location::decode(&point(1.0, 2.0), &mut work).unwrap();
        let prepared = predicate.prepare_geometry(region.geometry, &mut work, |_, _| Ok(())).ok().unwrap();
        let ranges = predicate.cover(&prepared, &mut work).unwrap().unwrap();

        let pages = PackedPageStore::from_bytes(bytes);
        let root = receipt.root.as_ref().unwrap();
        let mut found = BTreeSet::new();
        for range in &ranges {
            found.extend(block_on(scan(&pages, root, *range, &memory)).unwrap().into_iter().map(|posting| posting.iid));
        }
        assert_eq!(found, BTreeSet::from([Iid([1; 16])]));
    }

    #[test]
    fn scan_ranges_order_negative_and_maximal_keys() {
        let low = scan_range(KeyRange { start: -5, end: -1 });
        let high = scan_range(KeyRange { start: 0, end: i64::MAX });
        assert!(low.end <= high.start);
        assert!(high.end > ordered(i64::MAX).to_vec());
        assert!(covered(&[7], &[KeyRange { start: 7, end: 7 }]));
        assert!(!covered(&[8], &[KeyRange { start: 0, end: 7 }]));
    }
}
