//! Batch times and receipts as system tables: `rtdb$batches` maps a log position to its batch's system time,
//! `rtdb$receipts` holds one row per retry receipt. Neither is held whole in memory.

use std::collections::BTreeMap;

use rtdb_value::{id::{EntityId, Iid, Place, TableRef}, logical::{ListKind, LogicalType, ScalarType, TimeUnit}, ordered::StructFields, timestamp::Timestamp};
use sha2::{Digest, Sha256};

pub const SCHEMA: &str = "rtdb";
pub const BATCH_POS: &str = "pos";
pub const BATCH_T: &str = "t";
pub const BATCH_LABELS: &str = "labels";

pub const RECEIPT_NAMESPACE: &str = "namespace";
pub const RECEIPT_KEY: &str = "key";
pub const RECEIPT_BODY: &str = "receipt";
/// A receipt's erasure attachment: what it depends on ([`crate::erasure::dependency`]), under the same column name an application row's units take,
/// so the lineage's family mask redacts it like any attached row (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers).
pub const RECEIPT_UNITS: &str = rtdb_value::unit_digest::UNITS;

/// Stream-local ([`super::table_class::TableClass::StreamLocal`]): the stream that writes a batch holds its row, keyed by
/// the batch's version, and placement never routes it.
pub fn batches_table() -> TableRef { TableRef::new(SCHEMA, "batches") }

pub fn receipts_table() -> TableRef { TableRef::new(SCHEMA, "receipts") }

pub fn is_receipts_table(table: &TableRef) -> bool {
    table.schema == SCHEMA && table.table == "receipts"
}

/// `{pos, t, labels}`: the log position, the batch's system time, and the write labels of its rows.
pub fn batches_columns() -> StructFields<LogicalType> {
    StructFields::from([
        (BATCH_POS.to_owned(), LogicalType::Scalar(ScalarType::U64)),
        (BATCH_T.to_owned(), LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".to_owned()) })),
        (BATCH_LABELS.to_owned(), LogicalType::List { kind: ListKind::Set, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) }),
    ])
}

/// `{namespace, key, receipt, _units}`: the retry key's scope and bytes, the encoded `StoredReceipt`, and the erasure
/// entries the receipt depends on.
pub fn receipts_columns() -> StructFields<LogicalType> {
    StructFields::from([
        (RECEIPT_NAMESPACE.to_owned(), LogicalType::Maybe(Box::new(LogicalType::Scalar(ScalarType::FixedSizeBinary(32))))),
        (RECEIPT_KEY.to_owned(), LogicalType::Scalar(ScalarType::Binary)),
        (RECEIPT_BODY.to_owned(), LogicalType::Scalar(ScalarType::Binary)),
        (RECEIPT_UNITS.to_owned(), LogicalType::List { kind: ListKind::Set, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) }),
    ])
}

/// The IID of `pos`'s row in `rtdb$batches`; IID order is position order, so a predecessor read in IID
/// order finds the last batch at or below a position.
pub fn batch_iid(pos: u64) -> Iid {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&pos.to_be_bytes());
    Iid(bytes)
}

/// The position a `rtdb$batches` IID encodes, or `None` for an IID `batch_iid` never returns.
pub fn batch_pos(iid: Iid) -> Option<u64> {
    let (pos, rest) = iid.0.split_first_chunk::<8>()?;
    rest.iter().all(|&byte| byte == 0).then(|| u64::from_be_bytes(*pos))
}

/// The `_id` of a receipt's row in `rtdb$receipts`, whose IID is derived from it like any entity's.
pub fn receipt_id(namespace: Option<[u8; 32]>, key: &[u8]) -> EntityId {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.receipts.iid.v1");
    match namespace {
        None => hash.update([0]),
        Some(namespace) => {
            hash.update([1]);
            hash.update(namespace);
        }
    }
    hash.update((key.len() as u64).to_be_bytes());
    hash.update(key);
    EntityId::Binary(hash.finalize()[..16].to_vec())
}

/// Home keeps its original retry identity. A placed identity appends its recorded
/// anchor to that same digest so every possible anchor is covered by one key seek.
pub fn anchored_receipt_id(anchor: Place, namespace: Option<[u8; 32]>, key: &[u8]) -> EntityId {
    let home = receipt_id(namespace, key);
    match (anchor, home) {
        (Place::At(place), EntityId::Binary(mut digest)) => {
            digest.extend_from_slice(&place);
            EntityId::Binary(digest)
        }
        (_, home) => home,
    }
}

/// The retry key's non-empty prefix range over the ordered receipt identities.
pub fn receipt_key_range(namespace: Option<[u8; 32]>, key: &[u8]) -> rtdb_value::index_key::KeyRange {
    let EntityId::Binary(digest) = receipt_id(namespace, key) else { unreachable!() };
    rtdb_value::index_key::prefix_range(digest)
}

/// The anchor recorded in the receipt identity for exactly this namespace and retry key.
pub fn receipt_anchor(id: &EntityId, namespace: Option<[u8; 32]>, key: &[u8]) -> Option<Place> {
    let (EntityId::Binary(bytes), EntityId::Binary(digest)) = (id, receipt_id(namespace, key)) else { return None; };
    match bytes.strip_prefix(digest.as_slice())? {
        [] => Some(Place::Home),
        place => <[u8; 4]>::try_from(place).ok().map(Place::At),
    }
}

/// Where the system time of a cut comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeLookup {
    /// A batch in the live index answers it.
    Live { position: u64, time: Timestamp },
    /// The answer is the `t` of the row with the greatest IID at or below `iid_hi` in `rtdb$batches`.
    Predecessor { iid_hi: Iid },
}

/// The system time of the last batch at or below `pos` (TM-1).
/// `live` holds the times of the batches above `flushed`, as `LiveIndex::batch_times` does.
pub fn lookup(live: &BTreeMap<u64, Timestamp>, flushed: u64, pos: u64) -> TimeLookup {
    if pos > flushed
        && let Some((&position, &time)) = live.range(flushed + 1..=pos).next_back()
    {
        return TimeLookup::Live { position, time };
    }
    TimeLookup::Predecessor { iid_hi: batch_iid(pos.min(flushed)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_iids_order_as_their_positions_and_decode_back() {
        let positions = [0, 1, 255, 256, u64::from(u32::MAX), u64::MAX - 1, u64::MAX];
        assert!(positions.windows(2).all(|pair| batch_iid(pair[0]) < batch_iid(pair[1])));
        assert!(positions.iter().all(|&pos| batch_pos(batch_iid(pos)) == Some(pos)));
        assert_eq!(batch_pos(Iid([1; 16])), None);
    }

    #[test]
    fn receipt_ids_separate_namespaces_and_keys() {
        let key = b"attempt";
        let ids = [receipt_id(None, key), receipt_id(Some([0; 32]), key), receipt_id(Some([1; 32]), key), receipt_id(None, b"attempt2")];
        assert!(ids.iter().enumerate().all(|(i, a)| ids[i + 1..].iter().all(|b| a != b)));
        assert_eq!(receipt_id(None, key), ids[0]);
    }

    #[test]
    fn a_cut_reads_its_time_from_the_live_index_above_the_flush_and_from_the_table_below() {
        let live = BTreeMap::from([(12, Timestamp(120)), (15, Timestamp(150))]);
        assert_eq!(lookup(&live, 10, 15), TimeLookup::Live { position: 15, time: Timestamp(150) });
        assert_eq!(lookup(&live, 10, 14), TimeLookup::Live { position: 12, time: Timestamp(120) });
        assert_eq!(lookup(&live, 10, 99), TimeLookup::Live { position: 15, time: Timestamp(150) });
        assert_eq!(lookup(&live, 10, 11), TimeLookup::Predecessor { iid_hi: batch_iid(10) });
        assert_eq!(lookup(&live, 10, 7), TimeLookup::Predecessor { iid_hi: batch_iid(7) });
        assert_eq!(lookup(&BTreeMap::new(), u64::MAX, u64::MAX), TimeLookup::Predecessor { iid_hi: batch_iid(u64::MAX) });
    }
}
