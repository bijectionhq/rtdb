//! Batch times and receipts as system tables: `rtdb$batches` maps a log position to its batch's system time,
//! `rtdb$receipts` holds one row per retry receipt. Neither is held whole in memory.

use rtdb_storage_encoding::id::{Iid, Place};
use rtdb_storage_encoding::id::RECEIPTS_TABLE;
use {rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::{ListKind, LogicalType, ScalarType, TimeUnit}, ordered::StructFields}, rtdb_value::timestamp::Timestamp};
use sha2::{Digest, Sha256};

pub use super::table_class::SCHEMA;
pub const BATCH_POS: &str = "pos";
pub const BATCH_T: &str = "t";
pub const BATCH_LABELS: &str = "labels";
/// The label of a batch that removed rows whose labels its writer no longer held. No row carries it, and every scope that
/// reads a label counts the batch.
pub const UNKNOWN_LABEL: &[u8] = b"";

pub const RECEIPT_NAMESPACE: &str = "namespace";
pub const RECEIPT_KEY: &str = "key";
pub const RECEIPT_BODY: &str = "receipt";
/// A receipt's erasure attachment: what it depends on ([`crate::erasure::dependency`]), under the same column name an application row's units take,
/// so the lineage's family mask redacts it like any attached row (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers).
pub const RECEIPT_UNITS: &str = rtdb_storage_encoding::key_id::UNITS;
/// The write admission the receipt's decision committed with its application events, when it committed any. The row holds
/// it so every receipt answer, its admission disclosure included, is read from the durable summary alone; an erase that
/// redacts the row's body removes it with the body.
/// The salt and request digest of the decision's signed commitment, for a typed decision. A retry needs them to prove the
/// recorded outcome, and an erase that redacts the row's body removes them, which leaves the commitment hiding.
pub const RECEIPT_DECISION: &str = "decision";

/// Stream-local ([`super::table_class::TableClass::StreamLocal`]): the stream that writes a batch holds its row, keyed by
/// the batch's version, and placement never routes it.
pub fn batches_table() -> TableRef { TableRef::new(SCHEMA, super::table_class::BATCHES) }

pub fn batches_table_ref() -> &'static TableRef {
    static TABLE: std::sync::OnceLock<TableRef> = std::sync::OnceLock::new();
    TABLE.get_or_init(batches_table)
}

pub fn receipts_table() -> TableRef { TableRef::new(RECEIPTS_TABLE.0, RECEIPTS_TABLE.1) }

pub fn receipts_table_ref() -> &'static TableRef {
    static TABLE: std::sync::OnceLock<TableRef> = std::sync::OnceLock::new();
    TABLE.get_or_init(receipts_table)
}

pub fn is_receipts_table(table: &TableRef) -> bool {
    super::table_class::matches_name(table, RECEIPTS_TABLE.0, RECEIPTS_TABLE.1)
}

/// `{pos, t, labels}`: the log position, the batch's system time, and the labels of the rows it wrote, ended or erased, each
/// by its digest under the lineage secret, since no erase rewrites this row.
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
    receipts_columns_ref().clone()
}

/// Static cached reference to [`receipts_columns`], avoiding per-commit schema map reconstruction.
pub fn receipts_columns_ref() -> &'static StructFields<LogicalType> {
    static COLUMNS: std::sync::OnceLock<StructFields<LogicalType>> = std::sync::OnceLock::new();
    COLUMNS.get_or_init(|| {
        StructFields::from([
            (RECEIPT_NAMESPACE.to_owned(), LogicalType::Maybe(Box::new(LogicalType::Scalar(ScalarType::FixedSizeBinary(32))))),
            (RECEIPT_KEY.to_owned(), LogicalType::Scalar(ScalarType::Binary)),
            (RECEIPT_BODY.to_owned(), LogicalType::Scalar(ScalarType::Binary)),
            (RECEIPT_UNITS.to_owned(), LogicalType::List { kind: ListKind::List, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) }),
            (RECEIPT_DECISION.to_owned(), LogicalType::Maybe(Box::new(LogicalType::Scalar(ScalarType::FixedSizeBinary(64))))),
        ])
    })
}

/// The IID of `pos`'s row in `rtdb$batches`; IID order is position order, so a predecessor read in IID
/// order finds the last batch at or below a position.
pub fn batch_iid(pos: u64) -> Iid {
    Iid(batch_key::encode(pos))
}

/// The position a `rtdb$batches` IID encodes, or `None` for an IID `batch_iid` never returns.
pub fn batch_pos(iid: Iid) -> Option<u64> {
    batch_key::decode(&iid.0)
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod address;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_key;

fn receipt_digest(namespace: Option<[u8; 32]>, key: &[u8]) -> [u8; 16] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.receipts.iid.v1");
    let (tag, bytes) = address::namespace_frame(&namespace);
    hash.update([tag]);
    hash.update(bytes);
    hash.update((key.len() as u64).to_be_bytes());
    hash.update(key);
    let mut digest = [0; 16];
    let hash: [u8; 32] = hash.finalize().into();
    digest.copy_from_slice(&hash[..16]);
    digest
}

/// The `_id` of a receipt at Home.
pub fn receipt_id(namespace: Option<[u8; 32]>, key: &[u8]) -> EntityId {
    anchored_receipt_id(Place::Home, namespace, key)
}

/// A placed receipt appends its recorded anchor to the Home digest.
/// A single prefix seek therefore covers every possible anchor.
pub fn anchored_receipt_id(anchor: Place, namespace: Option<[u8; 32]>, key: &[u8]) -> EntityId {
    EntityId::Binary(address::encode(receipt_digest(namespace, key), anchor))
}

/// The anchor recorded in the binary receipt identity. The caller also
/// compares the namespace and key columns against the complete request.
pub fn receipt_anchor(id: &[u8], namespace: Option<[u8; 32]>, key: &[u8]) -> Option<Place> {
    address::decode(receipt_digest(namespace, key), id)
}

/// Where the system time of a cut comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeLookup {
    /// A batch in the live index answers it.
    Live { position: u64, time: Timestamp },
    /// The answer is the `t` of the row with the greatest IID at or below `iid_hi` in `rtdb$batches`.
    Predecessor { iid_hi: Iid },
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
    fn a_receipt_without_a_namespace_has_only_the_absence_tag() {
        let zero = [0u8; 32];
        let mut last = zero;
        last[31] = 1;
        assert_eq!(address::namespace_frame(&None), (0, b"".as_slice()));
        assert_eq!(address::namespace_frame(&Some(zero)), (1, zero.as_slice()));
        assert_eq!(address::namespace_frame(&Some(last)), (1, last.as_slice()));
    }

    #[test]
    fn receipt_ids_separate_namespaces_and_keys() {
        let key = b"attempt";
        let ids = [receipt_id(None, key), receipt_id(Some([0; 32]), key), receipt_id(Some([1; 32]), key), receipt_id(None, b"attempt2")];
        assert!(ids.iter().enumerate().all(|(i, a)| ids[i + 1..].iter().all(|b| a != b)));
        assert_eq!(receipt_id(None, key), ids[0]);
    }
}
