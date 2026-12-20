use super::*;

/// One read a resolve may make, fetched before it runs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReadKey {
    /// Every version of one entity.
    Point { table: TableRef, iid: Iid },

    /// Every version of the entities whose `_id` key lies in `lo..hi`; an empty `hi` leaves the range unbounded above.
    Range { table: TableRef, lo: Vec<u8>, hi: Vec<u8> },
    /// The visible versions of the entities whose binary `_id` key lies in `lo..hi`, walked through the ordered key
    /// index, so that only the pages the bounds meet are read; an empty `hi` leaves the seek unbounded above.
    /// Erased versions are not read, and an entity with no visible put is not found.
    Seek { table: TableRef, lo: Vec<u8>, hi: Vec<u8> },
    /// How many visible rows a count constraint sees: an aggregate, not rows.
    Count { table: TableRef, range: CountRange },
    /// The receipt row of `(namespace, key)` at `anchor`, `Home` unless its request named an anchor place.
    Receipt { anchor: rtdb_value::id::Place, namespace: Option<[u8; 32]>, key: Vec<u8> },
    /// The system time of the last batch at or below `pos`.
    BatchTime { pos: u64 },
    /// The system time of the database's cut at `pos`, which a claim's basis names (SHARD-v1 §13 A4): the last batch at
    /// or below `pos` on each shard the read reaches. One shard's is its [`ReadKey::BatchTime`]; reads across shards
    /// read it on every shard and keep the newest ([`ReadSet::adopt`]).
    CutTime { pos: u64 },
    /// Whether the owner's signed sections cover the index of projection `identity` of `table` under `generation` at the
    /// cut (SHARD-v2 ix-guard, round-27 E4): every live file and every live segment, unflushed ones included, that holds
    /// rows of that generation carries the index's section. The answer is the sections' own
    /// ([`crate::index::SectionCoverage`]); a row count, or an empty row result, is never evidence of coverage.
    Coverage { table: TableRef, identity: [u8; 32], generation: u64 },
    /// The anchor table row of the unit whose digest is `unit` (SHARD-v2 §5.1 K2), as the owner of its anchor cell holds it.
    /// It reads no file: the anchor table is the owner's fold state.
    Anchor { unit: rtdb_value::unit_digest::UnitAnchorKey },
    /// Whether the owner of `cell` holds the marker of `unit` at `cell`'s place (SHARD-v2 §5.1 K3): `unit` is registered
    /// there by a write of that owner. It reads no file.
    Marker { unit: [u8; 32], cell: rtdb_value::cell::Cell },
    /// A positive ordered binding premise authenticated by the carrier's own marker.
    BindingPremise { point: BindingPoint, carrier: Cell },
}

impl ReadKey {
    /// The table whose files the key reads; `None` for an anchor or a marker, which read the owner's fold state alone.
    pub fn table(&self) -> Option<TableRef> {
        match self {
            Self::Point { table, .. } | Self::Range { table, .. } | Self::Seek { table, .. } | Self::Count { table, .. } | Self::Coverage { table, .. } => Some(table.clone()),
            Self::Receipt { .. } => Some(receipts_table()),
            Self::BatchTime { .. } | Self::CutTime { .. } => Some(batches_table()),
            Self::Anchor { .. } | Self::Marker { .. } | Self::BindingPremise { .. } => None,
        }
    }
}

/// The rows a count constraint counts, each evaluated on the row version visible at `valid_at`, or at the cut's system time.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CountRange {
    /// Rows whose `column` holds an index key in `lower..upper`.
    Keys { column: String, lower: Option<Vec<u8>>, upper: Option<Vec<u8>>, valid_at: Option<Timestamp> },
    /// Rows where every column holds a value: an unbounded compound index.
    Present { columns: Vec<String>, valid_at: Option<Timestamp> },
    /// The size of the largest group of rows matching `equals`, grouped by a prefix of the binary `column`.
    LargestGroup { column: String, prefix_bytes: Option<u32>, equals: BTreeMap<String, Vec<u8>>, valid_at: Option<Timestamp> },
    /// Live holders of one complete logical key prefix in a signed ordered section.
    OrderedPrefix { identity: [u8; 32], generation: u64, prefix: Vec<u8>, at: Timestamp, sliced: bool },
    /// Presence and the admitted token's support in one exact Total group.
    TotalClearance { identity: [u8; 32], generation: u64, scope: Vec<u8>, token: [u8; 32], at: Timestamp },
    /// Local materialization of a covered, newly activated Total projection.
    TotalClearanceSeed { identity: [u8; 32], generation: u64 },
    /// Places whose first retained put in this table generation follows the census cut.
    NewlyOccupiedPlaces { generation: u64, since: u64 },
    /// A bounded existence check over the range passed by one held census page.
    CensusPage { generation: u64, since: u64, range: rtdb_value::index_key::KeyRange },
}

impl CountRange {
    pub(super) fn valid_at(&self) -> Option<Timestamp> {
        match self {
            Self::Keys { valid_at, .. } | Self::Present { valid_at, .. } | Self::LargestGroup { valid_at, .. } => *valid_at,
            Self::OrderedPrefix { at, .. } | Self::TotalClearance { at, .. } => Some(*at),
            Self::NewlyOccupiedPlaces { .. } | Self::CensusPage { .. } | Self::TotalClearanceSeed { .. } => None,
        }
    }

    pub(super) fn matches(&self, cells: &StructFields<Value>) -> bool {
        match self {
            Self::Keys { column, lower, upper, .. } => cells.get(column).and_then(key_bytes).is_some_and(|key| {
                lower.as_deref().is_none_or(|lower| key >= lower) && upper.as_deref().is_none_or(|upper| key < upper)
            }),
            Self::Present { columns, .. } => columns.iter().all(|column| {
                cells.get(column).is_some_and(|value| !matches!(value, Value::Null | Value::Undefined))
            }),
            Self::LargestGroup { equals, .. } => equals.iter().all(|(column, expected)| {
                binary_cell(cells.get(column)) == Some(expected.as_slice())
            }),
            Self::OrderedPrefix { .. } | Self::TotalClearance { .. } | Self::TotalClearanceSeed { .. }
            | Self::NewlyOccupiedPlaces { .. } | Self::CensusPage { .. } => {
                unreachable!("this count uses signed sections")
            }
        }
    }

    pub(super) fn group<'c>(&self, cells: &'c StructFields<Value>) -> Result<Option<&'c [u8]>> {
        let Self::LargestGroup { column, prefix_bytes, .. } = self else { return Ok(None); };
        let invalid = || Anomaly::from_code(crate::errors::CONSTRAINT_KEY, "A qualifying row needs a binary group key of the declared width");
        let key = binary_cell(cells.get(column)).ok_or_else(invalid)?;
        let width = prefix_bytes.map_or(key.len(), |width| width as usize);
        key.get(..width).map(Some).ok_or_else(invalid)
    }
}

#[derive(Clone, Debug)]
pub(super) struct ReceiptRead {
    pub(super) iid: Iid,
    pub(super) events: Vec<StoredEvent>,
    pub(super) at: Timestamp,
}

/// What a receipt row shows at a cut: its body, or only its occupancy once erasure redacted it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ReceiptVersion<'a> {
    Body { cells: &'a StructFields<Value>, position: u64, system_time: Timestamp },
    /// A family erase closed a unit the receipt depends on (`spec/erasure.allium` `ReceiptsRedactWhatErasureCovers`): the
    /// body is gone, yet the row still occupies its key, recorded at `position` and `system_time` (which its retention
    /// runs from), so a retry never reads it as absent.
    Redacted { position: u64, system_time: Timestamp },
}

impl ReceiptRead {
    /// The receipt version visible at the read's time. Unlike an application row ([`visible_at`]), a redacted receipt is
    /// not absent: it answers its occupancy, never its body.
    pub(super) fn visible(&self) -> Option<ReceiptVersion<'_>> {
        let event = self.events.iter()
            .take_while(|event| !matches!(event.operation, StoredOperation::Erase))
            .find(|event| event.valid_time.contains(self.at))?;
        match &event.operation {
            StoredOperation::Put(cells) => Some(ReceiptVersion::Body {
                cells, position: event.header().version().transaction_version().0, system_time: event.system_from,
            }),
            StoredOperation::Redacted => Some(ReceiptVersion::Redacted {
                position: event.header().version().transaction_version().0, system_time: event.system_from,
            }),
            StoredOperation::Delete(_) | StoredOperation::Erase => None,
        }
    }
}
