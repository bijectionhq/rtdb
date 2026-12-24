use super::*;

/// One read a resolve may make, fetched before it runs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReadKey {
    /// Every version of one entity.
    Point { table: TableRef, iid: Iid },
    /// The versions of one entity that stand at the cut over the valid time from `from` on: the newest ones, down to those that
    /// settle it, or to its newest erase. A write of the row at or after `from` is decided on these ([`ReadSet::believed`]).
    Believed { table: TableRef, iid: Iid, from: Timestamp },
    /// The versions of one entity written after the position `since`, and those that stood there: the newest ones, down to those
    /// at or below `since` that settle the row. A check that the row is unchanged since then is decided on these
    /// ([`ReadSet::since`]).
    Since { table: TableRef, iid: Iid, since: u64 },
    /// The versions of one entity that carry an erased unit, as many as one part of an erase can name ([`ReadSet::carriers`]).
    Carriers(CarrierRead),
    /// What the versions of one entity ever showed in some columns, which an erase of the whole row asks ([`ReadSet::shown`]).
    Shown(ShownRead),
    /// The keys that a [`Self::Seek`] of the same bounds finds, without a version of them ([`ReadSet::keys`]). An index whose
    /// entries are written again with their row is read so where only their keys count. A deleted entity is found too, so a caller
    /// at an older cut misses none that stood there.
    Keys { table: TableRef, lo: Vec<u8>, hi: Vec<u8> },
    /// Every version of the entities whose `_id` key lies in `lo..hi`; an empty `hi` leaves the range unbounded above.
    Range { table: TableRef, lo: Vec<u8>, hi: Vec<u8> },
    /// The visible versions of the entities whose binary `_id` key lies in `lo..hi`, walked through the ordered key
    /// index, so that only the pages the bounds meet are read; an empty `hi` leaves the seek unbounded above.
    /// Erased versions are not read. An entity is found by any put that no erase hides, so also after a delete: then its newest
    /// version is the delete. Of an entry of an index only the newest version is held. A version that newer ones cover is not
    /// held, so a caller that judges an older cut takes the keys ([`Self::Keys`]) and reads each entity since that cut
    /// ([`Self::Since`]).
    Seek { table: TableRef, lo: Vec<u8>, hi: Vec<u8> },
    /// How many visible rows a count constraint sees: an aggregate, not rows.
    Count { table: TableRef, range: CountRange },
    /// The receipt row of `(namespace, key)` at `anchor`, `Home` unless its request named an anchor place.
    Receipt { anchor: rtdb_value::id::Place, namespace: Option<[u8; 32]>, key: Vec<u8> },
    /// The system time of the last batch at or below `pos`.
    BatchTime { pos: u64 },
    /// Whether the owner's signed sections cover the index of projection `identity` of `table` under `generation` at the
    /// cut (SHARD-v2 ix-guard, round-27 E4): every live file and every live segment, unflushed ones included, that holds
    /// rows of that generation carries the index's section. The answer is the sections' own
    /// ([`crate::index::SectionCoverage`]); a row count, or an empty row result, is never evidence of coverage.
    Coverage { table: TableRef, identity: [u8; 32], generation: u64 },
}

impl ReadKey {
    /// The table whose files the key reads.
    pub fn table(&self) -> TableRef {
        match self {
            Self::Point { table, .. } | Self::Believed { table, .. } | Self::Since { table, .. } | Self::Range { table, .. } | Self::Seek { table, .. } | Self::Count { table, .. } | Self::Coverage { table, .. } => table.clone(),
            Self::Keys { table, .. } => table.clone(),
            Self::Carriers(read) => read.table.clone(),
            Self::Shown(read) => read.table.clone(),
            Self::Receipt { .. } => receipts_table(),
            Self::BatchTime { .. } => batches_table(),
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
    /// Places whose first retained put in this table generation follows the census cut.
    NewlyOccupiedPlaces { generation: u64, since: u64 },
    /// A bounded existence check over the range passed by one held census page.
    CensusPage { generation: u64, since: u64, range: rtdb_value::index_key::KeyRange },
}

impl CountRange {
    pub(super) fn valid_at(&self) -> Option<Timestamp> {
        match self {
            Self::Keys { valid_at, .. } | Self::Present { valid_at, .. } | Self::LargestGroup { valid_at, .. } => *valid_at,
            Self::OrderedPrefix { at, .. } => Some(*at),
            Self::NewlyOccupiedPlaces { .. } | Self::CensusPage { .. } => None,
        }
    }

    #[allow(clippy::unreachable, reason = "`Reader::count` answers these ranges from signed sections. An answer here would count the wrong rows.")]
    pub(super) fn matches(&self, cells: &StructFields<Value>) -> bool {
        match self {
            Self::Keys { column, lower, upper, .. } => cells.get(column).and_then(index_key).is_some_and(|key| {
                lower.as_deref().is_none_or(|lower| key >= lower) && upper.as_deref().is_none_or(|upper| key < upper)
            }),
            Self::Present { columns, .. } => columns.iter().all(|column| {
                cells.get(column).is_some_and(|value| !matches!(value, Value::Null | Value::Undefined))
            }),
            Self::LargestGroup { equals, .. } => equals.iter().all(|(column, expected)| {
                binary_cell(cells.get(column)) == Some(expected.as_slice())
            }),
            Self::OrderedPrefix { .. } | Self::NewlyOccupiedPlaces { .. } | Self::CensusPage { .. } => {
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

impl ReceiptRead {
    /// A redacted receipt still occupies its key at the original position and time.
    pub(super) fn visible(&self) -> Option<ReceiptVersion<&StructFields<Value>>> {
        let event = visible::selected_event(&self.events, self.at, None)?;
        visible::selected_receipt(&event.operation, event.header().version().transaction_version().0, event.system_from)
    }
}
