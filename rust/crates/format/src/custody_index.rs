//! The custody groups a data file holds protected rows of, which its summary records so that a revocation or erasure
//! of a group selects the files that may hold its rows without reading any.

use std::collections::BTreeSet;

use arrow_array::{Array, RecordBatch, cast::AsArray};
use arrow_schema::DataType;
use rtdb_types::Result;

use crate::log::proto::publication;

/// The cell a protected row version names its custody group in.
pub const CUSTODY_GROUP_COLUMN: &str = "_rtdb_custody_group";

/// The most custody groups a summary lists; a file holding rows of more lists none, and may hold any group's.
pub const CUSTODY_INDEX_GROUPS: usize = 64;

pub type CustodyGroup = [u8; 16];

/// The custody groups whose protected rows a file may hold: those listed, or, unlisted, any.
/// It never omits a group the file holds, since a caller skips every file whose index excludes a group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustodyIndex(Option<BTreeSet<CustodyGroup>>);

impl Default for CustodyIndex {
    fn default() -> Self { Self::none() }
}

impl CustodyIndex {
    /// The index of a file holding no protected row.
    pub fn none() -> Self { Self(Some(BTreeSet::new())) }

    /// The index of a file that may hold rows of any group.
    pub fn any() -> Self { Self(None) }

    /// The index of a file holding rows of exactly `groups`.
    pub fn of(groups: impl IntoIterator<Item = CustodyGroup>) -> Self {
        groups.into_iter().fold(Self::none(), Self::with)
    }

    pub fn with(self, group: CustodyGroup) -> Self {
        let Some(mut groups) = self.0 else { return Self::any() };
        groups.insert(group);
        Self::capped(groups)
    }

    /// The index of a file holding the rows of files indexed `self` and `other`.
    pub fn join(self, other: Self) -> Self {
        match (self.0, other.0) {
            (Some(mut left), Some(right)) => {
                left.extend(right);
                Self::capped(left)
            }
            _ => Self::any(),
        }
    }

    fn capped(groups: BTreeSet<CustodyGroup>) -> Self {
        if groups.len() > CUSTODY_INDEX_GROUPS { Self::any() } else { Self(Some(groups)) }
    }

    pub fn may_hold(&self, group: &CustodyGroup) -> bool {
        self.0.as_ref().is_none_or(|groups| groups.contains(group))
    }

    /// The groups listed, `None` where the file may hold any group's rows.
    pub fn listed(&self) -> Option<&BTreeSet<CustodyGroup>> { self.0.as_ref() }

    /// The index of a published file, from its summary: any group for a file whose summary records none.
    pub fn of_file(file: &publication::File) -> Self {
        file.summary.as_ref().and_then(|summary| summary.custody().ok()).unwrap_or_else(Self::any)
    }

    /// This index joined with every group a put cell of `batch` names; a page of protected rows whose group cell has
    /// a layout no reader takes a group from adds none, as a reader names no group for such a row.
    pub fn with_page(self, batch: &RecordBatch) -> Result<Self> {
        let events = crate::data::EventBatch::new(batch.clone())?;
        let Some(put) = events.put_document()? else { return Ok(self) };
        let Some(index) = put.fields().iter().position(|field| field.name() == CUSTODY_GROUP_COLUMN) else { return Ok(self) };
        let (field, column) = (&put.fields()[index], put.column(index).as_ref());
        let mut custody = self;
        for row in 0..column.len() {
            if custody.0.is_none() { break; }
            let cell = rtdb_columnar::ArrowCell { field, array: column, row }.physical()?;
            if let Some(group) = group_cell(cell.field.data_type(), cell.array, cell.row) { custody = custody.with(group); }
        }
        Ok(custody)
    }
}

fn group_cell(data_type: &DataType, array: &dyn Array, row: usize) -> Option<CustodyGroup> {
    if array.is_null(row) { return None; }
    let bytes = match data_type {
        DataType::Binary => array.as_binary::<i32>().value(row),
        DataType::LargeBinary => array.as_binary::<i64>().value(row),
        DataType::FixedSizeBinary(_) => array.as_fixed_size_binary().value(row),
        _ => return None,
    };
    bytes.try_into().ok()
}

impl publication::Summary {
    /// The custody index the summary records: any group where it records none.
    pub fn custody(&self) -> Result<CustodyIndex> {
        let Some(custody) = &self.custody else { return Ok(CustodyIndex::any()) };
        if custody.groups.len() > CUSTODY_INDEX_GROUPS {
            return Err(crate::publication::invalid_publication(format!(
                "A file summary lists more than {CUSTODY_INDEX_GROUPS} custody groups")));
        }
        let mut groups = BTreeSet::new();
        for bytes in &custody.groups {
            let group = CustodyGroup::try_from(bytes.as_slice())
                .map_err(|_| crate::publication::invalid_publication("A file summary lists a custody group other than 16 bytes"))?;
            if groups.last().is_some_and(|last| *last >= group) {
                return Err(crate::publication::invalid_publication("A file summary lists its custody groups out of order"));
            }
            groups.insert(group);
        }
        Ok(CustodyIndex(Some(groups)))
    }

    pub fn with_custody(self, index: &CustodyIndex) -> Self {
        let custody = index.listed().map(|groups| publication::CustodyGroups { groups: groups.iter().map(|group| group.to_vec()).collect() });
        Self { custody, ..self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_index_lists_each_group_once_and_past_its_bound_may_hold_any() {
        let index = CustodyIndex::of([[2; 16], [1; 16], [2; 16]]);
        assert_eq!(index.listed().map(|groups| groups.iter().copied().collect::<Vec<_>>()), Some(vec![[1; 16], [2; 16]]));
        assert!(index.may_hold(&[1; 16]) && !index.may_hold(&[3; 16]));
        let full = CustodyIndex::of((0..=CUSTODY_INDEX_GROUPS as u8).map(|group| [group; 16]));
        assert_eq!(full, CustodyIndex::any());
        assert!(full.may_hold(&[0xff; 16]));
        assert_eq!(CustodyIndex::none().join(CustodyIndex::any()), CustodyIndex::any());
    }

    #[test]
    fn a_summary_round_trips_its_index_and_records_none_for_any() {
        for index in [CustodyIndex::none(), CustodyIndex::of([[9; 16], [3; 16]]), CustodyIndex::any()] {
            let summary = publication::Summary::default().with_custody(&index);
            assert_eq!(summary.custody().unwrap(), index);
        }
        assert_eq!(publication::Summary::default().custody, None);
        assert_eq!(publication::Summary::default().custody().unwrap(), CustodyIndex::any(), "a summary without an index may hold any group");
    }

    #[test]
    fn a_summary_listing_a_malformed_unordered_or_unbounded_index_is_refused() {
        let listing = |groups: Vec<Vec<u8>>| publication::Summary {
            custody: Some(publication::CustodyGroups { groups }), ..Default::default()
        };
        for summary in [
            listing(vec![vec![1; 15]]),
            listing(vec![vec![2; 16], vec![1; 16]]),
            listing(vec![vec![1; 16], vec![1; 16]]),
            listing((0..=CUSTODY_INDEX_GROUPS as u8).map(|group| vec![group; 16]).collect()),
        ] {
            assert!(summary.custody().is_err(), "{:?}", summary.custody);
        }
    }

    /// Pages of random puts, deletes and erases, some protected under one of `groups` groups and some carrying a group
    /// cell no reader takes for a group, written through a file's metadata.
    fn random_file(seed: u64, groups: u8, pages: usize) -> (Vec<RecordBatch>, BTreeSet<CustodyGroup>) {
        use rtdb_types::{Iid, Interval, StructFields, Timestamp, Value};
        use crate::data::{StoredEvent, StoredOperation};
        let mut state = seed | 1;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let mut held = BTreeSet::new();
        let batches = (0..pages).map(|_| {
            let events: Vec<StoredEvent> = (0..1 + next(40)).map(|row| {
                let operation = match next(6) {
                    0 => StoredOperation::Delete,
                    1 => StoredOperation::Erase,
                    2 => StoredOperation::Put(StructFields::from([("v".into(), Value::I64(row as i64))])),
                    3 => StoredOperation::Put(StructFields::from([(CUSTODY_GROUP_COLUMN.into(), Value::Binary(vec![7; 3]))])),
                    _ => {
                        let group = [next(u64::from(groups)) as u8; 16];
                        held.insert(group);
                        StoredOperation::Put(StructFields::from([
                            ("v".into(), Value::I64(row as i64)), (CUSTODY_GROUP_COLUMN.into(), Value::Binary(group.to_vec())),
                        ]))
                    }
                };
                StoredEvent {
                    position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([next(256) as u8; 16]),
                    system_from: Timestamp(10), valid_time: Interval::ALL, operation, recency: None,
                }
            }).collect();
            crate::data::build_event_batch(&events, None, None).unwrap()
        }).collect();
        (batches, held)
    }

    #[test]
    fn a_files_index_never_omits_a_group_any_of_its_rows_names() {
        for seed in 0..256u64 {
            let groups = if seed % 4 == 0 { 255 } else { 1 + (seed % 9) as u8 };
            let (pages, held) = random_file(seed, groups, 1 + (seed % 5) as usize);
            let mut metadata = crate::metadata::MetadataBuilder::new(false, true, rtdb_types::StatsSeed::for_tests());
            for page in &pages { metadata.write_leaf(page).unwrap(); }
            let index = metadata.custody();
            assert!(held.iter().all(|group| index.may_hold(group)), "seed {seed}: {index:?} omits one of {held:?}");
            if held.len() <= CUSTODY_INDEX_GROUPS {
                assert_eq!(index, CustodyIndex::of(held.iter().copied()), "seed {seed}: an index within its bound is exact");
            }
            let summary = publication::Summary::default().with_custody(&index);
            assert_eq!(summary.custody().unwrap(), index, "seed {seed}");
        }
    }
}
