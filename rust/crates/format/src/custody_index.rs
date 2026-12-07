//! The custody groups a data file holds protected rows of, which its summary records so that a revocation or erasure
//! of a group selects the files that may hold its rows without reading any.

use std::collections::BTreeSet;

use arrow_array::{Array, RecordBatch, cast::AsArray};
use arrow_schema::DataType;
use rtdb_value::error::Result;

use crate::log::proto::publication;

/// The cell a protected row version names its custody group in.
pub const CUSTODY_GROUP_COLUMN: &str = "_rtdb_custody_group";

/// The custody group recorded by a protected row version.
pub fn custody_group(event: &crate::event::StoredEvent) -> Option<[u8; 16]> {
    use crate::event::StoredOperation;
    use rtdb_value::value::Value;

    let StoredOperation::Put(cells) = &event.operation else { return None };
    match cells.get(CUSTODY_GROUP_COLUMN)? {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => bytes.as_slice().try_into().ok(),
        _ => None,
    }
}

/// The most custody groups a summary lists; a file holding rows of more lists none, and may hold any group's.
pub const CUSTODY_INDEX_GROUPS: usize = 64;

pub type CustodyGroup = [u8; 16];

/// The custody groups whose protected rows a file may hold: those listed, or, unlisted, any group but those it
/// excludes.
/// It never omits a group the file holds, since a caller skips every file whose index excludes a group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustodyIndex(Held);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Held {
    Listed(BTreeSet<CustodyGroup>),
    /// At most [`CUSTODY_INDEX_GROUPS`] excluded groups, each one its writer filtered out.
    Any { excluding: BTreeSet<CustodyGroup> },
}

impl Default for CustodyIndex {
    fn default() -> Self { Self::none() }
}

impl CustodyIndex {
    /// The index of a file holding no protected row.
    pub fn none() -> Self { Self(Held::Listed(BTreeSet::new())) }

    /// The index of a file that may hold rows of any group.
    pub fn any() -> Self { Self::any_excluding(BTreeSet::new()) }

    /// The index of a file that may hold rows of any group but `excluding`'s, of which it keeps at most
    /// [`CUSTODY_INDEX_GROUPS`]: one it drops may then be held, which never narrows a selection.
    pub fn any_excluding(excluding: BTreeSet<CustodyGroup>) -> Self {
        Self(Held::Any { excluding: excluding.into_iter().take(CUSTODY_INDEX_GROUPS).collect() })
    }

    /// The index of a file holding rows of exactly `groups`.
    pub fn of(groups: impl IntoIterator<Item = CustodyGroup>) -> Self {
        groups.into_iter().fold(Self::none(), Self::with)
    }

    pub fn with(self, group: CustodyGroup) -> Self {
        match self.0 {
            Held::Listed(mut groups) => {
                groups.insert(group);
                Self::capped(groups)
            }
            Held::Any { mut excluding } => {
                excluding.remove(&group);
                Self(Held::Any { excluding })
            }
        }
    }

    /// The index of a file holding the rows of files indexed `self` and `other`.
    pub fn join(self, other: Self) -> Self {
        match (self.0, other.0) {
            (Held::Listed(mut left), Held::Listed(right)) => {
                left.extend(right);
                Self::capped(left)
            }
            (Held::Listed(listed), Held::Any { mut excluding }) | (Held::Any { mut excluding }, Held::Listed(listed)) => {
                excluding.retain(|group| !listed.contains(group));
                Self(Held::Any { excluding })
            }
            (Held::Any { excluding: left }, Held::Any { excluding: right }) =>
                Self(Held::Any { excluding: left.intersection(&right).copied().collect() }),
        }
    }

    /// The index of a file its writer wrote with every version of `filtered`'s groups masked: an index past its
    /// listed bound excludes them. A listed index is measured, so it already lists none of them.
    pub fn filtered(self, filtered: &BTreeSet<CustodyGroup>) -> Self {
        match self.0 {
            Held::Listed(groups) => Self(Held::Listed(groups)),
            Held::Any { mut excluding } => {
                excluding.extend(filtered.iter().copied());
                Self::any_excluding(excluding)
            }
        }
    }

    fn capped(groups: BTreeSet<CustodyGroup>) -> Self {
        if groups.len() > CUSTODY_INDEX_GROUPS { Self::any() } else { Self(Held::Listed(groups)) }
    }

    pub fn may_hold(&self, group: &CustodyGroup) -> bool {
        match &self.0 {
            Held::Listed(groups) => groups.contains(group),
            Held::Any { excluding } => !excluding.contains(group),
        }
    }

    /// The groups listed, `None` where the file may hold rows of groups it does not list.
    pub fn listed(&self) -> Option<&BTreeSet<CustodyGroup>> {
        match &self.0 {
            Held::Listed(groups) => Some(groups),
            Held::Any { .. } => None,
        }
    }

    /// The groups an unlisted index excludes, `None` for a listed one.
    pub fn excluded(&self) -> Option<&BTreeSet<CustodyGroup>> {
        match &self.0 {
            Held::Listed(_) => None,
            Held::Any { excluding } => Some(excluding),
        }
    }

    /// The index of a published file, from its summary: any group for a file whose summary records none.
    pub fn of_file(file: &publication::File) -> Self {
        file.summary.as_ref().and_then(|summary| summary.custody().ok()).unwrap_or_else(Self::any)
    }

    /// This index joined with every group a put cell of `batch` names; a page of protected rows whose group cell has
    /// a layout no reader takes a group from adds none, as a reader names no group for such a row.
    pub fn with_page(self, batch: &RecordBatch) -> Result<Self> {
        let events = crate::batch::EventBatch::new(batch.clone())?;
        let Some(put) = events.put_document()? else { return Ok(self) };
        let Some(index) = put.fields().iter().position(|field| field.name() == CUSTODY_GROUP_COLUMN) else { return Ok(self) };
        let (field, column) = (&put.fields()[index], put.column(index).as_ref());
        let mut custody = self;
        for row in 0..column.len() {
            if custody.listed().is_none() { break; }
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

/// A set of custody groups as a summary or publication records it: each 16 bytes, strictly ascending and at most
/// [`CUSTODY_INDEX_GROUPS`] of them.
pub(crate) fn custody_groups_of_wire(groups: &publication::CustodyGroups, what: &str) -> Result<BTreeSet<CustodyGroup>> {
    if groups.groups.len() > CUSTODY_INDEX_GROUPS {
        return Err(crate::publication::invalid_publication(format!("{what} lists more than {CUSTODY_INDEX_GROUPS} custody groups")));
    }
    let mut set = BTreeSet::new();
    for bytes in &groups.groups {
        let group = CustodyGroup::try_from(bytes.as_slice())
            .map_err(|_| crate::publication::invalid_publication(format!("{what} lists a custody group other than 16 bytes")))?;
        if set.last().is_some_and(|last| *last >= group) {
            return Err(crate::publication::invalid_publication(format!("{what} lists its custody groups out of order")));
        }
        set.insert(group);
    }
    Ok(set)
}

pub(crate) fn custody_groups_to_wire(groups: &BTreeSet<CustodyGroup>) -> publication::CustodyGroups {
    publication::CustodyGroups { groups: groups.iter().map(|group| group.to_vec()).collect() }
}

impl publication::Summary {
    /// The custody index the summary records: the groups it lists, or any group but those it excludes, or any group
    /// where it records neither.
    pub fn custody(&self) -> Result<CustodyIndex> {
        match (&self.custody, &self.custody_excluding) {
            (None, None) => Ok(CustodyIndex::any()),
            (Some(listed), None) => Ok(CustodyIndex(Held::Listed(custody_groups_of_wire(listed, "A file summary")?))),
            (None, Some(excluding)) => {
                let excluding = custody_groups_of_wire(excluding, "A file summary's exclusion")?;
                if excluding.is_empty() {
                    return Err(crate::publication::invalid_publication("A file summary records an empty custody exclusion"));
                }
                Ok(CustodyIndex(Held::Any { excluding }))
            }
            (Some(_), Some(_)) => Err(crate::publication::invalid_publication("A file summary both lists and excludes custody groups")),
        }
    }

    pub fn with_custody(self, index: &CustodyIndex) -> Self {
        let (custody, custody_excluding) = match &index.0 {
            Held::Listed(groups) => (Some(custody_groups_to_wire(groups)), None),
            Held::Any { excluding } if excluding.is_empty() => (None, None),
            Held::Any { excluding } => (None, Some(custody_groups_to_wire(excluding))),
        };
        Self { custody, custody_excluding, ..self }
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
        let excluding = CustodyIndex::any_excluding(BTreeSet::from([[4; 16], [1; 16]]));
        for index in [CustodyIndex::none(), CustodyIndex::of([[9; 16], [3; 16]]), CustodyIndex::any(), excluding] {
            let summary = publication::Summary::default().with_custody(&index);
            assert_eq!(summary.custody().unwrap(), index);
        }
        assert_eq!(publication::Summary::default().custody, None);
        assert_eq!(publication::Summary::default().custody().unwrap(), CustodyIndex::any(), "a summary without an index may hold any group");
    }

    #[test]
    fn an_unlisted_index_excludes_only_what_every_file_it_joins_excludes_and_what_its_writer_filtered() {
        let (a, b, c) = ([1; 16], [2; 16], [3; 16]);
        let wide = CustodyIndex::of((0..=CUSTODY_INDEX_GROUPS as u8).map(|group| [group.wrapping_add(10); 16]));
        let filtered = wide.clone().filtered(&BTreeSet::from([a, b]));
        assert!(!filtered.may_hold(&a) && !filtered.may_hold(&b) && filtered.may_hold(&c));
        assert_eq!(CustodyIndex::of([b]).filtered(&BTreeSet::from([a])), CustodyIndex::of([b]), "a listed index is measured");
        let joined = filtered.clone().join(CustodyIndex::of([b]));
        assert!(!joined.may_hold(&a) && joined.may_hold(&b), "a joined file listing a group may hold it");
        let both = filtered.clone().join(CustodyIndex::any_excluding(BTreeSet::from([a, c])));
        assert_eq!(both.excluded(), Some(&BTreeSet::from([a])));
        assert!(filtered.with(a).may_hold(&a), "a row of an excluded group lifts its exclusion");
        let past = CustodyIndex::any_excluding((0..=CUSTODY_INDEX_GROUPS as u8).map(|group| [group; 16]).collect());
        assert_eq!(past.excluded().map(BTreeSet::len), Some(CUSTODY_INDEX_GROUPS));
        assert!(past.may_hold(&[CUSTODY_INDEX_GROUPS as u8; 16]), "an exclusion past its bound is dropped, so the group may be held");
    }

    #[test]
    fn a_summary_excluding_a_malformed_or_empty_set_or_also_listing_is_refused() {
        let excluding = |groups: Vec<Vec<u8>>| publication::Summary {
            custody_excluding: Some(publication::CustodyGroups { groups }), ..Default::default()
        };
        for summary in [
            excluding(Vec::new()),
            excluding(vec![vec![2; 16], vec![1; 16]]),
            excluding((0..=CUSTODY_INDEX_GROUPS as u8).map(|group| vec![group; 16]).collect()),
            publication::Summary { custody: Some(publication::CustodyGroups { groups: Vec::new() }), ..excluding(vec![vec![1; 16]]) },
        ] {
            assert!(summary.custody().is_err(), "{summary:?}");
        }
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
        use rtdb_value::{id::Iid, time::Interval, ordered::StructFields, timestamp::Timestamp, value::Value};
        use crate::event::{StoredEvent, StoredOperation};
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
            crate::batch::build_event_batch(&events, None, None).unwrap()
        }).collect();
        (batches, held)
    }

    #[test]
    fn a_files_index_never_omits_a_group_any_of_its_rows_names() {
        for seed in 0..256u64 {
            let groups = if seed % 4 == 0 { 255 } else { 1 + (seed % 9) as u8 };
            let (pages, held) = random_file(seed, groups, 1 + (seed % 5) as usize);
            let mut metadata = crate::metadata::MetadataBuilder::new(false, true, rtdb_testkit::keys::stats_seed());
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
