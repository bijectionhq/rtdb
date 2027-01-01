//! The indexes a typed table keeps beside its rows, so that guards, erasure by unit, expiry and reads seek the rows
//! they name instead of scanning the table (`dev/doc/typed-tables.adoc`).
//!
//! A row's storage key leads with its place ([`rtdb_storage_encoding::row_key::row_key`]), so the rows of one explicit place are one key range of the
//! table itself.
//! Four index tables sit beside each typed table, each an ordinary table whose binary entity ids are ordered keys:
//!
//! * `places`: one entry per place that ever held a row, keyed by the place's ordered form, so that a place family
//!   names a key range of member places.
//! * `units`: one entry per unit and row that ever carried it, keyed by the unit's digest
//!   ([`rtdb_storage_encoding::key_id::KeyId`]) then the row's storage key, so the index keeps no plaintext unit and an erase
//!   ledger entry, which names a unit by that digest alone, seeks it in any database of the fork family.
//!   Erasing a unit erases its entries.
//!   A guard or read whose filter's top-level conjunction requires a unit ([`rtdb_read::filter::sought::sought_posting`]) seeks those entries, at every place at once, instead of the rows at its places.
//! * `expires`: one entry per row version with a lifetime, keyed by its place, its expiry and its id.
//!   Erasing the last version with that expiry erases the entry.
//! * `changes`: one entry per row a batch wrote, deleted or erased, keyed by its place, the batch's position and its
//!   id; an `unchanged` guard reads the entries of its places after its basis.
//!
//! The ordered form of a place escapes each zero byte as `00 FF` and ends with `00 01`, so the members of a family
//! (the places whose bytes up to the first zero byte are the family) are the keys from `family ‖ 00` to `family ‖ 01`.
//!
//! A predicate naming no place and no family selects every place ([`Predicate::every_place`]): its rows are the table's
//! whole key range, and its changes the whole `changes` index, each one seek rather than one per place.
//!
//! Each declared ordered index ([`rtdb_schema::model::IndexKind::Ordered`]) is a projection of the one index model
//! (`dev/architecture/index.md`, wave 46 I1): its entries are derived from each row version where the write is staged
//! ([`super::derive`]), held as signed entries in the head section and written beside each flushed file, never logged.
//! An entry's key leads with the row's place, then its indexed values, then its id ([`rtdb_read::filter::ordered_key::ordered_prefix`],
//! [`rtdb_index::derive::entry_row`]), so every seek of it stays inside the places it names. A read at a cut sees exactly the
//! entries of the versions visible there, every one of them: an index is always seekable, and an evolving definition
//! that would add one is refused until a staged generation backfills it.

use crate::sections::index_seek::{OrderedPage, OrderedRun, place_rows};
use rtdb_read::{
    filter::Predicate,
    summary_witness::SummaryWitness,
};
use rtdb_typed_index::seek::{Index, changed_after, digest_entries, expires_key, expiring_at, places_key, posted_key, posting, prefix_entries, row_postings, whole_range};
use rtdb_schema::model::{Row, TableName};
use std::collections::BTreeSet;
use rtdb_index::section::SectionKey;
use rtdb_index_witness::witness::DerivedFootprint;
use rtdb_storage_encoding::{index_key::{KeyRange, split_ordered_component}, key_id::KeyId, row_key::split_key};
use rtdb_storage_encoding::id::TableRef;
use super::page_note::{end_page, RunsRead};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod put_step;

/// What an answer read from `runs` depends on. `end` is the suffix and the place of the first match that the page left out,
/// or none where the page paused before it found one.
pub fn ordered_footprint(plan: &OrderedPage, section: SectionKey, runs: &[OrderedRun<'_>], end: Option<(&[u8], &[u8])>) -> DerivedFootprint<SummaryWitness> {
    DerivedFootprint::ranges(section, end_page(RunsRead { runs, reverse: plan.reverse }, end))
}

/// The `units` entry of `unit` on the row at storage key `key`: the unit's digest, then the key.
pub fn units_key(unit: &[u8], key: &[u8]) -> Vec<u8> { posted_key(&KeyId::of(unit).0, key) }

/// Whether `table` holds the `changes` entries of a typed table.
pub fn is_changes(table: &TableRef) -> bool {
    table.table.rsplit_once('$').is_some_and(|(_, suffix)| suffix == Index::Changes.suffix())
}

/// The `units` entries of `unit`.
pub fn unit_entries(unit: &[u8]) -> KeyRange { digest_entries(&KeyId::of(unit).0) }

/// The digests that the `units` entries of a stored `row` begin with, one for each unit.
fn posted_digests(row: &Row) -> impl Iterator<Item = [u8; 32]> + '_ { row.units.iter().map(|unit| KeyId::of(unit).0) }

/// The `expires` entries at `expiries` that name the row at storage key `key`, which a sweep ends
/// ([`rtdb_submit::submit::Write::EndExpiries`]).
pub fn expiry_ends(table: &TableName, key: &[u8], expiries: &BTreeSet<i64>) -> Vec<Entry> {
    let Some((place, id)) = split_key(key) else { return Vec::new() };
    let place = place.as_slice();
    expiries.iter().map(|expires| Entry::End { index: Index::Expires.of(table), key: expires_key(place, *expires, id), place: place.to_vec() }).collect()
}


/// The place, the batch position and the row id a `changes` entry names.
pub fn split_changes_key(key: &[u8]) -> Option<(Vec<u8>, u64, &[u8])> {
    let (place, rest) = split_ordered_component(key)?;
    let (position, id) = rest.split_first_chunk::<8>()?;
    Some((place, u64::from_be_bytes(*position), id))
}

/// A typed index entry names the table holding its posting.
pub type Entry = posting::Entry<TableRef>;

/// The steps of one typed batch, each changed row with its change entry behind it.
pub type RowBatch<Edit, Note, Other> = posting::RowBatch<TableName, TableRef, Edit, Note, Other>;

/// `batch`, then the put `edit` of `row` into `table` with the entries it writes. `None` for a row with no storage key.
pub fn put_row<Edit, Note: Copy, Other>(
    batch: RowBatch<Edit, Note, Other>, table: &TableName, row: &Row, edit: Edit, note: Note,
) -> Option<RowBatch<Edit, Note, Other>> {
    put_row_placed(batch, table, row, edit, note, true)
}

/// As [`put_row`], omitting place bytes on index entries when `placed` is false.
pub fn put_row_placed<Edit, Note: Copy, Other>(
    batch: RowBatch<Edit, Note, Other>,
    table: &TableName,
    row: &Row,
    edit: Edit,
    note: Note,
    placed: bool,
) -> Option<RowBatch<Edit, Note, Other>> {
    let key = row.key();
    // The entry stands for every row of the place. It names none of them, so that it does not outlive an erase with one's key.
    let at = places_key(&row.key.prefix);
    let place_bytes: &[u8] = if placed || row.expires.is_some() { &row.key.prefix } else { &[] };
    let places = Entry::Put {
        index: Index::Places.of(table),
        key: at.clone(),
        row: at,
        place: put_step::listed_place(placed, &row.key.prefix),
    };
    let entries = if put_step::posts_entries(row.units.len(), row.expires.is_some()) {
        let expires = row.expires.map(|at| (Index::Expires.of(table), at));
        let digests = if row.units.is_empty() {
            Vec::new()
        } else if row.units.len() == 1 {
            let digest = posted_digests(row).next().expect("checked non-empty");
            vec![(Index::Units.of(table), digest)]
        } else {
            let units_table = Index::Units.of(table);
            posted_digests(row).map(|digest| (units_table.clone(), digest)).collect()
        };
        row_postings::put_postings(digests, expires, place_bytes, &row.key.suffix, &key)
    } else {
        Vec::new()
    };
    batch.change(table.clone(), Index::Changes.of(table), key, edit, note, Some(places), entries)
}

/// As [`put_row`], reusing caller-cached index table references across rows of the same table.
#[allow(clippy::too_many_arguments)]
pub fn put_row_with_tables<Edit, Note: Copy, Other>(
    batch: RowBatch<Edit, Note, Other>,
    table: &TableName,
    changes_index: &TableRef,
    places_index: &TableRef,
    units_index: Option<&TableRef>,
    expires_index: Option<&TableRef>,
    row: &Row,
    edit: Edit,
    note: Note,
    placed: bool,
) -> Option<RowBatch<Edit, Note, Other>> {
    let key = row.key();
    let at = places_key(&row.key.prefix);
    let place_bytes: &[u8] = if placed || row.expires.is_some() { &row.key.prefix } else { &[] };
    let places = Entry::Put {
        index: places_index.clone(),
        key: at.clone(),
        row: at,
        place: put_step::listed_place(placed, &row.key.prefix),
    };
    let entries = if put_step::posts_entries(row.units.len(), row.expires.is_some()) {
        let expires = row.expires.map(|at| (expires_index.cloned().unwrap_or_else(|| Index::Expires.of(table)), at));
        let digests = if row.units.is_empty() {
            Vec::new()
        } else if row.units.len() == 1 {
            let units_table = units_index.cloned().unwrap_or_else(|| Index::Units.of(table));
            let digest = posted_digests(row).next().expect("checked non-empty");
            vec![(units_table, digest)]
        } else {
            let units_table = units_index.cloned().unwrap_or_else(|| Index::Units.of(table));
            posted_digests(row).map(|digest| (units_table.clone(), digest)).collect()
        };
        row_postings::put_postings(digests, expires, place_bytes, &row.key.suffix, &key)
    } else {
        Vec::new()
    };
    batch.change(table.clone(), changes_index.clone(), key, edit, note, Some(places), entries)
}

/// `batch`, then the delete or erase `edit` of the row at storage key `key` with the entries it writes. A delete posts its
/// units, and an erase removes the postings of the erased units. `None` for a key that names no row.
pub fn remove_row<Edit, Note: Copy, Other>(
    batch: RowBatch<Edit, Note, Other>, table: &TableName, key: &[u8], erased: bool, units: &BTreeSet<Vec<u8>>, edit: Edit, note: Note,
) -> Option<RowBatch<Edit, Note, Other>> {
    let digests = units.iter().map(|unit| KeyId::of(unit).0);
    remove_posted(batch, table, key, erased, digests, &BTreeSet::new(), edit, note)
}

/// [`remove_row`] with the digests of the units whose postings go. A resolution can know a posting by its digest alone. An erase also takes the `expires` entries at `expiries`: such an
/// entry names the row's key, and only versions that go had its end.
#[allow(clippy::too_many_arguments)]
pub fn remove_posted<Edit, Note: Copy, Other>(
    batch: RowBatch<Edit, Note, Other>, table: &TableName, key: &[u8], erased: bool, digests: impl IntoIterator<Item = [u8; 32]>,
    expiries: &BTreeSet<i64>, edit: Edit, note: Note,
) -> Option<RowBatch<Edit, Note, Other>> {
    let (place, id) = split_key(key)?;
    let place = place.as_slice();
    let mut digests_iter = digests.into_iter().peekable();
    let digests = if digests_iter.peek().is_some() {
        let units_index = Index::Units.of(table);
        digests_iter.map(|digest| (units_index.clone(), digest)).collect()
    } else {
        Vec::new()
    };
    let mut additional = row_postings::unit_postings(digests, place, key, erased);
    additional.extend(expiries.iter().map(|at| Entry::Erase {
        index: Index::Expires.of(table), key: expires_key(place, *at, id), place: place.to_vec(),
    }));
    batch.change(table.clone(), Index::Changes.of(table), key.to_vec(), edit, note, None, additional)
}

/// Where a predicate's rows are sought: the whole table where it selects every place, and otherwise each explicit
/// place's own key range and each family's members, read from the `places` index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartitionSeeks {
    Every,
    Named { places: BTreeSet<Vec<u8>>, families: BTreeSet<Vec<u8>> },
}

impl PartitionSeeks {
    pub fn of(predicate: &Predicate) -> Self {
        if predicate.every_place() { return Self::Every; }
        Self::Named { places: predicate.partition_in.clone(), families: predicate.partition_prefixes.clone() }
    }

    /// The `places` index ranges holding the members of each family; none where every place is sought.
    pub fn family_ranges(&self) -> Vec<KeyRange> {
        match self {
            Self::Every => Vec::new(),
            Self::Named { families, .. } => families.iter().map(|family| prefix_entries(family)).collect(),
        }
    }

    /// The ranges of the table's rows to seek: the whole table where every place is sought, and otherwise each explicit
    /// place together with each family member the `places` index names, whatever it names beyond a family's members
    /// dropped.
    pub fn row_ranges(&self, members: impl IntoIterator<Item = Vec<u8>>) -> Vec<KeyRange> {
        match self {
            Self::Every => vec![whole_range()],
            Self::Named { .. } => self.with_members(members).iter().map(|place| place_rows(place)).collect(),
        }
    }

    /// The explicit places together with the family members the `places` index names; empty where every place is
    /// sought, which names no closed set of places.
    pub fn with_members(&self, members: impl IntoIterator<Item = Vec<u8>>) -> BTreeSet<Vec<u8>> {
        match self {
            Self::Every => BTreeSet::new(),
            Self::Named { places, families } => {
                let mut selected = places.clone();
                selected.extend(members.into_iter().filter(|place| families.iter().any(|prefix| place.starts_with(prefix))));
                selected
            }
        }
    }

    /// The `expires` index ranges holding every entry at the sought places whose expiry lies in `[from, to)`: those of each
    /// explicit place, each family's whole, and the whole index where every place is sought. A reader drops the entries of a
    /// range whose expiry lies outside ([`split_expires_key`]).
    pub fn expiry_ranges(&self, from: Option<i64>, to: Option<i64>) -> Vec<KeyRange> {
        match self {
            Self::Every => vec![whole_range()],
            Self::Named { places, families } => places.iter().map(|place| expiring_at(place, from, to))
                .chain(families.iter().map(|family| prefix_entries(family)))
                .collect(),
        }
    }

    /// The `changes` index ranges holding every change at the sought places after `since`: each explicit place's from
    /// `since + 1`, each family's whole, and the whole index where every place is sought. A reader drops the entries of
    /// a range at or below `since` ([`split_changes_key`]).
    pub fn change_ranges(&self, since: u64) -> Vec<KeyRange> {
        match self {
            Self::Every => vec![whole_range()],
            Self::Named { places, families } => places.iter().map(|place| changed_after(place, since))
                .chain(families.iter().map(|family| prefix_entries(family)))
                .collect(),
        }
    }

    /// As [`Self::change_ranges`], borrowing `predicate`'s place sets directly without cloning them.
    pub fn change_ranges_of(predicate: &Predicate, since: u64) -> Vec<KeyRange> {
        if predicate.every_place() {
            return vec![whole_range()];
        }
        let mut out = Vec::with_capacity(predicate.partition_in.len() + predicate.partition_prefixes.len());
        for place in &predicate.partition_in {
            out.push(changed_after(place, since));
        }
        for family in &predicate.partition_prefixes {
            out.push(prefix_entries(family));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sections::index_seek::place_entries;
    use rtdb_read::filter::ValidSelect;
    use rtdb_typed_index::seek::{Step, digest_entries_at, changes_key, entry_row, unit_row};
    use rtdb_read::filter::sought::Posting;
    use rtdb_storage_encoding::{index_key::KeySpan, row_key::row_key};

    fn within(range: &KeyRange, key: &[u8]) -> bool { KeySpan::of(range).holds(key) }

    #[test]
    fn a_place_range_holds_only_its_own_place() {
        let place = place_entries(b"a\0b");
        assert!(within(&place, &changes_key(b"a\0b", 7, b"id")));
        assert!(!within(&place, &changes_key(b"a\0bc", 7, b"id")));
        assert!(!within(&place, &changes_key(b"a", 7, b"id")));
        let rows = place_rows(b"home");
        assert!(within(&rows, &row_key(b"home", b"x")));
        assert!(!within(&rows, &row_key(b"homes", b"x")));
    }

    #[test]
    fn an_ordered_place_round_trips_and_a_changes_key_names_its_place_position_and_id() {
        for place in [b"".as_slice(), b"\0", b"a\0\0b", b"\xff\0"] {
            let key = changes_key(place, 42, b"row");
            assert_eq!(split_changes_key(&key), Some((place.to_vec(), 42, b"row".as_slice())));
            assert_eq!(entry_row(&key, 8), Some(row_key(place, b"row")));
        }
    }

    #[test]
    fn puts_deletes_and_erasures_post_the_same_identity_at_the_batch_position() {
        let table = TableName::new("app", "t").unwrap();
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"a\0b".to_vec(), suffix: vec![0, 255] }, valid: Default::default(), expires: Some(50),
            units: BTreeSet::from([vec![7]]), columns: Default::default(),
        };
        let position = 0x0102_0304_fafb_fcfd_u64;
        let expected = Entry::Put {
            index: Index::Changes.of(&table),
            key: [b"a\0\xffb\0\x01".as_slice(), &position.to_be_bytes(), &row.key.suffix].concat(),
            row: row.key(), place: row.key.prefix.clone(),
        };
        let begin = || RowBatch::<&str, (), ()>::new(position);
        let entries = |batch: RowBatch<&'static str, (), ()>, edited: &str| {
            let mut steps = batch.into_steps().into_iter();
            let Some(Step::Row(changed, edit, ())) = steps.next() else { panic!("the row leads its entries") };
            assert_eq!((changed.into_parts(), edit), ((table.clone(), row.key()), edited));
            steps.map(|step| match step { Step::Entry(entry, ()) => entry, _ => panic!("one row changes") }).collect::<Vec<_>>()
        };
        let put = entries(put_row(begin(), &table, &row, "put", ()).unwrap(), "put");
        assert_eq!(put.len(), 4);
        assert_eq!(put[1], expected);
        for erased in [false, true] {
            let removed = entries(remove_row(begin(), &table, &row.key(), erased, &row.units, "remove", ()).unwrap(), "remove");
            assert_eq!(removed.len(), 2);
            assert_eq!(removed[0], expected);
            assert!(remove_row(begin(), &table, &[], erased, &row.units, "remove", ()).is_none());
        }
    }

    #[test]
    fn a_unit_range_holds_its_unit_entries_and_not_a_longer_unit_sharing_its_bytes() {
        let unit = unit_entries(b"u1");
        assert!(within(&unit, &units_key(b"u1", &row_key(b"home", b"a"))));
        assert!(!within(&unit, &units_key(b"u12", &row_key(b"home", b"a"))));
        assert!(!within(&unit, &units_key(b"u", &row_key(b"1home", b"a"))));
    }

    #[test]
    fn a_units_entry_holds_no_plaintext_unit_and_its_digest_alone_seeks_it() {
        let key = row_key(b"home", b"a");
        let entry = units_key(b"subject-7", &key);
        assert!(!entry.windows(b"subject-7".len()).any(|window| window == b"subject-7"), "the entry names the unit by digest");
        let digest = KeyId::of(b"subject-7").0;
        assert_eq!(digest_entries(&digest), unit_entries(b"subject-7"), "a ledger digest seeks what the unit seeks");
        assert!(within(&digest_entries(&digest), &entry));
        assert!(!within(&digest_entries(&KeyId::of(b"subject-8").0), &entry), "another unit's digest");
        assert_eq!(unit_row(&entry), Some(key));
    }

    #[test]
    fn family_members_join_explicit_places_and_a_stray_entry_is_dropped() {
        let seeks = PartitionSeeks::Named { places: [b"solo".to_vec()].into(), families: [b"t".to_vec()].into() };
        let places = seeks.with_members([b"t".to_vec(), b"t\0a".to_vec(), b"u\0a".to_vec()]);
        assert_eq!(places, [b"solo".to_vec(), b"t".to_vec(), b"t\0a".to_vec()].into());
    }

    #[test]
    fn every_place_seeks_the_whole_table_and_the_whole_change_index_once() {
        let seeks = PartitionSeeks::of(&Predicate {
            table: TableName::new("app", "t").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            valid: ValidSelect::All, filter: None,
        });
        assert_eq!(seeks, PartitionSeeks::Every);
        assert!(seeks.family_ranges().is_empty());
        assert_eq!(seeks.row_ranges([b"t\0a".to_vec()]), vec![whole_range()]);
        assert_eq!(seeks.change_ranges(5), vec![whole_range()]);
        for key in [row_key(b"", b"a"), row_key(b"t\0a", b"z"), row_key(b"\xff", b"\xff")] {
            assert!(within(&whole_range(), &key));
        }
    }

    #[test]
    fn the_entries_of_a_unit_at_a_place_hold_no_row_of_another_place() {
        // In the order of their storage keys, which is not the order of their names.
        let places: [&[u8]; 6] = [b"", b"a", b"\xff", b"a\0", b"ab", b"a\0b"];
        let ranges = digest_entries_at(&Posting(b"u1".to_vec()).digest(), &places.iter().map(|place| place.to_vec()).collect()).unwrap();
        assert_eq!(ranges.len(), places.len());
        assert!(ranges.is_sorted());
        for (range, at) in ranges.iter().zip(places) {
            for place in places {
                for id in [b"".as_slice(), b"a", b"\0b", b"\xff"] {
                    assert_eq!(within(range, &units_key(b"u1", &row_key(place, id))), place == at);
                    assert!(!within(range, &units_key(b"u2", &row_key(place, id))));
                }
            }
        }
        assert_eq!(digest_entries_at(&Posting(b"u1".to_vec()).digest(), &BTreeSet::new()), Some(Vec::new()));
        assert_eq!(digest_entries_at(&Posting(b"u1".to_vec()).digest(), &[vec![0; 65536]].into()), None);
        assert_eq!(rtdb_typed_index::seek::reach::unit_ranges(&[0; 32], &[b"ab".as_slice(), b"a"]), None, "a page can't go on over ranges out of their order");
        assert_eq!(rtdb_typed_index::seek::reach::unit_ranges(&[0; 32], &[b"a".as_slice(), b"a"]), None);
    }

    #[test]
    fn a_units_entry_names_its_row() {
        for (unit, key) in [(b"u1".as_slice(), row_key(b"home", b"a")), (b"", row_key(b"t\0a", b"\0")), (b"\0\xff", row_key(b"", b"x"))] {
            assert_eq!(unit_row(&units_key(unit, &key)), Some(key.clone()));
            assert!(within(&unit_entries(unit), &units_key(unit, &key)));
        }
    }
}
