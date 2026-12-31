//! The fixed indexes of a typed table: the keys that a row write posts and the ranges that a read seeks.

use std::collections::BTreeSet;

use rtdb_domain::typed_tables::UNITS_SUFFIX;
use rtdb_storage_encoding::index_key::KeyRange;
use rtdb_storage_encoding::id::TableRef;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keys;
pub use keys::{entry_row, places_key, posted_key, row_point, split_expires_key, unit_row, whole_range};
use rtdb_schema::model::TableName;

/// One index a typed table keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Index {
    Places,
    Units,
    Expires,
    Changes,
}

impl Index {
    pub const ALL: [Self; 4] = [Self::Places, Self::Units, Self::Expires, Self::Changes];

    pub fn suffix(self) -> &'static str {
        match self {
            Self::Places => "places",
            Self::Units => UNITS_SUFFIX,
            Self::Expires => "expires",
            Self::Changes => "changes",
        }
    }

    /// The ordinary table holding this index of `table`. A declared name never holds `$`, so no typed table collides.
    pub fn of(self, table: &TableName) -> TableRef {
        let suffix = self.suffix();
        let mut name = String::with_capacity(table.name.len() + 1 + suffix.len());
        name.push_str(&table.name);
        name.push('$');
        name.push_str(suffix);
        TableRef { schema: table.schema.clone(), table: name }
    }

    /// The index that `table` holds and the typed table it indexes, the inverse of [`Self::of`]. `None` for any other table.
    pub fn named(table: &TableRef) -> Option<(Self, TableName)> {
        let (name, suffix) = table.table.rsplit_once('$')?;
        let index = Self::ALL.into_iter().find(|index| index.suffix() == suffix)?;
        Some((index, TableName::new(&table.schema, name)?))
    }

    /// The storage key of the row that the entry at `key` names. A `places` entry stands for every row of its place, so its
    /// key names none.
    pub fn row_of(self, key: &[u8]) -> Option<Vec<u8>> {
        match self {
            Self::Places => None,
            Self::Units => unit_row(key),
            Self::Expires | Self::Changes => entry_row(key, 8),
        }
    }
}

/// The cell of an index entry naming the row's storage key.
pub const ROW_CELL: &str = "row";

/// The `units` entries under `digest` on the rows at `places`, one range for each place in the order of their keys: every such
/// entry, and none of a row at another place ([`reach::unit_ranges`]). `None` for a place that no storage key can name.
pub fn digest_entries_at(digest: &[u8; 32], places: &BTreeSet<Vec<u8>>) -> Option<Vec<KeyRange>> {
    let mut places: Vec<&[u8]> = places.iter().map(Vec::as_slice).collect();
    // A storage key begins with the length of its place.
    places.sort_unstable_by_key(|place| (place.len(), *place));
    reach::unit_ranges(digest, &places)
}

/// The `units` entries of the unit whose digest is `digest`: what a database seeks for a unit an erase ledger entry
/// names, holding no plaintext unit.
pub fn digest_entries(digest: &[u8; 32]) -> KeyRange { prefixed(digest.to_vec()) }

/// The typed table whose `expires` index has this storage name.
pub fn expiry_table(index: &TableRef) -> Option<TableName> {
    let (name, suffix) = index.table.rsplit_once('$')?;
    if suffix != Index::Expires.suffix() { return None; }
    TableName::new(&index.schema, name)
}

pub mod posting;
pub mod reach;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod row_postings;
pub use posting::{ChangedRow, Step, changes_key};
pub use reach::{changed_after, expiring_at, prefix_entries};
pub use row_postings::expires_key;
use reach::prefixed;

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::{index_key::{KeySpan, ordered_component}, row_key::row_key};

    fn within(range: &KeyRange, key: &[u8]) -> bool { KeySpan::of(range).holds(key) }

    #[test]
    fn a_unit_posting_needs_a_key_after_the_digest() {
        let digest = [7; 32];
        assert_eq!(unit_row(&digest), None);
        let entry = posted_key(&digest, b"\0row");
        assert_eq!(&entry[..32], &digest);
        assert_eq!(unit_row(&entry), Some(b"\0row".to_vec()));
        assert_eq!(whole_range(), (Vec::new(), Vec::new()));
    }

    #[test]
    fn entry_rows_skip_only_the_stamp_and_reject_a_truncated_stamp() {
        let key = changes_key(b"a\0b", 9, b"\0id");
        assert_eq!(entry_row(&key, 8), Some(row_key(b"a\0b", b"\0id")));
        assert_eq!(entry_row(&key, 0), Some(key.clone()));
        let no_id = expires_key(b"x", -7, b"");
        assert_eq!(entry_row(&no_id, 8), Some(row_key(b"x", b"")));
        assert_eq!(entry_row(&no_id, 9), None);
        assert_eq!(entry_row(b"x\0\x02abcdefgh", 8), None);
    }

    #[test]
    fn expiry_preserves_the_escaped_place_signed_instant_and_opaque_id() {
        let place = b"a\0b";
        assert_eq!(places_key(place), b"a\0\xffb\0\x01");
        for at in [i64::MIN, -1, 0, i64::MAX] {
            let entry = expires_key(place, at, b"\0id");
            assert_eq!(split_expires_key(&entry), Some((place.to_vec(), at, &b"\0id"[..])));
            assert_eq!(split_expires_key(&entry[..places_key(place).len() + 7]), None);
        }
        assert_eq!(split_expires_key(b"a\0\x02abcdefgh"), None);
    }

    #[test]
    fn a_row_point_excludes_the_shortest_extension_of_its_key() {
        let point = row_point(b"a\0b");
        assert!(within(&point, b"a\0b"));
        assert!(!within(&point, b"a\0b\0"));
    }

    #[test]
    fn a_partition_prefix_includes_all_binary_extensions() {
        let family = prefix_entries(b"tenant");
        assert!(within(&family, &ordered_component(b"tenant")));
        assert!(within(&family, &ordered_component(b"tenant\0a")));
        assert!(within(&family, &ordered_component(b"tenant\0a\0b")));
        assert!(within(&family, &ordered_component(b"tenantx")));
        assert!(!within(&family, &ordered_component(b"tenan")));
        assert!(within(&family, &ordered_component(b"tenant\x01")));
        let binary = prefix_entries(b"te\0n");
        assert!(within(&binary, &ordered_component(b"te\0nant")));
        assert!(!within(&binary, &ordered_component(b"te\0m")));
        assert!(within(&prefix_entries(b"\xff"), &ordered_component(b"\xff\xff")));
    }

    #[test]
    fn point_range_excludes_even_the_shortest_extension() {
        let key = row_key(b"p", b"a");
        let range = row_point(&key);
        assert!(within(&range, &key));
        assert_eq!(range.1, row_key(b"p", b"a\0"));
        assert!(!within(&range, &range.1));
    }

    #[test]
    fn changes_after_a_basis_exclude_the_basis_and_earlier_batches() {
        let after = changed_after(b"home", 5);
        assert!(!within(&after, &changes_key(b"home", 5, b"a")));
        assert!(within(&after, &changes_key(b"home", 6, b"a")));
        assert!(within(&after, &changes_key(b"home", u64::MAX, b"a")));
        assert!(!within(&after, &changes_key(b"other", 9, b"a")));
    }

    #[test]
    fn expiry_keys_order_by_instant_within_a_place_and_an_expiry_range_bounds_them() {
        assert!(expires_key(b"p", -5, b"a") < expires_key(b"p", 3, b"a"));
        assert!(expires_key(b"p", 3, b"z") < expires_key(b"p", 4, b"a"));
        let range = expiring_at(b"p", Some(10), Some(20));
        assert!(!within(&range, &expires_key(b"p", 9, b"a")));
        assert!(within(&range, &expires_key(b"p", 10, b"a")));
        assert!(within(&range, &expires_key(b"p", 19, b"a")));
        assert!(!within(&range, &expires_key(b"p", 20, b"a")));
        assert!(!within(&range, &expires_key(b"q", 15, b"a")));
    }
}
