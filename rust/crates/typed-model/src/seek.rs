use crate::model::IndexValue;
use std::collections::BTreeSet;

use rtdb_domain::typed_tables::UNITS_SUFFIX;
use rtdb_storage_encoding::index_key::{ordered_field, ordered_component, skip_ordered_component, split_ordered_component, successor, KeyRange, KeySpan};
use rtdb_storage_encoding::signed_word::split_instant;
use rtdb_storage_encoding::row_key::{row_key, split_key};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use {
    rtdb_storage_encoding::{index_key::ordered_spec, row_key::{one_row, row_key_spec}},
    rtdb_value::big_endian,
    rtdb_storage_encoding::signed_word::signed_spec,
    vstd::prelude::*,
};
use serde::{Deserialize, Serialize};
use rtdb_storage_encoding::id::TableRef;

use rtdb_storage_encoding::key_id::KeyId;

pub use super::filter::needs::conjuncts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod prefix;
use prefix::consumed;
use super::{filter::{Column, Compare, Filter}, model::{Row, TableName, Value}};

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
    pub fn of(self, table: &TableName) -> TableRef { TableRef::new(&table.schema, &format!("{}${}", table.name, self.suffix())) }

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

/// The `places` entry of `place`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    ensures out@ == ordered_spec(place@),
))]
pub fn places_key(place: &[u8]) -> Vec<u8> { ordered_component(place) }

/// The `units` entry of the unit whose digest is `digest` on the row at storage key `key`.
pub fn posted_key(digest: &[u8; 32], key: &[u8]) -> Vec<u8> { crate::key_span::unit_entry(digest, key) }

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

/// The storage key of the row a `units` entry names: the key after the entry's unit digest.
pub fn unit_row(entry: &[u8]) -> Option<Vec<u8>> { crate::key_span::entry_row(entry) }

/// A unit that a row carries, whose `units` entries name the row by the unit's digest, at every place at once.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Posting(pub Vec<u8>);

impl Posting {
    pub fn digest(&self) -> [u8; 32] { KeyId::of(&self.0).0 }

    /// The entries that name the rows carrying this.
    pub fn entries(&self) -> KeyRange { digest_entries(&self.digest()) }

    /// [`Self::entries`] on the rows at `places` ([`digest_entries_at`]).
    pub fn entries_at(&self, places: &BTreeSet<Vec<u8>>) -> Option<Vec<KeyRange>> { digest_entries_at(&self.digest(), places) }

    /// The entry on the row at storage key `key`.
    pub fn entry(&self, key: &[u8]) -> Vec<u8> { posted_key(&self.digest(), key) }

    /// Whether `row` of `table` carries this.
    pub fn is_on(&self, table: &TableName, row: &Row) -> bool { row.units.contains(&self.0) }
}

/// The unit that a top-level conjunct of `filter` requires: every row the filter admits carries it, so a seek of
/// its `units` entries finds every row the filter can match, at every place.
/// Where several conjuncts each require one, the first is sought and the filter applies the rest.
pub fn sought_posting(filter: &Filter) -> Option<Posting> {
    conjuncts(filter).into_iter().find_map(|term| match term {
        Filter::Contains { column: Column::Units, value: Value::Binary(unit) } => Some(Posting(unit.clone())),
        _ => None,
    })
}

/// Every key: the whole of a table or an index as one range.
pub fn whole_range() -> KeyRange { (Vec::new(), Vec::new()) }

/// The place, the expiry and the row id an `expires` entry names ([`expires_key`]).
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    ensures
        out matches Some((place, instant, id)) ==>
            key@ == row_key_spec(place@, big_endian::bytes(signed_spec(instant)) + id@),
        out is None ==> forall|place: Seq<u8>, tail: Seq<u8>|
            key@ == #[trigger] row_key_spec(place, tail) ==> tail.len() < 8,
))]
pub fn split_expires_key(key: &[u8]) -> Option<(Vec<u8>, i64, &[u8])> {
    let (place, rest) = split_key(key)?;
    let Some((instant, id)) = split_instant(rest) else {
        #[cfg(all(verus_keep_ghost, feature = "verus"))]
        proof! {
            assert forall|p: Seq<u8>, tail: Seq<u8>| key@ == #[trigger] row_key_spec(p, tail)
                implies tail.len() < 8 by {
                one_row(place@, rest@, p, tail);
            }
        }
        return None;
    };
    Some((place, instant, id))
}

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
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod term;
pub use posting::{ChangedRow, Step, changes_key};
pub use reach::{changed_after, expiring_at, prefix_entries};
pub use row_postings::expires_key;
use reach::prefixed;

/// The storage key of the row a `changes` or `expires` entry at `key` names: its ordered place, then `skip` bytes, then
/// the id.
pub fn entry_row(key: &[u8], skip: usize) -> Option<Vec<u8>> {
    let (place, rest) = split_ordered_component(key)?;
    Some(row_key(&place, rest.get(skip..)?))
}

/// The expiry range `[from, to)` a filter's top-level conjunction bounds `_expires` to, when it requires a timestamp: the
/// rows outside it never match, so an `expires` seek finds every row it can match.
pub fn expiry_range(filter: &Filter) -> Option<(Option<i64>, Option<i64>)> {
    let terms: Vec<(Compare, i64)> = conjuncts(filter).into_iter().filter_map(|term| match term {
        Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(at) } => Some((*op, *at)),
        _ => None,
    }).collect();
    term::expiry_window(&terms)
}

pub struct AggregatePrefix<'a> {
    pub key: &'a [u8],
    pub fields: std::collections::BTreeMap<String, Value>,
    pub id: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AggregateFields {
    pub columns: Vec<String>,
    pub id: bool,
}

impl AggregateFields {
    pub fn width(&self) -> usize { self.columns.len() }

    pub fn prefix<'a>(&self, entry: &'a [u8]) -> Option<AggregatePrefix<'a>> {
        aggregate_prefix(entry, &self.columns, self.id)
    }
}

pub fn aggregate_prefix<'a>(entry: &'a [u8], columns: &[String], includes_id: bool) -> Option<AggregatePrefix<'a>> {
    let mut rest = skip_ordered_component(entry)?;
    let mut fields = std::collections::BTreeMap::new();
    for column in columns {
        let (value, end) = super::index_projection::ordered_value(rest)?;
        fields.insert(column.clone(), value);
        rest = end;
    }
    let id = if includes_id {
        let (id, end) = split_ordered_component(rest)?;
        rest = end;
        Some(id)
    } else { None };
    Some(AggregatePrefix { key: consumed(entry, rest)?, fields, id })
}

impl AggregatePrefix<'_> {
    pub fn matches(&self, filter: &Filter) -> bool {
        use std::borrow::Cow;
        filter.matches_columns(&|column| match column {
            Column::Id => Cow::Owned(self.id.as_ref().map_or(Value::Null, |id| Value::Id(id.clone()))),
            Column::Field(name) => Cow::Borrowed(self.fields.get(name).unwrap_or(&Value::Null)),
            #[allow(clippy::unreachable, reason = "`aggregate_index` admits a filter only when these fields and the id cover it.")]
            _ => unreachable!("a covered aggregate observes only indexed fields and id"),
        })
    }
}

/// The entries at `place` whose leading indexed values are `prefix`.
pub fn ordered_prefix(place: &[u8], prefix: &[Value]) -> Option<KeyRange> {
    let lo = ordered_tuple_key(place, prefix)?;
    let hi = successor(&lo);
    Some((lo, hi))
}

/// The ordered place and indexed values, before the row identity or valid-time suffix.
pub fn ordered_tuple_key<'a>(place: &[u8], values: impl IntoIterator<Item = &'a Value>) -> Option<Vec<u8>> {
    let mut key = ordered_component(place);
    for value in values {
        if !ordered_field(&value.field(), &mut key) { return None; }
    }
    Some(key)
}

/// The storage keys of exactly the row at `key`: a point read as a key range.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    ensures out.0@ == key@, out.1@ == key@.push(0u8),
))]
pub fn row_point(key: &[u8]) -> KeyRange {
    (key.to_vec(), after_row(key))
}

pub(crate) use crate::key_span::after_row;

#[cfg(test)]
mod tests {
    use super::*;

    fn within(range: &KeyRange, key: &[u8]) -> bool { KeySpan::of(range).holds(key) }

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
    fn consumed_returns_the_prefix_before_the_unread_bytes() {
        let key = b"abcde";
        assert_eq!(consumed(key, b""), Some(key.as_slice()));
        assert_eq!(consumed(key, b"de"), Some(b"abc".as_slice()));
        assert_eq!(consumed(key, key), Some(b"".as_slice()));
        assert_eq!(consumed(key, b"abcdef"), None);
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

    #[test]
    fn expiry_comparisons_select_open_and_closed_index_ranges() {
        let compare = |op, at| Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(at) };
        let between = Filter::And(vec![compare(Compare::Gt, 100), compare(Compare::Le, 200)]);
        assert_eq!(expiry_range(&between), Some((Some(101), Some(201))));
        assert_eq!(expiry_range(&compare(Compare::Gt, 100)), Some((Some(101), None)));
        for op in [Compare::Le, Compare::Eq] {
            assert_eq!(expiry_range(&compare(op, i64::MAX)), Some(((op == Compare::Eq).then_some(i64::MAX), None)));
            assert!(matches!(expiry_range(&compare(op, i64::MAX - 1)), Some((_, Some(i64::MAX)))));
        }
        assert_eq!(expiry_range(&Filter::Or(vec![compare(Compare::Lt, 5)])), None, "only the top-level conjunction bounds");
    }

    #[test]
    fn a_seek_chosen_from_a_filter_holds_every_row_the_filter_selects() {
        let instants = [i64::MIN, -1, 0, 1, i64::MAX - 1, i64::MAX];
        let ops = [Compare::Eq, Compare::Ne, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge];
        let compares: Vec<_> = ops.iter().flat_map(|op| instants.iter().map(|at| {
            Filter::Compare { column: Column::Expires, op: *op, value: Value::Timestamp(*at) }
        })).collect();
        fn row(expires: Option<i64>, unit: &'static [u8]) -> impl Fn(&Column) -> Value {
            move |column| match column {
                Column::Expires => expires.map_or(Value::Null, Value::Timestamp),
                Column::Units => Value::List(vec![Value::Binary(b"u0".to_vec()), Value::Binary(unit.to_vec())]),
                _ => Value::Null,
            }
        }
        let unit = Filter::Contains { column: Column::Units, value: Value::Binary(b"u1".to_vec()) };
        for first in &compares {
            for second in &compares {
                let filter = Filter::And(vec![unit.clone(), first.clone(), second.clone()]);
                assert_eq!(sought_posting(&filter), Some(Posting(b"u1".to_vec())));
                assert!(!filter.matches_columns(&row(Some(0), b"u2")), "a row without the unit");
                assert!(!filter.matches_columns(&row(None, b"u1")), "a row without an expiry");
                for expires in instants.into_iter().filter(|at| filter.matches_columns(&row(Some(*at), b"u1"))) {
                    let Some((from, to)) = expiry_range(&filter) else { continue };
                    assert!(from.is_none_or(|from| from <= expires) && to.is_none_or(|to| expires < to), "{filter:?} selects {expires}");
                }
            }
        }
    }

    #[test]
    fn conjuncts_keep_their_order_over_empty_and_nested_groups() {
        let leaf = Filter::IsNull(Column::Id);
        let other = Filter::IsNull(Column::Field("x".into()));
        let filter = Filter::And(vec![
            Filter::And(vec![leaf.clone(), Filter::And(vec![])]),
            other.clone(),
            Filter::And(vec![leaf.clone()]),
        ]);
        assert_eq!(conjuncts(&filter), vec![&leaf, &other, &leaf]);
    }
}
