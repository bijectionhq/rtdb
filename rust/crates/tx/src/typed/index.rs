//! The indexes a typed table keeps beside its rows, so that guards, erasure by unit, expiry and reads seek the rows
//! they name instead of scanning the table (`dev/doc/typed-tables.adoc`).
//!
//! A row's storage key leads with its place ([`row_key`]), so the rows of one explicit place are one key range of the
//! table itself.
//! Four index tables sit beside each typed table, each an ordinary table whose binary entity ids are ordered keys:
//!
//! * `places`: one entry per place that ever held a row, keyed by the place's ordered form, so that a place family
//!   names a key range of member places.
//! * `units`: one entry per unit and row that ever carried it, keyed by the unit then the row's storage key.
//!   Erasing a unit erases its entries.
//! * `expires`: one entry per row version with a lifetime, keyed by its place, its expiry and its id.
//! * `changes`: one entry per row a batch wrote, deleted or erased, keyed by its place, the batch's position and its
//!   id; an `unchanged` guard reads the entries of its places after its basis.
//!
//! The ordered form of a place escapes each zero byte as `00 FF` and ends with `00 01`, so the members of a family
//! (the places whose bytes up to the first zero byte are the family) are the keys from `family ‖ 00` to `family ‖ 01`.

use std::collections::BTreeSet;

use rtdb_value::id::TableRef;

use super::{
    filter::{Column, Compare, Filter, Predicate},
    model::{Row, TableName, Value, family_of, row_key, split_key},
};

/// One index a typed table keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Index {
    Places,
    Units,
    Expires,
    Changes,
}

impl Index {
    pub const ALL: [Self; 4] = [Self::Places, Self::Units, Self::Expires, Self::Changes];

    fn suffix(self) -> &'static str {
        match self {
            Self::Places => "places",
            Self::Units => "units",
            Self::Expires => "expires",
            Self::Changes => "changes",
        }
    }

    /// The ordinary table holding this index of `table`. A declared name never holds `$`, so no typed table collides.
    pub fn of(self, table: &TableName) -> TableRef { TableRef::new(&table.schema, &format!("{}${}", table.name, self.suffix())) }
}

/// The cell of an index entry naming the row's storage key.
pub const ROW_CELL: &str = "row";

/// A place's ordered form: zero bytes escaped as `00 FF`, ended by `00 01`.
pub fn ordered_place(place: &[u8]) -> Vec<u8> {
    let mut ordered = Vec::with_capacity(place.len() + 2);
    for byte in place {
        ordered.push(*byte);
        if *byte == 0 { ordered.push(0xFF); }
    }
    ordered.extend_from_slice(&[0, 1]);
    ordered
}

/// The place an ordered form names, and what follows it in the key.
pub fn split_ordered_place(key: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let mut place = Vec::new();
    let mut index = 0;
    while index < key.len() {
        match (key[index], key.get(index + 1)) {
            (0, Some(0xFF)) => { place.push(0); index += 2; }
            (0, Some(1)) => return Some((place, &key[index + 2..])),
            (0, _) => return None,
            (byte, _) => { place.push(byte); index += 1; }
        }
    }
    None
}

/// The least key above every key `prefix` begins: empty where none is, which a range reads as unbounded.
pub fn successor(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return end;
        }
    }
    Vec::new()
}

/// A key range `[lo, hi)`; an empty `hi` is unbounded.
pub type KeyRange = (Vec<u8>, Vec<u8>);

/// The keys of a typed table's rows at `place`.
pub fn place_rows(place: &[u8]) -> KeyRange {
    let prefix = row_key(place, &[]);
    let end = successor(&prefix);
    (prefix, end)
}

/// The keys of an index led by the ordered form of `place`.
pub fn place_entries(place: &[u8]) -> KeyRange {
    let prefix = ordered_place(place);
    let end = successor(&prefix);
    (prefix, end)
}

/// The keys of an index led by the ordered form of any member of `family`, the family's own place included.
pub fn family_entries(family: &[u8]) -> KeyRange {
    let mut lo = family.to_vec();
    lo.push(0);
    let mut hi = family.to_vec();
    hi.push(1);
    (lo, hi)
}

/// The `places` entry of `place`.
pub fn places_key(place: &[u8]) -> Vec<u8> { ordered_place(place) }

fn unit_prefix(unit: &[u8]) -> Vec<u8> {
    let length = u16::try_from(unit.len()).unwrap_or(u16::MAX);
    [length.to_be_bytes().as_slice(), unit].concat()
}

/// The `units` entry of `unit` on the row at storage key `key`.
pub fn units_key(unit: &[u8], key: &[u8]) -> Vec<u8> { [unit_prefix(unit).as_slice(), key].concat() }

/// The `units` entries of `unit`.
pub fn unit_entries(unit: &[u8]) -> KeyRange {
    let prefix = unit_prefix(unit);
    let end = successor(&prefix);
    (prefix, end)
}

/// A signed instant as eight bytes ordered as the instants are.
fn ordered_instant(micros: i64) -> [u8; 8] { ((micros as u64) ^ (1 << 63)).to_be_bytes() }

/// The `expires` entry of the row `id` at `place` expiring at `expires`.
pub fn expires_key(place: &[u8], expires: i64, id: &[u8]) -> Vec<u8> {
    [ordered_place(place).as_slice(), &ordered_instant(expires), id].concat()
}

/// The `expires` entries at `place` whose expiry lies in `[from, to)`, either end open where `None`.
pub fn expiring_at(place: &[u8], from: Option<i64>, to: Option<i64>) -> KeyRange {
    let prefix = ordered_place(place);
    let lo = [prefix.as_slice(), &ordered_instant(from.unwrap_or(i64::MIN))].concat();
    let hi = match to {
        Some(to) => [prefix.as_slice(), &ordered_instant(to)].concat(),
        None => successor(&prefix),
    };
    (lo, hi)
}

/// The `changes` entry of the row `id` at `place` for the batch at `position`.
pub fn changes_key(place: &[u8], position: u64, id: &[u8]) -> Vec<u8> {
    [ordered_place(place).as_slice(), &position.to_be_bytes(), id].concat()
}

/// The `changes` entries at `place` of the batches after `since`.
pub fn changed_after(place: &[u8], since: u64) -> KeyRange {
    let prefix = ordered_place(place);
    let lo = [prefix.as_slice(), &since.saturating_add(1).to_be_bytes()].concat();
    let end = successor(&prefix);
    (lo, end)
}

/// The place, the batch position and the row id a `changes` entry names.
pub fn split_changes_key(key: &[u8]) -> Option<(Vec<u8>, u64, &[u8])> {
    let (place, rest) = split_ordered_place(key)?;
    let position = u64::from_be_bytes(rest.get(..8)?.try_into().ok()?);
    Some((place, position, &rest[8..]))
}

/// The storage key of the row a `changes` or `expires` entry at `key` names: its ordered place, then `skip` bytes, then
/// the id.
pub fn entry_row(key: &[u8], skip: usize) -> Option<Vec<u8>> {
    let (place, rest) = split_ordered_place(key)?;
    Some(row_key(&place, rest.get(skip..)?))
}

/// One index entry a batch writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entry {
    /// Puts the entry at `key` of `index`, naming the row at storage key `row`.
    Put { index: TableRef, key: Vec<u8>, row: Vec<u8> },
    /// Erases the entry at `key` of `index`.
    Erase { index: TableRef, key: Vec<u8> },
}

/// The entries a put of `row` into `table` by the batch at `position` writes.
pub fn put_entries(table: &TableName, row: &Row, position: u64) -> Vec<Entry> {
    let key = row.key();
    let put = |index: Index, entry: Vec<u8>| Entry::Put { index: index.of(table), key: entry, row: key.clone() };
    let mut entries = vec![put(Index::Places, places_key(&row.place)), put(Index::Changes, changes_key(&row.place, position, &row.id))];
    entries.extend(row.units.iter().map(|unit| put(Index::Units, units_key(unit, &key))));
    if let Some(expires) = row.expires {
        entries.push(put(Index::Expires, expires_key(&row.place, expires, &row.id)));
    }
    entries
}

/// The entries a delete (`erased` false) or an erase (`erased` true) of the row at storage key `key` writes: its change,
/// and for an erase, the end of every `units` entry of the erased `units` the row carried.
pub fn removal_entries(table: &TableName, key: &[u8], position: u64, erased: bool, units: &BTreeSet<Vec<u8>>) -> Vec<Entry> {
    let Some((place, id)) = split_key(key) else { return Vec::new() };
    let mut entries = vec![Entry::Put { index: Index::Changes.of(table), key: changes_key(place, position, id), row: key.to_vec() }];
    if erased {
        entries.extend(units.iter().map(|unit| Entry::Erase { index: Index::Units.of(table), key: units_key(unit, key) }));
    }
    entries
}

/// Where a predicate's rows are sought: each explicit place's own key range, and each family's members, read from the
/// `places` index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaceSeeks {
    pub places: BTreeSet<Vec<u8>>,
    pub families: BTreeSet<Vec<u8>>,
}

impl PlaceSeeks {
    pub fn of(predicate: &Predicate) -> Self {
        Self { places: predicate.places.clone(), families: predicate.families.clone() }
    }

    /// The explicit places together with the family members the `places` index names: whatever it names beyond a
    /// family's members is dropped.
    pub fn with_members(&self, members: impl IntoIterator<Item = Vec<u8>>) -> BTreeSet<Vec<u8>> {
        let mut places = self.places.clone();
        places.extend(members.into_iter().filter(|place| self.families.contains(family_of(place))));
        places
    }
}

/// The expiry range `[from, to)` a filter's top-level conjunction bounds `_expires` to, when it bounds it above: the
/// rows outside it never match, so an `expires` seek finds every row it can match.
pub fn expiry_range(filter: &Filter) -> Option<(Option<i64>, i64)> {
    let terms: &[Filter] = match filter {
        Filter::And(terms) => terms,
        other => std::slice::from_ref(other),
    };
    let mut from: Option<i64> = None;
    let mut to: Option<i64> = None;
    for term in terms {
        let Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(at) } = term else { continue };
        let (lower, upper) = match op {
            Compare::Gt => (at.checked_add(1), None),
            Compare::Ge => (Some(*at), None),
            Compare::Lt => (None, Some(*at)),
            Compare::Le => (None, Some(at.saturating_add(1))),
            Compare::Eq => (Some(*at), Some(at.saturating_add(1))),
            Compare::Ne => (None, None),
        };
        if let Some(lower) = lower { from = Some(from.map_or(lower, |from| from.max(lower))); }
        if let Some(upper) = upper { to = Some(to.map_or(upper, |to| to.min(upper))); }
    }
    to.map(|to| (from, to))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn within((lo, hi): &KeyRange, key: &[u8]) -> bool { key >= lo.as_slice() && (hi.is_empty() || key < hi.as_slice()) }

    #[test]
    fn a_family_range_holds_its_root_and_members_and_no_other_place() {
        let family = family_entries(b"tenant");
        assert!(within(&family, &ordered_place(b"tenant")));
        assert!(within(&family, &ordered_place(b"tenant\0a")));
        assert!(within(&family, &ordered_place(b"tenant\0a\0b")));
        assert!(!within(&family, &ordered_place(b"tenantx")));
        assert!(!within(&family, &ordered_place(b"tenan")));
        assert!(!within(&family, &ordered_place(b"tenant\x01")));
    }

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
    fn changes_after_a_basis_exclude_the_basis_and_earlier_batches() {
        let after = changed_after(b"home", 5);
        assert!(!within(&after, &changes_key(b"home", 5, b"a")));
        assert!(within(&after, &changes_key(b"home", 6, b"a")));
        assert!(within(&after, &changes_key(b"home", u64::MAX, b"a")));
        assert!(!within(&after, &changes_key(b"other", 9, b"a")));
    }

    #[test]
    fn a_unit_range_holds_its_unit_entries_and_not_a_longer_unit_sharing_its_bytes() {
        let unit = unit_entries(b"u1");
        assert!(within(&unit, &units_key(b"u1", &row_key(b"home", b"a"))));
        assert!(!within(&unit, &units_key(b"u12", &row_key(b"home", b"a"))));
        assert!(!within(&unit, &units_key(b"u", &row_key(b"1home", b"a"))));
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
    fn an_expiry_bounded_above_by_the_filter_selects_an_expires_seek() {
        let compare = |op, at| Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(at) };
        let between = Filter::And(vec![compare(Compare::Gt, 100), compare(Compare::Le, 200)]);
        assert_eq!(expiry_range(&between), Some((Some(101), 201)));
        assert_eq!(expiry_range(&compare(Compare::Gt, 100)), None, "an expiry unbounded above seeks the place");
        assert_eq!(expiry_range(&Filter::Or(vec![compare(Compare::Lt, 5)])), None, "only the top-level conjunction bounds");
    }

    #[test]
    fn family_members_join_explicit_places_and_a_stray_entry_is_dropped() {
        let seeks = PlaceSeeks { places: [b"solo".to_vec()].into(), families: [b"t".to_vec()].into() };
        let places = seeks.with_members([b"t".to_vec(), b"t\0a".to_vec(), b"u\0a".to_vec()]);
        assert_eq!(places, [b"solo".to_vec(), b"t".to_vec(), b"t\0a".to_vec()].into());
    }
}
