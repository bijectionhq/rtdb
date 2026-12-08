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
//!   A guard or read whose filter's top-level conjunction requires `_units` to contain a unit ([`sought_unit`]) seeks
//!   that unit's entries, at every place at once, instead of the rows at its places.
//! * `expires`: one entry per row version with a lifetime, keyed by its place, its expiry and its id.
//! * `changes`: one entry per row a batch wrote, deleted or erased, keyed by its place, the batch's position and its
//!   id; an `unchanged` guard reads the entries of its places after its basis.
//!
//! The ordered form of a place escapes each zero byte as `00 FF` and ends with `00 01`, so the members of a family
//! (the places whose bytes up to the first zero byte are the family) are the keys from `family ‖ 00` to `family ‖ 01`.
//!
//! A predicate naming no place and no family selects every place ([`Predicate::every_place`]): its rows are the table's
//! whole key range, and its changes the whole `changes` index, each one seek rather than one per place.
//!
//! Each declared ordered index ([`IndexKind::Ordered`]) is one more ordinary table beside the typed table
//! ([`ordered_of`]), declared with the table and dropped with it or with the index.
//! Its entries are keyed by the row's place, its indexed values, its id and a digest of the version's units
//! ([`ordered_key`]), so every seek of it stays inside the places it names.
//! A put writes the entry of the version it puts, and an erase by unit erases the entries of the versions it erases:
//! every version sharing such an entry's key carries the same units, so it is erased too.
//! A delete and a later put leave earlier entries in place, so an entry names a row that may no longer hold its values,
//! and a read through the index reads the named rows and applies its whole filter.
//! An index declared with its table holds an entry for every version ever put and is marked seekable ([`SEEKABLE`]);
//! one an evolving definition adds misses the rows put before it and is never sought.

use std::collections::BTreeSet;

use rtdb_format::place::{family_of, row_key, split_key};
use rtdb_value::id::TableRef;

use super::{
    filter::{Column, Compare, Filter, Predicate},
    model::{IndexKind, Row, TableDef, TableName, Value},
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

/// The storage key of the row a `units` entry names: the key after the entry's unit.
pub fn unit_row(entry: &[u8]) -> Option<Vec<u8>> {
    let length = usize::from(u16::from_be_bytes(entry.get(..2)?.try_into().ok()?));
    let key = entry.get(2 + length..)?;
    (!key.is_empty()).then(|| key.to_vec())
}

/// The unit a top-level conjunct of `filter` requires `_units` to contain: every row the filter admits carries it, so a
/// seek of that unit's `units` entries finds every row it can match, at every place.
/// Where several conjuncts each require one, the first is sought and the filter applies the rest.
pub fn sought_unit(filter: &Filter) -> Option<Vec<u8>> {
    let terms: &[Filter] = match filter {
        Filter::And(terms) => terms,
        other => std::slice::from_ref(other),
    };
    terms.iter().find_map(|term| match term {
        Filter::Contains { column: Column::Units, value: Value::Binary(unit) } => Some(unit.clone()),
        _ => None,
    })
}

/// Every key: the whole of a table or an index as one range.
pub fn whole_range() -> KeyRange { (Vec::new(), Vec::new()) }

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

/// Where a predicate's rows are sought: the whole table where it selects every place, and otherwise each explicit
/// place's own key range and each family's members, read from the `places` index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlaceSeeks {
    Every,
    Named { places: BTreeSet<Vec<u8>>, families: BTreeSet<Vec<u8>> },
}

impl PlaceSeeks {
    pub fn of(predicate: &Predicate) -> Self {
        if predicate.every_place() { return Self::Every; }
        Self::Named { places: predicate.places.clone(), families: predicate.families.clone() }
    }

    /// The `places` index ranges holding the members of each family; none where every place is sought.
    pub fn family_ranges(&self) -> Vec<KeyRange> {
        match self {
            Self::Every => Vec::new(),
            Self::Named { families, .. } => families.iter().map(|family| family_entries(family)).collect(),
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
                selected.extend(members.into_iter().filter(|place| families.contains(family_of(place))));
                selected
            }
        }
    }

    /// The `changes` index ranges holding every change at the sought places after `since`: each explicit place's from
    /// `since + 1`, each family's whole, and the whole index where every place is sought. A reader drops the entries of
    /// a range at or below `since` ([`split_changes_key`]).
    pub fn change_ranges(&self, since: u64) -> Vec<KeyRange> {
        match self {
            Self::Every => vec![whole_range()],
            Self::Named { places, families } => places.iter().map(|place| changed_after(place, since))
                .chain(families.iter().map(|family| family_entries(family)))
                .collect(),
        }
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

/// The ordinary table holding the entries of the declared ordered index `index` of `table`. A declared name never holds
/// `$`, so neither a typed table nor one of its fixed indexes ([`Index::of`]) collides with it.
pub fn ordered_of(table: &TableName, index: &str) -> TableRef { TableRef::new(&table.schema, &format!("{}$ix${index}", table.name)) }

/// The declared ordered indexes of `def`, by name and columns.
pub fn ordered_indexes(def: &TableDef) -> impl Iterator<Item = (&str, &[String])> {
    def.indexes.iter().filter_map(|index| match &index.kind {
        IndexKind::Ordered { columns } => Some((index.name.as_str(), columns.as_slice())),
        _ => None,
    })
}

/// The key of the entry marking an ordered index seekable: written when its table is defined anew, so it holds an entry
/// for every version put since. No entry has this key, as no ordered place begins with two zero bytes.
pub const SEEKABLE: &[u8] = &[0, 0];

/// The entry key range holding [`SEEKABLE`] alone.
pub fn seekable_entry() -> KeyRange { (SEEKABLE.to_vec(), successor(SEEKABLE)) }

/// Variable-length bytes in ordered, prefix-free form: zero bytes escaped as `00 FF`, ended by `00 01`.
fn ordered_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    for byte in bytes {
        out.push(*byte);
        if *byte == 0 { out.push(0xFF); }
    }
    out.extend_from_slice(&[0, 1]);
}

/// Appends the ordered form of one indexed value: a tag ordering the variants as [`Value`] does, then a body ordered
/// within it and prefix-free, so a key's values split back apart and equal values give equal bytes.
/// `false` for a value no ordered index holds.
pub fn ordered_value(value: &Value, out: &mut Vec<u8>) -> bool {
    match value {
        Value::Null => out.push(1),
        Value::Bool(flag) => out.extend_from_slice(&[2, u8::from(*flag)]),
        Value::Int64(number) => { out.push(3); out.extend_from_slice(&ordered_instant(*number)); }
        Value::Float64(float) => {
            let bits = float.0.to_bits();
            let ordered = if bits >> 63 == 1 { !bits } else { bits ^ (1 << 63) };
            out.push(4);
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Utf8(text) => { out.push(5); ordered_bytes(text.as_bytes(), out); }
        Value::Binary(bytes) => { out.push(6); ordered_bytes(bytes, out); }
        Value::Timestamp(micros) => { out.push(7); out.extend_from_slice(&ordered_instant(*micros)); }
        Value::Id(bytes) => { out.push(8); ordered_bytes(bytes, out); }
        Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) => return false,
    }
    true
}

/// The bytes after one ordered value at the start of `key`.
fn skip_ordered_value(key: &[u8]) -> Option<&[u8]> {
    let (tag, rest) = key.split_first()?;
    match tag {
        1 => Some(rest),
        2 => rest.get(1..),
        3 | 4 | 7 => rest.get(8..),
        5 | 6 | 8 => {
            let mut index = 0;
            loop {
                match (rest.get(index)?, rest.get(index + 1)) {
                    (0, Some(0xFF)) => index += 2,
                    (0, Some(1)) => return rest.get(index + 2..),
                    (0, _) => return None,
                    _ => index += 1,
                }
            }
        }
        _ => None,
    }
}

/// The length of the units digest ending an ordered index entry's key.
const UNITS_DIGEST: usize = 32;

/// The digest of a version's units an entry key ends with, so that versions of one row with the same values but other
/// units hold distinct entries, and erasing a unit's versions erases no entry another version needs.
fn units_digest(units: &BTreeSet<Vec<u8>>) -> [u8; UNITS_DIGEST] {
    use sha2::Digest as _;
    let mut digest = sha2::Sha256::new_with_prefix(b"rtdb.typed.v1/ordered-entry-units\0");
    for unit in units {
        digest.update((unit.len() as u64).to_be_bytes());
        digest.update(unit);
    }
    digest.finalize().into()
}

/// The entry key of the version of the row `id` at `place` holding `values` in an ordered index's columns and carrying
/// `units`: the ordered place, each value's ordered form, the id, then the units' digest. `None` where a value is of a
/// type no ordered index holds.
pub fn ordered_key(place: &[u8], values: &[Value], id: &[u8], units: &BTreeSet<Vec<u8>>) -> Option<Vec<u8>> {
    let mut key = ordered_place(place);
    for value in values {
        if !ordered_value(value, &mut key) { return None; }
    }
    key.extend_from_slice(id);
    key.extend_from_slice(&units_digest(units));
    Some(key)
}

/// The entry key the version `row` has in the ordered index over `columns`; an absent column holds `Null`.
pub fn ordered_entry(columns: &[String], row: &Row) -> Option<Vec<u8>> {
    let values: Vec<Value> = columns.iter().map(|column| row.columns.get(column).cloned().unwrap_or(Value::Null)).collect();
    ordered_key(&row.place, &values, &row.id, &row.units)
}

/// The entries at `place` whose leading indexed values are `prefix`.
pub fn ordered_prefix(place: &[u8], prefix: &[Value]) -> Option<KeyRange> {
    let mut lo = ordered_place(place);
    for value in prefix {
        if !ordered_value(value, &mut lo) { return None; }
    }
    let hi = successor(&lo);
    Some((lo, hi))
}

/// The storage key of the row the entry at `key` of an ordered index over `arity` columns names.
pub fn ordered_row(key: &[u8], arity: usize) -> Option<Vec<u8>> {
    let (place, mut rest) = split_ordered_place(key)?;
    for _ in 0..arity {
        rest = skip_ordered_value(rest)?;
    }
    let id = rest.get(..rest.len().checked_sub(UNITS_DIGEST)?)?;
    (!id.is_empty()).then(|| row_key(&place, id))
}

/// The storage keys of exactly the row at `key`: a point read as a key range.
pub fn row_point(key: &[u8]) -> KeyRange {
    let mut hi = key.to_vec();
    hi.push(0);
    (key.to_vec(), hi)
}

/// The most leading-value prefixes one query seeks an ordered index with; a query pinning more seeks fewer columns.
pub const MAX_ORDERED_PREFIXES: usize = 1024;

/// How a read seeks one query's rows at its places.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadSeek {
    /// Every row at each place; every row of the table where the predicate selects every place.
    Places,
    /// The `units` entries of `unit`, which the filter requires every row it admits to carry, then the rows they name
    /// at the predicate's places.
    Units { unit: Vec<u8> },
    /// The entries of the ordered index `index` at each place whose leading values are one of `prefixes`, then the rows
    /// they name. No prefixes: the filter matches no row.
    Ordered { index: String, arity: usize, prefixes: Vec<Vec<Value>> },
}

/// The non-null values a top-level conjunct of `filter` pins `column` to by equality or membership: every row the filter
/// admits holds one of them there. `None` where no conjunct pins it.
fn pinned(filter: &Filter, column: &str) -> Option<BTreeSet<Value>> {
    let terms: &[Filter] = match filter {
        Filter::And(terms) => terms,
        other => std::slice::from_ref(other),
    };
    let mut found: Option<BTreeSet<Value>> = None;
    for term in terms {
        let values: BTreeSet<Value> = match term {
            Filter::Compare { column: Column::Field(name), op: Compare::Eq, value } if name == column => {
                [value.clone()].into_iter().filter(|value| !value.is_null()).collect()
            }
            Filter::In { column: Column::Field(name), values } if name == column => {
                values.iter().filter(|value| !value.is_null()).cloned().collect()
            }
            _ => continue,
        };
        found = Some(match found {
            Some(earlier) => earlier.intersection(&values).cloned().collect(),
            None => values,
        });
    }
    found
}

/// How a read seeks the rows a query with `filter` may match: through the seekable ordered index whose leading columns
/// the filter pins most of, by equality or membership in its top-level conjunction, and at every row of each place where
/// none is pinned. `seekable` says which indexes are marked [`SEEKABLE`] at the read's cut.
pub fn read_seek(def: &TableDef, seekable: impl Fn(&str) -> bool, filter: Option<&Filter>) -> ReadSeek {
    let Some(filter) = filter else { return ReadSeek::Places };
    let mut best: Option<(&str, usize, Vec<BTreeSet<Value>>)> = None;
    for (name, columns) in ordered_indexes(def).filter(|(name, _)| seekable(*name)) {
        let mut sets = Vec::new();
        let mut product = 1usize;
        for column in columns {
            let Some(values) = pinned(filter, column) else { break };
            let next = product.saturating_mul(values.len().max(1));
            if next > MAX_ORDERED_PREFIXES { break; }
            product = next;
            sets.push(values);
        }
        if !sets.is_empty() && best.as_ref().is_none_or(|(_, _, chosen)| sets.len() > chosen.len()) {
            best = Some((name, columns.len(), sets));
        }
    }
    let Some((index, arity, sets)) = best else { return ReadSeek::Places };
    let mut prefixes: Vec<Vec<Value>> = vec![Vec::new()];
    for values in sets {
        prefixes = prefixes.into_iter().flat_map(|prefix| values.iter().map(move |value| {
            let mut next = prefix.clone();
            next.push(value.clone());
            next
        })).collect();
    }
    ReadSeek::Ordered { index: index.to_owned(), arity, prefixes }
}

/// How a read seeks the rows `predicate` may match: through the `units` index where its filter requires a unit
/// ([`sought_unit`]); every row of the table where it selects every place, since an ordered index's entries lead with
/// their place; and otherwise as [`read_seek`] chooses.
pub fn predicate_seek(def: &TableDef, seekable: impl Fn(&str) -> bool, predicate: &Predicate) -> ReadSeek {
    if let Some(unit) = predicate.filter.as_ref().and_then(sought_unit) {
        return ReadSeek::Units { unit };
    }
    if predicate.every_place() {
        return ReadSeek::Places;
    }
    read_seek(def, seekable, predicate.filter.as_ref())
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
        let seeks = PlaceSeeks::Named { places: [b"solo".to_vec()].into(), families: [b"t".to_vec()].into() };
        let places = seeks.with_members([b"t".to_vec(), b"t\0a".to_vec(), b"u\0a".to_vec()]);
        assert_eq!(places, [b"solo".to_vec(), b"t".to_vec(), b"t\0a".to_vec()].into());
    }

    fn every_place(filter: Option<Filter>) -> Predicate {
        Predicate {
            table: TableName::new("app", "t").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(),
            valid: super::super::filter::ValidSelect::All, filter,
        }
    }

    #[test]
    fn every_place_seeks_the_whole_table_and_the_whole_change_index_once() {
        let seeks = PlaceSeeks::of(&every_place(None));
        assert_eq!(seeks, PlaceSeeks::Every);
        assert!(seeks.family_ranges().is_empty());
        assert_eq!(seeks.row_ranges([b"t\0a".to_vec()]), vec![whole_range()]);
        assert_eq!(seeks.change_ranges(5), vec![whole_range()]);
        for key in [row_key(b"", b"a"), row_key(b"t\0a", b"z"), row_key(b"\xff", b"\xff")] {
            assert!(within(&whole_range(), &key));
        }
    }

    #[test]
    fn a_units_entry_names_its_row_and_a_required_unit_is_sought_at_every_place() {
        for (unit, key) in [(b"u1".as_slice(), row_key(b"home", b"a")), (b"", row_key(b"t\0a", b"\0")), (b"\0\xff", row_key(b"", b"x"))] {
            assert_eq!(unit_row(&units_key(unit, &key)), Some(key.clone()));
            assert!(within(&unit_entries(unit), &units_key(unit, &key)));
        }
        let unit = |bytes: &[u8]| Filter::Contains { column: Column::Units, value: Value::Binary(bytes.to_vec()) };
        let field = Filter::Compare { column: Column::Field("part".to_owned()), op: Compare::Eq, value: Value::Binary(b"a".to_vec()) };
        assert_eq!(sought_unit(&unit(b"u1")), Some(b"u1".to_vec()));
        assert_eq!(sought_unit(&Filter::And(vec![field.clone(), unit(b"u2"), unit(b"u3")])), Some(b"u2".to_vec()));
        assert_eq!(sought_unit(&Filter::Or(vec![unit(b"u1")])), None, "only the top-level conjunction requires a unit");
        assert_eq!(sought_unit(&Filter::Not(Box::new(unit(b"u1")))), None);
        let def = parts_table();
        assert_eq!(predicate_seek(&def, |_| true, &every_place(Some(Filter::And(vec![field.clone(), unit(b"u1")])))),
            ReadSeek::Units { unit: b"u1".to_vec() }, "the unit index serves an every-place read before any ordered index");
        assert_eq!(predicate_seek(&def, |_| true, &every_place(Some(field.clone()))), ReadSeek::Places,
            "an ordered index seeks place by place, so an every-place read reads the table whole");
        let mut named = every_place(Some(field));
        named.places.insert(b"home".to_vec());
        assert!(matches!(predicate_seek(&def, |_| true, &named), ReadSeek::Ordered { .. }));
    }

    fn parts_table() -> TableDef {
        use super::super::model::{ColumnDef, ColumnType, IndexDef};
        let column = |name: &str, ty| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
        TableDef {
            table: TableName::new("sys", "unit_parts").unwrap(),
            columns: vec![column("derived", ColumnType::Binary), column("part", ColumnType::Binary), column("rank", ColumnType::Int64)],
            indexes: vec![
                IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } },
                IndexDef { name: "by_part_rank".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned(), "rank".to_owned()] } },
            ],
            valid_time: false,
            expires: false,
        }
    }

    fn parts_row(place: &[u8], id: &[u8], part: &[u8], rank: Option<i64>) -> Row {
        let mut columns = std::collections::BTreeMap::from([("part".to_owned(), Value::Binary(part.to_vec()))]);
        if let Some(rank) = rank { columns.insert("rank".to_owned(), Value::Int64(rank)); }
        Row { id: id.to_vec(), place: place.to_vec(), units: BTreeSet::new(), valid: super::super::model::ValidTime::ALWAYS, expires: None, columns }
    }

    #[test]
    fn an_ordered_entry_names_its_row_and_a_prefix_seek_holds_exactly_the_rows_with_those_values_at_that_place() {
        let columns = ["part".to_owned()];
        for (place, part, id) in [(b"home".as_slice(), b"u1".as_slice(), b"r".as_slice()), (b"t\0a", b"\0\xff", b"\0"), (b"\xff", b"", b"x\0y")] {
            let entry = ordered_entry(&columns, &parts_row(place, id, part, None)).unwrap();
            assert_eq!(ordered_row(&entry, 1), Some(row_key(place, id)));
            let range = ordered_prefix(place, &[Value::Binary(part.to_vec())]).unwrap();
            assert!(within(&range, &entry));
            assert!(within(&place_entries(place), &entry), "an entry stays inside its place");
        }
        let range = ordered_prefix(b"home", &[Value::Binary(b"u1".to_vec())]).unwrap();
        let entry = |place: &[u8], part: &[u8]| ordered_entry(&columns, &parts_row(place, b"r", part, None)).unwrap();
        assert!(!within(&range, &entry(b"home", b"u12")), "a longer value sharing the bytes is another value");
        assert!(!within(&range, &entry(b"home", b"u")));
        assert!(!within(&range, &entry(b"homes", b"u1")), "another place is never sought");
        assert!(!within(&range, &entry(b"home\0a", b"u1")), "a family member is its own place");
        assert!(!within(&seekable_entry(), &entry(b"", b"u1")) && !within(&seekable_entry(), &entry(b"\0", b"u1")),
            "no entry is the seekable marker");
    }

    #[test]
    fn versions_with_the_same_values_and_other_units_hold_distinct_entries_of_the_same_row() {
        let columns = ["part".to_owned()];
        let plain = parts_row(b"home", b"r", b"u1", None);
        let mut carrying = plain.clone();
        carrying.units.insert(b"subject".to_vec());
        let (left, right) = (ordered_entry(&columns, &plain).unwrap(), ordered_entry(&columns, &carrying).unwrap());
        assert_ne!(left, right);
        assert_eq!(ordered_row(&left, 1), ordered_row(&right, 1));
        let range = ordered_prefix(b"home", &[Value::Binary(b"u1".to_vec())]).unwrap();
        assert!(within(&range, &left) && within(&range, &right));
    }

    #[test]
    fn ordered_values_order_as_values_do_and_a_composite_entry_splits_back_to_its_row() {
        let encode = |value: &Value| { let mut out = Vec::new(); assert!(ordered_value(value, &mut out)); out };
        let values = [
            Value::Null, Value::Bool(false), Value::Bool(true), Value::Int64(i64::MIN), Value::Int64(-1), Value::Int64(0),
            Value::Int64(7), Value::Float64(super::super::model::F64(-2.5)), Value::Float64(super::super::model::F64(0.0)),
            Value::Float64(super::super::model::F64(3.0)), Value::Utf8(String::new()), Value::Utf8("a".to_owned()),
            Value::Utf8("a\0".to_owned()), Value::Utf8("ab".to_owned()), Value::Binary(vec![0]), Value::Binary(vec![1]),
            Value::Timestamp(-5), Value::Timestamp(5), Value::Id(vec![]), Value::Id(vec![9]),
        ];
        for pair in values.windows(2) {
            assert!(encode(&pair[0]) < encode(&pair[1]), "{:?} orders before {:?}", pair[0], pair[1]);
        }
        assert!(!ordered_value(&Value::List(Vec::new()), &mut Vec::new()));
        let columns = ["part".to_owned(), "rank".to_owned()];
        let entry = ordered_entry(&columns, &parts_row(b"p", b"id", b"u\0", None)).unwrap();
        assert_eq!(ordered_row(&entry, 2), Some(row_key(b"p", b"id")), "an absent column holds null");
        assert!(within(&ordered_prefix(b"p", &[Value::Binary(b"u\0".to_vec())]).unwrap(), &entry));
        assert!(!within(&ordered_prefix(b"p", &[Value::Binary(b"u\0".to_vec()), Value::Int64(1)]).unwrap(), &entry));
    }

    #[test]
    fn a_read_seeks_the_seekable_index_its_filter_pins_most_leading_columns_of() {
        let def = parts_table();
        let part = |value: &[u8]| Value::Binary(value.to_vec());
        let field = |name: &str| Column::Field(name.to_owned());
        let parts = Filter::In { column: field("part"), values: vec![part(b"a"), part(b"b"), Value::Null, part(b"a")] };
        assert_eq!(read_seek(&def, |_| true, Some(&parts)), ReadSeek::Ordered {
            index: "by_part".to_owned(), arity: 1, prefixes: vec![vec![part(b"a")], vec![part(b"b")]],
        });
        let ranked = Filter::And(vec![parts.clone(), Filter::Compare { column: field("rank"), op: Compare::Eq, value: Value::Int64(3) }]);
        assert_eq!(read_seek(&def, |_| true, Some(&ranked)), ReadSeek::Ordered {
            index: "by_part_rank".to_owned(), arity: 2,
            prefixes: vec![vec![part(b"a"), Value::Int64(3)], vec![part(b"b"), Value::Int64(3)]],
        });
        assert_eq!(read_seek(&def, |name| name == "by_part", Some(&ranked)), ReadSeek::Ordered {
            index: "by_part".to_owned(), arity: 1, prefixes: vec![vec![part(b"a")], vec![part(b"b")]],
        }, "an index not marked seekable is never sought");
        assert_eq!(read_seek(&def, |_| false, Some(&parts)), ReadSeek::Places);
        assert_eq!(read_seek(&def, |_| true, None), ReadSeek::Places);
        let rank_only = Filter::Compare { column: field("rank"), op: Compare::Eq, value: Value::Int64(3) };
        assert_eq!(read_seek(&def, |_| true, Some(&rank_only)), ReadSeek::Places, "only a leading column narrows");
        let either = Filter::Or(vec![parts.clone()]);
        assert_eq!(read_seek(&def, |_| true, Some(&either)), ReadSeek::Places, "only the top-level conjunction pins");
        let range = Filter::Compare { column: field("part"), op: Compare::Ge, value: part(b"a") };
        assert_eq!(read_seek(&def, |_| true, Some(&range)), ReadSeek::Places);
        let none = Filter::And(vec![parts, Filter::Compare { column: field("part"), op: Compare::Eq, value: part(b"c") }]);
        assert_eq!(read_seek(&def, |_| true, Some(&none)), ReadSeek::Ordered { index: "by_part".to_owned(), arity: 1, prefixes: Vec::new() },
            "pins that exclude each other match no row and seek nothing");
    }

    #[test]
    fn a_read_pinning_more_prefixes_than_the_bound_seeks_fewer_columns() {
        let def = parts_table();
        let many: Vec<Value> = (0..40i64).map(|value| Value::Binary(value.to_be_bytes().to_vec())).collect();
        let ranks: Vec<Value> = (0..40i64).map(Value::Int64).collect();
        let filter = Filter::And(vec![
            Filter::In { column: Column::Field("part".to_owned()), values: many },
            Filter::In { column: Column::Field("rank".to_owned()), values: ranks },
        ]);
        let ReadSeek::Ordered { index, prefixes, .. } = read_seek(&def, |_| true, Some(&filter)) else { panic!("an ordered seek") };
        assert_eq!((index.as_str(), prefixes.len()), ("by_part", 40));
    }
}
