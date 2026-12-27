//! The indexes a typed table keeps beside its rows, so that guards, erasure by unit, expiry and reads seek the rows
//! they name instead of scanning the table (`dev/doc/typed-tables.adoc`).
//!
//! A row's storage key leads with its place ([`row_key`]), so the rows of one explicit place are one key range of the
//! table itself.
//! Four index tables sit beside each typed table, each an ordinary table whose binary entity ids are ordered keys:
//!
//! * `places`: one entry per place that ever held a row, keyed by the place's ordered form, so that a place family
//!   names a key range of member places.
//! * `units`: one entry per unit and row that ever carried it, keyed by the unit's digest
//!   ([`rtdb_value::key_id::KeyId`]) then the row's storage key, so the index keeps no plaintext unit and an erase
//!   ledger entry, which names a unit by that digest alone, seeks it in any database of the fork family.
//!   Erasing a unit erases its entries.
//!   A row with a span ([`SPAN`]) has an entry under the digest of its span too, and an erase of the last version with that
//!   span erases it. A guard or read whose filter's top-level conjunction requires a unit or a span ([`sought_posting`])
//!   seeks those entries, at every place at once, instead of the rows at its places.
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
//! Each declared ordered index ([`IndexKind::Ordered`]) is a projection of the one index model
//! (`dev/architecture/index.md`, wave 46 I1): its entries are derived from each row version where the write is staged
//! ([`super::derive`]), held as signed entries in the head section and written beside each flushed file, never logged.
//! An entry's key leads with the row's place, then its indexed values, then its id ([`ordered_prefix`],
//! [`rtdb_index::derive::entry_row`]), so every seek of it stays inside the places it names. A read at a cut sees exactly the
//! entries of the versions visible there, every one of them: an index is always seekable, and an evolving definition
//! that would add one is refused until a staged generation backfills it.

use std::collections::BTreeSet;

use rtdb_index::section::SectionKey;
use rtdb_index_witness::witness::DerivedFootprint;
use rtdb_value::index_key::{
    KeyRange, KeySpan, Scalar, ordered_bytes, ordered_field, ordered_place, skip_ordered_place, split_instant,
    split_ordered_place, successor,
};
use rtdb_value::place::{family_of, row_key, split_key};
use rtdb_value::id::TableRef;

use rtdb_value::key_id::KeyId;
use sha2::{Digest, Sha256};

pub use super::filter::needs::conjuncts;
pub use super::ordered_merge::observed::OrderedRun;
use super::filter::needs::{Needs, Sought, discharged, needed};
use super::{ordered_merge::{page, step_parts::unless_empty}, page_note::{RunsRead, end_page}};
use super::summary_witness::SummaryWitness;
use super::{
    filter::{Column, Compare, Filter, Keyset, OrderKey, Predicate},
    model::{ColumnType, IndexKind, Row, SPAN, TableDef, TableName, Value},
    query::{Measure, Query, Shape, tuple_expr::{WrittenValue, number_form}},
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

/// The keys of a typed table's rows at `place`.
pub fn place_rows(place: &[u8]) -> KeyRange { prefixed(row_key(place, &[])) }

/// The keys of an index led by the ordered form of `place`.
pub fn place_entries(place: &[u8]) -> KeyRange { prefixed(ordered_place(place)) }

/// The `places` entry of `place`.
pub fn places_key(place: &[u8]) -> Vec<u8> { ordered_place(place) }

/// The `units` entry of `unit` on the row at storage key `key`: the unit's digest, then the key.
pub fn units_key(unit: &[u8], key: &[u8]) -> Vec<u8> { posted_key(&KeyId::of(unit).0, key) }

/// The `units` entry of the unit or the span whose digest is `digest` on the row at storage key `key`.
pub fn posted_key(digest: &[u8; 32], key: &[u8]) -> Vec<u8> { crate::key_walk::unit_entry(digest, key) }

/// Whether `table` holds the `units` entries of a typed table.
pub fn is_units(table: &TableRef) -> bool {
    table.table.rsplit_once('$').is_some_and(|(_, suffix)| suffix == Index::Units.suffix())
}

/// Whether `table` holds the `changes` entries of a typed table.
pub fn is_changes(table: &TableRef) -> bool {
    table.table.rsplit_once('$').is_some_and(|(_, suffix)| suffix == Index::Changes.suffix())
}

/// The held-image postings also carry the hold's erasure attachments.
pub fn is_held_units(table: &TableRef) -> bool {
    table.table.strip_suffix("$units").is_some_and(|name| rtdb_value::id::matches_retention_hold_table(&table.schema, name))
}

/// The `units` entries of `unit`.
pub fn unit_entries(unit: &[u8]) -> KeyRange { digest_entries(&KeyId::of(unit).0) }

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
pub fn unit_row(entry: &[u8]) -> Option<Vec<u8>> { crate::key_walk::entry_row(entry) }

/// What a row carries that its `units` entries name by digest, at every place at once.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Posting {
    Unit(Vec<u8>),
    /// The value of the row's [`SPAN`] column.
    Span(Vec<u8>),
}

impl Posting {
    pub fn digest(&self) -> [u8; 32] {
        match self {
            Self::Unit(unit) => KeyId::of(unit).0,
            Self::Span(span) => span_digest(span),
        }
    }

    /// The entries that name the rows carrying this.
    pub fn entries(&self) -> KeyRange { digest_entries(&self.digest()) }

    /// [`Self::entries`] on the rows at `places` ([`digest_entries_at`]).
    pub fn entries_at(&self, places: &BTreeSet<Vec<u8>>) -> Option<Vec<KeyRange>> { digest_entries_at(&self.digest(), places) }

    /// The entry on the row at storage key `key`.
    pub fn entry(&self, key: &[u8]) -> Vec<u8> { posted_key(&self.digest(), key) }

    /// Whether `row` of `table` carries this.
    pub fn is_on(&self, table: &TableName, row: &Row) -> bool {
        match self {
            Self::Unit(unit) => crate::erase::row_units(table, row).contains(unit),
            Self::Span(span) => span_of(row) == Some(span),
        }
    }
}

/// The digest that names a span. Its domain is not that of a unit, so no unit has the digest of a span.
pub fn span_digest(span: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.typed-span.v1\0");
    digest.update(span);
    digest.finalize().into()
}

/// The span of a row: what its [`SPAN`] column holds.
pub fn span_of(row: &Row) -> Option<&Vec<u8>> {
    match row.columns.get(SPAN) {
        Some(Value::Binary(span)) => Some(span),
        _ => None,
    }
}

/// The digests that the `units` entries of a stored `row` begin with, one for each unit and one for its span.
fn posted_digests(row: &Row) -> impl Iterator<Item = [u8; 32]> + '_ {
    row.units.iter().map(|unit| KeyId::of(unit).0).chain(span_of(row).map(|span| span_digest(span)))
}

/// The unit or the span that a top-level conjunct of `filter` requires: every row the filter admits carries it, so a seek of
/// its `units` entries finds every row the filter can match, at every place.
/// Where several conjuncts each require one, the first is sought and the filter applies the rest.
pub fn sought_posting(filter: &Filter) -> Option<Posting> {
    conjuncts(filter).into_iter().find_map(|term| match term {
        Filter::Contains { column: Column::Units, value: Value::Binary(unit) } => Some(Posting::Unit(unit.clone())),
        Filter::Compare { column: Column::Field(name), op: Compare::Eq, value: Value::Binary(span) } if name == SPAN =>
            Some(Posting::Span(span.clone())),
        _ => None,
    })
}

/// Every key: the whole of a table or an index as one range.
pub fn whole_range() -> KeyRange { (Vec::new(), Vec::new()) }

/// The place, the expiry and the row id an `expires` entry names ([`expires_key`]).
pub fn split_expires_key(key: &[u8]) -> Option<(Vec<u8>, i64, &[u8])> {
    let (place, rest) = split_ordered_place(key)?;
    let (instant, id) = split_instant(rest)?;
    Some((place, instant, id))
}

/// The typed table whose `expires` index has this storage name.
pub fn expiry_table(index: &TableRef) -> Option<TableName> {
    let (name, suffix) = index.table.rsplit_once('$')?;
    if suffix != Index::Expires.suffix() { return None; }
    TableName::new(&index.schema, name)
}

/// The `expires` entries at `expiries` that name the row at storage key `key`, which a sweep ends
/// ([`crate::submit::Write::EndExpiries`]).
pub fn expiry_ends(table: &TableName, key: &[u8], expiries: &BTreeSet<i64>) -> Vec<Entry> {
    let Some((place, id)) = split_key(key) else { return Vec::new() };
    expiries.iter().map(|expires| Entry::End { index: Index::Expires.of(table), key: expires_key(place, *expires, id), place: place.to_vec() }).collect()
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod choices;
mod posting;
mod reach;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod row_postings;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod seek_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seek_w35_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod term;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod window;
pub use posting::{ChangedRow, Step, changes_key};
pub use reach::{changed_after, expiring_at, family_entries};
pub use row_postings::expires_key;
pub(crate) use row_postings::{swept, unneeded};
use reach::prefixed;

/// The place, the batch position and the row id a `changes` entry names.
pub fn split_changes_key(key: &[u8]) -> Option<(Vec<u8>, u64, &[u8])> {
    let (place, rest) = split_ordered_place(key)?;
    let (position, id) = rest.split_first_chunk::<8>()?;
    Some((place, u64::from_be_bytes(*position), id))
}

/// The storage key of the row a `changes` or `expires` entry at `key` names: its ordered place, then `skip` bytes, then
/// the id.
pub fn entry_row(key: &[u8], skip: usize) -> Option<Vec<u8>> {
    let (place, rest) = split_ordered_place(key)?;
    Some(row_key(&place, rest.get(skip..)?))
}

/// A typed index entry names the table holding its posting.
pub type Entry = posting::Entry<TableRef>;

/// The steps of one typed batch, each changed row with its change entry behind it.
pub type RowBatch<Edit, Note, Other> = posting::RowBatch<TableName, TableRef, Edit, Note, Other>;

/// `batch`, then the put `edit` of `row` into `table` with the entries it writes. `None` for a row with no storage key.
pub fn put_row<Edit, Note: Copy, Other>(
    batch: RowBatch<Edit, Note, Other>, table: &TableName, row: &Row, edit: Edit, note: Note,
) -> Option<RowBatch<Edit, Note, Other>> {
    let key = row.key();
    let places = Entry::Put { index: Index::Places.of(table), key: places_key(&row.place), row: key.clone(), place: row.place.clone() };
    let expires = row.expires.map(|at| (Index::Expires.of(table), at));
    let digests = posted_digests(row).map(|digest| (Index::Units.of(table), digest)).collect();
    let entries = row_postings::put_postings(digests, expires, &row.place, &row.id, &key);
    batch.change(table.clone(), Index::Changes.of(table), key, edit, note, Some(places), entries)
}

/// `batch`, then the delete or erase `edit` of the row at storage key `key` with the entries it writes. A delete posts its
/// units, and an erase removes the postings of the erased units. `None` for a key that names no row.
pub fn remove_row<Edit, Note: Copy, Other>(
    batch: RowBatch<Edit, Note, Other>, table: &TableName, key: &[u8], erased: bool, units: &BTreeSet<Vec<u8>>, edit: Edit, note: Note,
) -> Option<RowBatch<Edit, Note, Other>> {
    let digests = units.iter().map(|unit| KeyId::of(unit).0);
    remove_posted(batch, table, key, erased, digests, &BTreeSet::new(), edit, note)
}

/// [`remove_row`] with the digests of the postings that go: those of the units, and on an erase that of each span that no
/// version left has. A resolution can know a posting by its digest alone. An erase also takes the `expires` entries at `expiries`: such an
/// entry names the row's key, and only versions that go had its end.
#[allow(clippy::too_many_arguments)]
pub fn remove_posted<Edit, Note: Copy, Other>(
    batch: RowBatch<Edit, Note, Other>, table: &TableName, key: &[u8], erased: bool, digests: impl IntoIterator<Item = [u8; 32]>,
    expiries: &BTreeSet<i64>, edit: Edit, note: Note,
) -> Option<RowBatch<Edit, Note, Other>> {
    let (place, id) = split_key(key)?;
    let digests = digests.into_iter().map(|digest| (Index::Units.of(table), digest)).collect();
    let mut additional = row_postings::unit_postings(digests, place, key, erased);
    additional.extend(expiries.iter().map(|at| Entry::Erase {
        index: Index::Expires.of(table), key: expires_key(place, *at, id), place: place.to_vec(),
    }));
    batch.change(table.clone(), Index::Changes.of(table), key.to_vec(), edit, note, None, additional)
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

    /// The `expires` index ranges holding every entry at the sought places whose expiry lies in `[from, to)`: those of each
    /// explicit place, each family's whole, and the whole index where every place is sought. A reader drops the entries of a
    /// range whose expiry lies outside ([`split_expires_key`]).
    pub fn expiry_ranges(&self, from: Option<i64>, to: Option<i64>) -> Vec<KeyRange> {
        match self {
            Self::Every => vec![whole_range()],
            Self::Named { places, families } => places.iter().map(|place| expiring_at(place, from, to))
                .chain(families.iter().map(|family| family_entries(family)))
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
                .chain(families.iter().map(|family| family_entries(family)))
                .collect(),
        }
    }
}

/// The expiry range `[from, to)` a filter's top-level conjunction bounds `_expires` to, when it bounds it above: the
/// rows outside it never match, so an `expires` seek finds every row it can match.
pub fn expiry_range(filter: &Filter) -> Option<(Option<i64>, i64)> {
    let terms: Vec<(Compare, i64)> = conjuncts(filter).into_iter().filter_map(|term| match term {
        Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(at) } => Some((*op, *at)),
        _ => None,
    }).collect();
    term::expiry_window(&terms)
}

/// The declared ordered indexes of `def`, by name and columns.
pub fn ordered_indexes(def: &TableDef) -> impl Iterator<Item = (&str, &[String])> {
    def.indexes.iter().filter_map(|index| match &index.kind {
        IndexKind::Ordered { columns } => Some((index.name.as_str(), columns.as_slice())),
        _ => None,
    })
}

pub struct AggregateIndex<'a> {
    pub name: &'a str,
    pub columns: &'a [String],
    pub window: OrderedWindow,
    /// The shortest prefix that fixes each grouped, measured or residual field.
    summary_fields: usize,
    summary_id: bool,
    pub predicate_in_ranges: bool,
}

pub struct AggregatePrefix<'a> {
    pub key: &'a [u8],
    pub fields: std::collections::BTreeMap<String, Value>,
    id: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct AggregateFields {
    columns: Vec<String>,
    id: bool,
}

impl AggregateFields {
    pub(crate) fn width(&self) -> usize { self.columns.len() }

    pub(crate) fn prefix<'a>(&self, entry: &'a [u8]) -> Option<AggregatePrefix<'a>> {
        aggregate_prefix(entry, &self.columns, self.id)
    }
}

impl AggregateIndex<'_> {
    pub fn prefix<'a>(&self, entry: &'a [u8]) -> Option<AggregatePrefix<'a>> {
        aggregate_prefix(entry, self.columns.get(..self.summary_fields)?, self.summary_id)
    }

    pub(crate) fn fields(&self) -> AggregateFields {
        AggregateFields { columns: self.columns.iter().take(self.summary_fields).cloned().collect(), id: self.summary_id }
    }
}

/// The bytes of `key` before `rest`, which a reader of `key` left.
pub(crate) fn consumed<'a>(key: &'a [u8], rest: &[u8]) -> Option<&'a [u8]> {
    key.get(..seek_step::consumed_prefix_len(key.len(), rest.len())?)
}

fn aggregate_prefix<'a>(entry: &'a [u8], columns: &[String], includes_id: bool) -> Option<AggregatePrefix<'a>> {
    let mut rest = skip_ordered_place(entry)?;
    let mut fields = std::collections::BTreeMap::new();
    for column in columns {
        let (value, end) = super::index_projection::ordered_value(rest)?;
        fields.insert(column.clone(), value);
        rest = end;
    }
    let id = if includes_id {
        let (id, end) = split_ordered_place(rest)?;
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

fn aggregate_shape_targets<'a>(
    shape: &'a Shape,
    minimum: &'a mut Option<Measure>,
) -> Option<(&'a [String], &'a [Measure])> {
    match shape {
        Shape::Count | Shape::CompleteCount => Some((&[][..], &[][..])),
        Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures } => {
            Some((group_by.as_slice(), measures.as_slice()))
        }
        Shape::LiveMin { column, .. } => {
            let m = minimum.insert(Measure::Min(column.clone()));
            Some((&[][..], std::slice::from_ref(m)))
        }
        _ => None,
    }
}

fn aggregate_label_constraint<'a>(
    def: &TableDef,
    query: &Query,
    filter: Option<&Filter>,
    labels: Option<(&'a str, &BTreeSet<Vec<u8>>)>,
) -> Option<Option<(&'a str, BTreeSet<WrittenValue>)>> {
    let Some((name, labels)) = labels else { return Some(None); };
    let is_count = matches!(query.shape, Shape::Count | Shape::CompleteCount);
    let ordered_ok = crate::read::ordered_rows_admitted(
        &query.predicate, Some(crate::model::PLACE), rtdb_value::scope::RowAccess::Labels(labels),
    );
    match seek_step::place_label_count_verdict(name == crate::model::PLACE, is_count, ordered_ok) {
        seek_step::PlaceLabelCountVerdict::AdmittedPlaceCount => return Some(None),
        seek_step::PlaceLabelCountVerdict::Refused => return None,
        seek_step::PlaceLabelCountVerdict::PassThrough => {}
    }
    aggregate_stored_label_values(def, filter, name, labels).map(Some)
}

fn label_value_ctor(ty: &ColumnType) -> Option<fn(Vec<u8>) -> Value> {
    match ty {
        ColumnType::Binary => Some(Value::Binary),
        ColumnType::Id => Some(Value::Id),
        _ => None,
    }
}

fn aggregate_stored_label_values<'a>(
    def: &TableDef,
    filter: Option<&Filter>,
    name: &'a str,
    labels: &BTreeSet<Vec<u8>>,
) -> Option<(&'a str, BTreeSet<WrittenValue>)> {
    let column = def.column(name)?;
    if !column.has_stored_label_key() { return None; }
    let value = label_value_ctor(&column.ty)?;
    let pinned = filter.and_then(|filter| pinned(filter, name));
    let admitted = labels.iter().filter(|label| !label.is_empty())
        .filter_map(|label| WrittenValue::of(value(label.clone())).ok())
        .filter(|value| pinned.as_ref().is_none_or(|pinned| pinned.contains(value)))
        .take(MAX_ORDERED_PREFIXES + 1).collect::<BTreeSet<_>>();
    Some((name, admitted))
}

fn aggregate_measure_covered(def: &TableDef, columns: &[String], measure: &Measure) -> bool {
    match measure {
        Measure::Count => true,
        Measure::Sum(name) => columns.contains(name) && def.column(name).is_some_and(|column| column.ty == ColumnType::Int64),
        Measure::Min(name) | Measure::Max(name) => columns.contains(name),
    }
}

fn aggregate_index_covers(
    def: &TableDef,
    columns: &[String],
    keys: &[String],
    measures: &[Measure],
    filter: Option<&Filter>,
) -> bool {
    let covered = |column: &Column| match column {
        Column::Id => true,
        Column::Field(name) => columns.contains(name),
        _ => false,
    };
    keys.iter().all(|name| columns.contains(name))
        && filter.is_none_or(|filter| filter.references_only(&covered))
        && measures.iter().all(|measure| aggregate_measure_covered(def, columns, measure))
}

fn width_covers_measure(prefix: &[String], measure: &Measure) -> bool {
    match measure {
        Measure::Count => true,
        Measure::Sum(name) | Measure::Min(name) | Measure::Max(name) => prefix.contains(name),
    }
}

fn width_covers_filter(prefix: &[String], predicate_in_ranges: bool, filter: Option<&Filter>) -> bool {
    predicate_in_ranges || filter.is_none_or(|filter| {
        filter.references_only(&|column| matches!(column, Column::Field(name) if prefix.contains(name)))
    })
}

fn aggregate_width_covers(
    columns: &[String],
    width: usize,
    keys: &[String],
    measures: &[Measure],
    predicate_in_ranges: bool,
    filter: Option<&Filter>,
) -> bool {
    let Some(prefix) = columns.get(..width) else { return false };
    keys.iter().all(|name| prefix.contains(name))
        && measures.iter().all(|measure| width_covers_measure(prefix, measure))
        && width_covers_filter(prefix, predicate_in_ranges, filter)
}

fn aggregate_summary_fields(
    columns: &[String],
    keys: &[String],
    measures: &[Measure],
    predicate_in_ranges: bool,
    filter: Option<&Filter>,
) -> Option<(usize, bool)> {
    let filter_uses_id = filter.is_some_and(|filter| !filter.references_only(&|column| *column != Column::Id));
    let summary_id = seek_step::aggregate_summary_needs_id(predicate_in_ranges, filter_uses_id);
    let summary_fields = if summary_id {
        columns.len()
    } else {
        (0..=columns.len()).find(|&width| aggregate_width_covers(columns, width, keys, measures, predicate_in_ranges, filter))?
    };
    Some((summary_fields, summary_id))
}

fn aggregate_candidate<'a>(
    name: &'a str,
    columns: &'a [String],
    query: &Query,
    keys: &[String],
    measures: &[Measure],
    filter: Option<&Filter>,
    labels: Option<(&str, &BTreeSet<WrittenValue>)>,
) -> Option<(AggregateIndex<'a>, (usize, bool, std::cmp::Reverse<usize>))> {
    let (sets, next) = ordered_constraints_with(columns, filter, labels);
    let pinned = sets.len();
    if let Some((label, _)) = labels && !columns.iter().take(pinned).any(|column| column == label) { return None; }
    let bounded = seek_step::next_range_bounded(next.0.is_empty(), next.1.is_empty());
    let predicate_in_ranges = ranges_enforce(columns, pinned, &next, filter);
    if let Shape::LiveMin { index, column } = &query.shape
        && !seek_step::live_min_index_admitted(name == index, predicate_in_ranges, columns.get(pinned) == Some(column))
    {
        return None;
    }
    let (summary_fields, summary_id) = aggregate_summary_fields(columns, keys, measures, predicate_in_ranges, filter)?;
    let plan = AggregateIndex {
        name, columns, window: OrderedWindow { prefixes: pinned_prefixes(sets), next },
        summary_fields, summary_id, predicate_in_ranges,
    };
    Some((plan, (pinned, bounded, std::cmp::Reverse(columns.len()))))
}

/// Chooses a section covering every column the predicate and measurements observe.
/// A floating sum keeps the row path, because a section fragment carries no exact floating state.
pub fn aggregate_index<'a>(
    def: &'a TableDef, query: &Query, labels: Option<(&str, &BTreeSet<Vec<u8>>)>,
) -> Option<AggregateIndex<'a>> {
    let mut minimum = None;
    let (keys, measures) = aggregate_shape_targets(&query.shape, &mut minimum)?;
    let filter = query.predicate.row_filter();
    let label_constraint = aggregate_label_constraint(def, query, filter, labels)?;
    ordered_indexes(def)
        .filter(|(_, columns)| aggregate_index_covers(def, columns, keys, measures, filter))
        .filter_map(|(name, columns)| {
            let labels = label_constraint.as_ref().map(|(name, values)| (*name, values));
            aggregate_candidate(name, columns, query, keys, measures, filter, labels)
        })
        .max_by_key(|(_, quality)| *quality)
        .map(|(plan, _)| plan)
}

/// The entries at `place` whose leading indexed values are `prefix`.
pub fn ordered_prefix(place: &[u8], prefix: &[Value]) -> Option<KeyRange> {
    let lo = ordered_tuple_key(place, prefix)?;
    let hi = successor(&lo);
    Some((lo, hi))
}

/// The ordered place and indexed values, before the row identity or valid-time suffix.
pub(crate) fn ordered_tuple_key<'a>(place: &[u8], values: impl IntoIterator<Item = &'a Value>) -> Option<Vec<u8>> {
    let mut key = ordered_place(place);
    for value in values {
        if !ordered_field(&value.field(), &mut key) { return None; }
    }
    Some(key)
}

/// The storage keys of exactly the row at `key`: a point read as a key range.
pub fn row_point(key: &[u8]) -> KeyRange {
    (key.to_vec(), after_row(key))
}

pub(crate) use crate::key_walk::after_row;

/// The most leading-value prefixes one query seeks an ordered index with; a query pinning more seeks fewer columns.
pub const MAX_ORDERED_PREFIXES: usize = 1024;

/// How a read seeks one query's rows at its places.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadSeek {
    /// Every row at each place; every row of the table where the predicate selects every place.
    Places,
    /// The `units` entries of `posting`, which the filter requires every row it admits to carry, then the rows they name
    /// at the predicate's places.
    Units { posting: Posting },
    /// The entries of the ordered index in `window` at each selected place, then the rows they name.
    Ordered { index: String, arity: usize, window: OrderedWindow },
}

/// Equality prefixes and a half-open range on the next column, under one place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedWindow {
    prefixes: Vec<Vec<Value>>,
    next: KeyRange,
}

impl OrderedWindow {
    pub(crate) fn range_count(&self) -> usize {
        seek_step::ordered_window_range_count(crate::key_walk::open(&self.next.0, &self.next.1), self.prefixes.len())
    }

    pub(crate) fn admits_row(&self, columns: &[String], row: &super::model::Row) -> bool {
        ordered_row_key(columns, row).is_some_and(|key| self.ranges(&row.place).any(|range| KeySpan::of(&range).holds(&key)))
    }

    pub fn is_restricted(&self) -> bool {
        let first_empty = self.prefixes.first().is_some_and(Vec::is_empty);
        seek_step::ordered_window_restricted(self.prefixes.len(), first_empty, self.next.0.is_empty(), self.next.1.is_empty())
    }

    pub fn ranges<'a>(&'a self, place: &'a [u8]) -> impl Iterator<Item = KeyRange> + 'a {
        self.prefixes.iter().filter_map(move |values| {
            let (lo, hi) = window::under(&ordered_tuple_key(place, values)?, &self.next);
            crate::key_walk::open(&lo, &hi).then_some((lo, hi))
        })
    }
}

/// The values equality, membership or a null test require, intersected across conjuncts. Equality and membership hold
/// on no null, so only the null test pins one. An index holds no decimal column, so a decimal pins the integer that
/// equals it, or nothing where none does.
fn pinned(filter: &Filter, column: &str) -> Option<BTreeSet<WrittenValue>> {
    let mut found: Option<BTreeSet<WrittenValue>> = None;
    for needs in needs_of(filter, column) {
        let values: BTreeSet<WrittenValue> = match needs {
            Needs::Equal(value) => indexed(value).into_iter().collect(),
            Needs::OneOf(values) => values.iter().filter_map(indexed).collect(),
            Needs::Null => WrittenValue::of(Value::Null).into_iter().collect(),
            Needs::Compared(..) => continue,
        };
        found = Some(match found {
            Some(earlier) => earlier.intersection(&values).cloned().collect(),
            None => values,
        });
    }
    found
}

/// What the top conjunction of `filter` asks of the field `column`, term by term. Every selected row meets each.
fn needs_of<'f>(filter: &'f Filter, column: &str) -> impl Iterator<Item = Needs<'f>> {
    conjuncts(filter).into_iter().filter_map(needed)
        .filter_map(move |(asked, needs)| matches!(asked, Column::Field(name) if name == column).then_some(needs))
}

/// The value that an index entry holds where a column equals `value`. No index holds a column whose type has no order.
fn indexed(value: &Value) -> Option<WrittenValue> {
    match number_form(value.clone()) {
        Value::Null | Value::Decimal { .. } => None,
        value => WrittenValue::of(value).ok(),
    }
}

/// The window that the comparisons of one column leave ([`window::of`]).
fn next_range(filter: &Filter, column: &str) -> KeyRange {
    let terms: Vec<_> = needs_of(filter, column).filter_map(|needs| {
        let (op, value) = match needs {
            Needs::Equal(value) => (Compare::Eq, value),
            Needs::Compared(op, value) => (op, value),
            Needs::OneOf(_) | Needs::Null => return None,
        };
        window_value(value).map(|value| (op.relation(), value))
    }).collect();
    window::of(&terms)
}

/// What a window compares by, where `value` can cut the keys of a column: a null compares as nothing.
fn window_value(value: &Value) -> Option<Scalar<'_>> {
    if value.is_null() { None } else { value.ordered_scalar() }
}

fn term_discharged(columns: &[String], pinned: usize, next_bounded: bool, term: &Filter) -> bool {
    let Some((Column::Field(name), needs)) = needed(term) else { return false };
    let in_pinned = columns.iter().take(pinned).any(|column| column == name);
    let by = match seek_step::sought_column_role(in_pinned, columns.get(pinned) == Some(name), next_bounded) {
        seek_step::SoughtRole::Pinned => Sought::Pinned,
        seek_step::SoughtRole::Window => Sought::Window,
        seek_step::SoughtRole::Free => Sought::Free,
    };
    let keyed = matches!(&needs, Needs::Compared(_, value) if window_value(value).is_some());
    discharged(by, &needs, keyed)
}

/// Only the constraints actually consumed by this window can discharge a term.
/// In particular a prefix stopped by the product cap leaves later memberships residual.
fn ranges_enforce(columns: &[String], pinned: usize, next: &KeyRange, filter: Option<&Filter>) -> bool {
    let next_bounded = seek_step::next_range_bounded(next.0.is_empty(), next.1.is_empty());
    filter.is_none_or(|filter| conjuncts(filter).into_iter().all(|term| term_discharged(columns, pinned, next_bounded, term)))
}

/// An order served directly by ordered sections at the selected places.
/// The leading values are pinned and the order reads all the remaining indexed fields and the row id.
pub struct OrderedPage {
    pub index: String,
    columns: Vec<String>,
    pub reverse: bool,
    window: OrderedWindow,
    // Only columns omitted from ORDER BY disappear from the merge key.
    omitted: usize,
    predicate_in_ranges: bool,
    cursor: Option<OrderedCursor>,
}

struct OrderedCursor {
    suffix: Vec<u8>,
    place: Option<Vec<u8>>,
    within_row: bool,
}

impl OrderedPage {
    /// What an answer read from `runs` depends on. `end` is the suffix and the place of the first match that the page left out,
    /// or none where the page paused before it found one.
    pub fn footprint(&self, section: SectionKey, runs: &[OrderedRun<'_>], end: Option<(&[u8], &[u8])>) -> DerivedFootprint<SummaryWitness> {
        DerivedFootprint::ranges(section, end_page(RunsRead { runs, reverse: self.reverse }, end))
    }

    /// Covers the row filter only. Visibility, valid time and continuation still apply.
    pub fn predicate_in_ranges(&self) -> bool { self.predicate_in_ranges }

    /// One fully pinned tuple leaves only the row ID in the merge key.
    /// Use the actual intersection, including duplicate and null removal.
    pub fn has_single_id_run(&self) -> bool {
        seek_step::has_single_id_run(self.omitted, self.columns.len(), self.window.prefixes.len())
    }

    /// After matching the entry key or decoding a covering entry, only
    /// the row filter can be discharged by the index constraints. A tied
    /// key can still have pieces on either side of the continuation.
    pub fn matches_candidate(&self, predicate: &Predicate, order: &[OrderKey], after: Option<&Keyset>, row: &Row) -> bool {
        let place_and_valid = predicate.admits_place(&row.place) && predicate.valid.admits(&row.valid);
        let pred_ok = if self.predicate_in_ranges { place_and_valid } else { predicate.matches(row) };
        let precedes = after.is_none_or(|cursor| cursor.precedes_row(order, row));
        seek_step::candidate_row_admitted(self.predicate_in_ranges, place_and_valid, pred_ok, precedes)
    }

    /// Each point owns one history slot, even when no visible version survives.
    pub fn require_histories(&self, requested: usize, received: usize) -> rtdb_value::error::Result<()> {
        if !seek_step::histories_cover_batch(requested, received) {
            return Err(rtdb_value::error::Anomaly::from_code(
                rtdb_index::errors::CORRUPT_SECTION, "Ordered point histories do not cover the candidate batch",
            ));
        }
        Ok(())
    }

    pub fn after_candidate(&mut self, suffix: Vec<u8>, place: Vec<u8>) {
        self.cursor = Some(OrderedCursor { suffix, place: Some(place), within_row: false });
    }

    pub fn arity(&self) -> usize { self.columns.len() }

    /// A point read can return versions whose indexed fields differ from the candidate's.
    pub fn matches_entry(&self, entry: &[u8], row: &super::model::Row) -> bool {
        ordered_row_key(&self.columns, row).is_some_and(|key| key == entry)
    }

    pub fn ranges<'a>(&'a self, place: &'a [u8]) -> impl Iterator<Item = OrderedRun<'a>> + 'a {
        self.window.prefixes.iter().filter_map(move |values| {
            let mut prefix = ordered_tuple_key(place, values.iter().take(self.omitted))?;
            let suffix_start = prefix.len();
            for value in values.iter().skip(self.omitted) {
                if !ordered_field(&value.field(), &mut prefix) { return None; }
            }
            let (lo, hi) = window::under(&prefix, &self.window.next);
            #[allow(clippy::indexing_slicing, reason = "`suffix_start` is a length that `prefix` had, and it only grew.")]
            let (lo, hi) = match &self.cursor {
                Some(after) => page::after(
                    (lo, hi), &prefix[..suffix_start], place, self.reverse, (after.suffix.as_slice(), after.place.as_deref()), after.within_row,
                ),
                None => (lo, hi),
            };
            Some(OrderedRun { range: unless_empty((lo, hi))?, suffix_start, place })
        })
    }
}

pub(crate) fn ordered_row_key(columns: &[String], row: &super::model::Row) -> Option<Vec<u8>> {
    let values = columns.iter().map(|column| row.columns.get(column).unwrap_or(&Value::Null));
    let mut key = ordered_tuple_key(&row.place, values)?;
    key.reserve(row.id.len().saturating_add(2));
    ordered_bytes(&row.id, &mut key);
    Some(key)
}

fn ordered_page_cursor(order: &[OrderKey], order_fields: &[OrderKey], explicit_id: bool, after: &Keyset) -> Option<OrderedCursor> {
    let last = after.0.get(order.len())?;
    let Value::Id(id) = last else { return None };
    if explicit_id && after.0.get(order_fields.len()) != Some(last) { return None; }
    let mut resume = Vec::new();
    for value in after.0.get(..order_fields.len())? {
        if !ordered_field(&value.field(), &mut resume) { return None; }
    }
    resume.reserve(id.len().saturating_add(2));
    ordered_bytes(id, &mut resume);
    Some(OrderedCursor {
        suffix: resume, place: after.place(order).map(<[u8]>::to_vec), within_row: after.valid_start(order).is_some(),
    })
}

fn ordered_page_matches_prefix<'a>(
    columns: &'a [String],
    order_fields: &[OrderKey],
    previous: Option<&[String]>,
) -> Option<&'a [String]> {
    let leading = columns.len().checked_sub(order_fields.len())?;
    let (pinned, ordered) = columns.split_at_checked(leading)?;
    if !ordered.iter().zip(order_fields).all(|(column, key)| key.column == Column::Field(column.clone())) {
        return None;
    }
    if let Some(prefix) = previous
        && !seek_step::ordered_page_refinement_admitted(leading, prefix.len(), prefix.iter().all(|field| pinned.contains(field)))
    {
        return None;
    }
    Some(pinned)
}

fn ordered_page_candidate(
    name: &str,
    columns: &[String],
    order_fields: &[OrderKey],
    reverse: bool,
    filter: Option<&Filter>,
    previous: Option<&[String]>,
) -> Option<OrderedPage> {
    let pinned = ordered_page_matches_prefix(columns, order_fields, previous)?;
    let (sets, next) = ordered_constraints(columns, filter);
    let extra_multi = previous.is_some_and(|prefix| {
        pinned.iter().zip(&sets).any(|(field, values)| !prefix.contains(field) && values.len() > 1)
    });
    if !seek_step::ordered_page_sets_admitted(sets.len(), pinned.len(), previous.is_some(), extra_multi) {
        return None;
    }
    let predicate_in_ranges = ranges_enforce(columns, sets.len(), &next, filter);
    let window = OrderedWindow { prefixes: pinned_prefixes(sets), next };
    Some(OrderedPage { index: name.to_owned(), columns: columns.to_vec(), reverse, window, predicate_in_ranges, omitted: pinned.len(), cursor: None })
}

fn ordered_page_direction(order: &[OrderKey]) -> Option<(bool, bool, &[OrderKey])> {
    let explicit_id = order.last().filter(|key| key.column == Column::Id);
    let reverse = explicit_id.is_some_and(|key| key.descending);
    let order_fields = match order {
        [fields @ .., last] if last.column == Column::Id => fields,
        _ => order,
    };
    if order_fields.iter().any(|key| key.descending != reverse) { return None; }
    Some((explicit_id.is_some(), reverse, order_fields))
}

pub fn ordered_page(def: &TableDef, predicate: &Predicate, order: &[OrderKey], after: Option<&Keyset>) -> Option<OrderedPage> {
    let (explicit_id, reverse, order_fields) = ordered_page_direction(order)?;
    let cursor = match after {
        Some(after) => Some(ordered_page_cursor(order, order_fields, explicit_id, after)?),
        None => None,
    };
    let filter = predicate.row_filter();
    let mut best: Option<OrderedPage> = None;
    for (name, columns) in ordered_indexes(def) {
        let previous = best.as_ref().and_then(|page| page.columns.get(..page.omitted));
        if let Some(candidate) = ordered_page_candidate(name, columns, order_fields, reverse, filter, previous) {
            best = Some(candidate);
        }
    }
    let mut page = best?;
    page.cursor = cursor;
    Some(page)
}

/// Static access for a range whose caller may restore logical order after draining every page.
/// A caller requiring a restricted seek can decline `Scan` before issuing the read.
/// For a prescribed order use [`ordered_page`] directly. Neither plan establishes which rows exist.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RangeAccess {
    PrimaryKeys,
    Ordered {
        order: Vec<OrderKey>,
        index: String,
        predicate_in_ranges: bool,
    },
    Scan,
}

/// Prefer a restricted primary key range or point set. Otherwise ask the ordered page planner to admit a restricted
/// suffix order. Prefer more pinned fields, a bound on the next field, then a shorter key.
/// Return the actual admitted index even when a different declaration suggested the order.
pub fn range_access(def: &TableDef, predicate: &Predicate) -> RangeAccess {
    let served = def.table == predicate.table && crate::read::primary_order(predicate, &[]);
    let restricted = served && crate::read::primary_is_restricted(predicate, def.place_by.is_some());
    match seek_w35_step::course(served, restricted) {
        seek_w35_step::Course::Scan => RangeAccess::Scan,
        seek_w35_step::Course::PrimaryKeys => RangeAccess::PrimaryKeys,
        seek_w35_step::Course::Indexes => index_access(def, predicate),
    }
}

/// The first index in the order of [`seek_w35_step::range_rank`] that admits a restricted page.
fn index_access(def: &TableDef, predicate: &Predicate) -> RangeAccess {
    let Some(filter) = predicate.row_filter() else { return RangeAccess::Scan };
    let mut candidates: Vec<_> = ordered_indexes(def).filter_map(|(_, columns)| ranked_suffix(columns, filter)).collect();
    candidates.sort_by_key(|(rank, _)| std::cmp::Reverse(*rank));
    candidates.into_iter().find_map(|(_, suffix)| suffix_access(def, predicate, suffix)).unwrap_or(RangeAccess::Scan)
}

/// The fields of an index that `filter` restricts which an order has to name, with the rank of the index.
fn ranked_suffix<'a>(columns: &'a [String], filter: &Filter) -> Option<((usize, bool, usize), &'a [String])> {
    let (sets, _, bounded) = restricted_columns(columns, filter)?;
    let leading = seek_w35_step::leading_fields(sets.len(), columns.len())?;
    Some((seek_w35_step::range_rank(sets.len(), bounded, columns.len()), columns.get(leading..)?))
}

/// The access in the ascending order of `suffix`, where the planner admits a restricted page for it.
fn suffix_access(def: &TableDef, predicate: &Predicate, suffix: &[String]) -> Option<RangeAccess> {
    let order: Vec<_> = suffix.iter().map(|name| OrderKey {
        column: Column::Field(name.clone()), descending: false,
    }).collect();
    let page = ordered_page(def, predicate, &order, None).filter(|page| page.window.is_restricted())?;
    Some(RangeAccess::Ordered { order, index: page.index, predicate_in_ranges: page.predicate_in_ranges })
}

/// Chooses the longest equality prefix, followed by a range on the next indexed column when the filter supplies one.
/// A query without a usable leading constraint seeks its selected places.
pub fn read_seek(def: &TableDef, filter: Option<&Filter>) -> ReadSeek {
    read_seeks(def, filter).into_iter().next().unwrap_or(ReadSeek::Places)
}

/// Every ordered index whose leading columns the filter pins or bounds, as [`ReadSeek::Ordered`], from the longest
/// equality prefix and then a bounded next column; equal candidates keep their declaration order.
pub fn read_seeks(def: &TableDef, filter: Option<&Filter>) -> Vec<ReadSeek> {
    let Some(filter) = filter else { return Vec::new() };
    let mut candidates: Vec<_> = ordered_indexes(def).filter_map(|(name, columns)| {
        let (sets, next, bounded) = restricted_columns(columns, filter)?;
        let score = (sets.len(), bounded);
        Some((score, ReadSeek::Ordered {
            index: name.to_owned(), arity: columns.len(), window: OrderedWindow { prefixes: pinned_prefixes(sets), next },
        }))
    }).collect();
    candidates.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
    candidates.into_iter().map(|(_, seek)| seek).collect()
}

fn restricted_columns(columns: &[String], filter: &Filter) -> Option<(Vec<BTreeSet<WrittenValue>>, KeyRange, bool)> {
    let (sets, next) = ordered_constraints(columns, Some(filter));
    let bounded = seek_step::next_range_bounded(next.0.is_empty(), next.1.is_empty());
    seek_step::read_seek_score_admitted(sets.len(), bounded).then_some((sets, next, bounded))
}

fn ordered_constraints(columns: &[String], filter: Option<&Filter>) -> (Vec<BTreeSet<WrittenValue>>, KeyRange) {
    ordered_constraints_with(columns, filter, None)
}

fn ordered_constraints_with(
    columns: &[String], filter: Option<&Filter>, labels: Option<(&str, &BTreeSet<WrittenValue>)>,
) -> (Vec<BTreeSet<WrittenValue>>, KeyRange) {
    let mut sets = Vec::new();
    let mut product = 1usize;
    for column in columns {
        let values = match labels {
            Some((name, values)) if column == name => Some(values.clone()),
            _ => filter.and_then(|filter| pinned(filter, column)),
        };
        let Some(values) = values else { break };
        let Some(next) = seek_step::prefix_product_step(product, values.len()) else { break };
        product = next;
        sets.push(values);
    }
    let next = filter.zip(columns.get(sets.len())).map_or_else(KeyRange::default, |(filter, column)| next_range(filter, column));
    (sets, next)
}

/// One prefix for each way to take a value of every set ([`choices::choices`]).
fn pinned_prefixes(sets: Vec<BTreeSet<WrittenValue>>) -> Vec<Vec<Value>> {
    let sets: Vec<Vec<WrittenValue>> = sets.into_iter().map(|values| values.into_iter().collect()).collect();
    let counts: Vec<usize> = sets.iter().map(Vec::len).collect();
    choices::choices(&counts).into_iter()
        .map(|choice| choice.into_iter().zip(&sets).filter_map(|(at, values)| values.get(at).map(|value| value.as_value().clone())).collect())
        .collect()
}

/// A spatial read fixes the whole declared partition tuple by equality or membership.
pub(super) fn spatial_prefixes(columns: &[String], filter: Option<&Filter>) -> Option<Vec<Vec<Value>>> {
    let (sets, _) = ordered_constraints(columns, filter);
    seek_step::spatial_prefixes_complete(sets.len(), columns.len()).then(|| pinned_prefixes(sets))
}

/// How a read seeks the rows `predicate` may match: through the `units` index where its filter requires a unit or a span
/// ([`sought_posting`]); every row of the table where it selects every place, since an ordered index's entries lead with
/// their place; and otherwise as [`read_seek`] chooses.
#[cfg(test)]
pub fn predicate_seek(def: &TableDef, predicate: &Predicate) -> ReadSeek {
    predicate_seeks(def, predicate).into_iter().next().unwrap_or(ReadSeek::Places)
}

/// Every seek a read of `predicate` may choose, its static choice first: the `units` seek alone where the filter requires a
/// unit or a span, none where the predicate selects every place, and otherwise each of [`read_seeks`].
pub fn predicate_seeks(def: &TableDef, predicate: &Predicate) -> Vec<ReadSeek> {
    if let Some(posting) = predicate.row_filter().and_then(sought_posting) {
        return vec![ReadSeek::Units { posting }];
    }
    if predicate.every_place() {
        return Vec::new();
    }
    read_seeks(def, predicate.row_filter())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ordered_merge::observed::observed;

    fn within(range: &KeyRange, key: &[u8]) -> bool { KeySpan::of(range).holds(key) }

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
    fn point_range_excludes_even_the_shortest_extension() {
        let key = row_key(b"p", b"a");
        let range = row_point(&key);
        assert!(within(&range, &key));
        assert_eq!(range.1, row_key(b"p", b"a\0"));
        assert!(!within(&range, &range.1));
    }

    #[test]
    fn a_decimal_seeks_the_integer_that_equals_it_and_bounds_no_window() {
        use crate::model::{ColumnDef, IndexDef};
        let def = TableDef {
            table: TableName::new("app", "t").unwrap(),
            columns: vec![ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "by_n".into(), kind: IndexKind::Ordered { columns: vec!["n".into()] } }],
            valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        };
        let field = || Column::Field("n".into());
        let decimal = |unscaled, scale| Value::Decimal { scale, unscaled };
        let test = |op, value| Filter::Compare { column: field(), op, value };
        let row = |n| Row {
            id: b"a".to_vec(), place: b"p".to_vec(), valid: Default::default(), expires: None, units: BTreeSet::new(),
            columns: std::collections::BTreeMap::from([("n".to_owned(), Value::Int64(n))]),
        };
        for filter in [
            test(Compare::Eq, decimal(500, 2)),
            test(Compare::Eq, decimal(55, 1)),
            Filter::In { column: field(), values: vec![decimal(500, 2), Value::Int64(6), decimal(65, 1)] },
            Filter::And(vec![test(Compare::Eq, decimal(50, 1)), test(Compare::Eq, Value::Int64(5))]),
            test(Compare::Gt, decimal(55, 1)),
            Filter::And(vec![test(Compare::Ge, Value::Int64(5)), test(Compare::Lt, decimal(65, 1))]),
        ] {
            let ReadSeek::Ordered { window, .. } = read_seek(&def, Some(&filter)) else {
                assert!(matches!(filter, Filter::Compare { op: Compare::Gt, .. }), "{filter:?} seeks the index");
                continue;
            };
            for n in 4..8 {
                let (sought, matched) = (window.admits_row(&["n".to_owned()], &row(n)), filter.matches(&row(n)));
                assert!(sought || !matched, "{filter:?} loses {n}");
                if !matches!(filter, Filter::And(_)) { assert_eq!(sought, matched, "{filter:?} at {n}"); }
            }
        }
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
    fn puts_deletes_and_erasures_post_the_same_identity_at_the_batch_position() {
        let table = TableName::new("app", "t").unwrap();
        let row = Row {
            id: vec![0, 255], place: b"a\0b".to_vec(), valid: Default::default(), expires: Some(50),
            units: BTreeSet::from([vec![7]]), columns: Default::default(),
        };
        let position = 0x0102_0304_fafb_fcfd_u64;
        let expected = Entry::Put {
            index: Index::Changes.of(&table),
            key: [b"a\0\xffb\0\x01".as_slice(), &position.to_be_bytes(), &row.id].concat(),
            row: row.key(), place: row.place.clone(),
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

    /// A span is posted beside the units, under a digest that no unit has.
    #[test]
    fn a_put_posts_the_span_of_its_row_and_a_conjunct_that_requires_one_seeks_it() {
        let table = TableName::new("app", "t").unwrap();
        let mut row = Row {
            id: b"a".to_vec(), place: b"p".to_vec(), valid: Default::default(), expires: None,
            units: BTreeSet::from([b"same".to_vec()]), columns: Default::default(),
        };
        row.columns.insert(SPAN.into(), Value::Binary(b"same".to_vec()));
        let (unit, span) = (Posting::Unit(b"same".to_vec()), Posting::Span(b"same".to_vec()));
        assert_ne!(unit.digest(), span.digest());
        let batch = put_row(RowBatch::<(), (), ()>::new(1), &table, &row, (), ()).unwrap();
        let posted: BTreeSet<_> = batch.into_steps().into_iter().filter_map(|step| match step {
            Step::Entry(Entry::Put { index, key, .. }, ()) if index == Index::Units.of(&table) => Some(key),
            _ => None,
        }).collect();
        assert_eq!(posted, BTreeSet::from([unit.entry(&row.key()), span.entry(&row.key())]));
        for posting in [&unit, &span] {
            assert!(posting.is_on(&table, &row) && within(&posting.entries(), &posting.entry(&row.key())));
            assert_eq!(unit_row(&posting.entry(&row.key())), Some(row.key()));
        }
        let compare = |op, value| Filter::Compare { column: Column::Field(SPAN.into()), op, value };
        let live = Filter::Compare { column: Column::Expires, op: Compare::Gt, value: Value::Timestamp(4) };
        let required = compare(Compare::Eq, Value::Binary(b"same".to_vec()));
        assert_eq!(sought_posting(&Filter::And(vec![live, required.clone()])), Some(span));
        assert_eq!(sought_posting(&Filter::Not(Box::new(required))), None);
        assert_eq!(sought_posting(&compare(Compare::Ge, Value::Binary(b"same".to_vec()))), None);
        assert_eq!(sought_posting(&compare(Compare::Eq, Value::Null)), None);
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
        for op in [Compare::Le, Compare::Eq] {
            assert_eq!(expiry_range(&compare(op, i64::MAX)), None, "a row can expire at the greatest instant");
            assert!(matches!(expiry_range(&compare(op, i64::MAX - 1)), Some((_, i64::MAX))));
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
                assert_eq!(sought_posting(&filter), Some(Posting::Unit(b"u1".to_vec())));
                assert!(!filter.matches_columns(&row(Some(0), b"u2")), "a row without the unit");
                assert!(!filter.matches_columns(&row(None, b"u1")), "a row without an expiry");
                for expires in instants.into_iter().filter(|at| filter.matches_columns(&row(Some(*at), b"u1"))) {
                    let Some((from, to)) = expiry_range(&filter) else { continue };
                    assert!(from.is_none_or(|from| from <= expires) && expires < to, "{filter:?} selects {expires}");
                }
            }
        }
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
    fn the_entries_of_a_unit_at_a_place_hold_no_row_of_another_place() {
        // In the order of their storage keys, which is not the order of their names.
        let places: [&[u8]; 6] = [b"", b"a", b"\xff", b"a\0", b"ab", b"a\0b"];
        let ranges = Posting::Unit(b"u1".to_vec()).entries_at(&places.iter().map(|place| place.to_vec()).collect()).unwrap();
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
        assert_eq!(Posting::Unit(b"u1".to_vec()).entries_at(&BTreeSet::new()), Some(Vec::new()));
        assert_eq!(Posting::Unit(b"u1".to_vec()).entries_at(&[vec![0; 65536]].into()), None);
        assert_eq!(reach::unit_ranges(&[0; 32], &[b"ab".as_slice(), b"a"]), None, "a page can't go on over ranges out of their order");
        assert_eq!(reach::unit_ranges(&[0; 32], &[b"a".as_slice(), b"a"]), None);
    }

    #[test]
    fn a_units_entry_names_its_row_and_a_required_unit_is_sought_at_every_place() {
        for (unit, key) in [(b"u1".as_slice(), row_key(b"home", b"a")), (b"", row_key(b"t\0a", b"\0")), (b"\0\xff", row_key(b"", b"x"))] {
            assert_eq!(unit_row(&units_key(unit, &key)), Some(key.clone()));
            assert!(within(&unit_entries(unit), &units_key(unit, &key)));
        }
        let unit = |bytes: &[u8]| Filter::Contains { column: Column::Units, value: Value::Binary(bytes.to_vec()) };
        let field = Filter::Compare { column: Column::Field("part".to_owned()), op: Compare::Eq, value: Value::Binary(b"a".to_vec()) };
        assert_eq!(sought_posting(&unit(b"u1")), Some(Posting::Unit(b"u1".to_vec())));
        assert_eq!(sought_posting(&Filter::And(vec![field.clone(), unit(b"u2"), unit(b"u3")])), Some(Posting::Unit(b"u2".to_vec())));
        assert_eq!(sought_posting(&Filter::Or(vec![unit(b"u1")])), None, "only the top-level conjunction requires a unit");
        assert_eq!(sought_posting(&Filter::Not(Box::new(unit(b"u1")))), None);
        let def = parts_table();
        assert_eq!(predicate_seek(&def, &every_place(Some(Filter::And(vec![field.clone(), unit(b"u1")])))),
            ReadSeek::Units { posting: Posting::Unit(b"u1".to_vec()) }, "the unit index serves an every-place read before any ordered index");
        assert_eq!(predicate_seek(&def, &every_place(Some(field.clone()))), ReadSeek::Places,
            "an ordered index seeks place by place, so an every-place read reads the table whole");
        let mut named = every_place(Some(field));
        named.places.insert(b"home".to_vec());
        assert!(matches!(predicate_seek(&def, &named), ReadSeek::Ordered { .. }));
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
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
            rewind_exempt: false,
        }
    }

    #[test]
    fn ordered_values_order_as_values_do_and_a_composite_entry_splits_back_to_its_row() {
        let encode = |value: &Value| { let mut out = Vec::new(); assert!(ordered_field(&value.field(), &mut out)); out };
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
        assert!(!ordered_field(&Value::List(Vec::new()).field(), &mut Vec::new()));
        let range = ordered_prefix(b"p", &[Value::Binary(b"u\0".to_vec())]).unwrap();
        assert!(within(&place_entries(b"p"), &range.0), "a prefix stays inside its place");
        assert!(!within(&range, &ordered_prefix(b"p", &[Value::Binary(b"u".to_vec())]).unwrap().0), "a shorter value is another value");
    }

    #[test]
    fn an_ordered_tuple_names_all_rows_with_the_same_indexed_values() {
        use crate::{index_projection::{Image, projection}, model::ValidTime};
        use rtdb_index::{derive::ProjectableImage, projection::{FlatRouting, VersionId}};

        let def = parts_table();
        let index = def.index("by_part_rank").unwrap();
        let IndexKind::Ordered { columns } = &index.kind else { panic!("expected an ordered index") };
        let projection = projection(&def, index, &[]).unwrap();
        let place = b"a\0place";
        let part = Value::Binary(b"key\0value".to_vec());
        let tuple = ordered_tuple_key(place, [&part, &Value::Null]).unwrap();
        let range = ordered_prefix(place, &[part.clone(), Value::Null]).unwrap();
        assert_eq!(range.0, tuple);
        let entry = |id: u8, rank: Option<i64>| {
            let mut row = Row {
                id: vec![id],
                place: place.to_vec(),
                columns: [("part".to_owned(), part.clone())].into(),
                units: BTreeSet::new(),
                valid: ValidTime::ALWAYS,
                expires: None,
            };
            if let Some(rank) = rank {
                row.columns.insert("rank".to_owned(), Value::Int64(rank));
            }
            let query_key = ordered_row_key(columns, &row).unwrap();
            let image = Image { row, version: VersionId { iid: [id; 16], system_from: 1, version: 1, ordinal: 0 } };
            let (entry_key, _, _) = projection.derive(&image.project(&[]), &FlatRouting).entries.pop().unwrap();
            assert_eq!(entry_key, query_key);
            entry_key
        };
        let first = entry(1, None);
        let second = entry(2, None);
        assert_ne!(first, second);
        assert!(within(&range, &first));
        assert!(within(&range, &second));
        assert!(!within(&range, &entry(1, Some(0))));
        assert_eq!(ordered_tuple_key(place, [&Value::List(Vec::new())]), None);
    }

    #[test]
    fn range_access_describes_the_admitted_page_and_prefers_primary_keys() {
        let mut def = parts_table();
        def.indexes.reverse();
        let mut predicate = every_place(None);
        predicate.table = def.table.clone();
        predicate.places.insert(b"home".to_vec());
        assert_eq!(range_access(&def, &predicate), RangeAccess::Scan);
        let part = Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Binary(vec![1]) };
        let rank = Filter::Compare { column: Column::Field("rank".into()), op: Compare::Gt, value: Value::Int64(3) };
        let id = Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![1]) };
        predicate.filter = Some(part.clone());
        assert!(matches!(range_access(&def, &predicate), RangeAccess::Ordered { index, .. } if index == "by_part"));
        predicate.filter = Some(Filter::And(vec![part.clone(), rank]));
        let RangeAccess::Ordered { order, index, predicate_in_ranges } = range_access(&def, &predicate) else { panic!() };
        assert_eq!(index, "by_part_rank");
        assert_eq!(order, [OrderKey { column: Column::Field("rank".into()), descending: false }]);
        let page = ordered_page(&def, &predicate, &order, None).unwrap();
        assert_eq!(index, page.index);
        assert!(page.window.is_restricted());
        assert_eq!(predicate_in_ranges, page.predicate_in_ranges());
        predicate.filter = Some(Filter::And(vec![part, id]));
        assert_eq!(range_access(&def, &predicate), RangeAccess::PrimaryKeys);
    }

    #[test]
    fn every_pinned_or_bounded_index_is_a_seek_candidate_in_static_preference_order() {
        let def = parts_table();
        let field = |name: &str| Column::Field(name.to_owned());
        let parts = Filter::In { column: field("part"), values: vec![Value::Binary(b"a".to_vec())] };
        let ranked = Filter::And(vec![parts.clone(), Filter::Compare { column: field("rank"), op: Compare::Eq, value: Value::Int64(3) }]);
        let names = |filter: &Filter| read_seeks(&def, Some(filter)).into_iter().map(|seek| match seek {
            ReadSeek::Ordered { index, .. } => index,
            other => panic!("an ordered candidate, not {other:?}"),
        }).collect::<Vec<_>>();
        assert_eq!(names(&ranked).first(), Some(&"by_part_rank".to_owned()));
        assert!(names(&ranked).contains(&"by_part".to_owned()));
        assert_eq!(read_seek(&def, Some(&ranked)), read_seeks(&def, Some(&ranked)).remove(0));
        assert!(read_seeks(&def, None).is_empty());
    }

    #[test]
    fn a_read_seeks_the_index_its_filter_pins_most_leading_columns_of() {
        let def = parts_table();
        let part = |value: &[u8]| Value::Binary(value.to_vec());
        let field = |name: &str| Column::Field(name.to_owned());
        let parts = Filter::In { column: field("part"), values: vec![part(b"a"), part(b"b"), Value::Null, part(b"a")] };
        assert_eq!(read_seek(&def, Some(&parts)), ReadSeek::Ordered {
            index: "by_part".to_owned(), arity: 1,
            window: OrderedWindow { prefixes: vec![vec![part(b"a")], vec![part(b"b")]], next: KeyRange::default() },
        });
        let ranked = Filter::And(vec![parts.clone(), Filter::Compare { column: field("rank"), op: Compare::Eq, value: Value::Int64(3) }]);
        assert_eq!(read_seek(&def, Some(&ranked)), ReadSeek::Ordered {
            index: "by_part_rank".to_owned(), arity: 2,
            window: OrderedWindow {
                prefixes: vec![vec![part(b"a"), Value::Int64(3)], vec![part(b"b"), Value::Int64(3)]],
                next: KeyRange::default(),
            },
        });
        assert_eq!(read_seek(&def, None), ReadSeek::Places);
        let rank_only = Filter::Compare { column: field("rank"), op: Compare::Eq, value: Value::Int64(3) };
        assert_eq!(read_seek(&def, Some(&rank_only)), ReadSeek::Places, "only a leading column narrows");
        let either = Filter::Or(vec![parts.clone()]);
        assert_eq!(read_seek(&def, Some(&either)), ReadSeek::Places, "only the top-level conjunction pins");
        let none = Filter::And(vec![parts, Filter::Compare { column: field("part"), op: Compare::Eq, value: part(b"c") }]);
        assert_eq!(read_seek(&def, Some(&none)), ReadSeek::Ordered {
            index: "by_part".to_owned(), arity: 1,
            window: OrderedWindow { prefixes: Vec::new(), next: KeyRange::default() },
        },
            "pins that exclude each other match no row and seek nothing");
    }

    #[test]
    fn a_read_seeks_strict_and_inclusive_bounds_after_each_equality_prefix() {
        let part = |value: &[u8]| Value::Binary(value.to_vec());
        let rank = |op, value| Filter::Compare { column: Column::Field("rank".into()), op, value: Value::Int64(value) };
        let filter = Filter::And(vec![
            Filter::In { column: Column::Field("part".into()), values: vec![part(b"a"), part(b"b")] },
            rank(Compare::Ge, 1),
            rank(Compare::Gt, 2),
            rank(Compare::Le, 4),
            rank(Compare::Lt, 7),
        ]);
        let ReadSeek::Ordered { index, window, .. } = read_seek(&parts_table(), Some(&filter)) else { panic!("an ordered seek") };
        assert_eq!(index, "by_part_rank");
        let ranges = window.ranges(b"home").collect::<Vec<_>>();
        assert_eq!(ranges.len(), 2);
        for place in [b"home".as_slice(), b"remote".as_slice()] {
            for name in [b"a", b"b", b"c"] {
                for rank in [1, 2, 3, 4, 5] {
                    let (key, _) = ordered_prefix(place, &[part(name), Value::Int64(rank)]).unwrap();
                    assert_eq!(ranges.iter().any(|range| within(range, &key)), place == b"home" && name != b"c" && (3..=4).contains(&rank));
                }
            }
        }
    }

    #[test]
    fn a_covered_count_summarizes_only_its_pinned_membership_prefixes() {
        let part = |name| Value::Binary(vec![name]);
        let query = Query {
            predicate: every_place(Some(Filter::In {
                column: Column::Field("part".into()), values: vec![part(b'a'), part(b'c')],
            })),
            shape: Shape::Count,
            staged: Default::default(),
            section_after: None,
        };
        let def = parts_table();
        let plan = aggregate_index(&def, &query, None).unwrap();
        assert!(plan.predicate_in_ranges);
        assert_eq!(plan.name, "by_part");
        let ranges = plan.window.ranges(b"home").collect::<Vec<_>>();
        for name in [b'a', b'b', b'c'] {
            let (key, _) = ordered_prefix(b"home", &[part(name)]).unwrap();
            assert_eq!(ranges.iter().any(|range| within(range, &key)), name != b'b');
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

    #[test]
    fn nested_and_exposes_a_prefix_but_or_and_not_remain_residuals() {
        let def = parts_table();
        let prefix = Filter::Compare {
            column: Column::Field("part".into()), op: Compare::Eq, value: Value::Binary(vec![1]),
        };
        let rank = Filter::Compare {
            column: Column::Field("rank".into()), op: Compare::Gt, value: Value::Int64(2),
        };
        let query = Query {
            predicate: every_place(Some(Filter::And(vec![Filter::And(vec![prefix.clone(), rank.clone()])]))),
            shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let plan = aggregate_index(&def, &query, None).unwrap();
        assert!(plan.predicate_in_ranges);
        assert_eq!(plan.name, "by_part_rank");
        for filter in [Filter::Or(vec![prefix.clone(), rank]), Filter::Not(Box::new(prefix))] {
            assert!(matches!(read_seek(&def, Some(&filter)), ReadSeek::Places));
        }
    }

    #[test]
    fn place_scoped_count_replays_only_explicit_admitted_places() {
        let def = parts_table();
        let admitted = BTreeSet::from([vec![], b"home".to_vec()]);
        let labels = Some((crate::model::PLACE, &admitted));
        let mut query = Query {
            predicate: every_place(None), shape: Shape::CompleteCount, staged: Default::default(), section_after: None,
        };
        assert!(aggregate_index(&def, &query, labels).is_none());
        query.predicate.places.insert(b"home".to_vec());
        assert!(aggregate_index(&def, &query, labels).is_some());
        for hidden in [vec![], b"away".to_vec()] {
            query.predicate.places.insert(hidden.clone());
            assert!(aggregate_index(&def, &query, labels).is_none());
            query.predicate.places.remove(&hidden);
        }
    }

    #[test]
    fn a_scoped_aggregate_requires_a_pinned_stored_label() {
        use super::super::model::IndexDef;

        let labels = BTreeSet::from([vec![], b"allow".to_vec()]);
        let query = Query {
            predicate: every_place(None), shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let mut def = parts_table();
        let field = |value: &[u8]| Value::Binary(value.to_vec());
        let plan = aggregate_index(&def, &query, Some(("part", &labels))).unwrap();
        let ranges = plan.window.ranges(b"home").collect::<Vec<_>>();
        assert_eq!(ranges, vec![ordered_prefix(b"home", &[field(b"allow")]).unwrap()]);

        def.indexes = vec![IndexDef {
            name: "by_rank_part".into(), kind: IndexKind::Ordered { columns: vec!["rank".into(), "part".into()] },
        }];
        assert!(aggregate_index(&def, &query, Some(("part", &labels))).is_none());
        let mut query = query;
        query.predicate.filter = Some(Filter::Compare { column: Column::Field("rank".into()), op: Compare::Eq, value: Value::Int64(3) });
        let plan = aggregate_index(&def, &query, Some(("part", &labels))).unwrap();
        assert_eq!(plan.window.ranges(b"home").collect::<Vec<_>>(), vec![
            ordered_prefix(b"home", &[Value::Int64(3), field(b"allow")]).unwrap(),
        ]);
        def.columns.iter_mut().find(|column| column.name == "part").unwrap().backfill = Some(field(b"allow"));
        assert!(aggregate_index(&def, &query, Some(("part", &labels))).is_none());
    }

    #[test]
    fn a_float_seek_agrees_with_predicates_at_signed_zero_infinities_and_nan() {
        use super::super::model::{F64, IndexDef};

        let mut def = parts_table();
        def.columns.iter_mut().find(|column| column.name == "rank").unwrap().ty = ColumnType::Float64;
        def.indexes = vec![IndexDef {
            name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into()] },
        }];
        let values = [
            f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY,
            f64::from_bits(0xfff0_0000_0000_0001), f64::from_bits(0x7ff8_0000_0000_0042),
        ].map(|float| Value::Float64(F64(float)));
        let place = b"home";
        let column = Column::Field("rank".into());
        for bound in &values {
            for op in [Compare::Eq, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge] {
                let filter = Filter::Compare { column: column.clone(), op, value: bound.clone() };
                let ReadSeek::Ordered { window, .. } = read_seek(&def, Some(&filter)) else {
                    panic!("expected an ordered seek for {op:?} {bound:?}");
                };
                let query = Query {
                    predicate: every_place(Some(filter.clone())),
                    shape: Shape::Aggregate {
                        group_by: Vec::new(), measures: vec![Measure::Min("rank".into()), Measure::Max("rank".into())],
                    },
                    staged: Default::default(),
                    section_after: None,
                };
                let aggregate = aggregate_index(&def, &query, None).unwrap();
                assert!(aggregate.predicate_in_ranges);
                for value in values.iter().chain([&Value::Null]) {
                    let matches = filter.matches_columns(&|_| value.clone());
                    let (key, _) = ordered_prefix(place, std::slice::from_ref(value)).unwrap();
                    assert_eq!(window.ranges(place).any(|range| within(&range, &key)), matches, "{value:?} {op:?} {bound:?}");
                    assert_eq!(aggregate.window.ranges(place).any(|range| within(&range, &key)), matches);
                }
            }
        }
    }

    /// Admission refuses an operand of another type, but a read recorded before it did keeps its filter and the ranges
    /// of its window. A later change is sought in those ranges before the query is checked again, so they must hold
    /// every row that the filter selects. A registered interest is checked for each page and refuses first.
    #[test]
    fn a_bound_of_another_type_cuts_the_keys_where_the_row_test_does() {
        let mut def = parts_table();
        def.indexes = vec![super::super::model::IndexDef {
            name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into()] },
        }];
        let values = [
            Value::Bool(true), Value::Int64(5), Value::Float64(super::super::model::F64(5.0)), Value::Utf8("5".into()),
            Value::Binary(vec![5]), Value::Timestamp(5), Value::Id(vec![5]),
        ];
        for bound in &values {
            for op in [Compare::Eq, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge] {
                let filter = Filter::Compare { column: Column::Field("rank".into()), op, value: bound.clone() };
                let ReadSeek::Ordered { window, .. } = read_seek(&def, Some(&filter)) else { panic!("{filter:?} seeks") };
                for value in values.iter().chain([&Value::Null]) {
                    let (key, _) = ordered_prefix(b"home", std::slice::from_ref(value)).unwrap();
                    assert_eq!(
                        window.ranges(b"home").any(|range| within(&range, &key)), filter.matches_columns(&|_| value.clone()),
                        "{value:?} {op:?} {bound:?}",
                    );
                }
            }
        }
    }

    #[test]
    fn a_spatial_read_requires_each_declared_partition_field_in_the_prefix() {
        let fields = ["part".into(), "rank".into()];
        let places = Filter::In { column: Column::Field("part".into()), values: vec![Value::Binary(vec![1]), Value::Binary(vec![2])] };
        let rank = Filter::Compare { column: Column::Field("rank".into()), op: Compare::Eq, value: Value::Int64(3) };
        assert!(spatial_prefixes(&fields, Some(&places)).is_none());
        assert!(spatial_prefixes(&fields, Some(&rank)).is_none());
        assert_eq!(spatial_prefixes(&fields, Some(&Filter::And(vec![places, rank]))), Some(vec![
            vec![Value::Binary(vec![1]), Value::Int64(3)],
            vec![Value::Binary(vec![2]), Value::Int64(3)],
        ]));
        let null = Filter::IsNull(Column::Field("part".into()));
        let one = Filter::Compare { column: Column::Field("rank".into()), op: Compare::Eq, value: Value::Int64(3) };
        let nulls = Filter::And(vec![null.clone(), one.clone()]);
        assert_eq!(spatial_prefixes(&fields, Some(&nulls)), Some(vec![vec![Value::Null, Value::Int64(3)]]));
        let neither = Filter::And(vec![null, Filter::In { column: Column::Field("part".into()), values: vec![Value::Null] }, one]);
        assert_eq!(spatial_prefixes(&fields, Some(&neither)), Some(Vec::new()), "a membership test holds on no null");
    }

    #[test]
    fn an_ordered_witness_clips_each_place_run_to_the_global_lookahead() {
        let part = Value::Binary(b"p".to_vec());
        let predicate = every_place(Some(Filter::Compare {
            column: Column::Field("part".into()), op: Compare::Eq, value: part.clone(),
        }));
        let mut suffix = Vec::new();
        ordered_field(&Value::Int64(3).field(), &mut suffix);
        ordered_bytes(b"m", &mut suffix);
        for descending in [false, true] {
            let order = [Column::Field("rank".into()), Column::Id].map(|column| OrderKey { column, descending });
            let plan = ordered_page(&parts_table(), &predicate, &order, None).unwrap();
            for place in [b"left".as_slice(), b"right".as_slice()] {
                let run = plan.ranges(place).next().unwrap();
                let witness = observed(&[run], descending, Some((suffix.as_slice(), b"left".as_slice()))).remove(0);
                for rank in [2, 3, 4] {
                    let (mut key, _) = ordered_prefix(place, &[part.clone(), Value::Int64(rank)]).unwrap();
                    ordered_bytes(b"m", &mut key);
                    let before = if descending { rank > 3 } else { rank < 3 };
                    assert_eq!(within(&witness, &key), before || (rank == 3 && place == b"left"));
                }
            }
        }
    }

    #[test]
    fn primary_order_uses_the_intersection_of_the_selected_runs() {
        let def = parts_table();
        let membership = |ids: &[u8]| Filter::In {
            column: Column::Field("part".into()),
            values: ids.iter().map(|id| Value::Binary(vec![*id])).chain([Value::Null]).collect(),
        };
        let plan = |right: &[u8]| {
            let predicate = every_place(Some(Filter::And(vec![membership(&[1, 2]), membership(right)])));
            ordered_page(&def, &predicate, &[], None).unwrap()
        };
        let single = plan(&[2, 2, 3]);
        assert!(single.has_single_id_run());
        assert_eq!(single.ranges(b"one").count(), 1);
        assert!(!plan(&[1, 2]).has_single_id_run());
        assert!(!plan(&[3]).has_single_id_run());
    }

    #[test]
    fn ordered_pages_refine_singletons_without_expanding_runs_or_losing_id_ties() {
        let mut def = parts_table();
        def.indexes.insert(0, super::super::model::IndexDef {
            name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec!["rank".into()] },
        });
        let part = Value::Binary(vec![1]);
        let predicate = |values| every_place(Some(Filter::In { column: Column::Field("part".into()), values }));
        let single = predicate(vec![part.clone()]);
        let multiple = predicate(vec![part.clone(), Value::Binary(vec![2])]);
        let cursor = Keyset(vec![Value::Int64(3), Value::Id(vec![5]), Value::Id(vec![5])]);
        for descending in [false, true] {
            let order = [Column::Field("rank".into()), Column::Id].map(|column| OrderKey { column, descending });
            let residual = ordered_page(&def, &multiple, &order, None).unwrap();
            assert_eq!(residual.index, "by_rank");
            assert!(!residual.predicate_in_ranges());
            assert!(residual.require_histories(0, 0).is_ok());
            assert!(residual.require_histories(2, 1).is_err());
            assert!(residual.require_histories(1, 2).is_err());
            let bounded = every_place(Some(Filter::And(vec![
                single.row_filter().unwrap().clone(),
                Filter::Compare { column: Column::Field("rank".into()), op: Compare::Lt, value: Value::Int64(8) },
            ])));
            assert!(ordered_page(&def, &bounded, &order, None).unwrap().predicate_in_ranges());
            for after in [None, Some(&cursor)] {
                let plan = ordered_page(&def, &single, &order, after).unwrap();
                assert_eq!(plan.index, "by_part_rank");
                assert!(plan.predicate_in_ranges());
                let run = plan.ranges(b"one").next().unwrap();
                for id in [4, 5, 6] {
                    let (mut key, _) = ordered_prefix(b"one", &[part.clone(), Value::Int64(3)]).unwrap();
                    ordered_bytes(&[id], &mut key);
                    assert_eq!(within(&run.range, &key), after.is_none() || if descending { id < 5 } else { id > 5 });
                }
            }
        }
    }

    #[test]
    fn an_ordered_page_intersects_each_pinned_prefix_with_its_cursor() {
        let part = |name: u8| Value::Binary(vec![name]);
        let rank = Column::Field("rank".into());
        let mut predicate = every_place(Some(Filter::And(vec![
            Filter::In { column: Column::Field("part".into()), values: vec![part(b'a'), part(b'b')] },
            Filter::Compare { column: rank.clone(), op: Compare::Ge, value: Value::Int64(2) },
        ])));
        predicate.places.insert(b"home".to_vec());
        let cursor = Keyset(vec![Value::Int64(3), Value::Id(b"m".to_vec()), Value::Id(b"m".to_vec())]);
        for descending in [false, true] {
            let order = [OrderKey { column: rank.clone(), descending }, OrderKey { column: Column::Id, descending }];
            let plan = ordered_page(&parts_table(), &predicate, &order, Some(&cursor)).unwrap();
            assert_eq!(plan.index, "by_part_rank");
            let ranges = plan.ranges(b"home").collect::<Vec<_>>();
            assert_eq!(ranges.len(), 2);
            for name in [b'a', b'b', b'c'] {
                for rank in [1, 2, 3, 4] {
                    for id in [b'a', b'm', b'z'] {
                        let (mut key, _) = ordered_prefix(b"home", &[part(name), Value::Int64(rank)]).unwrap();
                        ordered_bytes(&[id], &mut key);
                        let admitted = if descending { (rank, id) < (3, b'm') } else { (rank, id) > (3, b'm') };
                        assert_eq!(ranges.iter().any(|run| within(&run.range, &key)), name != b'c' && rank >= 2 && admitted);
                    }
                }
            }
        }
    }

    #[test]
    fn membership_seeks_keep_requested_prefixes_in_the_merge_key_and_resume() {
        let part = |name| Value::Binary(vec![name]);
        let field = Column::Field("part".into());
        let rank = Column::Field("rank".into());
        let predicate = every_place(Some(Filter::And(vec![
            Filter::In { column: field.clone(), values: vec![part(3), part(1), part(2), part(1), Value::Null] },
            Filter::Compare { column: rank.clone(), op: Compare::Lt, value: Value::Int64(5) },
        ])));
        let place = b"home";
        let key = |name, number, id| {
            let mut bytes = ordered_tuple_key(place, &[part(name), Value::Int64(number)]).unwrap();
            ordered_bytes(&[id], &mut bytes);
            bytes
        };
        let suffix = &key(2, 3, 7)[ordered_place(place).len()..];
        for descending in [false, true] {
            let order = [field.clone(), rank.clone(), Column::Id].map(|column| OrderKey { column, descending });
            let mut plan = ordered_page(&parts_table(), &predicate, &order, None).unwrap();
            let runs = plan.ranges(place).collect::<Vec<_>>();
            assert_eq!(runs.len(), 3);
            assert!(runs.iter().all(|run| run.suffix_start == ordered_place(place).len()));
            let observed = observed(&runs, descending, Some((suffix, place.as_slice())));
            plan.after_candidate(suffix.to_vec(), place.to_vec());
            let remaining = plan.ranges(place).collect::<Vec<_>>();
            assert_eq!(remaining.len(), 2);
            for name in 0..=4 {
                for number in 2..=5 {
                    for id in 6..=8 {
                        let bytes = key(name, number, id);
                        let selected = (1..=3).contains(&name) && number < 5;
                        let later = if descending { (name, number, id) < (2, 3, 7) } else { (name, number, id) > (2, 3, 7) };
                        assert_eq!(observed.iter().any(|range| within(range, &bytes)), selected && !later);
                        assert_eq!(remaining.iter().any(|run| within(&run.range, &bytes)), selected && later);
                    }
                }
            }
        }
    }

    #[test]
    fn an_open_ended_ordered_seek_stays_inside_its_place() {
        let lower = Filter::Compare {
            column: Column::Field("part".into()), op: Compare::Ge, value: Value::Binary(b"b".to_vec()),
        };
        let ReadSeek::Ordered { index, window, .. } = read_seek(&parts_table(), Some(&lower)) else { panic!("an ordered seek") };
        assert_eq!(index, "by_part");
        let ranges = window.ranges(b"home").collect::<Vec<_>>();
        assert_eq!(ranges, vec![(
            ordered_prefix(b"home", &[Value::Binary(b"b".to_vec())]).unwrap().0,
            place_entries(b"home").1,
        )]);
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
        let ReadSeek::Ordered { index, window, .. } = read_seek(&def, Some(&filter)) else { panic!("an ordered seek") };
        assert_eq!((index.as_str(), window.ranges(b"home").count()), ("by_part", 40));
    }
}
