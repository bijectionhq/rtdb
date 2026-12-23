use crate::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use std::{any::Any, fmt, str::FromStr, sync::Arc};

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Iid(pub [u8; 16]);

impl Iid {
    pub const MIN: Self = Self([0; 16]);
    pub const MAX: Self = Self([u8::MAX; 16]);

    pub fn from_slice(bytes: &[u8]) -> Result<Self> {
        let bytes: [u8; 16] = bytes.try_into().map_err(|_| {
            Anomaly::from_code(crate::errors::INVALID_IID, "An IID contains exactly 16 bytes")
                .with_context("length", bytes.len().into())
        })?;
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 16] { &self.0 }

    /// Returns the unsigned two-bit bucket at a trie depth in `0..64`.
    pub fn bucket(&self, depth: usize) -> Result<u8> {
        let Some(byte) = self.0.get(depth / 4) else {
            return Err(Anomaly::from_code(crate::errors::INVALID_TRIE_DEPTH, "IID trie depth exceeds 63"));
        };
        Ok((byte >> (6 - (depth % 4) * 2)) & 3)
    }

    /// The iid of a placed row: its place's four bytes, then the first twelve of `home`, its iid at `Home`.
    pub fn placed(place: [u8; 4], home: &Self) -> Self { Self(placed::at(place, &home.0)) }
}

mod place;
pub use place::Place;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod placed;
mod placing;
pub use placing::{Addressed, Keyed, Locality, PlacedBy, addressed, keyed, locality};

/// The refusal of a placement declaration that changes a table's class: a class, `Home` included, never changes once
/// the table holds a declaration or a row.
pub const PLACEMENT_IMMUTABLE: &str = "rtdb.place/immutable";
/// The refusal of a write to a placed table that names no usable locality value: a put whose locality column is absent,
/// null or of a type no id takes, or a delete or erase by id alone of a table placed by another column.
pub const PLACEMENT_LOCALITY: &str = "rtdb.place/locality";
/// The refusal of a malformed placement class: an empty or internal locality column, or an empty group name.
pub const PLACEMENT_INVALID: &str = "rtdb.place/invalid";

/// The column of a typed row that holds the place its key carries (SHARD-v2): the column a typed table is placed by.
pub const KEY_PLACE_COLUMN: &str = "_place";

/// A table's placement class (SHARD-v1 §7), fixed when the table is declared.
/// `Home` is the class of every table that declares none, whose rows keep the 16-byte iid at `Home`.
/// `PlaceBy` places each row at `HMAC(K_place, locality value)[..4]`; `Group` places it the same way under the group's
/// name, so the rows of the group's tables with one locality value share one place.
/// The locality value is part of a placed row's identity: two rows with one `_id` and two locality values are two
/// entities, so a placed table's writes always carry it.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PlacementClass {
    #[default]
    Home,
    PlaceBy { column: String },
    Group { name: String, column: String },
}

/// Derives places and row keys for one table without exposing its key material.
pub trait RowKeying: Send + Sync {
    fn class(&self) -> &PlacementClass;
    fn place(&self, locality: &EntityId) -> Place;
    fn iid_at(&self, place: Place, id: &EntityId) -> Iid;

    fn iid(&self, id: &EntityId) -> Iid {
        self.iid_at(Place::Home, id)
    }
}

impl PlacementClass {
    pub fn is_home(&self) -> bool { matches!(self, Self::Home) }

    /// The column whose value places a row, `None` at `Home`.
    pub fn column(&self) -> Option<&str> {
        match self {
            Self::Home => None,
            Self::PlaceBy { column } | Self::Group { column, .. } => Some(column),
        }
    }

    /// The name the place digest is taken under: a group's name, or the empty name of an ungrouped `PlaceBy`.
    pub fn group(&self) -> &str {
        match self {
            Self::Group { name, .. } => name,
            Self::Home | Self::PlaceBy { .. } => "",
        }
    }

    pub fn placed_by(&self) -> PlacedBy {
        match self.column() {
            None => PlacedBy::Home,
            Some("_id") => PlacedBy::Id,
            Some(_) => PlacedBy::Column,
        }
    }

    /// Whether a row's place follows from its `_id` alone, so a delete or erase by id can address it.
    pub fn placed_by_id(&self) -> bool { matches!(self.placed_by(), PlacedBy::Id) }

    /// Whether a typed table's rows are placed by the place their keys carry (SHARD-v2): the catalog's own declaration for
    /// a typed table that is placed, which no client names. A typed definition's `place_by` is a presence marker that
    /// lowers to this class; only that lowering constructs it.
    pub fn placed_by_key_place(&self) -> bool { self.column() == Some(KEY_PLACE_COLUMN) }

    /// Checks a catalog placement, including the marker emitted by a typed definition.
    pub fn validate_catalog(&self) -> Result<()> {
        match self {
            Self::PlaceBy { column } if column == KEY_PLACE_COLUMN => Ok(()),
            _ => self.validate(),
        }
    }

    /// Refuses [`PLACEMENT_INVALID`] for an empty locality column, an internal column other than `_id`, or an empty group
    /// name. A SQL `PLACE BY` goes through it; a typed definition's placement names no column, so [`KEY_PLACE_COLUMN`]
    /// is refused here like any internal column.
    pub fn validate(&self) -> Result<()> {
        let invalid = |message: &str| Anomaly::from_code(crate::errors::PLACEMENT_INVALID, message.to_owned());
        if let Self::Group { name, .. } = self && name.is_empty() {
            return Err(invalid("A locality group needs a name"));
        }
        match self.column() {
            Some("") => Err(invalid("A placement needs a locality column")),
            Some(column) if column.starts_with('_') && column != "_id" => {
                Err(invalid("A table cannot be placed by an internal column"))
            }
            _ => Ok(()),
        }
    }
}

/// Indexed rows must keep the same IID for every operation sharing those rows.
pub trait IidReader {
    fn iid(&self, row: u32) -> Result<Iid>;
}

impl IidReader for [Iid] {
    fn iid(&self, row: u32) -> Result<Iid> {
        self.get(row as usize).copied().ok_or_else(|| Anomaly::from_code(crate::errors::TRIE_ROW, "Trie row exceeds IID vector length"))
    }
}

impl IidReader for Vec<Iid> {
    fn iid(&self, row: u32) -> Result<Iid> { self.as_slice().iid(row) }
}

impl fmt::Display for Iid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 { write!(f, "{byte:02x}")?; }
        Ok(())
    }
}

impl fmt::Debug for Iid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(self, f) }
}

impl FromStr for Iid {
    type Err = Anomaly;
    fn from_str(value: &str) -> Result<Self> {
        if value.len() != 32 || !value.is_ascii() {
            return Err(Anomaly::from_code(crate::errors::INVALID_IID, "An IID is 32 hexadecimal digits"));
        }
        let mut bytes = [0; 16];
        for (idx, byte) in bytes.iter_mut().enumerate() {
            *byte = value.get(idx * 2..idx * 2 + 2).and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_IID, "Invalid hexadecimal IID"))?;
        }
        Ok(Self(bytes))
    }
}

/// The keys the hashes of a lineage's value-derived statistics are taken under: the column HLL sketches of the
/// catalog's sketch pages and the value blooms of trie meta files.
/// Keyed, a sketch's registers and a bloom's bits are no function of the values alone, so they cannot confirm a guess
/// at a value without the lineage secret.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct StatsSeed {
    /// The 128-bit SipHash-2-4 key an HLL sketch's cell hash is taken under.
    hll: (u64, u64),
    /// The seeds of a value bloom's two hashes, xxHash32 then Murmur3.
    pub bloom: (u32, u32),
}

impl fmt::Debug for StatsSeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("StatsSeed(..)") }
}

impl StatsSeed {
    pub fn from_subkey(bytes: &[u8; 32]) -> Self {
        let (mut high, mut low, mut first, mut second) = ([0; 8], [0; 8], [0; 4], [0; 4]);
        high.copy_from_slice(&bytes[..8]);
        low.copy_from_slice(&bytes[8..16]);
        first.copy_from_slice(&bytes[16..20]);
        second.copy_from_slice(&bytes[20..24]);
        Self {
            hll: (u64::from_be_bytes(high), u64::from_be_bytes(low)),
            bloom: (u32::from_be_bytes(first), u32::from_be_bytes(second)),
        }
    }

    /// The hash an HLL sketch registers a cell under: SipHash-2-4, under the full 128-bit key, of the cell's canonical
    /// unkeyed hash. A sketch's registers are then a pseudorandom function of the values under the lineage's secret,
    /// however the values' own hash collides.
    pub fn hll_hash(&self, canonical: i32) -> i32 {
        use std::hash::Hasher;
        #[allow(deprecated)]
        let mut hasher = std::hash::SipHasher::new_with_keys(self.hll.0, self.hll.1);
        hasher.write(&canonical.to_be_bytes());
        hasher.finish() as i32
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub struct Keyword(String);

impl Keyword {
    /// Accepts a Clojure keyword spelling, with or without its leading colon.
    pub fn parse(value: impl AsRef<str>) -> Result<Self> {
        let value = value.as_ref();
        let name = value.strip_prefix(':').unwrap_or(value);
        if name.is_empty() || name.starts_with(':') || name.chars().any(char::is_whitespace) {
            return Err(Anomaly::from_code(crate::errors::INVALID_KEYWORD, "Invalid keyword spelling"));
        }
        Ok(Self(name.to_owned()))
    }
    pub fn as_str(&self) -> &str { &self.0 }
    pub fn retained_bytes(&self) -> usize { self.0.capacity() }
    pub fn from_name(name: impl Into<String>) -> Self { Self(name.into()) }
}

impl From<String> for Keyword { fn from(value: String) -> Self { Self::from_name(value) } }
impl From<Keyword> for String {
    fn from(value: Keyword) -> Self { value.0 }
}
impl fmt::Display for Keyword {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, ":{}", self.0) }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum EntityId {
    String(String),
    Keyword(Keyword),
    Integer(i64),
    Uuid([u8; 16]),
    Binary(Vec<u8>),
}

impl EntityId {
    #[cfg(feature = "arrow")]
    pub fn as_value(&self) -> crate::value::Value {
        match self {
            Self::String(value) => crate::value::Value::Utf8(value.clone()),
            Self::Keyword(value) => crate::value::Value::Keyword(value.clone()),
            Self::Integer(value) => crate::value::Value::I64(*value),
            Self::Uuid(value) => crate::value::Value::Uuid(*value),
            Self::Binary(value) => crate::value::Value::Binary(value.clone()),
        }
    }

    /// The handle's tag and payload; the sign-biased integer payload keeps typed identity order bytewise.
    pub fn handle_parts<'a>(&'a self, integer: &'a mut [u8; 8]) -> (u8, &'a [u8]) {
        match self {
            Self::String(value) => (0, value.as_bytes()),
            Self::Keyword(value) => (1, value.as_str().as_bytes()),
            Self::Integer(value) => {
                *integer = ((*value as u64) ^ (1 << 63)).to_be_bytes();
                (2, integer)
            }
            Self::Uuid(value) => (3, value),
            Self::Binary(value) => (4, value),
        }
    }

    /// Complete typed handle bytes. The enclosing value frames its length.
    /// No logical identifier equality depends on the IID digest.
    pub fn handle_bytes(&self) -> Vec<u8> {
        let mut integer = [0; 8];
        let (tag, payload) = self.handle_parts(&mut integer);
        let mut handle = Vec::with_capacity(payload.len() + 1);
        handle.push(tag);
        handle.extend_from_slice(payload);
        handle
    }

    pub fn from_handle_bytes(handle: &[u8]) -> Result<Self> {
        let invalid = || Anomaly::from_code(crate::errors::INVALID_HANDLE, "Invalid complete typed identity");
        let (tag, payload) = handle.split_first().ok_or_else(invalid)?;
        match tag {
            0 | 1 => {
                let value = std::str::from_utf8(payload).map_err(|_| invalid())?.to_owned();
                Ok(if *tag == 0 { Self::String(value) } else { Self::Keyword(Keyword::from_name(value)) })
            }
            2 => Ok(Self::Integer((u64::from_be_bytes(payload.try_into().map_err(|_| invalid())?) ^ (1 << 63)) as i64)),
            3 => Ok(Self::Uuid(payload.try_into().map_err(|_| invalid())?)),
            4 => Ok(Self::Binary(payload.to_vec())),
            _ => Err(invalid()),
        }
    }

    pub fn retained_bytes(&self) -> usize {
        match self {
            Self::String(value) => value.capacity(),
            Self::Keyword(value) => value.retained_bytes(),
            Self::Binary(value) => value.capacity(),
            Self::Integer(_) | Self::Uuid(_) => 0,
        }
    }

    pub fn uuid(value: &str) -> Result<Self> {
        uuid::Uuid::parse_str(value).map(|value| Self::Uuid(*value.as_bytes()))
            .map_err(|_| Anomaly::invalid_entity_id("Invalid UUID ID"))
    }
}

/// A half-open range of entity ids in [`EntityId`]'s order, over its order-preserving encoding, the complete typed
/// handle ([`EntityId::handle_bytes`]): one tag byte, 0 for a string, 1 for a keyword, 2 for an integer, 3 for a uuid
/// and 4 for binary, then the payload: the UTF-8 bytes of a string or a keyword's name, the integer's eight bytes
/// big-endian with the sign bit flipped, the uuid's sixteen bytes, or the binary bytes. Unsigned lexicographic order of
/// encodings is the ids' order, across types and within each.
///
/// A bound is any byte string, not only an id's encoding, so a range can name every id of one type: `[2]` to `[3]`
/// holds every integer id. Entity ids carry no float or timestamp, so the encoding has none to mis-order.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TypedRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

/// The refusal of a typed range that holds no id: its end at or below its start.
pub const INVALID_TYPED_RANGE: &str = "rtdb/invalid-typed-range";

impl TypedRange {
    /// `[start, end)` over encodings; no `end` is unbounded. Refuses [`INVALID_TYPED_RANGE`] unless `start < end`.
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        if end.as_ref().is_some_and(|end| *end <= start) {
            return Err(Anomaly::from_code(crate::errors::INVALID_TYPED_RANGE, "A typed range's end must lie above its start"));
        }
        Ok(Self { start, end })
    }

    /// `[start, end)` between two ids of one type; refuses [`INVALID_TYPED_RANGE`] for ids of two types, whose range
    /// would hold every id of each type between theirs. A range over every id of a type is [`Self::new`] over its tag.
    pub fn between(start: &EntityId, end: Option<&EntityId>) -> Result<Self> {
        if end.is_some_and(|end| std::mem::discriminant(start) != std::mem::discriminant(end)) {
            return Err(Anomaly::from_code(crate::errors::INVALID_TYPED_RANGE, "A typed range's ends must be ids of one type"));
        }
        Self::new(start.handle_bytes(), end.map(EntityId::handle_bytes))
    }

    pub fn start(&self) -> &[u8] { &self.start }

    pub fn end(&self) -> Option<&[u8]> { self.end.as_deref() }

    /// Whether the id whose [`EntityId::handle_bytes`] are `handle` lies in the range.
    pub fn contains_handle(&self, handle: &[u8]) -> bool {
        self.start.as_slice() <= handle && self.end.as_deref().is_none_or(|end| handle < end)
    }

    /// Whether `id` lies in the range.
    pub fn contains(&self, id: &EntityId) -> bool {
        let mut integer = [0; 8];
        let (tag, payload) = id.handle_parts(&mut integer);
        let at_or_above = |bound: &[u8]| (tag, payload) >= encoding_parts(bound);
        at_or_above(&self.start) && self.end.as_deref().is_none_or(|end| !at_or_above(end))
    }
}

/// An encoding's tag and payload; the empty encoding sorts below every tag.
fn encoding_parts(bound: &[u8]) -> (u8, &[u8]) {
    match bound.split_first() {
        Some((tag, payload)) => (*tag, payload),
        None => (0, &[]),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TableRef {
    pub schema: String,
    pub table: String,
}

/// The table of the retry receipts. It has no index table.
pub const RECEIPTS_TABLE: (&str, &str) = ("rtdb", "receipts");

/// Whether an in-place restore leaves the rows of `table` as they are, those written after its cut too. This is the one
/// list of such tables, for reads, merges, rebuilt roots, the census and the embedded host:
/// - the receipts: a row is the evidence that its key was used;
/// - the copies under a legal hold, with their index tables: the erase that made a copy stays applied across the
///   restore, so the copy is the only image left of its source. A released copy was erased, and its erase stays too.
///
/// The cut of a fork still limits them, since the child starts with what its parent held there.
pub fn survives_restore(table: &TableRef) -> bool {
    (table.schema.as_str(), table.table.as_str()) == RECEIPTS_TABLE || table.stores_legal_holds()
}

pub const LEGAL_HOLD_TABLE: (&str, &str) = ("sys", "held");

pub fn matches_legal_hold_table(schema: &str, table: &str) -> bool {
    (schema, table) == LEGAL_HOLD_TABLE
}

impl TableRef {
    pub fn is_legal_hold(&self) -> bool { matches_legal_hold_table(&self.schema, &self.table) }

    /// Whether this is the table of the held copies or one of its index tables.
    pub fn stores_legal_holds(&self) -> bool {
        let base = self.table.split_once('$').map_or(self.table.as_str(), |(base, _)| base);
        matches_legal_hold_table(&self.schema, base)
    }

    pub fn new(schema: impl Into<String>, table: impl Into<String>) -> Self {
        Self { schema: schema.into(), table: table.into() }
    }

    pub fn parse(value: &str) -> Result<Self> {
        let parts: Vec<_> = value.split('.').collect();
        let (schema, table) = match parts.as_slice() {
            [table] => ("public", *table),
            [schema, table] => (*schema, *table),
            _ => return Err(Self::invalid(value)),
        };
        if schema.is_empty() || table.is_empty() || schema.contains('/') || table.contains('/') {
            return Err(Self::invalid(value));
        }
        Ok(Self::new(schema, table))
    }

    fn invalid(value: &str) -> Anomaly {
        Anomaly::from_code(crate::errors::INVALID_TABLE_REF, format!("Invalid table reference: '{value}'"))
            .with_context("table-ref", value.into())
    }

    pub fn schema_and_table(&self) -> String { format!("{}/{}", self.schema, self.table) }
}

const RETIRED_OWNED_SCHEMA_PREFIX: &str = "rtdb_owned_";

impl TableRef {
    /// The schemas whose tables only the database writes.
    pub fn engine_schema(schema: &str) -> bool {
        matches!(schema, "rtdb" | "store" | "xt" | "information_schema" | "pg_catalog")
    }

    pub fn retired_owned_schema(schema: &str) -> bool { schema.starts_with(RETIRED_OWNED_SCHEMA_PREFIX) }
}

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}.{}", self.schema, self.table) }
}

/// Computes an IID in the selected table from a complete typed handle.
pub trait HandleIids {
    fn iid_for_handle(&self, tag: u8, payload: &[u8]) -> Iid;
}

/// Derives row identities and locality prefixes under one lineage without exposing key material.
pub trait LineageKeying: Any + Send + Sync {
    fn table_iid(&self, table: &TableRef, tag: u8, payload: &[u8]) -> Iid;
    fn place_prefix(&self, group: &str, locality: &EntityId) -> [u8; 4];

    /// Tests whether two instances of the same implementation use the same IID key.
    fn same_iid_key(&self, other: &dyn LineageKeying) -> bool;

    fn place_of(&self, class: &PlacementClass, locality: &EntityId) -> Place {
        match class {
            PlacementClass::Home => Place::Home,
            PlacementClass::PlaceBy { .. } | PlacementClass::Group { .. } => {
                Place::At(self.place_prefix(class.group(), locality))
            }
        }
    }
}

/// The IIDs of one table in a lineage, keyed by its catalog name across all databases of the lineage.
#[derive(Clone)]
pub struct TableIids {
    keying: Arc<dyn LineageKeying>,
    table: TableRef,
}

impl TableIids {
    pub fn new(keying: Arc<dyn LineageKeying>, table: TableRef) -> Self { Self { keying, table } }

    pub fn table(&self) -> &TableRef { &self.table }

    pub fn of(&self, id: &EntityId) -> Iid {
        let mut integer = [0; 8];
        let (tag, payload) = id.handle_parts(&mut integer);
        self.of_handle(tag, payload)
    }

    /// The IID of a complete typed handle, split as `EntityId::handle_parts` splits it.
    pub fn of_handle(&self, tag: u8, payload: &[u8]) -> Iid {
        self.keying.table_iid(&self.table, tag, payload)
    }

    /// The IID of `id` at `place`: [`Self::of`] at `Home`, [`Self::placed`] elsewhere.
    pub fn at(&self, place: Place, id: &EntityId) -> Iid {
        match place {
            Place::Home => self.of(id),
            Place::At(place) => self.placed(place, id),
        }
    }

    /// A placed IID starts with its place and uses the first twelve bytes of the row's IID at `Home`.
    pub fn placed(&self, place: [u8; 4], id: &EntityId) -> Iid {
        Iid::placed(place, &self.of(id))
    }

    /// The place of a row under the table's placement class.
    pub fn place_of(&self, class: &PlacementClass, locality: &EntityId) -> Place {
        self.keying.place_of(class, locality)
    }
}

impl HandleIids for TableIids {
    fn iid_for_handle(&self, tag: u8, payload: &[u8]) -> Iid { self.of_handle(tag, payload) }
}

impl PartialEq for TableIids {
    fn eq(&self, other: &Self) -> bool {
        self.table == other.table && (Arc::ptr_eq(&self.keying, &other.keying)
            || self.keying.same_iid_key(other.keying.as_ref()))
    }
}

impl Eq for TableIids {}

impl fmt::Debug for TableIids {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableIids").field("table", &self.table).finish_non_exhaustive()
    }
}

/// How the rows of one table are keyed (SHARD-v1 §7): a home table's row by its `_id` alone, a placed table's by its
/// `_id` at the place of its locality value, which is the `_id` itself for a table placed by id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowIids {
    iids: TableIids,
    class: PlacementClass,
}

impl RowIids {
    pub fn new(iids: TableIids, class: PlacementClass) -> Self { Self { iids, class } }

    pub fn table_iids(&self) -> &TableIids { &self.iids }

    pub fn class(&self) -> &PlacementClass { &self.class }

    /// The column other than `_id` whose value places a row: `None` for a home table and for a table placed by id,
    /// whose rows' iids follow from `_id` alone.
    pub fn locality_column(&self) -> Option<&str> { self.class.column().filter(|column| *column != "_id") }

    /// The place of a row whose locality value is `locality`: `Home` for a home table (SHARD-v1 §7).
    pub fn place(&self, locality: &EntityId) -> Place { self.iids.place_of(&self.class, locality) }

    /// The cell of the row `id` whose locality value is `locality` (SHARD-v2 R57 §1): `Cell::Home` for a home table, otherwise
    /// the first eight bytes of [`Self::of`]. `None` where [`Self::of`] is.
    pub fn cell(&self, id: &EntityId, locality: Option<&EntityId>) -> Option<crate::cell::Cell> {
        if self.class.is_home() {
            return Some(crate::cell::Cell::Home);
        }
        self.of(id, locality).map(|iid| crate::cell::Cell::At(iid.cell()))
    }

    /// The iid of the row `id` whose locality value is `locality`. `None` only where the table is placed by another
    /// column and `locality` is `None`; a home table and a table placed by id ignore `locality`.
    pub fn of(&self, id: &EntityId, locality: Option<&EntityId>) -> Option<Iid> {
        match placing::locality(self.class.placed_by(), id, locality) {
            Locality::Home => Some(self.iids.of(id)),
            Locality::At(value) => Some(self.iids.at(self.iids.place_of(&self.class, value), id)),
            Locality::Missing => None,
        }
    }
}

impl RowKeying for RowIids {
    fn class(&self) -> &PlacementClass { self.class() }

    fn place(&self, locality: &EntityId) -> Place { self.place(locality) }

    fn iid_at(&self, place: Place, id: &EntityId) -> Iid { self.iids.at(place, id) }
}

impl RowIids {
    /// Whether `stated` addresses the row `id` of a table placed by another column. Its place follows from `locality`
    /// where the caller knows that. Elsewhere it is what `stated` says, and only the row's own bytes are compared.
    /// A row of a home table or of a table placed by id has no stated address.
    pub fn states(&self, id: &EntityId, locality: Option<&EntityId>, stated: Iid) -> bool {
        let place = match (self.locality_column(), locality.map(|locality| self.place(locality))) {
            (None, _) | (_, Some(Place::Home)) => return false,
            (Some(_), Some(Place::At(place))) => Some(place),
            (Some(_), None) => None,
        };
        placed::addresses(place, &self.iids.of(id).0, &stated.0)
    }
}

#[cfg(test)]
mod typed_range_tests {
    use std::cmp::Ordering;

    use super::*;

    /// Boundary ids of every type: integers at both edges of each byte width and of the sign, strings and keywords
    /// with shared prefixes, embedded NULs and multi-byte characters, and uuids and binaries at their extremes.
    fn boundaries() -> Vec<EntityId> {
        let texts = ["", "\0", "\0\0", "a", "a\0", "a\0b", "a\u{1}", "ab", "abc", "b", "z\u{7f}", "\u{80}", "é", "\u{ffff}", "\u{10ffff}"];
        let mut ids = Vec::new();
        for value in [i64::MIN, i64::MIN + 1, -(1 << 32), -(1 << 31) - 1, -(1 << 31), -65_536, -256, -255, -2, -1, 0, 1, 2, 255, 256,
            65_535, (1 << 31) - 1, 1 << 31, 1 << 32, i64::MAX - 1, i64::MAX]
        {
            ids.push(EntityId::Integer(value));
        }
        for text in texts {
            ids.push(EntityId::String(text.to_owned()));
            if !text.is_empty() { ids.push(EntityId::Keyword(Keyword::from_name(text))); }
        }
        for bytes in [[0; 16], { let mut low = [0; 16]; low[15] = 1; low }, { let mut high = [0; 16]; high[0] = 0x80; high }, [0xff; 16]] {
            ids.push(EntityId::Uuid(bytes));
        }
        for bytes in [&[][..], &[0], &[0, 0], &[0, 1], &[1], &[0x7f], &[0x80], &[0xff], &[0xff, 0]] {
            ids.push(EntityId::Binary(bytes.to_vec()));
        }
        ids
    }

    /// `count` ids drawn from a fixed xorshift seed, spread over every type.
    fn drawn(count: usize) -> Vec<EntityId> {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || { state ^= state << 13; state ^= state >> 7; state ^= state << 17; state };
        (0..count).map(|_| {
            let word = next();
            let short = |word: u64| (0..word % 5).map(|shift| (word >> (8 * shift)) as u8).collect::<Vec<u8>>();
            match word % 5 {
                0 => EntityId::String(short(next()).into_iter().map(|byte| char::from(byte % 0x80)).collect()),
                1 => EntityId::Keyword(Keyword::from_name(format!("k{}", next() % 1000))),
                2 => EntityId::Integer(next() as i64 >> (next() % 64)),
                3 => EntityId::Uuid([next().to_be_bytes(), next().to_be_bytes()].concat().try_into().unwrap()),
                _ => EntityId::Binary(short(next())),
            }
        }).collect()
    }

    fn corpus() -> Vec<EntityId> { boundaries().into_iter().chain(drawn(400)).collect() }

    #[test]
    fn the_typed_encodings_byte_order_is_the_ids_order() {
        let ids = corpus();
        for left in &ids {
            assert_eq!(&EntityId::from_handle_bytes(&left.handle_bytes()).unwrap(), left, "the encoding decodes to its id");
            for right in &ids {
                assert_eq!(left.handle_bytes().cmp(&right.handle_bytes()), left.cmp(right), "{left:?} against {right:?}");
            }
        }
        assert_eq!(EntityId::Integer(-1).cmp(&EntityId::Integer(0)), Ordering::Less, "the id order is the integers' own");
    }

    #[test]
    fn a_typed_range_holds_exactly_the_ids_between_its_bounds() {
        let ids = boundaries();
        for lo in &ids {
            for hi in ids.iter().filter(|hi| *hi > lo && std::mem::discriminant(*hi) == std::mem::discriminant(lo)) {
                let range = TypedRange::between(lo, Some(hi)).unwrap();
                let open = TypedRange::between(lo, None).unwrap();
                for id in &ids {
                    assert_eq!(range.contains(id), lo <= id && id < hi, "{id:?} in [{lo:?}, {hi:?})");
                    assert_eq!(open.contains(id), lo <= id, "{id:?} in [{lo:?}, ..)");
                    assert_eq!(range.contains_handle(&id.handle_bytes()), range.contains(id), "{id:?} by its handle");
                }
            }
        }
    }

    #[test]
    fn a_typed_range_over_one_tag_holds_every_id_of_that_type_alone() {
        let integers = TypedRange::new(vec![2], Some(vec![3])).unwrap();
        for id in corpus() {
            assert_eq!(integers.contains(&id), matches!(id, EntityId::Integer(_)), "{id:?}");
        }
        let everything = TypedRange::new(Vec::new(), None).unwrap();
        assert!(corpus().iter().all(|id| everything.contains(id)));
    }

    #[test]
    fn a_typed_range_between_ids_of_different_types_is_refused() {
        let refused = TypedRange::between(&EntityId::String("a".into()), Some(&EntityId::Integer(1))).unwrap_err();
        assert_eq!(refused.code.name, INVALID_TYPED_RANGE);
        assert!(TypedRange::between(&EntityId::Integer(1), Some(&EntityId::Integer(2))).is_ok());
        assert!(TypedRange::between(&EntityId::Integer(1), None).is_ok(), "an open range holds every id above its start");
    }

    #[test]
    fn a_typed_range_whose_end_is_not_above_its_start_is_refused() {
        for (start, end) in [(vec![2], vec![2]), (vec![3], vec![2]), (vec![2, 0], vec![2])] {
            assert_eq!(TypedRange::new(start, Some(end)).unwrap_err().code.name, INVALID_TYPED_RANGE);
        }
    }
}

#[cfg(test)]
mod placement_tests {
    use super::*;

    #[test]
    fn a_placed_iid_is_its_place_then_twelve_bytes_of_its_entity_digest() {
        let home = Iid(std::array::from_fn(|byte| byte as u8));
        let iid = Iid::placed([0xaa, 0xbb, 0xcc, 0xdd], &home);
        assert_eq!(iid.to_string(), "aabbccdd000102030405060708090a0b");
    }

    #[test]
    fn the_default_class_is_home_and_names_no_column() {
        assert_eq!(PlacementClass::default(), PlacementClass::Home);
        assert_eq!(Place::default(), Place::Home);
        assert_eq!(PlacementClass::Home.column(), None);
        assert!(PlacementClass::Home.validate().is_ok());
    }

    #[test]
    fn a_class_names_its_column_and_group() {
        let by = PlacementClass::PlaceBy { column: "customer".into() };
        let group = PlacementClass::Group { name: "accounts".into(), column: "customer".into() };
        assert_eq!((by.column(), by.group()), (Some("customer"), ""));
        assert_eq!((group.column(), group.group()), (Some("customer"), "accounts"));
        assert!(PlacementClass::PlaceBy { column: "_id".into() }.placed_by_id());
        assert!(!by.placed_by_id());
    }

    #[test]
    fn a_malformed_class_is_refused() {
        for class in [
            PlacementClass::PlaceBy { column: String::new() },
            PlacementClass::PlaceBy { column: "_valid_from".into() },
            PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() },
            PlacementClass::Group { name: String::new(), column: "customer".into() },
        ] {
            assert_eq!(class.validate().unwrap_err().code.name, PLACEMENT_INVALID, "{class:?}");
        }
        assert!(PlacementClass::PlaceBy { column: "_id".into() }.validate().is_ok());
    }

    #[test]
    fn a_typed_table_is_placed_by_the_place_its_keys_carry() {
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        assert_eq!(class.validate().unwrap_err().code.name, PLACEMENT_INVALID, "no client names the key's place");
        assert_eq!(class.validate_catalog(), Ok(()));
        assert!(PlacementClass::Group { name: "family".into(), column: KEY_PLACE_COLUMN.into() }.validate_catalog().is_err());
        assert!(class.placed_by_key_place() && !class.placed_by_id());
        assert!(!PlacementClass::PlaceBy { column: "customer".into() }.placed_by_key_place());
        assert!(!PlacementClass::Home.placed_by_key_place());
    }
}
