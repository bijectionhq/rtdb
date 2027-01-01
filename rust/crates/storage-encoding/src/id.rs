//! Storage row identities, placement and statistics seeds.

use std::{any::Any, fmt, sync::Arc};
use rtdb_value::error::{Anomaly, Result};

impl Iid {
    pub const MIN: Self = Self([0; 16]);
    pub const MAX: Self = Self([u8::MAX; 16]);

    pub fn from_slice(bytes: &[u8]) -> Result<Self> {
        Self::exactly(bytes).map_err(|fault| {
            Anomaly::from_code(rtdb_value::errors::INVALID_IID, fault.text()).with_context("length", bytes.len().into())
        })
    }

    /// The 64-bit cell number a placed iid starts with (`iid[0..8]`, big-endian): its place, then its coordinate.
    pub fn cell(&self) -> u64 {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&self.0[..8]);
        u64::from_be_bytes(bytes)
    }

    /// The iid of a row derived from a base row that has its own iid (a witness row): the base row's cell
    /// `iid[0..8]`, then eight bytes of the derived row's own digest, so routing the iid by its cell reaches the base
    /// row's owner.
    ///
    /// **Uniqueness.** Within a place the iid carries 96 bits of identity, as a base row's does: the 32 bits of coordinate
    /// the row shares with its base row, and 64 bits of its own digest. Two derived rows can collide only if their base rows
    /// share a coordinate (probability `2^-32` per pair) and their own digests agree on all 64 bits (`2^-64` per pair), so a
    /// pair collides with probability `2^-96`, the odds of two base rows of one place colliding on their 96 bits; the
    /// derived rows of one base row share the cell and are told apart by the 64 bits alone, of which a base row has a handful.
    #[allow(clippy::indexing_slicing, reason = "A digest of fewer than eight bytes must not become an identity.")]
    pub fn derived(base: &Iid, digest: &[u8]) -> Self {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&base.0[..8]);
        bytes[8..].copy_from_slice(&digest[..8]);
        Self(bytes)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod id_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod iid;
pub use iid::Iid;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod place;
pub use place::Place;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placement_class;
pub use placement_class::PlacementClass;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placement_rule;
pub use placement_rule::{KEY_PREFIX_COLUMN, reserved_column};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_address;
pub use placing::{Addressed, Keyed, Locality, PlacedBy, addressed, keyed, locality};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipts;
pub use receipts::survives_restore;

/// The table of the retry receipts. It has no index table.
pub const RECEIPTS_TABLE: (&str, &str) = (receipts::RECEIPTS_SCHEMA, receipts::RECEIPTS_NAME);

/// The refusal of a placement declaration that changes a table's class: a class, `Home` included, never changes once
/// the table holds a declaration or a row.
pub const PLACEMENT_IMMUTABLE: &str = "rtdb.place/immutable";
/// The refusal of a write to a placed table that names no usable locality value: a put whose locality column is absent,
/// null or of a type no id takes, or a delete or erase by id alone of a table placed by another column.
pub const PLACEMENT_LOCALITY: &str = "rtdb.place/locality";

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
    /// Checks a catalog placement, including the marker emitted by a typed definition.
    pub fn validate_catalog(&self) -> Result<()> { self.declarable_in_catalog().map_err(|fault| Anomaly::from_code(rtdb_value::errors::PLACEMENT_INVALID, fault.text())) }

    /// Refuses [`rtdb_value::errors::PLACEMENT_INVALID`] for an empty locality column, an internal column other than `_id`, or an empty group
    /// name. A SQL `PARTITION BY` goes through it; a typed definition's placement names no column, so [`KEY_PREFIX_COLUMN`]
    /// is refused here like any internal column.
    pub fn validate(&self) -> Result<()> { self.declarable().map_err(|fault| Anomaly::from_code(rtdb_value::errors::PLACEMENT_INVALID, fault.text())) }
}

/// Indexed rows must keep the same IID for every operation sharing those rows.
pub trait IidReader {
    fn iid(&self, row: u32) -> Result<Iid>;
}

impl IidReader for [Iid] {
    fn iid(&self, row: u32) -> Result<Iid> {
        Iid::of_row(self, row).map_err(|fault| Anomaly::from_code(rtdb_value::errors::TRIE_ROW, fault.text()))
    }
}

impl IidReader for Vec<Iid> {
    fn iid(&self, row: u32) -> Result<Iid> { self.as_slice().iid(row) }
}

impl fmt::Display for Iid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&crate::ordered_hex::hex_bytes(&self.0))
    }
}

impl fmt::Debug for Iid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(self, f) }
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
        let word = |at| u64::from_be_bytes(id_step::seed_word(bytes, at));
        let half = |at| u32::from_be_bytes(id_step::seed_half(bytes, at));
        Self { hll: (word(0), word(8)), bloom: (half(16), half(20)) }
    }

    /// The hash an HLL sketch registers a cell under: SipHash-2-4, under the full 128-bit key, of the cell's canonical
    /// unkeyed hash. A sketch's registers are then a pseudorandom function of the values under the lineage's secret,
    /// however the values' own hash collides.
    pub fn hll_hash(&self, canonical: i32) -> i32 {
        use std::hash::Hasher;
        #[allow(deprecated)]
        let mut hasher = std::hash::SipHasher::new_with_keys(self.hll.0, self.hll.1);
        hasher.write(&canonical.to_be_bytes());
        id_step::low_word(hasher.finish()) as i32
    }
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
        class.place(|group| self.place_prefix(group, locality))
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
        Iid(row_address::of_row(place, &self.of(id).0))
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
        id_step::keys_alike(self.table == other.table, Arc::ptr_eq(&self.keying, &other.keying),
            self.keying.same_iid_key(other.keying.as_ref()))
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
    pub fn locality_column(&self) -> Option<&str> { self.class.locality_column() }

    /// The place of a row whose locality value is `locality`: `Home` for a home table (SHARD-v1 §7).
    pub fn place(&self, locality: &EntityId) -> Place { self.iids.place_of(&self.class, locality) }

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
        if self.locality_column().is_none() { return false; }
        let place = locality.map(|locality| self.place(locality));
        row_address::is_stated(place, &self.iids.of(id).0, &stated.0)
    }
}

#[cfg(test)]
mod derived_tests {
    use super::Iid;

    #[test]
    fn a_derived_iid_takes_its_base_row_s_cell_and_eight_bytes_of_its_own_digest() {
        let base = Iid([1, 2, 3, 4, 5, 6, 7, 8, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee]);
        let digest = [9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20];
        let derived = Iid::derived(&base, &digest);
        assert_eq!(derived.cell(), base.cell());
        assert_eq!(derived.cell(), 0x0102_0304_0506_0708);
        assert_eq!(derived.0, std::array::from_fn(|i| super::oracle::derived_byte(&base.0, &digest, i)));
    }
}

#[cfg(test)]
mod handle_tests {
    use super::EntityId;

    #[test]
    fn an_owned_handle_reads_as_the_borrowed_one_does() {
        let uuid: Vec<u8> = std::iter::once(3).chain([7; 16]).collect();
        for handle in [
            b"\x00text".to_vec(), vec![0], vec![0, 0xff], b"\x01name".to_vec(), vec![1, 0xff], vec![2, 0x80, 0, 0, 0, 0, 0, 0, 5],
            vec![2, 0x80], uuid, vec![3, 7], vec![4], vec![4, 0xff, 0], vec![5, 1], Vec::new(),
        ] {
            assert_eq!(EntityId::into_from_handle_bytes(handle.clone()), EntityId::from_handle_bytes(&handle));
        }
    }
}

#[cfg(test)]
mod placement_tests {
    use super::*;

    #[test]
    fn a_placed_iid_is_its_place_then_twelve_bytes_of_its_entity_digest() {
        let home = Iid(std::array::from_fn(|byte| byte as u8));
        let place = [0xaa, 0xbb, 0xcc, 0xdd];
        let iid = Iid::placed(place, &home);
        assert_eq!(iid.0, std::array::from_fn(|i| oracle::placed_byte(&place, &home.0, i)));
        assert_eq!(iid.to_string(), "aabbccdd000102030405060708090a0b");
    }

    #[test]
    fn the_default_iid_is_sixteen_zero_bytes() {
        assert_eq!(Iid::default().as_bytes(), &[0; 16]);
    }

    #[test]
    fn the_default_class_is_home_and_names_no_column() {
        let class = PlacementClass::default();
        assert_eq!(class, PlacementClass::Home);
        assert_eq!(Place::default(), Place::Home);
        assert_eq!(class.place(|_| unreachable!()), Place::default());
        assert_eq!(class.column(), None);
        assert!(class.validate().is_ok());
    }

    #[test]
    fn a_class_names_its_column_and_group() {
        let by = PlacementClass::PartitionBy { column: "customer".into() };
        let group = PlacementClass::Group { name: "accounts".into(), column: "customer".into() };
        assert_eq!((by.column(), by.group()), (Some("customer"), ""));
        assert_eq!((group.column(), group.group()), (Some("customer"), "accounts"));
        assert!(PlacementClass::PartitionBy { column: "_id".into() }.placed_by_id());
        assert!(!by.placed_by_id());
    }

    #[test]
    fn only_the_engine_prefix_extends_a_reserved_name() {
        for column in [
            "_id", "_iid", "_key_prefix", "_units", "_valid_from", "_valid_to", "_valid_time",
            "_system_from", "_system_to", "_system_time", "_expires", "_origin", "_origin_database",
            "_score", "_fn",
        ] {
            assert!(reserved_column(column), "{column}");
            assert!(!reserved_column(&format!("{column}_app")), "{column}");
            let class = PlacementClass::PartitionBy { column: column.into() };
            assert_eq!(class.validate().is_ok(), oracle::reserved_partition(column.as_bytes()));
        }
        for column in ["_rtdb_", "_rtdb_π", "_rtdb_written_basis", "_rtdb_range_event_position"] {
            assert!(reserved_column(column));
            assert!(PlacementClass::PartitionBy { column: column.into() }.validate().is_err());
        }
        for column in ["", "_", "_rtdb", "_RTDB_", "_π", "app_rtdb_"] {
            assert!(!reserved_column(column));
        }
    }

    #[test]
    fn a_malformed_class_is_refused() {
        for class in [
            PlacementClass::PartitionBy { column: String::new() },
            PlacementClass::PartitionBy { column: "_valid_from".into() },
            PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() },
            PlacementClass::Group { name: String::new(), column: "customer".into() },
        ] {
            assert_eq!(class.validate().unwrap_err().code, rtdb_value::errors::PLACEMENT_INVALID, "{class:?}");
        }
        assert!(PlacementClass::PartitionBy { column: "_id".into() }.validate().is_ok());
    }

    #[test]
    fn a_typed_table_is_placed_by_the_place_its_keys_carry() {
        let class = PlacementClass::PartitionBy { column: KEY_PREFIX_COLUMN.into() };
        assert_eq!(class.validate().unwrap_err().code, rtdb_value::errors::PLACEMENT_INVALID, "no client names the key's place");
        assert_eq!(class.validate_catalog(), Ok(()));
        assert!(PlacementClass::Group { name: "family".into(), column: KEY_PREFIX_COLUMN.into() }.validate_catalog().is_err());
        assert!(oracle::key_placement(class.placed_by_key_place(), class.placed_by_id()));
        assert!(!PlacementClass::PartitionBy { column: "customer".into() }.placed_by_key_place());
        assert!(!PlacementClass::Home.placed_by_key_place());
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entity;
pub use entity::{EntityId, Keyword, TypedRange};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entity_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod handle;
pub use handle::Handle;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table;
pub use table::TableRef;

impl Keyword {
    /// Accepts a Clojure keyword spelling, with or without its leading colon.
    pub fn parse(value: impl AsRef<str>) -> Result<Self> {
        let value = value.as_ref();
        let (_, name) = value.split_at(entity_step::name_start(value.as_bytes()));
        if !entity_step::keyword_spelled(name.as_bytes(), name.chars().any(char::is_whitespace)) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_KEYWORD, "Invalid keyword spelling"));
        }
        Ok(Self::named(name.to_owned()))
    }
    pub fn retained_bytes(&self) -> usize { self.0.capacity() }
    pub fn from_name(name: impl rtdb_value::error::Wording) -> Self { Self::named(name.worded()) }
}

impl From<String> for Keyword { fn from(value: String) -> Self { Self::from_name(value) } }
impl From<Keyword> for String {
    fn from(value: Keyword) -> Self { value.into_text() }
}
impl fmt::Display for Keyword {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, ":{}", self.as_str()) }
}

impl EntityId {
    pub fn from_handle_bytes(handle: &[u8]) -> Result<Self> {
        let invalid = || Anomaly::from_code(rtdb_value::errors::INVALID_HANDLE, "Invalid complete typed identity");
        let text = |bytes| std::str::from_utf8(bytes).map(str::to_owned).map_err(|_| invalid());
        Ok(match Handle::split(handle).ok_or_else(invalid)? {
            Handle::String(value) => Self::String(text(value)?),
            Handle::Keyword(value) => Self::Keyword(Keyword::from_name(text(value)?)),
            Handle::Integer(value) => Self::Integer(value),
            Handle::Uuid(value) => Self::Uuid(entity_step::uuid_bytes(value).ok_or_else(invalid)?),
            Handle::Binary(value) => Self::Binary(value.to_vec()),
        })
    }

    /// Owned counterpart of [`Self::from_handle_bytes`] that reuses `handle`'s buffer for
    /// binary and UTF-8 string handles instead of copying the payload into a fresh allocation.
    pub fn into_from_handle_bytes(mut handle: Vec<u8>) -> Result<Self> {
        let invalid = || Anomaly::from_code(rtdb_value::errors::INVALID_HANDLE, "Invalid complete typed identity");
        match Handle::split(&handle).ok_or_else(invalid)? {
            Handle::Binary(_) => {
                handle.drain(..1);
                Ok(Self::Binary(handle))
            }
            Handle::String(value) => {
                std::str::from_utf8(value).map_err(|_| invalid())?;
                handle.drain(..1);
                String::from_utf8(handle).map(Self::String).map_err(|_| invalid())
            }
            _ => Self::from_handle_bytes(&handle),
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

impl TypedRange {
    /// `[start, end)` over encodings; no `end` is unbounded. Refuses [`rtdb_value::errors::INVALID_TYPED_RANGE`] unless `start < end`.
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        Self::stated(start, end).map_err(|fault| Anomaly::from_code(rtdb_value::errors::INVALID_TYPED_RANGE, fault.text()))
    }

    /// `[start, end)` between two ids of one type; refuses [`rtdb_value::errors::INVALID_TYPED_RANGE`] for ids of two types, whose range
    /// would hold every id of each type between theirs. A range over every id of a type is [`Self::new`] over its tag.
    pub fn between(start: &EntityId, end: Option<&EntityId>) -> Result<Self> {
        Self::among(start, end).map_err(|fault| Anomaly::from_code(rtdb_value::errors::INVALID_TYPED_RANGE, fault.text()))
    }
}

impl TableRef {
    pub fn new(schema: impl rtdb_value::error::Wording, table: impl rtdb_value::error::Wording) -> Self {
        Self { schema: schema.worded(), table: table.worded() }
    }

    pub fn parse(value: &str) -> Result<Self> {
        let (schema, table) = value.split_once('.').unwrap_or(("public", value));
        let spelled = |part: &str| entity_step::part_spelled(part.as_bytes(), b'/');
        if !entity_step::at_most_once(value.as_bytes(), b'.') || !spelled(schema) || !spelled(table) {
            return Err(Self::invalid(value));
        }
        Ok(Self::new(schema, table))
    }

    fn invalid(value: &str) -> Anomaly {
        Anomaly::from_code(rtdb_value::errors::INVALID_TABLE_REF, format!("Invalid table reference: '{value}'"))
            .with_context("table-ref", value.into())
    }

    pub fn schema_and_table(&self) -> String { format!("{}/{}", self.schema, self.table) }
}

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}.{}", self.schema, self.table) }
}

#[cfg_attr(not(test), expect(dead_code, reason = "Only the identity tests call the verified corpus oracle."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "The oracle contracts bound the address and column offsets.")]
mod oracle;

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
            if oracle::include_keyword(text.len()) { ids.push(EntityId::Keyword(Keyword::from_name(text))); }
        }
        for bytes in [[0; 16], { let mut low = [0; 16]; low[15] = 1; low }, { let mut high = [0; 16]; high[0] = 0x80; high }, [0xff; 16]] {
            ids.push(EntityId::Uuid(bytes));
        }
        for bytes in [&[][..], &[0], &[0, 0], &[0, 1], &[1], &[0x7f], &[0x80], &[0xff], &[0xff, 0]] {
            ids.push(EntityId::Binary(bytes.to_vec()));
        }
        let count = |tag| ids.iter().filter(|id| oracle::entity_tag(id) == tag).count();
        assert!(oracle::boundary_counts(count(0), count(1), count(2), count(3), count(4)));
        for (index, id) in ids.iter().enumerate() {
            let mut scratch = [0; 8];
            let (tag, payload) = id.handle_parts(&mut scratch);
            assert!(oracle::corpus_tag(index, oracle::entity_tag(id)));
            assert_eq!(tag, oracle::entity_tag(id));
            assert!(oracle::boundary_width(index, payload.len()));
        }
        ids
    }

    /// `count` ids drawn from a fixed xorshift seed, spread over every type.
    fn drawn(count: usize) -> Vec<EntityId> {
        use oracle::Kind;

        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        (0..count).map(|_| {
            let word = oracle::next_word(state);
            let first = oracle::next_word(word);
            let second = oracle::next_word(first);
            state = oracle::draw_state(word, first, second);
            let short = |word: u64| (0..oracle::short_length(word))
                .map(|index| oracle::short_byte(word, index)).collect::<Vec<u8>>();
            let id = match oracle::draw_kind(word) {
                Kind::Text => EntityId::String(short(first).into_iter().map(|byte| char::from(oracle::ascii_byte(byte))).collect()),
                Kind::Keyword => EntityId::Keyword(Keyword::from_name(format!("k{}", oracle::keyword_suffix(first)))),
                Kind::Integer => EntityId::Integer(oracle::draw_integer(first, second)),
                Kind::Uuid => EntityId::Uuid(oracle::uuid_word(first, second).to_be_bytes()),
                Kind::Binary => EntityId::Binary(short(first)),
            };
            let mut scratch = [0; 8];
            let (tag, payload) = id.handle_parts(&mut scratch);
            assert!(oracle::draw_shape(word, first, tag, payload.len()));
            for (index, byte) in payload.iter().enumerate() {
                let expected = match oracle::draw_kind(word) {
                    Kind::Text => oracle::draw_short_octet(first, index, true),
                    Kind::Keyword => oracle::draw_keyword_byte(first, payload.len(), index),
                    Kind::Integer => oracle::draw_integer_octet(first, second, index),
                    Kind::Uuid => oracle::draw_uuid_octet(first, second, index),
                    Kind::Binary => oracle::draw_short_octet(first, index, false),
                };
                assert_eq!(*byte, expected, "{id:?} at byte {index}");
            }
            id
        }).collect()
    }

    fn corpus() -> Vec<EntityId> {
        let mut ids = boundaries();
        let fixed = ids.len();
        let generated = drawn(400);
        let count = |rows: &[EntityId], tag| rows.iter().filter(|id| oracle::entity_tag(id) == tag).count();
        let draws = std::array::from_fn::<_, 5, _>(|tag| count(&generated, tag as u8));
        ids.extend(generated);
        for (tag, drawn) in (0u8..5).zip(draws) {
            assert!(oracle::corpus_count(tag, drawn, count(&ids, tag)));
        }
        assert!(oracle::corpus_extent(fixed, 400, ids.len()));
        ids
    }

    #[test]
    fn overlapping_iid_windows_report_the_slice_length_and_keep_their_own_cell() {
        let bytes = std::array::from_fn::<_, 32, _>(oracle::iid_fixture_byte);
        let mut rows = Vec::new();
        for start in 0..=bytes.len() {
            for end in start..=bytes.len() {
                let input = &bytes[start..end];
                let result = Iid::from_slice(input);
                assert_eq!(result.is_ok(), oracle::iid_window(bytes.len(), start, end));
                assert_eq!(
                    result.as_ref().err().and_then(|e| e.context.get("length")?.as_u64()),
                    oracle::iid_error_length(input.len()),
                );
                if let Ok(iid) = result {
                    assert_eq!(iid.0, std::array::from_fn(|i| oracle::iid_window_byte(start, i)));
                    rows.push(iid);
                }
            }
        }
        assert_eq!(rows.len(), 17);
        for pair in rows.windows(2) {
            for index in 0..15 {
                assert!(oracle::iid_overlap(&pair[0].0, &pair[1].0, index));
            }
        }
        for (first, base) in rows.iter().enumerate() {
            for (second, source) in rows.iter().enumerate() {
                let order = base.cell().cmp(&source.cell());
                assert!(oracle::iid_window_order(first, second, order.is_lt(), order.is_eq(), order.is_gt()));
                let derived = Iid::derived(base, source.as_bytes());
                assert_eq!(derived.cell(), base.cell());
                for index in 0..16 {
                    assert!(oracle::iid_window_derived(&base.0, &source.0, &derived.0, index));
                }
            }
        }
    }

    #[test]
    fn iid_width_and_row_refusals_preserve_the_valid_bytes() {
        let bytes = std::array::from_fn::<_, 17, _>(oracle::iid_fixture_byte);
        for length in 0..=bytes.len() {
            let input = &bytes[..length];
            let decoded = Iid::from_slice(input);
            assert!(oracle::iid_slice_result(length, decoded.is_ok(),
                decoded.as_ref().is_err_and(|e| e.code == rtdb_value::errors::INVALID_IID)));
            if let Ok(iid) = decoded {
                assert_eq!(iid.as_bytes().as_slice(), input);
                for index in 0..8 {
                    assert!(oracle::iid_cell_matches(iid.cell(), iid.as_bytes(), index));
                }
            }
        }
        let rows = vec![Iid::MAX, Iid::MIN];
        for row in [0, 1, 2, u32::MAX] {
            for result in [rows.iid(row), rows.as_slice().iid(row)] {
                assert!(oracle::iid_row_result(rows.len(), row, result.is_ok(),
                    result.as_ref().is_err_and(|e| e.code == rtdb_value::errors::TRIE_ROW)));
                assert_eq!(result.ok(), oracle::iid_fixture_row(row).map(|byte| Iid([byte; 16])));
            }
        }
    }

    #[test]
    fn complete_handles_require_known_tags_and_well_formed_payloads() {
        assert_eq!(EntityId::from_handle_bytes(&[]).unwrap_err().code, rtdb_value::errors::INVALID_HANDLE);
        for tag in [0, 1, 2, 3, 4, 5, 255] {
            for width in [0, 1, 7, 8, 9, 15, 16, 17] {
                for byte in [b'a', 0xff] {
                    let mut handle = vec![tag];
                    handle.resize(width + 1, byte);
                    let utf8 = std::str::from_utf8(&handle[1..]).is_ok();
                    let decoded = EntityId::from_handle_bytes(&handle);
                    assert_eq!(decoded.is_ok(), oracle::handle_decodable(tag, width, utf8), "{handle:?}");
                    assert!(oracle::handle_split_result(tag, width, Handle::split(&handle).is_some(), decoded.is_ok(), utf8));
                    assert!(oracle::handle_refusal(
                        decoded.is_ok(), decoded.as_ref().is_err_and(|e| e.code == rtdb_value::errors::INVALID_HANDLE),
                        decoded.as_ref().is_ok_and(|id| id.handle_bytes() == handle),
                    ), "{handle:?}");
                }
            }
        }
    }

    #[test]
    fn handle_prefixes_preserve_the_tag_and_split_at_the_complete_identity() {
        for id in boundaries() {
            let bytes = id.handle_bytes();
            let tag = oracle::entity_tag(&id);
            let upper = TypedRange::between(&id, None).unwrap();
            for kept in 0..=bytes.len() {
                let prefix = &bytes[..kept];
                let raw = TypedRange::new(prefix.to_vec(), Some(bytes.clone()));
                assert!(oracle::prefix_raw_cut(kept, bytes.len(), raw.is_ok(), raw.ok().map(|r| r.contains(&id))));
                assert_eq!(Handle::split(prefix).is_some(), oracle::prefix_shape(tag, kept));
                let utf8 = prefix.get(1..).is_some_and(|p| std::str::from_utf8(p).is_ok());
                let decoded = EntityId::from_handle_bytes(prefix);
                assert!(oracle::prefix_result(
                    oracle::prefix_decodable(tag, kept, utf8), tag, decoded.as_ref().ok().map(oracle::entity_tag),
                    decoded.as_ref().is_err_and(|e| e.code == rtdb_value::errors::INVALID_HANDLE),
                ), "{prefix:?}");
                let Ok(short) = decoded else { continue };
                let mut word = [0; 8];
                let (kind, payload) = short.handle_parts(&mut word);
                let encoded = short.handle_bytes();
                assert!(oracle::prefix_payload(kept, payload.len(), prefix.get(1..) == Some(payload)));
                assert!(oracle::prefix_round_trip(kept, encoded.len(), encoded.as_slice() == prefix, kind == tag));
                assert!(oracle::prefix_order(kept, bytes.len(), short < id, short == id));
                let lower = TypedRange::between(&short, Some(&id));
                assert!(oracle::prefix_interval(kept, bytes.len(), lower.is_ok(),
                    lower.as_ref().is_err_and(|e| e.code == rtdb_value::errors::INVALID_TYPED_RANGE)));
                if let Ok(lower) = lower {
                    assert!(oracle::prefix_partition(
                        lower.contains(&short), upper.contains(&short), lower.contains(&id), upper.contains(&id),
                    ));
                }
            }
        }
    }

    #[test]
    fn borrowed_handle_parts_match_the_complete_encoding() {
        for id in boundaries() {
            let mut word = [0xff; 8];
            let (tag, payload) = id.handle_parts(&mut word);
            assert_eq!(tag, oracle::entity_tag(&id));
            assert!(oracle::payload_width(tag, payload.len()));
            if let EntityId::Integer(value) = &id {
                assert!(oracle::biased_sign(*value, payload));
                let rank = oracle::integer_rank(*value);
                for (index, byte) in payload.iter().enumerate() {
                    assert_eq!(*byte, oracle::network_octet(rank, index));
                }
            }
            assert_eq!(id.handle_bytes().split_first(), Some((&tag, payload)));
            let copied = <[u8; 8]>::try_from(payload).ok();
            assert!(oracle::handle_word(tag, word == [0; 8], copied == Some(word)));
        }
    }

    #[test]
    fn the_typed_encodings_byte_order_is_the_ids_order() {
        let ids = corpus();
        for left in &ids {
            assert_eq!(&EntityId::from_handle_bytes(&left.handle_bytes()).unwrap(), left, "the encoding decodes to its id");
            for right in &ids {
                let bytes = left.handle_bytes().cmp(&right.handle_bytes());
                let ids = left.cmp(right);
                assert!(oracle::handle_tag_order(
                    oracle::entity_tag(left), oracle::entity_tag(right), ids.is_lt(), ids.is_gt(),
                ));
                assert!(oracle::handle_order(ids.is_lt(), ids.is_eq(), bytes.is_lt(), bytes.is_eq()),
                    "{left:?} against {right:?}");
            }
        }
        assert_eq!(EntityId::Integer(-1).cmp(&EntityId::Integer(0)), Ordering::Less, "the id order is the integers' own");
    }

    #[test]
    fn a_typed_range_holds_exactly_the_ids_between_its_bounds() {
        let ids = boundaries();
        for lo in &ids {
            let start = lo.handle_bytes();
            let open = TypedRange::between(lo, None).unwrap();
            let below = TypedRange::new(Vec::new(), Some(start.clone())).unwrap();
            assert!(oracle::encoded_endpoints(true, open.start() == start.as_slice(), open.end().map(|_| false)));
            for id in &ids {
                assert!(oracle::complementary_ranges(lo <= id, below.contains(id), open.contains(id)));
            }
            for hi in &ids {
                let end = hi.handle_bytes();
                let raw = TypedRange::new(start.clone(), Some(end.clone()));
                let typed = TypedRange::between(lo, Some(hi));
                assert!(oracle::encoded_bounds_result(lo < hi, raw.is_ok(),
                    raw.as_ref().is_err_and(|e| e.code == rtdb_value::errors::INVALID_TYPED_RANGE)));
                assert!(oracle::typed_bounds_result(
                    oracle::entity_tag(lo), oracle::entity_tag(hi), lo < hi, typed.is_ok(),
                    typed.as_ref().is_err_and(|e| e.code == rtdb_value::errors::INVALID_TYPED_RANGE),
                ));
                let Ok(range) = raw else { continue };
                assert!(oracle::encoded_endpoints(false, range.start() == start.as_slice(),
                    range.end().map(|bytes| bytes == end.as_slice())));
                assert!(oracle::endpoint_membership(false, range.contains(lo), range.contains(hi)));
                assert!(oracle::endpoint_membership(true, open.contains(lo), open.contains(hi)));
                let tail = TypedRange::between(hi, None).unwrap();
                for id in &ids {
                    let bounded = range.contains(id);
                    let unbounded = open.contains(id);
                    assert!(oracle::range_membership(lo <= id, id < hi, bounded, unbounded),
                        "{id:?} against {lo:?} and {hi:?}");
                    assert!(oracle::split_membership(unbounded, bounded, tail.contains(id)));
                    assert!(oracle::typed_projection(
                        oracle::entity_tag(lo) == oracle::entity_tag(hi), bounded,
                        typed.as_ref().ok().map(|same_type| same_type.contains(id)),
                    ));
                }
            }
        }
    }

    #[test]
    fn a_typed_range_over_one_tag_holds_every_id_of_that_type_alone() {
        let ids = corpus();
        for tag in 0u8..5 {
            let (start, end) = oracle::tag_bounds(tag);
            let range = TypedRange::new(vec![start], Some(vec![end])).unwrap();
            let below = TypedRange::new(Vec::new(), Some(vec![start])).unwrap();
            let above = TypedRange::new(vec![end], None).unwrap();
            for id in &ids {
                assert!(oracle::tag_partition(
                    oracle::entity_tag(id), tag, below.contains(id), range.contains(id), above.contains(id),
                ), "{tag} {id:?}");
            }
        }
        let everything = TypedRange::new(Vec::new(), None).unwrap();
        assert!(ids.iter().all(|id| everything.contains(id)));
    }

    #[test]
    fn a_typed_range_between_ids_of_different_types_is_refused() {
        let refused = TypedRange::between(&EntityId::String("a".into()), Some(&EntityId::Integer(1))).unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::errors::INVALID_TYPED_RANGE.name);
        assert!(TypedRange::between(&EntityId::Integer(1), Some(&EntityId::Integer(2))).is_ok());
        assert!(TypedRange::between(&EntityId::Integer(1), None).is_ok(), "an open range holds every id above its start");
    }

    #[test]
    fn a_typed_range_whose_end_is_not_above_its_start_is_refused() {
        for (start, end) in [(vec![2], vec![2]), (vec![3], vec![2]), (vec![2, 0], vec![2])] {
            assert_eq!(TypedRange::new(start, Some(end)).unwrap_err().code.name, rtdb_value::errors::INVALID_TYPED_RANGE.name);
        }
    }
}
