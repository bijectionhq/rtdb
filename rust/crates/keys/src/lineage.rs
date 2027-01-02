#[path = "lineage_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_step;

use rtdb_crypto::{keyed_message, row_iid::RowIidKey, symmetric::{HmacSha256, hkdf_sha256}};
use rtdb_storage_encoding::id::{Iid, LineageKeying, Place, PlacementClass, StatsSeed, TableIids};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::{EntityId, TableRef}};
use std::{any::Any, collections::{BTreeMap, BTreeSet}, fmt};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

/// The places of the rows one erase ended, each stored only as its keyed digest ([`LineageKeys::change_place`]).
///
/// A name stored elsewhere can be compared with them. None can be read back.
#[derive(Clone)]
pub struct ErasedPlaces {
    keys: LineageKeys,
    /// `None` where nothing records which rows the erase ended, so it can have ended one at any place.
    recorded: Option<BTreeMap<TableRef, BTreeSet<Iid>>>,
    /// The rows themselves, `None` where nobody told which they are.
    rows: Option<ErasedRows>,
}

impl ErasedPlaces {
    pub fn of(keys: LineageKeys, places: impl IntoIterator<Item = (TableRef, Iid)>) -> Self {
        let mut recorded = BTreeMap::<_, BTreeSet<_>>::new();
        for (table, place) in places { recorded.entry(table).or_default().insert(place); }
        Self { keys, recorded: Some(recorded), rows: None }
    }

    pub fn unrecorded(keys: LineageKeys) -> Self { Self { keys, recorded: None, rows: None } }

    pub fn with_rows(self, rows: ErasedRows) -> Self { Self { rows: Some(rows), ..self } }

    /// The rows that the erase reached. `None` says that it can have reached any row.
    pub fn rows(&self) -> Option<&ErasedRows> { self.rows.as_ref() }

    /// Whether the erase can have ended a row of `table` at `place`.
    pub fn names(&self, table: &TableRef, place: &[u8]) -> bool {
        lineage_step::place_reached(self.recorded.as_ref().map(|recorded| {
            recorded.get(table).is_some_and(|places| places.contains(&self.keys.change_place(table, place)))
        }))
    }
}

/// Rows that an erase reached, each by its iid.
#[derive(Clone)]
pub struct ErasedRows {
    keys: LineageKeys,
    rows: BTreeMap<TableRef, BTreeSet<Iid>>,
}

impl ErasedRows {
    pub fn of(keys: LineageKeys, rows: impl IntoIterator<Item = (TableRef, Iid)>) -> Self {
        let mut named = BTreeMap::<_, BTreeSet<_>>::new();
        for (table, iid) in rows { named.entry(table).or_default().insert(iid); }
        Self { keys, rows: named }
    }

    pub fn is_empty(&self) -> bool { lineage_step::no_rows(self.rows.len()) }

    pub fn tables(&self) -> impl Iterator<Item = &TableRef> { self.rows.keys() }

    /// Whether the erase reached the row of `table` with the storage key `key`, at any place.
    pub fn names(&self, table: &TableRef, key: &[u8]) -> bool {
        lineage_step::row_reached(self.rows.get(table).map(|rows| {
            let names = self.keys.row_at_any_place(table, key);
            rows.iter().any(names)
        }))
    }
}

/// The keys of one lineage, derived once from the lineage secret that every database of the fork family shares: the
/// key behind its iids, the key behind its places, the seeds of its value statistics, the key behind its object names
/// and the key behind the names of its counted groups.
#[derive(Clone)]
pub struct LineageKeys(std::sync::Arc<DerivedKeys>);

struct DerivedKeys {
    ids: std::sync::Arc<LineageIdKeys>,
    stats: StatsSeed,
    text_statistics: LineageKeyMaterial,
    object_names: ObjectNameKey,
    counted_groups: LineageKeyMaterial,
    batch_labels: LineageKeyMaterial,
}

struct LineageIdKeys {
    key_id: [u8; 16],
    key_seed: u64,
    iid: RowIidKey,
    /// `K_place` (SHARD-v1 §7).
    place: LineageKeyMaterial,
}

const IID_CACHE_SLOTS: usize = 512;
const IID_CACHE_MAX_BYTES: usize = 160;
const CHANGE_PLACE_TAG: u8 = 0xFE;
const PLACE_CACHE_SLOTS: usize = 64;
const PLACE_CACHE_MAX_BYTES: usize = 96;

#[derive(Clone, Copy)]
struct IidCacheSlot {
    hash: u64,
    key_id: [u8; 16],
    schema_len: u8,
    table_len: u8,
    payload_len: u8,
    tag: u8,
    valid: bool,
    buf: [u8; IID_CACHE_MAX_BYTES],
    iid: Iid,
}

impl IidCacheSlot {
    const EMPTY: Self = Self {
        hash: 0,
        key_id: [0; 16],
        schema_len: 0,
        table_len: 0,
        payload_len: 0,
        tag: 0,
        valid: false,
        buf: [0; IID_CACHE_MAX_BYTES],
        iid: Iid([0; 16]),
    };
}

#[derive(Clone, Copy)]
struct PlaceCacheSlot {
    hash: u64,
    key_id: [u8; 16],
    group_len: u8,
    payload_len: u8,
    tag: u8,
    valid: bool,
    buf: [u8; PLACE_CACHE_MAX_BYTES],
    prefix: [u8; 4],
}

impl PlaceCacheSlot {
    const EMPTY: Self = Self {
        hash: 0,
        key_id: [0; 16],
        group_len: 0,
        payload_len: 0,
        tag: 0,
        valid: false,
        buf: [0; PLACE_CACHE_MAX_BYTES],
        prefix: [0; 4],
    };
}

const FX_K: u64 = 0x517c_c1b7_2722_0a95;

#[inline(always)]
fn fx_mix_u64(h: u64, word: u64) -> u64 {
    (h.rotate_left(5) ^ word).wrapping_mul(FX_K)
}

#[inline(always)]
fn hash_bytes(mut h: u64, mut bytes: &[u8]) -> u64 {
    while bytes.len() >= 8 {
        let (chunk, rest) = bytes.split_at(8);
        let word = u64::from_ne_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        h = fx_mix_u64(h, word);
        bytes = rest;
    }
    if bytes.len() >= 4 {
        let (chunk, rest) = bytes.split_at(4);
        let word = u32::from_ne_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        h = fx_mix_u64(h, u64::from(word));
        bytes = rest;
    }
    let mut tail = 0u64;
    for &b in bytes {
        tail = (tail << 8) | u64::from(b);
    }
    fx_mix_u64(h, tail)
}

impl LineageIdKeys {
    fn cached_iid(&self, table: &TableRef, tag: u8, payload: &[u8], compute: impl FnOnce() -> Iid) -> Iid {
        let sb = table.schema.as_bytes();
        let tb = table.table.as_bytes();
        let st = sb.len().saturating_add(tb.len());
        let total = st.saturating_add(payload.len());
        if total > IID_CACHE_MAX_BYTES {
            return compute();
        }
        let meta = u64::from(tag)
            | (u64::from(sb.len() as u8) << 8)
            | (u64::from(tb.len() as u8) << 16)
            | (u64::from(payload.len() as u8) << 24);
        let mut h = fx_mix_u64(self.key_seed, meta);
        h = hash_bytes(h, sb);
        h = hash_bytes(h, tb);
        h = hash_bytes(h, payload);
        let idx = (h as usize) & (IID_CACHE_SLOTS - 1);
        std::thread_local! {
            static IID_CACHE: std::cell::RefCell<Box<[IidCacheSlot; IID_CACHE_SLOTS]>> = {
                let boxed: Box<[IidCacheSlot; IID_CACHE_SLOTS]> = vec![IidCacheSlot::EMPTY; IID_CACHE_SLOTS]
                    .into_boxed_slice()
                    .try_into()
                    .unwrap_or_else(|_| unreachable!());
                std::cell::RefCell::new(boxed)
            };
        }
        IID_CACHE.with(|cache| {
            let mut slots = cache.borrow_mut();
            let slot = &mut slots[idx];
            if slot.hash == h
                && slot.valid
                && slot.tag == tag
                && usize::from(slot.schema_len) == sb.len()
                && usize::from(slot.table_len) == tb.len()
                && usize::from(slot.payload_len) == payload.len()
                && slot.key_id == self.key_id
                && &slot.buf[..sb.len()] == sb
                && &slot.buf[sb.len()..st] == tb
                && &slot.buf[st..total] == payload
            {
                return slot.iid;
            }
            let iid = compute();
            slot.hash = h;
            slot.key_id = self.key_id;
            slot.schema_len = sb.len() as u8;
            slot.table_len = tb.len() as u8;
            slot.payload_len = payload.len() as u8;
            slot.tag = tag;
            slot.valid = true;
            slot.buf[..sb.len()].copy_from_slice(sb);
            slot.buf[sb.len()..st].copy_from_slice(tb);
            slot.buf[st..total].copy_from_slice(payload);
            slot.iid = iid;
            iid
        })
    }

    fn change_place(&self, table: &TableRef, place: &[u8]) -> Iid {
        self.cached_iid(table, CHANGE_PLACE_TAG, place, || self.iid.change_place(table, place))
    }

    fn place_prefix_bytes(&self, group: &str, tag: u8, payload: &[u8]) -> [u8; 4] {
        let gb = group.as_bytes();
        let total = gb.len().saturating_add(payload.len());
        if total > PLACE_CACHE_MAX_BYTES {
            return keyed_message::first_four(keyed_message::place(
                &self.place.hmac, LineageKeys::PLACE_DOMAIN, gb, tag, payload,
            ));
        }
        let meta = u64::from(tag)
            | (u64::from(gb.len() as u8) << 8)
            | (u64::from(payload.len() as u8) << 16);
        let mut h = fx_mix_u64(self.key_seed, meta);
        h = hash_bytes(h, gb);
        h = hash_bytes(h, payload);
        let idx = (h as usize) & (PLACE_CACHE_SLOTS - 1);
        std::thread_local! {
            static PLACE_CACHE: std::cell::RefCell<[PlaceCacheSlot; PLACE_CACHE_SLOTS]> =
                const { std::cell::RefCell::new([PlaceCacheSlot::EMPTY; PLACE_CACHE_SLOTS]) };
        }
        PLACE_CACHE.with(|cache| {
            let mut slots = cache.borrow_mut();
            let slot = &mut slots[idx];
            if slot.hash == h
                && slot.valid
                && slot.tag == tag
                && usize::from(slot.group_len) == gb.len()
                && usize::from(slot.payload_len) == payload.len()
                && slot.key_id == self.key_id
                && &slot.buf[..gb.len()] == gb
                && &slot.buf[gb.len()..total] == payload
            {
                return slot.prefix;
            }
            let prefix = keyed_message::first_four(keyed_message::place(
                &self.place.hmac, LineageKeys::PLACE_DOMAIN, gb, tag, payload,
            ));
            slot.hash = h;
            slot.key_id = self.key_id;
            slot.group_len = gb.len() as u8;
            slot.payload_len = payload.len() as u8;
            slot.tag = tag;
            slot.valid = true;
            slot.buf[..gb.len()].copy_from_slice(gb);
            slot.buf[gb.len()..total].copy_from_slice(payload);
            slot.prefix = prefix;
            prefix
        })
    }
}

struct LineageKeyMaterial {
    bytes: Zeroizing<[u8; 32]>,
    hmac: HmacSha256,
}

impl LineageKeyMaterial {
    fn derive(lineage_secret: &[u8; 32], info: &'static [u8]) -> Result<Self> {
        let bytes = lineage_subkey(lineage_secret, info)?;
        let hmac = HmacSha256::new(bytes.as_slice());
        Ok(Self { bytes, hmac })
    }
}

impl LineageKeying for LineageIdKeys {
    /// HMAC-SHA256 of the IID domain, schema, table and typed handle, truncated to sixteen bytes.
    fn table_iid(&self, table: &TableRef, tag: u8, payload: &[u8]) -> Iid {
        self.cached_iid(table, tag, payload, || self.iid.iid(table, tag, payload))
    }

    fn place_prefix(&self, group: &str, locality: &EntityId) -> [u8; 4] {
        let mut integer = [0; 8];
        let (tag, payload) = locality.handle_parts(&mut integer);
        self.place_prefix_bytes(group, tag, payload)
    }

    fn same_iid_key(&self, other: &dyn LineageKeying) -> bool {
        let comparison = (other as &dyn Any).downcast_ref::<Self>().map(|other| self.iid.same_key(&other.iid));
        lineage_step::same_lineage(comparison)
    }
}

impl LineageKeys {
    const COUNTED_GROUP_INFO: &'static [u8] = b"rtdb/counted-group/v1";
    const PLACE_INFO: &'static [u8] = b"rtdb/place/v1";
    const PLACE_DOMAIN: &'static [u8; 14] = b"rtdb/place/v1\0";

    pub fn derive(lineage_secret: &[u8; 32]) -> Result<Self> {
        let iid = RowIidKey::derive(lineage_secret).map_err(|_| key_derivation())?;
        let place = LineageKeyMaterial::derive(lineage_secret, Self::PLACE_INFO)?;
        let key_id = iid.iid(&TableRef::new("", ""), 0, b"rtdb/cache-id/v1").0;
        let key_seed = u64::from_ne_bytes([key_id[0], key_id[1], key_id[2], key_id[3], key_id[4], key_id[5], key_id[6], key_id[7]])
            ^ u64::from_ne_bytes([key_id[8], key_id[9], key_id[10], key_id[11], key_id[12], key_id[13], key_id[14], key_id[15]]);
        Ok(Self(std::sync::Arc::new(DerivedKeys {
            ids: std::sync::Arc::new(LineageIdKeys { key_id, key_seed, iid, place }),
            stats: derive_stats_seed(lineage_secret)?,
            text_statistics: LineageKeyMaterial::derive(lineage_secret, b"rtdb/text-statistics/v1")?,
            object_names: ObjectNameKey::derive(lineage_secret)?,
            counted_groups: LineageKeyMaterial::derive(lineage_secret, Self::COUNTED_GROUP_INFO)?,
            batch_labels: LineageKeyMaterial::derive(lineage_secret, b"rtdb/batch-label/v1")?,
        })))
    }

    /// The key of the lineage `secret` reads, derived once when a database opens.
    pub async fn of(secret: &dyn LineageSecret) -> Result<Self> { Self::derive(&*secret.lineage_secret().await?) }

    pub fn table(&self, table: &TableRef) -> TableIids { TableIids::new(self.0.ids.clone(), table.clone()) }

    /// The IID of a complete typed handle in `table`, without allocating a `TableIids`.
    pub fn handle_iid(&self, table: &TableRef, tag: u8, payload: &[u8]) -> Iid {
        self.0.ids.table_iid(table, tag, payload)
    }

    /// The IID of `id` in `table` at `Home`, without cloning `table`.
    pub fn row_iid(&self, table: &TableRef, id: &EntityId) -> Iid {
        let mut integer = [0; 8];
        let (tag, payload) = id.handle_parts(&mut integer);
        self.handle_iid(table, tag, payload)
    }

    /// The IID of a binary key in `table` at `Home`, without cloning `table` or `key`.
    pub fn binary_iid(&self, table: &TableRef, key: &[u8]) -> Iid {
        let mut integer = [0; 8];
        let (tag, payload) = rtdb_storage_encoding::id::Handle::Binary(key).parts(&mut integer);
        self.handle_iid(table, tag, payload)
    }

    /// The IID of `id` in `table` at `place`, without cloning `table`.
    pub fn row_iid_at(&self, table: &TableRef, place: Place, id: &EntityId) -> Iid {
        let home = self.row_iid(table, id);
        match place {
            Place::Home => home,
            Place::At(prefix) => Iid::placed(prefix, &home),
        }
    }

    /// The IID of a binary key in `table` at `place`, without cloning `table` or `key`.
    pub fn binary_iid_at(&self, table: &TableRef, place: Place, key: &[u8]) -> Iid {
        let home = self.binary_iid(table, key);
        match place {
            Place::Home => home,
            Place::At(prefix) => Iid::placed(prefix, &home),
        }
    }

    /// The place of a binary locality value under `class`, without cloning `locality`.
    pub fn place_binary(&self, class: &PlacementClass, locality: &[u8]) -> Place {
        let mut integer = [0; 8];
        let (tag, payload) = rtdb_storage_encoding::id::Handle::Binary(locality).parts(&mut integer);
        class.place(|group| self.0.ids.place_prefix_bytes(group, tag, payload))
    }

    /// Whether an iid is that of the row of `table` with the storage key `key`. A row's iid holds the same twelve bytes of its
    /// key's digest at every place, so no placement has to be known.
    pub fn row_at_any_place(&self, table: &TableRef, key: &[u8]) -> impl Fn(&Iid) -> bool + use<> {
        let home = self.binary_iid(table, key);
        move |iid| lineage_step::matches_row(
            *iid == home, lineage_step::placed_digest(&iid.0) == lineage_step::home_digest(&home.0),
        )
    }

    pub fn row_coordinate(&self, table: &TableRef, key: &[u8]) -> u32 {
        let iid = self.binary_iid(table, key);
        u32::from_be_bytes([iid.0[0], iid.0[1], iid.0[2], iid.0[3]])
    }

    pub fn change_place(&self, table: &TableRef, place: &[u8]) -> Iid { self.0.ids.change_place(table, place) }

    pub fn change_range(&self, table: &TableRef, start: &[u8], end: &[u8]) -> [u8; 32] {
        self.0.ids.iid.change_range(table, start, end)
    }

    /// The place of a locality value in a group (SHARD-v1 §7):
    /// `HMAC-SHA256(K_place, domain ‖ len(group) ‖ group ‖ len(handle) ‖ typed handle)[..4]`, every length a big-endian
    /// `u64`, with `K_place = HKDF(lineage secret, "rtdb/place/v1")` and the empty group for an ungrouped `PARTITION BY`.
    /// No table enters it, so the rows of every table placed under one group with one locality value share a place.
    pub fn place(&self, group: &str, locality: &EntityId) -> [u8; 4] {
        self.0.ids.place_prefix(group, locality)
    }

    /// Where `class` puts a row whose locality value is `locality`: `Home` for the `Home` class.
    pub fn place_of(&self, class: &PlacementClass, locality: &EntityId) -> Place {
        self.0.ids.place_of(class, locality)
    }

    /// The seeds this lineage's value statistics are hashed under.
    pub fn stats_seed(&self) -> StatsSeed { self.0.stats }

    /// The private statistics axis of a text term, under its projection and place.
    pub fn text_statistics_term(&self, projection: &[u8; 32], place: &[u8], term: &[u8]) -> [u8; 32] {
        let mut context = self.0.text_statistics.hmac.context();
        context.update(projection);
        context.update(&lineage_step::place_length(place.len()).to_be_bytes());
        context.update(place);
        context.update(term);
        context.sign()
    }

    /// A private partition name with a domain disjoint from term axes.
    pub fn text_statistics_label(&self, label: &[u8]) -> [u8; 32] {
        let mut context = self.0.text_statistics.hmac.context();
        context.update(b"rtdb.text-statistics.label\0");
        context.update(label);
        context.sign()
    }

    /// The name of a row label in the record and the stored row of a batch. Both outlive the erase of the labelled row, so
    /// neither spells the label, and only a holder of the lineage secret can test a guess of it.
    pub fn batch_label(&self, label: &[u8]) -> [u8; 32] {
        let mut context = self.0.batch_labels.hmac.context();
        context.update(label);
        context.sign()
    }

    /// The key this lineage's content-addressed objects are named under.
    pub fn object_names(&self) -> &ObjectNameKey { &self.0.object_names }

    /// The name a grouped count constraint's group is counted under: `HMAC-SHA256` of the table, constraint and group
    /// key, each length-prefixed, so that a count row names its group without holding or confirming the key.
    pub fn counted_group(&self, table: &TableRef, constraint: &str, group: &[u8]) -> [u8; 32] {
        keyed_message::value(
            &self.0.counted_groups.hmac, b"", table.schema.as_bytes(), table.table.as_bytes(), constraint.as_bytes(), group,
        )
    }
}

impl PartialEq for LineageKeys {
    fn eq(&self, other: &Self) -> bool { self.0.ids.iid.same_key(&other.0.ids.iid) }
}
impl Eq for LineageKeys {}

impl fmt::Debug for LineageKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("LineageKeys(..)") }
}

/// The 32-byte subkey of a lineage secret under one HKDF label, so that each use of the secret has a key of its own.
fn lineage_subkey(lineage_secret: &[u8; 32], info: &'static [u8]) -> Result<Zeroizing<[u8; 32]>> {
    hkdf_sha256(&[], lineage_secret, &[info])
        .map_err(|_| key_derivation())
}

fn key_derivation() -> Anomaly {
    Anomaly::from_code(crate::errors::KEY_DERIVATION, "Could not derive a key from the lineage secret")
}

pub fn derive_stats_seed(lineage_secret: &[u8; 32]) -> Result<StatsSeed> {
    let bytes = lineage_subkey(lineage_secret, b"rtdb/stats/v2")?;
    Ok(StatsSeed::from_subkey(&bytes))
}

/// The key behind the names of a lineage's content-addressed objects: such an object is named by
/// `HMAC-SHA256(object-name key, digest of its plaintext)`, which no one without the lineage secret can reproduce
/// from a guess at the plaintext.
#[derive(Clone)]
pub struct ObjectNameKey(std::sync::Arc<LineageKeyMaterial>);

impl ObjectNameKey {
    const INFO: &'static [u8] = b"rtdb/object-name/v1";

    pub fn derive(lineage_secret: &[u8; 32]) -> Result<Self> {
        Ok(Self(std::sync::Arc::new(LineageKeyMaterial::derive(lineage_secret, Self::INFO)?)))
    }

    /// The name of the object whose plaintext has `digest`.
    pub fn name(&self, digest: &[u8; 32]) -> [u8; 32] {
        self.0.hmac.sign(digest)
    }
}

impl PartialEq for ObjectNameKey {
    fn eq(&self, other: &Self) -> bool { bool::from(self.0.bytes.as_slice().ct_eq(other.0.bytes.as_slice())) }
}
impl Eq for ObjectNameKey {}

impl fmt::Debug for ObjectNameKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("ObjectNameKey(..)") }
}

/// The lineage secret of one database, which the engine reads from its key home when the database opens.
pub trait LineageSecret: Send + Sync {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<crate::DataKey>> + Send + '_>>;
}

/// The lineage secret of each database a node or storage domain opens, by the database's id.
/// Every database of a fork family has its lineage's secret, so a fork child's is its parent's.
pub trait LineageSecrets: Send + Sync {
    fn of(&self, database: [u8; 16]) -> std::sync::Arc<dyn LineageSecret>;
}

#[cfg(test)]
mod iid_tests {
    use super::*;
    use rtdb_storage_encoding::id::RowIids;
    use rtdb_storage_encoding::id::Keyword;
    use sha2::{Digest, Sha256};

    const TEST_SECRET: [u8; 32] = [0x5a; 32];

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    #[test]
    fn unrecorded_places_cover_every_table_but_only_named_rows_match() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let other = TableRef::new("public", "other");
        let place = keys.change_place(&docs(), b"here");
        let recorded = ErasedPlaces::of(keys.clone(), [(docs(), place), (docs(), place)]);
        assert!(recorded.names(&docs(), b"here"));
        assert!(!recorded.names(&docs(), b"there"));
        assert!(!recorded.names(&other, b"here"));
        let unknown = ErasedPlaces::unrecorded(keys.clone());
        assert!(unknown.names(&other, b"here"));
        let row = EntityId::Binary(b"row".to_vec());
        let table = keys.table(&docs());
        let moved = table.at(Place::At([1; 4]), &row);
        for iid in [table.of(&row), moved] {
            let rows = ErasedRows::of(keys.clone(), [(docs(), iid)]);
            assert!(rows.names(&docs(), b"row"));
            assert!(!rows.names(&docs(), b"other"));
            assert!(!rows.names(&other, b"row"));
        }
    }

    #[test]
    fn table_iids_compare_by_catalog_name_and_lineage_key() {
        let lineage = LineageKeys::derive(&TEST_SECRET).unwrap();
        let reopened = LineageKeys::derive(&TEST_SECRET).unwrap();
        let other = LineageKeys::derive(&[0x59; 32]).unwrap();
        let docs = docs();

        assert_eq!(lineage.table(&docs), reopened.table(&docs));
        assert_ne!(lineage.table(&docs), other.table(&docs));
        assert_ne!(lineage.table(&docs), lineage.table(&TableRef::new("public", "notes")));
    }

    #[test]
    fn the_same_id_in_two_tables_has_two_iids() {
        let key = LineageKeys::derive(&TEST_SECRET).unwrap();
        let id = EntityId::String("foo".into());
        assert_ne!(key.table(&docs()).of(&id), key.table(&TableRef::new("public", "orders")).of(&id));
    }

    #[test]
    fn the_schema_and_table_boundary_is_part_of_the_name() {
        let key = LineageKeys::derive(&TEST_SECRET).unwrap();
        let id = EntityId::Integer(1);
        assert_ne!(key.table(&TableRef::new("a.b", "c")).of(&id), key.table(&TableRef::new("a", "b.c")).of(&id));
    }

    #[test]
    fn an_object_name_differs_under_another_lineage_and_from_the_iid_hmac_key() {
        let digest = [9; 32];
        let one = ObjectNameKey::derive(&[1; 32]).unwrap();
        let two = ObjectNameKey::derive(&[2; 32]).unwrap();
        assert_ne!(one.name(&digest), two.name(&digest));
        assert_eq!(one.name(&digest), ObjectNameKey::derive(&[1; 32]).unwrap().name(&digest));
        assert_ne!(one.name(&digest), digest);
        assert_ne!(one.name(&digest), one.name(&[8; 32]));
        assert_ne!(ObjectNameKey::derive(&TEST_SECRET).unwrap().0.bytes.as_slice(), lineage_subkey(&TEST_SECRET, b"rtdb/iid/v1").unwrap().as_slice(), "each label derives its own key");
        assert_eq!(LineageKeys::derive(&TEST_SECRET).unwrap().object_names(), &ObjectNameKey::derive(&TEST_SECRET).unwrap(), "a lineage's keys come from one secret");
    }

    #[test]
    fn two_lineage_secrets_give_two_stats_seeds() {
        let one = derive_stats_seed(&[1; 32]).unwrap();
        assert_ne!(one, derive_stats_seed(&[2; 32]).unwrap());
        assert_eq!(one, LineageKeys::derive(&[1; 32]).unwrap().stats_seed());
        assert_ne!(one.bloom.0, one.bloom.1, "the two bloom hashes are seeded apart");
    }

    #[test]
    fn an_hll_hash_is_keyed_by_the_whole_128_bit_key() {
        let one = derive_stats_seed(&[1; 32]).unwrap();
        let original = lineage_subkey(&[1; 32], b"rtdb/stats/v2").unwrap();
        let mut first_half = original.clone();
        let mut second_half = original;
        first_half[7] ^= 1;
        second_half[15] ^= 1;
        let hashes = |seed: &StatsSeed| (0..64).map(|canonical| seed.hll_hash(canonical)).collect::<Vec<_>>();
        assert_ne!(hashes(&one), hashes(&derive_stats_seed(&[2; 32]).unwrap()));
        assert_ne!(hashes(&one), hashes(&StatsSeed::from_subkey(&second_half)), "the key's second half keys it");
        assert_ne!(hashes(&one), hashes(&StatsSeed::from_subkey(&first_half)), "and so does its first");
        assert_eq!(hashes(&one), hashes(&derive_stats_seed(&[1; 32]).unwrap()));
        assert_eq!(format!("{one:?}"), "StatsSeed(..)", "a debug rendering holds no key");
    }

    #[test]
    fn two_lineage_secrets_give_two_iids() {
        let id = EntityId::Integer(5);
        let one = LineageKeys::derive(&[1; 32]).unwrap();
        let two = LineageKeys::derive(&[2; 32]).unwrap();
        assert_ne!(one, two);
        assert_ne!(one.table(&docs()).of(&id), two.table(&docs()).of(&id));
    }

    #[test]
    fn an_iid_is_stable_for_its_secret_table_and_id() {
        let derived = LineageKeys::derive(&[0x5a; 32]).unwrap();
        assert_eq!(derived, LineageKeys::derive(&TEST_SECRET).unwrap());
        for (id, expected) in [
            (EntityId::String("foo".into()), "4555b782ce52fd5fa99e9871671f6b21"),
            (EntityId::Integer(5), "56af769f2a7a673d56dc735e05741d24"),
        ] {
            assert_eq!(derived.table(&docs()).of(&id).to_string(), expected, "{id:?}");
            assert_eq!(LineageKeys::derive(&TEST_SECRET).unwrap().table(&docs()).of(&id), derived.table(&docs()).of(&id));
        }
    }

    #[test]
    fn a_typed_row_coordinate_agrees_with_its_placed_iid() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let table = docs();
        let key = rtdb_storage_encoding::row_key::row_key(b"member", b"row");
        let place = Place::At([1, 2, 3, 4]);
        let placed = keys.table(&table).at(place, &EntityId::Binary(key.clone()));
        assert_eq!(keys.row_coordinate(&table, &key), u32::from_be_bytes(placed.0[4..8].try_into().unwrap()));
    }


    #[test]
    fn a_place_is_stable_for_its_secret_group_and_locality_value() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        for (group, locality, expected) in [
            ("", EntityId::String("acme".into()), "15b7459a"),
            ("", EntityId::Integer(5), "4b59b2ae"),
            ("", EntityId::String("foo".into()), "c9f83d9b"),
            ("regions", EntityId::String("acme".into()), "f6eba39b"),
        ] {
            let place: String = keys.place(group, &locality).iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(place, expected, "{group:?} {locality:?}");
        }
        assert_ne!(keys.place("", &EntityId::Integer(5)), LineageKeys::derive(&[1; 32]).unwrap().place("", &EntityId::Integer(5)),
            "another lineage places the value apart");
    }

    #[test]
    fn a_placed_iid_is_its_place_then_twelve_bytes_of_the_entity_digest() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let orders = keys.table(&TableRef::new("public", "orders"));
        let id = EntityId::String("o-1".into());
        let class = PlacementClass::PartitionBy { column: "customer".into() };
        let place = keys.place_of(&class, &EntityId::String("acme".into()));
        assert_eq!(place, Place::At([0x15, 0xb7, 0x45, 0x9a]));
        assert_eq!(orders.at(place, &id).to_string(), "15b7459a606b835a4b2f1f70871ce2b3");
        assert_eq!(orders.of(&id).to_string(), "606b835a4b2f1f70871ce2b3ee688910", "the row's iid at home is unchanged");
        assert_eq!(&orders.at(place, &id).0[4..], &orders.of(&id).0[..12]);
    }

    #[test]
    fn a_home_table_keeps_its_sixteen_byte_iid() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let id = EntityId::String("foo".into());
        assert_eq!(keys.place_of(&PlacementClass::Home, &id), Place::Home);
        assert_eq!(keys.table(&docs()).at(Place::Home, &id).to_string(), "4555b782ce52fd5fa99e9871671f6b21");
    }

    #[test]
    fn a_group_places_one_locality_value_alike_in_every_table() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let customer = EntityId::String("acme".into());
        let orders = PlacementClass::Group { name: "accounts".into(), column: "customer".into() };
        let invoices = PlacementClass::Group { name: "accounts".into(), column: "account".into() };
        assert_eq!(keys.place_of(&orders, &customer), keys.place_of(&invoices, &customer));
        assert_ne!(keys.place_of(&orders, &customer), keys.place_of(&PlacementClass::PartitionBy { column: "customer".into() }, &customer),
            "an ungrouped placement is its own group");
    }


    #[test]
    fn row_iids_key_a_row_by_its_id_and_the_locality_value_its_class_names() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let orders = keys.table(&TableRef::new("public", "orders"));
        let (id, acme) = (EntityId::String("o-1".into()), EntityId::String("acme".into()));
        let home = RowIids::new(orders.clone(), PlacementClass::Home);
        assert_eq!(home.locality_column(), None);
        assert_eq!(home.of(&id, None), Some(orders.of(&id)));
        assert_eq!(home.of(&id, Some(&acme)), Some(orders.of(&id)), "a home table ignores a locality value");

        let by_id = PlacementClass::PartitionBy { column: "_id".into() };
        let placed_by_id = RowIids::new(orders.clone(), by_id.clone());
        assert_eq!(placed_by_id.locality_column(), None, "a table placed by id is keyed by _id alone");
        assert_eq!(placed_by_id.of(&id, None), Some(orders.at(keys.place_of(&by_id, &id), &id)));

        let by_customer = PlacementClass::PartitionBy { column: "customer".into() };
        let placed = RowIids::new(orders.clone(), by_customer.clone());
        assert_eq!(placed.locality_column(), Some("customer"));
        assert_eq!(placed.of(&id, None), None, "a row placed by another column needs its locality value");
        assert_eq!(placed.of(&id, Some(&acme)).unwrap().to_string(), "15b7459a606b835a4b2f1f70871ce2b3");
    }

    #[test]
    fn grouped_row_iids_share_a_place_and_keep_their_table_identity() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let orders = RowIids::new(
            keys.table(&TableRef::new("public", "orders")),
            PlacementClass::Group { name: "accounts".into(), column: "customer".into() },
        );
        let invoices = RowIids::new(
            keys.table(&TableRef::new("public", "invoices")),
            PlacementClass::Group { name: "accounts".into(), column: "account".into() },
        );
        let id = EntityId::Integer(1);
        let locality = EntityId::String("acme".into());
        let order = orders.of(&id, Some(&locality)).unwrap();
        let invoice = invoices.of(&id, Some(&locality)).unwrap();

        assert_eq!(orders.place(&locality), invoices.place(&locality));
        assert_eq!(&order.as_bytes()[..4], &invoice.as_bytes()[..4]);
        assert_ne!(order, invoice);
    }

    #[test]
    fn row_keying_port_preserves_home_and_placed_iid_bytes() {
        use rtdb_storage_encoding::id::RowKeying;

        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let table = keys.table(&TableRef::new("public", "orders"));
        let id = EntityId::String("o-1".into());
        let customer = EntityId::String("acme".into());
        let cases = [
            (PlacementClass::Home, &id, "606b835a4b2f1f70871ce2b3ee688910"),
            (PlacementClass::PartitionBy { column: "_id".into() }, &id, "73d0fe0d606b835a4b2f1f70871ce2b3"),
            (PlacementClass::PartitionBy { column: "customer".into() }, &customer, "15b7459a606b835a4b2f1f70871ce2b3"),
            (PlacementClass::Group { name: "customers".into(), column: "customer".into() }, &customer, "4b093819606b835a4b2f1f70871ce2b3"),
        ];
        for (class, locality, expected) in cases {
            let rows = RowIids::new(table.clone(), class.clone());
            let keying: &dyn RowKeying = &rows;
            assert_eq!(keying.class(), &class);
            let derived = keying.iid_at(keying.place(locality), &id);
            assert_eq!(derived.to_string(), expected);
            assert_eq!(Some(derived), rows.of(&id, Some(locality)));
        }
    }

    #[test]
    fn id_types_with_the_same_payload_have_distinct_iids() {
        let table = LineageKeys::derive(&TEST_SECRET).unwrap().table(&docs());
        let uuid = [7; 16];
        let iids = [
            table.of(&EntityId::String("solo".into())),
            table.of(&EntityId::Keyword(Keyword::from_name("solo"))),
            table.of(&EntityId::Binary(b"solo".to_vec())),
            table.of(&EntityId::Uuid(uuid)),
            table.of(&EntityId::Binary(uuid.to_vec())),
            table.of(&EntityId::Integer(1)),
            table.of(&EntityId::Binary(1_u64.wrapping_add(1 << 63).to_be_bytes().to_vec())),
        ];
        let distinct: std::collections::BTreeSet<_> = iids.iter().collect();
        assert_eq!(distinct.len(), iids.len());
        assert_ne!(Iid(uuid), table.of(&EntityId::Uuid(uuid)), "a UUID is not its own iid");
    }

    #[test]
    fn lineage_keys_do_not_print_their_material() {
        assert_eq!(format!("{:?}", LineageKeys::derive(&TEST_SECRET).unwrap()), "LineageKeys(..)");
    }

    #[test]
    fn a_change_range_is_named_by_the_lineage_key_and_both_bounds() {
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let range = keys.change_range(&docs(), b"ada", b"adb");
        assert_eq!(range, LineageKeys::derive(&TEST_SECRET).unwrap().change_range(&docs(), b"ada", b"adb"));
        assert_ne!(range, keys.change_range(&docs(), b"adaa", b"db"));
        assert_ne!(range, keys.change_range(&docs(), b"ada", b""));
        assert_ne!(range, keys.change_range(&TableRef::new("public", "other"), b"ada", b"adb"));
        assert_ne!(range, LineageKeys::derive(&[0xa5; 32]).unwrap().change_range(&docs(), b"ada", b"adb"));
    }

    #[test]
    fn a_counted_group_is_named_by_the_lineage_key_alone() {
        let table = TableRef::new("public", "seats");
        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let name = keys.counted_group(&table, "per_room", b"salary");
        assert_eq!(name, keys.counted_group(&table, "per_room", b"salary"), "a group keeps its name");
        assert_ne!(name, keys.counted_group(&table, "per_room", b"salarz"));
        assert_ne!(name, keys.counted_group(&table, "per_roo", b"msalary"), "the parts are length-prefixed");
        let other = LineageKeys::derive(&[0xa5; 32]).unwrap();
        assert_ne!(name, other.counted_group(&table, "per_room", b"salary"), "another lineage names the group apart");
        let unkeyed = Sha256::digest([&6u64.to_be_bytes()[..], b"public", &5u64.to_be_bytes(), b"seats", &8u64.to_be_bytes(), b"per_room", &6u64.to_be_bytes(), b"salary"].concat());
        assert_ne!(&name[..], unkeyed.as_slice(), "a guess at the group cannot be checked without the lineage secret");
    }
}
