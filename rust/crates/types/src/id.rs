use crate::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{borrow::Cow, fmt, str::FromStr};

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Iid(pub [u8; 16]);

impl Iid {
    pub const MIN: Self = Self([0; 16]);
    pub const MAX: Self = Self([u8::MAX; 16]);

    pub fn from_slice(bytes: &[u8]) -> Result<Self> {
        let bytes: [u8; 16] = bytes.try_into().map_err(|_| {
            Anomaly::incorrect("xtdb/invalid-iid", "An IID contains exactly 16 bytes")
                .with_context("length", bytes.len().into())
        })?;
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 16] { &self.0 }

    /// Returns the unsigned two-bit bucket at a trie depth in `0..64`.
    pub fn bucket(&self, depth: usize) -> Result<u8> {
        if depth >= 64 {
            return Err(Anomaly::incorrect("xtdb/invalid-trie-depth", "IID trie depth exceeds 63"));
        }
        Ok((self.0[depth / 4] >> (6 - (depth % 4) * 2)) & 3)
    }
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
            return Err(Anomaly::incorrect("xtdb/invalid-iid", "An IID is 32 hexadecimal digits"));
        }
        let mut bytes = [0; 16];
        for (idx, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&value[idx * 2..idx * 2 + 2], 16)
                .map_err(|_| Anomaly::incorrect("xtdb/invalid-iid", "Invalid hexadecimal IID"))?;
        }
        Ok(Self(bytes))
    }
}

/// The keys of one lineage, derived once from the lineage secret that every database of the fork family shares: the
/// key behind its iids, the seeds of its value statistics, the key behind its object names and the key behind the
/// names of its counted groups.
#[derive(Clone)]
pub struct LineageKeys(std::sync::Arc<DerivedKeys>);

struct DerivedKeys {
    iid: LineageKeyMaterial,
    stats: StatsSeed,
    object_names: ObjectNameKey,
    counted_groups: LineageKeyMaterial,
}

struct LineageKeyMaterial {
    bytes: [u8; 32],
    hmac: ring::hmac::Key,
}

impl LineageKeyMaterial {
    fn derive(lineage_secret: &[u8; 32], info: &'static [u8]) -> Result<Self> {
        let bytes = lineage_subkey(lineage_secret, info)?;
        Ok(Self { bytes, hmac: ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &bytes) })
    }
}

struct SubkeyLength;

impl ring::hkdf::KeyType for SubkeyLength {
    fn len(&self) -> usize { 32 }
}

impl LineageKeys {
    const INFO: &'static [u8] = b"rtdb/iid/v1";
    const COUNTED_GROUP_INFO: &'static [u8] = b"rtdb/counted-group/v1";

    pub fn derive(lineage_secret: &[u8; 32]) -> Result<Self> {
        Ok(Self(std::sync::Arc::new(DerivedKeys {
            iid: LineageKeyMaterial::derive(lineage_secret, Self::INFO)?,
            stats: StatsSeed::derive(lineage_secret)?,
            object_names: ObjectNameKey::derive(lineage_secret)?,
            counted_groups: LineageKeyMaterial::derive(lineage_secret, Self::COUNTED_GROUP_INFO)?,
        })))
    }

    #[cfg(any(test, feature = "test-key"))]
    pub fn for_tests() -> Self { Self::derive(&[0x5a; 32]).expect("the fixed test secret derives a key") }

    /// The key of the lineage `secret` reads, derived once when a database opens.
    pub async fn of(secret: &dyn LineageSecret) -> Result<Self> { Self::derive(&secret.lineage_secret().await?) }

    pub fn table(&self, table: &TableRef) -> TableIids { TableIids { key: self.clone(), table: table.clone() } }

    /// The seeds this lineage's value statistics are hashed under.
    pub fn stats_seed(&self) -> StatsSeed { self.0.stats }

    /// The key this lineage's content-addressed objects are named under.
    pub fn object_names(&self) -> &ObjectNameKey { &self.0.object_names }

    /// The name a grouped count constraint's group is counted under: `HMAC-SHA256` of the table, constraint and group
    /// key, each length-prefixed, so that a count row names its group without holding or confirming the key.
    pub fn counted_group(&self, table: &TableRef, constraint: &str, group: &[u8]) -> [u8; 32] {
        let mut context = ring::hmac::Context::with_key(&self.0.counted_groups.hmac);
        for part in [table.schema.as_bytes(), table.table.as_bytes(), constraint.as_bytes(), group] {
            context.update(&(part.len() as u64).to_be_bytes());
            context.update(part);
        }
        let mut name = [0; 32];
        name.copy_from_slice(context.sign().as_ref());
        name
    }
}

impl PartialEq for LineageKeys {
    fn eq(&self, other: &Self) -> bool { self.0.iid.bytes == other.0.iid.bytes }
}
impl Eq for LineageKeys {}

impl fmt::Debug for LineageKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("LineageKeys(..)") }
}

/// The 32-byte subkey of a lineage secret under one HKDF label, so that each use of the secret has a key of its own.
fn lineage_subkey(lineage_secret: &[u8; 32], info: &'static [u8]) -> Result<[u8; 32]> {
    let failed = |_| Anomaly::fault("rtdb.lineage/key-derivation", "Could not derive a key from the lineage secret");
    let mut bytes = [0; 32];
    ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, &[]).extract(lineage_secret)
        .expand(&[info], SubkeyLength).map_err(failed)?
        .fill(&mut bytes).map_err(failed)?;
    Ok(bytes)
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
    const INFO: &'static [u8] = b"rtdb/stats/v2";

    pub fn derive(lineage_secret: &[u8; 32]) -> Result<Self> {
        let bytes = lineage_subkey(lineage_secret, Self::INFO)?;
        let word = |at: usize| u64::from_be_bytes(bytes[at..at + 8].try_into().expect("eight bytes"));
        let seed = |at: usize| u32::from_be_bytes(bytes[at..at + 4].try_into().expect("four bytes"));
        Ok(Self { hll: (word(0), word(8)), bloom: (seed(16), seed(20)) })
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

    #[cfg(any(test, feature = "test-key"))]
    pub fn for_tests() -> Self { Self::derive(&[0x5a; 32]).expect("the fixed test secret derives a seed") }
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

    #[cfg(any(test, feature = "test-key"))]
    pub fn for_tests() -> Self { Self::derive(&[0x5a; 32]).expect("the fixed test secret derives a key") }

    /// The name of the object whose plaintext has `digest`.
    pub fn name(&self, digest: &[u8; 32]) -> [u8; 32] {
        let mut name = [0; 32];
        name.copy_from_slice(ring::hmac::sign(&self.0.hmac, digest).as_ref());
        name
    }
}

impl PartialEq for ObjectNameKey {
    fn eq(&self, other: &Self) -> bool { self.0.bytes == other.0.bytes }
}
impl Eq for ObjectNameKey {}

impl fmt::Debug for ObjectNameKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("ObjectNameKey(..)") }
}

/// The lineage secret of one database, which the engine reads from its key home when the database opens.
pub trait LineageSecret: Send + Sync {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<[u8; 32]>> + Send + '_>>;
}

/// The lineage secret of each database a node or storage domain opens, by the database's id.
/// Every database of a fork family has its lineage's secret, so a fork child's is its parent's.
pub trait LineageSecrets: Send + Sync {
    fn of(&self, database: [u8; 16]) -> std::sync::Arc<dyn LineageSecret>;
}

/// The secret `LineageKeys::for_tests` derives from, for every database.
#[cfg(any(test, feature = "test-key"))]
#[derive(Clone, Copy, Debug, Default)]
pub struct TestLineageSecret;

#[cfg(any(test, feature = "test-key"))]
impl LineageSecret for TestLineageSecret {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<[u8; 32]>> + Send + '_>> {
        Box::pin(async { Ok([0x5a; 32]) })
    }
}

#[cfg(any(test, feature = "test-key"))]
impl LineageSecrets for TestLineageSecret {
    fn of(&self, _database: [u8; 16]) -> std::sync::Arc<dyn LineageSecret> { std::sync::Arc::new(Self) }
}

/// The iids of one table of a lineage:
/// `HMAC-SHA256(iid key, domain ‖ len(schema) ‖ schema ‖ len(table) ‖ table ‖ len(handle) ‖ typed handle)[..16]`,
/// every length a big-endian `u64`.
/// The table is named by its `TableRef`, whose spelling the catalog keys by, so the same entity keeps its iid in every
/// database of the lineage whatever oid each catalog gave the table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableIids {
    key: LineageKeys,
    table: TableRef,
}

impl TableIids {
    const DOMAIN: &'static [u8; 12] = b"rtdb/iid/v1\0";

    pub fn table(&self) -> &TableRef { &self.table }

    pub fn of(&self, id: &EntityId) -> Iid {
        let mut integer = [0; 8];
        let (tag, payload) = id.handle_parts(&mut integer);
        self.of_handle(tag, payload)
    }

    /// The iid of a complete typed handle, split as `EntityId::handle_parts` splits it.
    pub fn of_handle(&self, tag: u8, payload: &[u8]) -> Iid {
        let mut context = ring::hmac::Context::with_key(&self.key.0.iid.hmac);
        context.update(Self::DOMAIN);
        for part in [self.table.schema.as_bytes(), self.table.table.as_bytes()] {
            context.update(&(part.len() as u64).to_be_bytes());
            context.update(part);
        }
        context.update(&(payload.len() as u64 + 1).to_be_bytes());
        context.update(&[tag]);
        context.update(payload);
        let mut iid = [0; 16];
        iid.copy_from_slice(&context.sign().as_ref()[..16]);
        Iid(iid)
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
            return Err(Anomaly::incorrect("xtdb/invalid-keyword", "Invalid keyword spelling"));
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
    pub fn as_value(&self) -> crate::Value {
        match self {
            Self::String(value) => crate::Value::Utf8(value.clone()),
            Self::Keyword(value) => crate::Value::Keyword(value.clone()),
            Self::Integer(value) => crate::Value::I64(*value),
            Self::Uuid(value) => crate::Value::Uuid(*value),
            Self::Binary(value) => crate::Value::Binary(value.clone()),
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
        let invalid = || Anomaly::incorrect("rtdb.owned/invalid-handle", "Invalid complete typed identity");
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
            return Err(Anomaly::incorrect(INVALID_TYPED_RANGE, "A typed range's end must lie above its start"));
        }
        Ok(Self { start, end })
    }

    /// `[start, end)` between two ids of one type; refuses [`INVALID_TYPED_RANGE`] for ids of two types, whose range
    /// would hold every id of each type between theirs. A range over every id of a type is [`Self::new`] over its tag.
    pub fn between(start: &EntityId, end: Option<&EntityId>) -> Result<Self> {
        if end.is_some_and(|end| std::mem::discriminant(start) != std::mem::discriminant(end)) {
            return Err(Anomaly::incorrect(INVALID_TYPED_RANGE, "A typed range's ends must be ids of one type"));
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

/// Homogeneous key order of a private identity page, including an empty first bound.
#[derive(Clone, Debug)]
pub enum OwnedIdentityScan<'a> {
    Text(Option<Cow<'a, str>>),
    Binary(Option<Cow<'a, [u8]>>),
    Unbounded,
}

impl<'a> OwnedIdentityScan<'a> {
    pub fn text(after: Option<&'a str>) -> Self { Self::Text(after.map(Cow::Borrowed)) }

    pub fn binary(after: Option<&'a [u8]>) -> Self { Self::Binary(after.map(Cow::Borrowed)) }

    #[cfg(feature = "arrow")]
    pub fn bound(&self) -> Option<crate::Value> {
        match self {
            Self::Text(after) => after.as_deref().map(|key| crate::Value::Utf8(key.to_owned())),
            Self::Binary(after) => after.as_deref().map(|key| crate::Value::Binary(key.to_vec())),
            Self::Unbounded => None,
        }
    }

    pub fn accepts(&self, ty: &crate::LogicalType) -> bool {
        use crate::{LogicalType, ScalarType};
        match ty {
            LogicalType::Null | LogicalType::Nothing => true,
            LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } => self.accepts(inner),
            LogicalType::Scalar(ScalarType::Utf8) => !matches!(self, Self::Binary(_)),
            LogicalType::Scalar(ScalarType::Binary) => !matches!(self, Self::Text(_)),
            _ => false,
        }
    }

    pub fn seek(id: &'a EntityId) -> Result<Self> {
        match id {
            EntityId::String(text) => Ok(Self::text(Some(text))),
            EntityId::Binary(bytes) => Ok(Self::binary(Some(bytes))),
            _ => Err(Anomaly::incorrect("rtdb.owned/identity-page", "An identity page requires Utf8 or Binary keys")),
        }
    }

    pub fn into_owned(self) -> OwnedIdentityScan<'static> {
        match self {
            Self::Text(after) => OwnedIdentityScan::Text(after.map(|key| Cow::Owned(key.into_owned()))),
            Self::Binary(after) => OwnedIdentityScan::Binary(after.map(|key| Cow::Owned(key.into_owned()))),
            Self::Unbounded => OwnedIdentityScan::Unbounded,
        }
    }
}

pub const SHARED_COLUMN_CARRIERS: &str = "fact_unit_shared_column_carriers";
pub const ROOT_ROW_CARRIERS: &str = "fact_protected_row_carriers";
pub const SEALED_SEARCH_UNIT_ROWS: &str = "fact_sealed_search_unit_rows_binary";

/// Decode an inventory key in the exact held unit's Binary prefix.
pub fn sealed_search_inventory_row<'a>(alias: &[u8; 32], key: &'a [u8]) -> Option<(&'a str, &'a [u8])> {
    let (&length, key) = key.strip_prefix(alias)?.split_first()?;
    let (relation, address) = key.split_at_checked(usize::from(length))?;
    let relation = std::str::from_utf8(relation).ok()?;
    if relation.len() > 96 || !relation.starts_with("fact_") || !relation.ends_with("_search")
        || !relation.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-'))
    {
        return None;
    }
    if !is_rank_row_address(address) { return None; }
    Some((relation, address))
}

/// A rank identity may refer to a clear row with a protected field.
pub fn is_rank_row_address(image: &[u8]) -> bool {
    let Some(mut payload) = image.get(17..).and_then(|payload| payload.strip_suffix(&[0, 1])) else { return false; };
    if image[0] != RootRowCarrier::REFERENCE || payload.is_empty() {
        return false;
    }
    if payload[0] == 0 { return RootRowCarrier::parse(image).is_some(); }
    while let Some((&byte, rest)) = payload.split_first() {
        if byte == 0 {
            let Some(escaped) = rest.strip_prefix(&[255]) else { return false; };
            payload = escaped;
        } else {
            payload = rest;
        }
    }
    true
}

#[cfg(test)]
#[test]
fn sealed_inventory_binds_alias_relation_and_raw_address() {
    let alias = [7; 32];
    let relation = b"fact_label_search";
    let raw_address = [&[11][..], &[8; 16], &[9, b'x', 0, 255, 0, 1]].concat();
    let key = [&alias[..], &[relation.len() as u8], relation, &raw_address].concat();
    assert_eq!(sealed_search_inventory_row(&alias, &key), Some(("fact_label_search", raw_address.as_slice())));
    assert!(sealed_search_inventory_row(&[8; 32], &key).is_none());
    assert!(sealed_search_inventory_row(&alias, &key[..key.len() - 1]).is_none());
    let mut malformed = key;
    malformed[32] += 1;
    assert!(sealed_search_inventory_row(&alias, &malformed).is_none());
}

/// The opaque ordered address used by the hosted protected Root row carrier.
#[derive(Clone, Copy)]
pub struct RootRowCarrier<'a>(&'a [u8]);

impl<'a> RootRowCarrier<'a> {
    const REFERENCE: u8 = 11;
    const MARKER: [u8; 2] = [0, 255];
    const END: [u8; 2] = [0, 1];
    const MAX_IMAGE: usize = 17 + 2 * (3 + 4096 + 32 + 4096) + 2;

    pub fn parse(image: &'a [u8]) -> Option<Self> {
        let mut payload = image.get(17..)?.strip_suffix(&Self::END)?.strip_prefix(&Self::MARKER)?;
        if image.len() > Self::MAX_IMAGE || image[0] != Self::REFERENCE { return None; }
        let mut at = 1;
        let mut partition = 0;
        let mut database_id = false;
        while let Some((&byte, rest)) = payload.split_first() {
            payload = if byte == 0 { rest.strip_prefix(&[255])? } else { rest };
            if at <= 2 { partition = partition * 256 + usize::from(byte); }
            else if (3 + partition..3 + partition + 32).contains(&at) { database_id |= byte != 0; }
            at += 1;
        }
        let width = at.checked_sub(3 + partition + 32)?;
        (partition <= 4096 && database_id && matches!(width, 32 | 64 | 128 | 256 | 512 | 1024 | 2048 | 4096))
            .then_some(Self(image))
    }

    pub fn table_prefix(table: &[u8; 16]) -> [u8; 19] {
        let mut prefix = [0; 19];
        prefix[0] = Self::REFERENCE;
        prefix[1..17].copy_from_slice(table);
        prefix[17..].copy_from_slice(&Self::MARKER);
        prefix
    }

    pub fn assertion_key(self) -> Vec<u8> { self.log_key(1) }
    pub fn retirement_key(self) -> Vec<u8> { self.log_key(0) }

    pub fn is_assertion_key(id: &'a [u8]) -> bool {
        id.strip_prefix(&[1]).and_then(Self::parse).is_some()
    }

    fn log_key(self, tag: u8) -> Vec<u8> {
        let mut id = Vec::with_capacity(1 + self.0.len());
        id.push(tag);
        id.extend_from_slice(self.0);
        id
    }

    /// The existing textual name of the durable custody control for this row.
    pub fn fence_name(self) -> String {
        use fmt::Write;
        let mut id = String::with_capacity(4 + 2 * self.0.len());
        id.push_str("row/");
        for byte in self.0 { write!(&mut id, "{byte:02x}").expect("writing to a string"); }
        id
    }

    /// Recover the ordered address bound by a named custody record.
    pub fn decode_named_address(text: &str) -> Option<Vec<u8>> {
        fn nibble(digit: u8) -> Option<u8> {
            match digit {
                b'0'..=b'9' => Some(digit - b'0'),
                b'a'..=b'f' => Some(digit - b'a' + 10),
                _ => None,
            }
        }
        if text.len() > 2 * Self::MAX_IMAGE || !text.len().is_multiple_of(2) { return None; }
        let address: Vec<_> = text.as_bytes().as_chunks::<2>().0.iter()
            .map(|[high, low]| Some(16 * nibble(*high)? + nibble(*low)?))
            .collect::<Option<_>>()?;
        RootRowCarrier::parse(&address)?;
        Some(address)
    }
}

const SHARED_COLUMN_CARRIER_PREFIX_WIDTH: usize = 5 + 16 + 32 + 16 + 1 + 16 + 16 + 4;

#[derive(Clone, Copy, Debug)]
pub struct SharedColumnCarrierPrefix<'a>(&'a [u8; SHARED_COLUMN_CARRIER_PREFIX_WIDTH]);

impl<'a> SharedColumnCarrierPrefix<'a> {
    pub const WIDTH: usize = SHARED_COLUMN_CARRIER_PREFIX_WIDTH;
    pub const ID_WIDTH: usize = Self::WIDTH + 4096;

    pub fn parse(bytes: &'a [u8]) -> Option<Self> {
        let bytes = <&[u8; SHARED_COLUMN_CARRIER_PREFIX_WIDTH]>::try_from(bytes).ok()?;
        bytes.starts_with(b"BFCP2").then_some(Self(bytes))
    }

    pub fn as_bytes(self) -> &'a [u8] { self.0 }

    pub fn contains(self, id: &[u8]) -> bool {
        id.len() == Self::ID_WIDTH && id.starts_with(self.0)
    }

    pub fn of_identity(id: &'a [u8]) -> Option<Self> {
        let (prefix, payload) = id.split_at_checked(Self::WIDTH)?;
        if payload.len() != Self::ID_WIDTH - Self::WIDTH { return None; }
        Self::parse(prefix)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TableRef {
    pub schema: String,
    pub table: String,
}

impl TableRef {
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
        Anomaly::incorrect("xtdb.table/invalid-table-ref", format!("Invalid table reference: '{value}'"))
            .with_context("table-ref", value.into())
    }

    pub fn stores_expiring_transaction_metadata(&self) -> bool {
        self.schema == "xt" && matches!(self.table.as_str(),
            "idempotency_receipts" | "bounded_retry_receipts" | "rtdb_replay_keys" | crate::PLACED_ATTEMPT_OUTCOME_TABLE)
    }

    pub fn schema_and_table(&self) -> String { format!("{}/{}", self.schema, self.table) }
}

const OWNED_SCHEMA_PREFIX: &str = "rtdb_owned_";
const OWNED_SCHEMA_V1: &str = "rtdb_owned_v1";
const OWNED_PATH_CATALOG: &str = ".ordered-paths";
const OWNED_SEARCH_CATALOG: &str = ".search-paths";
const OWNED_SPATIAL_CATALOG: &str = ".spatial-paths";
const OWNED_VECTOR_CATALOG: &str = ".vector-paths";
const OWNED_RELATION_CATALOG: &str = ".relation-schemas";
const OWNED_ADOPTED_CATALOG: &str = ".adopted-relations";
const OWNED_RETIRED_CATALOG: &str = ".retired-relations";
pub const OWNED_ATTEMPT_RELATION: &str = "fact_attempts";
pub const OWNED_ROOT_PUBLICATION_RELATION: &str = "fact_publications";
pub const OWNED_PUBLIC_ROOT_VERSIONS_RELATION: &str = "fact_public_root_versions";
pub const HOSTED_ROOT_RECEIPTS_TABLE: &str = "bj_fact_root_receipts";
pub const HOSTED_RECEIPT_TX_ID: &str = "_rtdb_receipt_tx_id";
const OWNED_WORLD_CLOCKS: &str = ".world-clocks";
const OWNED_WORLD_CATALOG: &str = ".worlds";
const OWNED_WORLD_PREFIX: &str = ".world-";
const OWNED_UNIQUE_PREFIX: &str = ".unique-";
const OWNED_CAPACITY_PREFIX: &str = ".capacity-";
const OWNED_FIXED_RANGE_PREFIX: &str = ".fixed-range-";
const OWNED_PURGE_PREFIX: &str = ".purges-";
const OWNED_LIFETIME_PREFIX: &str = ".lifetime-";
const OWNED_PURGE_FLOOR_PREFIX: &str = ".purge-floors-";
const OWNED_CHANGE_PREFIX: &str = ".changes-";

/// A native relation provisioned in the authenticated principal's namespace.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OwnedRelation(String);

impl OwnedRelation {
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        if !Self::valid_name(&name) {
            return Err(Anomaly::incorrect("rtdb.owned/invalid-relation", "Owned relation must be a nonempty lower-case name of at most 96 bytes"));
        }
        Ok(Self(name))
    }

    fn valid_name(name: &str) -> bool {
        !name.is_empty() && name.len() <= 96 && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
    }

    pub fn name(&self) -> &str { &self.0 }

    pub fn is_root_data(&self) -> bool {
        self.world().is_none() && !self.is_world_catalog()
            && !matches!(self.name(), OWNED_ATTEMPT_RELATION | OWNED_ROOT_PUBLICATION_RELATION | OWNED_PUBLIC_ROOT_VERSIONS_RELATION)
    }

    pub fn is_world_custody_control(&self) -> bool {
        let name = self.0.strip_prefix(OWNED_WORLD_PREFIX)
            .and_then(|scoped| scoped.split_once('.')).map_or(self.name(), |(_, relation)| relation);
        matches!(name,
            "fact_unit_fences" | "fact_unit_column_payloads" | "fact_row_probe_floors"
            | "fact_row_legal_holds" | "fact_row_publications" | "fact_sealed_search_erasures")
    }

    #[cfg(feature = "arrow")]
    pub fn admits_world_ciphertext_points(&self, schema: &crate::OwnedSchema) -> bool {
        match self.name() {
            "fact_unit_column_payloads" => schema.has_only_opaque_column("sealed_payload"),
            ROOT_ROW_CARRIERS => schema.is_opaque_root_carrier(),
            relation if relation.ends_with("_search") => schema.has_only_opaque_column("sealed_world_projection"),
            _ => false,
        }
    }

    pub fn table(&self, owner: &str) -> TableRef { self.table_of(&OwnerNamespace::of(owner)) }

    /// The data table under an owner namespace read back from a physical table name.
    pub fn table_of(&self, owner: &OwnerNamespace) -> TableRef { owner.table(&self.0) }

    /// Names the obsolete owner-wide marker only to reject pre-cutover history.
    pub fn obsolete_purge_table(owner: &str) -> TableRef { owned_table(owner, ".purges") }

    pub fn lifetime_table(&self, owner: &str) -> TableRef {
        owned_table(owner, &format!("{OWNED_LIFETIME_PREFIX}{}", self.0))
    }

    pub fn purge_table(&self, owner: &str) -> TableRef { owned_table(owner, &format!("{OWNED_PURGE_PREFIX}{}", self.0)) }

    pub fn purge_floor_table(&self, owner: &str) -> TableRef {
        owned_table(owner, &format!("{OWNED_PURGE_FLOOR_PREFIX}{}", self.0))
    }


    pub fn fixed_range_table(&self, owner: &str) -> TableRef { owned_table(owner, &format!("{OWNED_FIXED_RANGE_PREFIX}{}", self.0)) }

    pub fn capacity_table(&self, owner: &str) -> TableRef { owned_table(owner, &format!("{OWNED_CAPACITY_PREFIX}{}", self.0)) }

    pub fn unique_table(&self, owner: &str) -> TableRef { owned_table(owner, &format!("{OWNED_UNIQUE_PREFIX}{}", self.0)) }

    pub fn path_catalog(owner: &str) -> TableRef { owned_table(owner, OWNED_PATH_CATALOG) }

    pub fn search_catalog(owner: &str) -> TableRef { owned_table(owner, OWNED_SEARCH_CATALOG) }
    pub fn spatial_catalog(owner: &str) -> TableRef { owned_table(owner, OWNED_SPATIAL_CATALOG) }
    /// The principal's approximate vector paths (vector.allium: VectorIndexDefinition).
    pub fn vector_catalog(owner: &str) -> TableRef { owned_table(owner, OWNED_VECTOR_CATALOG) }

    pub fn relation_catalog(owner: &str) -> TableRef { owned_table(owner, OWNED_RELATION_CATALOG) }

    /// The principal's retired relations, each fenced against later writes and declarations.
    pub fn retired_catalog(owner: &str) -> TableRef { owned_table(owner, OWNED_RETIRED_CATALOG) }

    #[doc(hidden)]
    pub fn adopted_catalog(owner: &str) -> TableRef { owned_table(owner, OWNED_ADOPTED_CATALOG) }

    /// Every physical table this Root relation owns in the namespace of `namespace`, an owned table of the same principal.
    /// World overlays and their logs stay outside: a world's own retirement reclaims them.
    pub fn physical_tables(&self, namespace: &TableRef) -> Option<Vec<TableRef>> {
        if !self.is_root_data() || !namespace.supported_owned_name() { return None; }
        let (owner, _) = namespace.table.split_once('-')?;
        let name = self.name();
        Some([
            name.to_owned(),
            format!("{OWNED_CHANGE_PREFIX}{name}"),
            format!("{OWNED_UNIQUE_PREFIX}{name}"),
            format!("{OWNED_CAPACITY_PREFIX}{name}"),
            format!("{OWNED_FIXED_RANGE_PREFIX}{name}"),
            format!("{OWNED_PURGE_PREFIX}{name}"),
            format!("{OWNED_PURGE_FLOOR_PREFIX}{name}"),
            format!("{OWNED_LIFETIME_PREFIX}{name}"),
        ].into_iter().map(|table| TableRef::new(OWNED_SCHEMA_V1, format!("{owner}-{table}"))).collect())
    }

    pub fn world_clock_table(owner: &str) -> TableRef { owned_table(owner, OWNED_WORLD_CLOCKS) }

    pub fn world_catalog() -> Self { Self(OWNED_WORLD_CATALOG.into()) }

    /// Physical log table; the reserved name cannot become an owned relation request.
    #[cfg(feature = "arrow")]
    pub fn change_log(&self, owner: &str) -> Result<TableRef> {
        if self.is_world_catalog() { return Err(crate::OwnedWorld::unavailable()); }
        Self::from_source(self.name().to_owned())?;
        Ok(Self(format!("{OWNED_CHANGE_PREFIX}{}", self.name())).table(owner))
    }

    pub fn in_world(&self, world: Iid) -> Result<Self> {
        Self::new(self.name())?;
        Ok(Self(format!("{OWNED_WORLD_PREFIX}{world}.{}", self.name())))
    }

    pub fn is_world_catalog(&self) -> bool { self.0 == OWNED_WORLD_CATALOG }

    pub fn world(&self) -> Option<Iid> {
        let (world, _) = self.0.strip_prefix(OWNED_WORLD_PREFIX)?.split_once('.')?;
        world.parse().ok()
    }

    pub fn root_relation(&self) -> Option<Self> {
        let (_, relation) = self.0.strip_prefix(OWNED_WORLD_PREFIX)?.split_once('.')?;
        Self::new(relation).ok()
    }

    /// The ordered source log carries internal relation addresses.
    pub fn from_source(name: String) -> Result<Self> {
        if name == OWNED_WORLD_CATALOG { return Ok(Self(name)); }
        if let Some((world, relation)) = name.strip_prefix(OWNED_WORLD_PREFIX).and_then(|rest| rest.split_once('.')) {
            let id: Iid = world.parse()?;
            let scoped = Self::new(relation)?.in_world(id)?;
            if scoped.0 == name { return Ok(scoped); }
        }
        Self::new(name)
    }

}

fn owned_table(owner: &str, name: &str) -> TableRef { OwnerNamespace::of(owner).table(name) }

/// The digest of an owner name that prefixes each of its physical owned tables.
/// Distinct from the owner name, so a namespace read back from a table can't be hashed again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnerNamespace([u8; 32]);

impl OwnerNamespace {
    pub fn of(owner: &str) -> Self { Self(Sha256::digest(owner.as_bytes()).into()) }

    /// The namespace prefixing an owned physical table name, or `None` when the prefix is not 64 lowercase hex digits.
    pub fn of_table(table: &TableRef) -> Option<Self> {
        let (prefix, _) = table.table.split_once('-')?;
        if prefix.len() != 64 || !prefix.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')) { return None; }
        let mut digest = [0; 32];
        for (byte, digits) in digest.iter_mut().zip(prefix.as_bytes().as_chunks::<2>().0) {
            *byte = u8::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()?;
        }
        Some(Self(digest))
    }

    fn table(&self, name: &str) -> TableRef {
        let mut physical = String::with_capacity(65 + name.len());
        for byte in self.0 {
            use fmt::Write;
            write!(&mut physical, "{byte:02x}").expect("writing to a string cannot fail");
        }
        physical.push('-');
        physical.push_str(name);
        TableRef::new(OWNED_SCHEMA_V1, physical)
    }
}

impl TableRef {
    pub fn owned_schema(schema: &str) -> bool { schema.starts_with(OWNED_SCHEMA_PREFIX) }

    pub fn owned_world_scope(&self) -> (bool, Option<Iid>) {
        let Some((_, name)) = self.table.split_once('-') else { return (false, None); };
        if self.schema != OWNED_SCHEMA_V1 { return (false, None); }
        let addressed = name.strip_prefix(OWNED_CHANGE_PREFIX).unwrap_or(name);
        let world = addressed.strip_prefix(OWNED_WORLD_PREFIX)
            .and_then(|rest| rest.split_once('.')).and_then(|(world, _)| world.parse().ok());
        (name == OWNED_WORLD_CATALOG, world)
    }

    /// The protected storage name after its already validated owner namespace.
    pub fn owned_storage_name(&self) -> Option<&str> {
        self.supported_owned_name().then(|| self.table.split_once('-').map(|(_, name)| name)).flatten()
    }

    pub fn is_owned_lifetime_replica_table(name: &str) -> bool {
        name.split_once('/').is_some_and(|(schema, table)|
            Self::owned_schema(schema) && Self::new(schema, table).owned_lifetime_relation().is_some())
    }

    pub fn owned_lifetime_relation(&self) -> Option<&str> {
        self.owned_storage_name()?.strip_prefix(OWNED_LIFETIME_PREFIX)
    }

    pub fn owned_lifetime_schema_catalog(&self) -> Option<Self> {
        self.owned_lifetime_relation()?;
        let (namespace, _) = self.table.split_once('-')?;
        Some(Self::new(OWNED_SCHEMA_V1, format!("{namespace}-{OWNED_RELATION_CATALOG}")))
    }

    /// Maps logical data and its log to the exact original relation.
    pub fn owned_effect_relation_name(&self) -> Option<&str> {
        let name = self.owned_storage_name()?;
        let relation = name.strip_prefix(OWNED_CHANGE_PREFIX).unwrap_or(name);
        OwnedRelation::from_source(relation.to_owned()).ok()
            .filter(|relation| !relation.is_world_catalog()).map(|_| relation)
    }

    /// The Root relation in the same owner namespace as this actual world table.
    pub fn owned_world_root_table(&self) -> Option<Self> {
        let name = self.owned_storage_name()?;
        let relation = OwnedRelation::from_source(name.to_owned()).ok()?.root_relation()?;
        let (owner, _) = self.table.split_once('-')?;
        Some(Self::new(OWNED_SCHEMA_V1, format!("{owner}-{}", relation.name())))
    }

    /// Identifies purge metadata with the same owner and Root relation as the erased row.
    pub fn owned_purge_relation(&self) -> Option<(&str, bool)> {
        let name = self.owned_storage_name()?;
        name.strip_prefix(OWNED_PURGE_FLOOR_PREFIX).map(|relation| (relation, true))
            .or_else(|| name.strip_prefix(OWNED_PURGE_PREFIX).map(|relation| (relation, false)))
    }

    pub fn is_owned_change_log(&self) -> bool {
        self.owned_storage_name().is_some_and(|name| name.starts_with(OWNED_CHANGE_PREFIX))
    }

    pub fn is_owned_world_clock_table(&self) -> bool {
        self.owned_storage_name() == Some(OWNED_WORLD_CLOCKS)
    }

    pub fn is_owned_path_catalog(&self) -> bool {
        self.table.split_once('-').is_some_and(|(_, name)| name == OWNED_PATH_CATALOG)
            && self.supported_owned_name()
    }

    pub fn is_owned_search_catalog(&self) -> bool {
        self.table.split_once('-').is_some_and(|(_, name)| name == OWNED_SEARCH_CATALOG)
            && self.supported_owned_name()
    }

    pub fn is_owned_relation_catalog(&self) -> bool {
        self.owned_storage_name() == Some(OWNED_RELATION_CATALOG)
    }

    pub fn is_owned_retired_catalog(&self) -> bool {
        self.owned_storage_name() == Some(OWNED_RETIRED_CATALOG)
    }

    /// The approximate vector path catalog in the same owner namespace as this owned table.
    pub fn owned_vector_catalog(&self) -> Option<Self> {
        self.owned_storage_name()?;
        let (namespace, _) = self.table.split_once('-')?;
        Some(Self::new(OWNED_SCHEMA_V1, format!("{namespace}-{OWNED_VECTOR_CATALOG}")))
    }

    /// The world catalog in the same owner namespace as this owned table.
    pub fn owned_world_catalog(&self) -> Option<Self> {
        self.owned_storage_name()?;
        let (namespace, _) = self.table.split_once('-')?;
        Some(Self::new(OWNED_SCHEMA_V1, format!("{namespace}-{OWNED_WORLD_CATALOG}")))
    }

    /// Identifies derived Root writes with the same owner and source relation.
    pub fn owned_root_constraint_relation(&self) -> Option<&str> {
        let name = self.owned_storage_name()?;
        name.strip_prefix(OWNED_UNIQUE_PREFIX).or_else(|| name.strip_prefix(OWNED_CAPACITY_PREFIX))
    }

    pub fn is_owned_spatial_catalog(&self) -> bool {
        self.table.split_once('-').is_some_and(|(_, name)| name == OWNED_SPATIAL_CATALOG)
            && self.supported_owned_name()
    }

    pub fn is_owned_vector_catalog(&self) -> bool {
        self.table.split_once('-').is_some_and(|(_, name)| name == OWNED_VECTOR_CATALOG)
            && self.supported_owned_name()
    }

    pub fn is_owned_unique_table(&self) -> bool {
        self.table.split_once('-').is_some_and(|(_, name)| name.starts_with(OWNED_UNIQUE_PREFIX)) && self.supported_owned_name()
    }

    /// True only for ordinary owned relations within this protected catalog's namespace.
    pub fn owns_path_target(&self, target: &Self) -> bool {
        self.owns_path_target_parts(&target.schema, &target.table)
    }

    pub fn owns_path_target_parts(&self, schema: &str, table: &str) -> bool {
        (self.is_owned_path_catalog() || self.is_owned_search_catalog() || self.is_owned_spatial_catalog() || self.is_owned_vector_catalog())
            && schema == OWNED_SCHEMA_V1
            && table.split_once('-').is_some_and(|(owner, logical)| owner == &self.table[..64] && OwnedRelation::valid_name(logical))
    }

    /// A principal's logical data relation or its world overlay. Protected
    /// metadata tables use ordinary IID events and are outside this lane.
    pub fn is_owned_event_data(&self) -> bool {
        self.schema == OWNED_SCHEMA_V1
            && self.table.split_once('-').is_some_and(|(owner, name)| {
                owner.len() == 64 && owner.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    && OwnedRelation::from_source(name.to_owned()).is_ok_and(|relation| !relation.is_world_catalog())
            })
    }

    pub fn is_owned_world_topology(&self) -> bool {
        self.supported_owned_name() && self.table.split_once('-').is_some_and(|(_, name)|
            matches!(name, OWNED_WORLD_CATALOG | OWNED_WORLD_CLOCKS))
    }

    pub fn supported_owned_name(&self) -> bool {
        self.schema == OWNED_SCHEMA_V1
            && self.table.split_once('-').is_some_and(|(owner, name)| {
                owner.len() == 64 && owner.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    && (matches!(name, OWNED_PATH_CATALOG | OWNED_SEARCH_CATALOG | OWNED_SPATIAL_CATALOG | OWNED_VECTOR_CATALOG | OWNED_RELATION_CATALOG | OWNED_RETIRED_CATALOG | OWNED_ADOPTED_CATALOG | OWNED_WORLD_CLOCKS)
                        || name.strip_prefix(OWNED_LIFETIME_PREFIX).is_some_and(|relation| OwnedRelation::new(relation).is_ok())
                        || name.strip_prefix(OWNED_PURGE_FLOOR_PREFIX).is_some_and(|relation| OwnedRelation::new(relation).is_ok())
                        || name.strip_prefix(OWNED_PURGE_PREFIX).is_some_and(|relation| OwnedRelation::new(relation).is_ok())
                        || name.strip_prefix(OWNED_UNIQUE_PREFIX).is_some_and(|relation| OwnedRelation::new(relation).is_ok())
                        || name.strip_prefix(OWNED_CAPACITY_PREFIX).is_some_and(|logical| OwnedRelation::new(logical).is_ok())
                        || name.strip_prefix(OWNED_FIXED_RANGE_PREFIX).is_some_and(|logical| OwnedRelation::new(logical).is_ok())
                        || name.strip_prefix(OWNED_CHANGE_PREFIX).is_some_and(|logical|
                            OwnedRelation::from_source(logical.into()).is_ok_and(|relation| !relation.is_world_catalog()))
                        || OwnedRelation::from_source(name.into()).is_ok())
            })
    }
}

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}.{}", self.schema, self.table) }
}

#[cfg(test)]
mod iid_tests {
    use super::*;

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    #[test]
    fn a_namespace_read_back_from_a_purge_floor_table_names_the_owners_data_table() {
        let relation = OwnedRelation::new("fact_docs_search").unwrap();
        let namespace = OwnerNamespace::of_table(&relation.purge_floor_table("owner")).unwrap();
        assert_eq!(namespace, OwnerNamespace::of("owner"));
        assert_eq!(relation.table_of(&namespace), relation.table("owner"));
        assert_eq!(OwnerNamespace::of_table(&TableRef::new(OWNED_SCHEMA_V1, "owner-fact_docs_search")), None);
    }

    #[test]
    fn the_same_id_in_two_tables_has_two_iids() {
        let key = LineageKeys::for_tests();
        let id = EntityId::String("foo".into());
        assert_ne!(key.table(&docs()).of(&id), key.table(&TableRef::new("public", "orders")).of(&id));
    }

    #[test]
    fn the_schema_and_table_boundary_is_part_of_the_name() {
        let key = LineageKeys::for_tests();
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
        assert_ne!(ObjectNameKey::for_tests().0.bytes, LineageKeys::for_tests().0.iid.bytes, "each label derives its own key");
        assert_eq!(LineageKeys::for_tests().object_names(), &ObjectNameKey::for_tests(), "a lineage's keys come from one secret");
    }

    #[test]
    fn two_lineage_secrets_give_two_stats_seeds() {
        let one = StatsSeed::derive(&[1; 32]).unwrap();
        assert_ne!(one, StatsSeed::derive(&[2; 32]).unwrap());
        assert_eq!(one, LineageKeys::derive(&[1; 32]).unwrap().stats_seed());
        assert_ne!(one.bloom.0, one.bloom.1, "the two bloom hashes are seeded apart");
    }

    #[test]
    fn an_hll_hash_is_keyed_by_the_whole_128_bit_key() {
        let one = StatsSeed::derive(&[1; 32]).unwrap();
        let hashes = |seed: &StatsSeed| (0..64).map(|canonical| seed.hll_hash(canonical)).collect::<Vec<_>>();
        assert_ne!(hashes(&one), hashes(&StatsSeed::derive(&[2; 32]).unwrap()));
        assert_ne!(hashes(&one), hashes(&StatsSeed { hll: (one.hll.0, one.hll.1 ^ 1), ..one }), "the key's second half keys it");
        assert_ne!(hashes(&one), hashes(&StatsSeed { hll: (one.hll.0 ^ 1, one.hll.1), ..one }), "and so does its first");
        assert_eq!(hashes(&one), hashes(&StatsSeed::derive(&[1; 32]).unwrap()));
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
        assert_eq!(derived, LineageKeys::for_tests());
        for (id, expected) in [
            (EntityId::String("foo".into()), "4555b782ce52fd5fa99e9871671f6b21"),
            (EntityId::Integer(5), "56af769f2a7a673d56dc735e05741d24"),
        ] {
            assert_eq!(derived.table(&docs()).of(&id).to_string(), expected, "{id:?}");
            assert_eq!(LineageKeys::for_tests().table(&docs()).of(&id), derived.table(&docs()).of(&id));
        }
    }

    #[test]
    fn id_types_with_the_same_payload_have_distinct_iids() {
        let table = LineageKeys::for_tests().table(&docs());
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
        assert_eq!(format!("{:?}", LineageKeys::for_tests()), "LineageKeys(..)");
    }

    #[test]
    fn a_counted_group_is_named_by_the_lineage_key_alone() {
        let table = TableRef::new("public", "seats");
        let keys = LineageKeys::for_tests();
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
        assert_eq!(refused.code, INVALID_TYPED_RANGE);
        assert!(TypedRange::between(&EntityId::Integer(1), Some(&EntityId::Integer(2))).is_ok());
        assert!(TypedRange::between(&EntityId::Integer(1), None).is_ok(), "an open range holds every id above its start");
    }

    #[test]
    fn a_typed_range_whose_end_is_not_above_its_start_is_refused() {
        for (start, end) in [(vec![2], vec![2]), (vec![3], vec![2]), (vec![2, 0], vec![2])] {
            assert_eq!(TypedRange::new(start, Some(end)).unwrap_err().code, INVALID_TYPED_RANGE);
        }
    }
}
