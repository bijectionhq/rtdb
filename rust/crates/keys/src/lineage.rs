use rtdb_crypto::symmetric::{HmacSha256, hkdf_sha256};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Iid, Place, PlacementClass, StatsSeed, TableRef}};
use std::fmt;

/// The keys of one lineage, derived once from the lineage secret that every database of the fork family shares: the
/// key behind its iids, the key behind its places, the seeds of its value statistics, the key behind its object names
/// and the key behind the names of its counted groups.
#[derive(Clone)]
pub struct LineageKeys(std::sync::Arc<DerivedKeys>);

struct DerivedKeys {
    iid: LineageKeyMaterial,
    /// `K_place` (SHARD-v1 §7).
    place: LineageKeyMaterial,
    stats: StatsSeed,
    text_statistics: LineageKeyMaterial,
    object_names: ObjectNameKey,
    counted_groups: LineageKeyMaterial,
}

struct LineageKeyMaterial {
    bytes: [u8; 32],
    hmac: HmacSha256,
}

impl LineageKeyMaterial {
    fn derive(lineage_secret: &[u8; 32], info: &'static [u8]) -> Result<Self> {
        let bytes = lineage_subkey(lineage_secret, info)?;
        Ok(Self { bytes, hmac: HmacSha256::new(&bytes) })
    }
}

impl LineageKeys {
    const INFO: &'static [u8] = b"rtdb/iid/v1";
    const COUNTED_GROUP_INFO: &'static [u8] = b"rtdb/counted-group/v1";
    const PLACE_INFO: &'static [u8] = b"rtdb/place/v1";
    const PLACE_DOMAIN: &'static [u8; 14] = b"rtdb/place/v1\0";

    pub fn derive(lineage_secret: &[u8; 32]) -> Result<Self> {
        Ok(Self(std::sync::Arc::new(DerivedKeys {
            iid: LineageKeyMaterial::derive(lineage_secret, Self::INFO)?,
            place: LineageKeyMaterial::derive(lineage_secret, Self::PLACE_INFO)?,
            stats: derive_stats_seed(lineage_secret)?,
            text_statistics: LineageKeyMaterial::derive(lineage_secret, b"rtdb/text-statistics/v1")?,
            object_names: ObjectNameKey::derive(lineage_secret)?,
            counted_groups: LineageKeyMaterial::derive(lineage_secret, Self::COUNTED_GROUP_INFO)?,
        })))
    }

    /// The key of the lineage `secret` reads, derived once when a database opens.
    pub async fn of(secret: &dyn LineageSecret) -> Result<Self> { Self::derive(&secret.lineage_secret().await?) }

    pub fn table(&self, table: &TableRef) -> TableIids { TableIids { key: self.clone(), table: table.clone() } }

    /// The place of a locality value in a group (SHARD-v1 §7):
    /// `HMAC-SHA256(K_place, domain ‖ len(group) ‖ group ‖ len(handle) ‖ typed handle)[..4]`, every length a big-endian
    /// `u64`, with `K_place = HKDF(lineage secret, "rtdb/place/v1")` and the empty group for an ungrouped `PLACE BY`.
    /// No table enters it, so the rows of every table placed under one group with one locality value share a place.
    pub fn place(&self, group: &str, locality: &EntityId) -> [u8; 4] {
        let mut integer = [0; 8];
        let (tag, payload) = locality.handle_parts(&mut integer);
        let mut context = self.0.place.hmac.context();
        context.update(Self::PLACE_DOMAIN);
        context.update(&(group.len() as u64).to_be_bytes());
        context.update(group.as_bytes());
        context.update(&(payload.len() as u64 + 1).to_be_bytes());
        context.update(&[tag]);
        context.update(payload);
        let mut place = [0; 4];
        place.copy_from_slice(&context.sign()[..4]);
        place
    }

    /// Where `class` puts a row whose locality value is `locality`: `Home` for the `Home` class.
    pub fn place_of(&self, class: &PlacementClass, locality: &EntityId) -> Place {
        match class {
            PlacementClass::Home => Place::Home,
            PlacementClass::PlaceBy { .. } | PlacementClass::Group { .. } => Place::At(self.place(class.group(), locality)),
        }
    }

    /// The seeds this lineage's value statistics are hashed under.
    pub fn stats_seed(&self) -> StatsSeed { self.0.stats }

    /// The private statistics axis of a text term, under its projection and place.
    pub fn text_statistics_term(&self, projection: &[u8; 32], place: &[u8], term: &[u8]) -> [u8; 32] {
        let mut context = self.0.text_statistics.hmac.context();
        context.update(projection);
        context.update(&(place.len() as u64).to_be_bytes());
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

    /// The key this lineage's content-addressed objects are named under.
    pub fn object_names(&self) -> &ObjectNameKey { &self.0.object_names }

    /// The name a grouped count constraint's group is counted under: `HMAC-SHA256` of the table, constraint and group
    /// key, each length-prefixed, so that a count row names its group without holding or confirming the key.
    pub fn counted_group(&self, table: &TableRef, constraint: &str, group: &[u8]) -> [u8; 32] {
        let mut context = self.0.counted_groups.hmac.context();
        for part in [table.schema.as_bytes(), table.table.as_bytes(), constraint.as_bytes(), group] {
            context.update(&(part.len() as u64).to_be_bytes());
            context.update(part);
        }
        context.sign()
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
    hkdf_sha256(&[], lineage_secret, &[info]).map(|bytes| *bytes)
        .map_err(|_| Anomaly::from_code(crate::errors::KEY_DERIVATION, "Could not derive a key from the lineage secret"))
}

pub fn derive_stats_seed(lineage_secret: &[u8; 32]) -> Result<StatsSeed> {
    lineage_subkey(lineage_secret, b"rtdb/stats/v2").map(StatsSeed::from_subkey)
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
        let mut iid = [0; 16];
        iid.copy_from_slice(&self.digest(tag, payload)[..16]);
        Iid(iid)
    }

    /// The iid of `id` at `place`: [`Self::of`] at `Home`, [`Self::placed`] elsewhere.
    pub fn at(&self, place: Place, id: &EntityId) -> Iid {
        match place {
            Place::Home => self.of(id),
            Place::At(place) => self.placed(place, id),
        }
    }

    /// The iid of `id` in a placed table (SHARD-v1 §7): `place ‖ HMAC-SHA256(iid key, …)[..12]`, the digest
    /// [`Self::of`] takes, so a placed iid's last twelve bytes are the first twelve of the row's iid at `Home`.
    pub fn placed(&self, place: [u8; 4], id: &EntityId) -> Iid {
        let mut integer = [0; 8];
        let (tag, payload) = id.handle_parts(&mut integer);
        Iid::placed(place, &self.digest(tag, payload))
    }

    fn digest(&self, tag: u8, payload: &[u8]) -> [u8; 32] {
        let mut context = self.key.0.iid.hmac.context();
        context.update(Self::DOMAIN);
        for part in [self.table.schema.as_bytes(), self.table.table.as_bytes()] {
            context.update(&(part.len() as u64).to_be_bytes());
            context.update(part);
        }
        context.update(&(payload.len() as u64 + 1).to_be_bytes());
        context.update(&[tag]);
        context.update(payload);
        context.sign()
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
    pub fn place(&self, locality: &EntityId) -> Place { self.iids.key.place_of(&self.class, locality) }

    /// The iid of the row `id` whose locality value is `locality`. `None` only where the table is placed by another
    /// column and `locality` is `None`; a home table and a table placed by id ignore `locality`.
    pub fn of(&self, id: &EntityId, locality: Option<&EntityId>) -> Option<Iid> {
        match self.class.column() {
            None => Some(self.iids.of(id)),
            Some("_id") => Some(self.iids.at(self.iids.key.place_of(&self.class, id), id)),
            Some(_) => locality.map(|locality| self.iids.at(self.iids.key.place_of(&self.class, locality), id)),
        }
    }
}

impl rtdb_value::id::RowKeying for RowIids {
    fn class(&self) -> &PlacementClass { self.class() }

    fn place(&self, locality: &EntityId) -> Place { self.place(locality) }

    fn iid_at(&self, place: Place, id: &EntityId) -> Iid { self.iids.at(place, id) }
}

#[cfg(test)]
mod iid_tests {
    use super::*;
    use rtdb_value::id::Keyword;
    use sha2::{Digest, Sha256};

    const TEST_SECRET: [u8; 32] = [0x5a; 32];

    fn docs() -> TableRef { TableRef::new("public", "docs") }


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
        assert_ne!(ObjectNameKey::derive(&TEST_SECRET).unwrap().0.bytes, LineageKeys::derive(&TEST_SECRET).unwrap().0.iid.bytes, "each label derives its own key");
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
        let mut first_half = original;
        let mut second_half = original;
        first_half[7] ^= 1;
        second_half[15] ^= 1;
        let hashes = |seed: &StatsSeed| (0..64).map(|canonical| seed.hll_hash(canonical)).collect::<Vec<_>>();
        assert_ne!(hashes(&one), hashes(&derive_stats_seed(&[2; 32]).unwrap()));
        assert_ne!(hashes(&one), hashes(&StatsSeed::from_subkey(second_half)), "the key's second half keys it");
        assert_ne!(hashes(&one), hashes(&StatsSeed::from_subkey(first_half)), "and so does its first");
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
        let class = PlacementClass::PlaceBy { column: "customer".into() };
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
        assert_ne!(keys.place_of(&orders, &customer), keys.place_of(&PlacementClass::PlaceBy { column: "customer".into() }, &customer),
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

        let by_id = PlacementClass::PlaceBy { column: "_id".into() };
        let placed_by_id = RowIids::new(orders.clone(), by_id.clone());
        assert_eq!(placed_by_id.locality_column(), None, "a table placed by id is keyed by _id alone");
        assert_eq!(placed_by_id.of(&id, None), Some(orders.at(keys.place_of(&by_id, &id), &id)));

        let by_customer = PlacementClass::PlaceBy { column: "customer".into() };
        let placed = RowIids::new(orders.clone(), by_customer.clone());
        assert_eq!(placed.locality_column(), Some("customer"));
        assert_eq!(placed.of(&id, None), None, "a row placed by another column needs its locality value");
        assert_eq!(placed.of(&id, Some(&acme)).unwrap().to_string(), "15b7459a606b835a4b2f1f70871ce2b3");
    }

    #[test]
    fn row_keying_port_preserves_home_and_placed_iid_bytes() {
        use rtdb_value::id::RowKeying;

        let keys = LineageKeys::derive(&TEST_SECRET).unwrap();
        let table = keys.table(&TableRef::new("public", "orders"));
        let id = EntityId::String("o-1".into());
        let customer = EntityId::String("acme".into());
        let cases = [
            (PlacementClass::Home, &id, "606b835a4b2f1f70871ce2b3ee688910"),
            (PlacementClass::PlaceBy { column: "_id".into() }, &id, "73d0fe0d606b835a4b2f1f70871ce2b3"),
            (PlacementClass::PlaceBy { column: "customer".into() }, &customer, "15b7459a606b835a4b2f1f70871ce2b3"),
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

impl rtdb_value::id::HandleIids for TableIids {
    fn iid_for_handle(&self, tag: u8, payload: &[u8]) -> Iid { self.of_handle(tag, payload) }
}
