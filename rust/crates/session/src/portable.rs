//! Session-owned portable state (`ReadFloor`, `ReadPoint`, `SessionImage`, `TicketBody`)
//! sealed under a pool-scoped [`SessionStateKey`] with key-id rotation (`rtdb-seal::Record`).
//!
//! Portable records key databases by their 16-byte `DatabaseId`, never by mutable name.
//! `SessionImage` holds only idle session state — never an open transaction, permit, or retry key.

use std::collections::BTreeMap;
use std::marker::PhantomData;

use bijection_effects::Entropy;
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record, Sealed as SealedBytes};
use rtdb_storage_encoding::{algebra::join::raised, coord::{Cut as Basis, Version}};
use {rtdb_value::{
    codec::{image, read_image},
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    timestamp::Timestamp,
}, rtdb_storage_encoding::instant_text::Instant};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::settings::SessionSettings;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod floor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod portable_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
use stored::SealedHeader;

/// The bytes of a [`SealedHeader`]: its tag and the key id.
const HEADER_BYTES: usize = 1 + 4;

const INVALID_PORTABLE_STATE: Code = Code::new(
    "rtdb.session/invalid-portable-state",
    Kind::Incorrect(IncorrectKind::Invalid),
);

/// Domain key source for pool-scoped session state sealing (`rtdb-seal::Record`).
#[derive(Clone, Copy)]
pub struct SessionStateKeySource;

impl KeySource for SessionStateKeySource {
    const DOMAIN: &'static str = "rtdb/session/portable-state/v1";
}

/// One pool-scoped sealing key identified by its rotation `id`.
#[derive(Clone)]
pub struct SessionStateKey {
    pub id: u32,
    pub material: KeyMaterial<SessionStateKeySource>,
}

impl SessionStateKey {
    pub fn new(id: u32, bytes: [u8; 32]) -> Self {
        Self {
            id,
            material: KeyMaterial::new(bytes),
        }
    }
}

/// Pool-scoped keyring supporting active-key sealing and rotation across previous key ids.
#[derive(Clone)]
pub struct SessionStateKeyring {
    active: SessionStateKey,
    previous: BTreeMap<u32, KeyMaterial<SessionStateKeySource>>,
}

impl SessionStateKeyring {
    pub fn new(active: SessionStateKey) -> Self {
        Self {
            active,
            previous: BTreeMap::new(),
        }
    }

    pub fn with_previous(mut self, key: SessionStateKey) -> Self {
        self.previous.insert(key.id, key.material);
        self
    }

    pub fn active_id(&self) -> u32 {
        self.active.id
    }

    fn key_for(&self, id: u32) -> Option<&KeyMaterial<SessionStateKeySource>> {
        if portable_w31_step::is_active(id, self.active.id) {
            Some(&self.active.material)
        } else {
            self.previous.get(&id)
        }
    }
}

/// AAD binding that scopes every sealed portable record to its record kind and optional context.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortableBinding {
    pub record_tag: &'static str,
    pub database_id: Option<[u8; 16]>,
    pub principal: Option<String>,
}

impl PortableBinding {
    pub fn new(record_tag: &'static str) -> Self {
        Self {
            record_tag,
            database_id: None,
            principal: None,
        }
    }

    pub fn for_database(mut self, database_id: [u8; 16]) -> Self {
        self.database_id = Some(database_id);
        self
    }

    pub fn for_principal(mut self, principal: impl rtdb_value::error::Wording) -> Self {
        self.principal = Some(principal.worded());
        self
    }

    fn to_seal_binding(&self, key_id: u32) -> Binding {
        let mut binding = Binding::new("rtdb/session/portable/v1")
            .with_str(self.record_tag)
            .with_u64(u64::from(key_id));
        // Each context is preceded by whether it is present, so a principal of 16 bytes is never read as a database.
        for context in [self.database_id.as_ref().map(<[u8; 16]>::as_slice), self.principal.as_deref().map(str::as_bytes)] {
            binding = binding.with_part(&[u8::from(context.is_some())]);
            if let Some(context) = context {
                binding = binding.with_part(context);
            }
        }
        binding
    }
}

/// Per-database await floor keyed by `DatabaseId`, with monotonic per-database max merge.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadFloor {
    versions: BTreeMap<[u8; 16], Version>,
}

impl ReadFloor {
    pub fn is_empty(&self) -> bool {
        self.versions.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.versions.len()
    }

    pub fn basis_for(&self, database_id: &[u8; 16]) -> Option<Basis> {
        self.versions.get(database_id).map(|version| Basis::new(*database_id, version.0))
    }

    /// Drops the floor of `database_id`.
    pub(crate) fn forget(&mut self, database_id: &[u8; 16]) { self.versions.remove(database_id); }

    pub fn advance(&mut self, basis: Basis) {
        let held = self.versions.get(&basis.database_id()).map(|version| version.0);
        if let Some(version) = raised(held, Some(basis.version().0)) {
            self.versions.insert(basis.database_id(), Version(version));
        }
    }

    /// The map key is the only database identity, including in sealed images.
    pub fn merge(&mut self, other: &Self) {
        for (&database, &version) in &other.versions {
            self.advance(Basis::new(database, version.0));
        }
    }
}

/// A portable multi-database read point captured at a single snapshot/clock instant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadPoint {
    pub at: BTreeMap<[u8; 16], Basis>,
    pub snapshot_time: Option<Timestamp>,
    pub current_time: Instant,
    pub timezone: String,
}

/// Portable idle session settings, read floor and SQL-level preparations (Pass N §3.4).
/// By construction it holds no open transaction, permit, retry key or protocol registration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionImage {
    pub settings: SessionSettings,
    pub read_floor: ReadFloor,
    pub prepared: BTreeMap<String, crate::sql_preparation::SqlPreparationImage>,
}

impl SessionImage {
    /// A digest of the image's canonical encoding: two images with the same digest carry the same state, so a frontend
    /// reports its image again only when this changes.
    pub fn digest(&self) -> Result<[u8; 32]> {
        let mut encoded = Vec::new();
        ciborium::into_writer(self, &mut encoded)
            .map_err(|err| Anomaly::from_code(INVALID_PORTABLE_STATE, err.to_string()))?;
        Ok(Sha256::digest(&encoded).into())
    }
}

/// Unbound query run parameters carried inside [`TicketBody::Run`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryRun {
    pub database_id: [u8; 16],
    pub sql: String,
    pub read_point: Option<ReadPoint>,
}

/// Session-bound inspection ticket payload carried inside [`TicketBody::Inspect`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectTicket {
    pub session_id: [u8; 16],
    pub database_id: [u8; 16],
    pub statement_name: String,
}

/// Typed Flight SQL ticket body: run tickets are unbound and redeemed under the redeemer's
/// principal; inspection tickets are session-bound. Binding is the variant, never an `Option`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TicketBody {
    Run(QueryRun),
    Inspect(InspectTicket),
}

/// Versioned, key-id-tagged sealed portable record over `rtdb-seal::Record`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sealed<T> {
    bytes: Vec<u8>,
    _marker: PhantomData<fn() -> T>,
}

impl<T> Sealed<T> {
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            _marker: PhantomData,
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl<T: Serialize + DeserializeOwned> Sealed<T> {
    /// Seals `value` under the keyring's active key id with `binding` bound into AAD.
    pub fn seal(
        value: &T,
        keyring: &SessionStateKeyring,
        binding: &PortableBinding,
        entropy: Option<&dyn Entropy>,
    ) -> Result<Self> {
        let mut plaintext = Vec::new();
        ciborium::into_writer(value, &mut plaintext)
            .map_err(|err| Anomaly::from_code(INVALID_PORTABLE_STATE, err.to_string()))?;
        let key_id = keyring.active_id();
        let seal_binding = binding.to_seal_binding(key_id);
        let mode = match entropy {
            Some(rng) => NonceMode::Random(rng),
            None => NonceMode::Derived,
        };
        let sealed = Record::seal(&keyring.active.material, &seal_binding, mode, &plaintext)?;
        let mut out = Vec::with_capacity(HEADER_BYTES + sealed.len());
        out.extend(image(&SealedHeader { key_id }));
        out.extend_from_slice(sealed.as_bytes());
        Ok(Self::from_bytes(out))
    }

    /// Opens a sealed record, selecting the key by its embedded key id and checking `binding`.
    pub fn open(
        &self,
        keyring: &SessionStateKeyring,
        binding: &PortableBinding,
    ) -> Result<T> {
        let body_start = portable_w31_step::body_start(self.bytes.len(), HEADER_BYTES)
            .ok_or_else(|| invalid_state("Truncated sealed portable record"))?;
        let (header, body) = self.bytes.split_at(body_start);
        let SealedHeader { key_id } = read_image(header)
            .map_err(|_| invalid_state("Unsupported sealed portable record version"))?;
        let key = keyring
            .key_for(key_id)
            .ok_or_else(|| invalid_state("Unknown session state key id"))?;
        let seal_binding = binding.to_seal_binding(key_id);
        let sealed = SealedBytes::<SessionStateKeySource>::from_bytes(body.to_vec());
        let plaintext = Record::open(key, &seal_binding, &sealed)?;
        rtdb_storage_encoding::cbor_record::decode(plaintext.as_slice())
            .map_err(|err| Anomaly::from_code(INVALID_PORTABLE_STATE, err))
    }
}

fn invalid_state(message: &str) -> Anomaly {
    Anomaly::from_code(INVALID_PORTABLE_STATE, message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn the_head_of_a_sealed_record_is_its_version_and_the_key_id() {
        assert_eq!(image(&SealedHeader { key_id: 0x0102_0304 }), [1, 1, 2, 3, 4]);
        assert_eq!(image(&SealedHeader { key_id: 7 }).len(), HEADER_BYTES);
        assert!(read_image::<SealedHeader>(&[2, 1, 2, 3, 4]).is_err(), "a later version is refused");
    }

    #[test]
    fn read_floor_merges_per_database_taking_max_position() {
        let db1 = [1u8; 16];
        let db2 = [2u8; 16];
        let mut left = ReadFloor::default();
        left.advance(Basis::new(db1, 10));
        left.advance(Basis::new(db2, 5));

        let mut right = ReadFloor::default();
        right.advance(Basis::new(db1, 4));
        right.advance(Basis::new(db2, 9));

        left.merge(&right);
        assert_eq!(left.basis_for(&db1).unwrap().position(), 10);
        assert_eq!(left.basis_for(&db2).unwrap().position(), 9);
    }

    #[test]
    fn sealed_portable_state_supports_key_rotation_and_enforces_database_and_principal_binding() {
        let db1 = [1u8; 16];
        let db2 = [2u8; 16];
        let key1 = SessionStateKey::new(1, [0x11; 32]);
        let key2 = SessionStateKey::new(2, [0x22; 32]);
        let old_ring = SessionStateKeyring::new(key1.clone());
        let rotated_ring = SessionStateKeyring::new(key2).with_previous(key1);

        let mut read_floor = ReadFloor::default();
        read_floor.advance(Basis::new(db1, 12));
        read_floor.advance(Basis::new(db2, 12));
        let image = SessionImage {
            settings: SessionSettings::new("app", "UTC", Some(Duration::from_secs(5))).unwrap()
                .with_application_name(Some("client".into())),
            read_floor,
            prepared: BTreeMap::new(),
        };

        let binding = PortableBinding::new("session-image")
            .for_database(db1)
            .for_principal("alice");
        let sealed = Sealed::seal(&image, &old_ring, &binding, None).unwrap();

        // Opens across key rotation with matching database & principal binding.
        let restored = sealed.open(&rotated_ring, &binding).unwrap();
        assert_eq!(restored, image);
        let mut merged = restored.read_floor.clone();
        merged.advance(Basis::new(db2, 35));
        assert_eq!(merged.basis_for(&db1), Some(Basis::new(db1, 12)));
        assert_eq!(merged.basis_for(&db2), Some(Basis::new(db2, 35)));

        // Refused when replayed against another database or another principal.
        let wrong_db = PortableBinding::new("session-image")
            .for_database(db2)
            .for_principal("alice");
        assert!(sealed.open(&rotated_ring, &wrong_db).is_err());

        let wrong_principal = PortableBinding::new("session-image")
            .for_database(db1)
            .for_principal("bob");
        assert!(sealed.open(&rotated_ring, &wrong_principal).is_err());

        // A database and a principal of the same bytes are different contexts.
        let database = PortableBinding::new("session-image").for_database(*b"sixteen-byte-abc");
        let principal = PortableBinding::new("session-image").for_principal("sixteen-byte-abc");
        let sealed = Sealed::seal(&image, &rotated_ring, &database, None).unwrap();
        assert!(sealed.open(&rotated_ring, &principal).is_err());
    }

    #[test]
    fn ticket_body_distinguishes_unbound_run_from_session_bound_inspect() {
        let ring = SessionStateKeyring::new(SessionStateKey::new(7, [0x77; 32]));
        let binding = PortableBinding::new("flight-ticket");
        let run = TicketBody::Run(QueryRun {
            database_id: [3u8; 16],
            sql: "SELECT 1".into(),
            read_point: None,
        });
        let inspect = TicketBody::Inspect(InspectTicket {
            session_id: [9u8; 16],
            database_id: [3u8; 16],
            statement_name: "p1".into(),
        });
        let sealed_run = Sealed::seal(&run, &ring, &binding, None).unwrap();
        let sealed_inspect = Sealed::seal(&inspect, &ring, &binding, None).unwrap();
        assert_eq!(sealed_run.open(&ring, &binding).unwrap(), run);
        assert_eq!(sealed_inspect.open(&ring, &binding).unwrap(), inspect);
    }

    #[test]
    fn an_image_digest_changes_with_settings_floor_and_sql_preparations() {
        let settings = SessionSettings::new("app", "UTC", None).unwrap();
        let image = SessionImage { settings: settings.clone(), read_floor: ReadFloor::default(), prepared: BTreeMap::new() };
        assert_eq!(image.digest().unwrap(), image.clone().digest().unwrap());
        let renamed = SessionImage { settings: settings.with_application_name(Some("psql".into())), ..image.clone() };
        assert_ne!(renamed.digest().unwrap(), image.digest().unwrap());
        let mut floor = ReadFloor::default();
        floor.advance(Basis::new([4u8; 16], 1));
        let advanced = SessionImage { read_floor: floor, ..image.clone() };
        assert_ne!(advanced.digest().unwrap(), image.digest().unwrap());
        let mut prepared = image.clone();
        prepared.prepared.insert("n".into(), crate::sql_preparation::SqlPreparationImage {
            source: "SELECT 1".into(), search_path: vec!["public".into()], timezone: "UTC".into(),
        });
        assert_ne!(prepared.digest().unwrap(), image.digest().unwrap());
    }
}
