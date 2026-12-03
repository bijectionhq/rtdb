//! The Multi reclamation register for key material: which key generations a holder may destroy, and when.
//!
//! One register per database incarnation (`data/<domain>/ledger/<inc>`) holds its custody groups' keys, and one per
//! key domain (`data/<domain>/ledger/domain`) holds the domain's data generations. Each key name lives in the
//! reclamation kernel's state for its own key domain, so a destruction grant is a kernel grant
//! ([`CondemnedKey`]) the key service accepts. Only the holder writes grants and its foreign references; readers,
//! workers and caches add session leases, and a live lease naming a key refuses its grant.
//!
//! The register is sealed under the caller's cipher, which binds every revision to the register's name.
//!
//! Only a [`KeyLedger`], the holder's or the collector's, prunes the revisions it supersedes; a [`LeaseLedger`] writes
//! leases with create-only puts, so a worker or a drill whose store refuses deletes can hold one.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_reclaim::{
    EdgeSet, Edges, Epoch, Incarnation, Name, Position, Settled, SourcePosition, Src, State, erase::CondemnedKey,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, kernel::KeyName};
use serde::{Deserialize, Serialize};

use super::{
    image::{self, KeySettlements},
    ledger::{CasOutcome, Ledger, refusal},
};
use crate::{ObjectKey, ObjectStore, sealing::cipher::Cipher};

/// A reader's, worker's or cache's claim, until `expires`, on the roots it holds and the keys it reads them with.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionLease {
    pub expires: Timestamp,
    pub roots: BTreeSet<LeasedRoot>,
    pub keys: BTreeSet<KeyName>,
}

/// A catalog root a session holds: incarnation `inc`'s root through `through`, with its top digest.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct LeasedRoot {
    pub inc: uuid::Uuid,
    pub through: u64,
    pub digest: [u8; 32],
}

/// A session's writer of one database's register: it adds, renews and ends leases, and nothing else, and never
/// deletes a revision.
pub struct LeaseLedger(KeyLedger);

impl LeaseLedger {
    pub fn database(
        store: Arc<dyn ObjectStore>,
        domain: &str,
        inc: uuid::Uuid,
        cipher: Arc<Cipher>,
    ) -> Result<Self> {
        Ok(Self(KeyLedger::database(store, domain, inc, cipher)?))
    }

    pub async fn lease(&self, session: [u8; 16], lease: SessionLease) -> Result<()> { self.0.lease(session, lease).await }

    pub async fn end_lease(&self, session: [u8; 16]) -> Result<()> { self.0.end_lease(session).await }
}

/// The holder's signature over a grant: by the key whose digest is the holder's ballot identity on the log.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GrantSignature {
    /// SHA-256 of the signing key's SubjectPublicKeyInfo DER.
    pub key_digest: [u8; 32],
    /// The signature algorithm's name, as the signer reports it.
    pub algorithm: String,
    /// The signing key's SubjectPublicKeyInfo DER, which `key_digest` hashes.
    #[serde(default)]
    pub spki: Vec<u8>,
    pub signature: Vec<u8>,
}

/// A grant as the ledger committed it, with the signature of the holder that committed it.
#[derive(Debug)]
pub struct SignedGrant {
    pub grant: CondemnedKey,
    pub signature: GrantSignature,
    /// The bytes `signature` covers: the register's name and the key the grant condemns.
    pub message: Vec<u8>,
}

/// Whether a condemnation waits for the key to go unnamed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condemnation {
    /// Refuses while a live session lease or a foreign reference names the key.
    Clean,
    /// The erasure deadline has passed: whatever still names the key reads its units as erased instead.
    AtDeadline,
}

/// Who may condemn a key, and so which epoch its key domain's state is installed at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErasureAuthority {
    /// The holder's tenure, fenced against any later tenure that installed the key domain.
    Tenure(Epoch),
    /// A descendant whose erase needs an ended ancestor's key gone: no tenure governs that key domain any more, so the
    /// condemn takes the epoch the domain's state last installed rather than comparing its own. The caller has
    /// established that the key's incarnation ended and that nothing live outside the eraser's family names the key.
    Descendant,
}

/// What a grant request found.
#[derive(Debug)]
pub enum Condemned {
    Grant(SignedGrant),
    /// A destruction under an earlier grant was already settled.
    Settled,
}

pub struct KeyLedger {
    storage: Ledger,
    name: String,
    cipher: Arc<Cipher>,
}

#[derive(Default)]
struct Register {
    states: BTreeMap<[u8; 32], (State, KeySettlements)>,
    sessions: BTreeMap<[u8; 16], SessionLease>,
    foreign_refs: BTreeSet<KeyName>,
    signatures: BTreeMap<KeyName, GrantSignature>,
    /// The erasure deadline of each key due for destruction, which no lease taken on it afterwards outlives.
    unreadable_by: BTreeMap<KeyName, Timestamp>,
}

enum Step<T> {
    Keep(T),
    Write(T),
}

impl KeyLedger {
    /// The register of database incarnation `inc` in `domain`'s storage.
    pub fn database(store: Arc<dyn ObjectStore>, domain: &str, inc: uuid::Uuid, cipher: Arc<Cipher>) -> Result<Self> {
        Self::open(store, format!("data/{domain}/ledger/{}", inc.simple()), cipher)
    }

    /// The register of `domain`'s key generations.
    pub fn domain(store: Arc<dyn ObjectStore>, domain: &str, cipher: Arc<Cipher>) -> Result<Self> {
        Self::open(store, format!("data/{domain}/ledger/domain"), cipher)
    }

    fn open(store: Arc<dyn ObjectStore>, name: String, cipher: Arc<Cipher>) -> Result<Self> {
        Ok(Self {
            storage: Ledger::in_store(store, ObjectKey::new(name.clone())?),
            name,
            cipher,
        })
    }

    /// Records `key` as allocated by `producer`, so that only `producer` releases it; idempotent.
    pub async fn allocate(&self, epoch: Epoch, producer: Incarnation, key: KeyName) -> Result<()> {
        let name = Name::Key(key);
        self.update(|register| {
            register.require_available_key(key)?;
            let state = register.state(key.domain);
            if allocated(&state, &name) {
                return Ok(Step::Keep(()));
            }
            register.put_state(key.domain, allocate(&state, epoch, producer, key)?);
            Ok(Step::Write(()))
        }).await
    }

    /// Replaces `session`'s lease, expiring no later than the erasure deadline of any key it names. A lease that has
    /// expired stops counting without being removed.
    pub async fn lease(&self, session: [u8; 16], lease: SessionLease) -> Result<()> {
        self.update(|register| {
            let mut lease = lease.clone();
            for key in &lease.keys {
                register.require_available_key(*key)?;
                if let Some(unreadable_by) = register.unreadable_by.get(key) {
                    lease.expires = lease.expires.min(*unreadable_by);
                }
            }
            if register.sessions.get(&session) == Some(&lease) { return Ok(Step::Keep(())); }
            register.sessions.insert(session, lease.clone());
            Ok(Step::Write(()))
        }).await
    }

    /// Records that `key` must be unreadable everywhere by `unreadable_by`, so that no lease taken on it afterwards
    /// expires later; an earlier deadline already recorded stands.
    pub async fn cap_leases(&self, key: KeyName, unreadable_by: Timestamp) -> Result<()> {
        self.update(|register| {
            if register.require_available_key(key).is_err()
                || register.unreadable_by.get(&key).is_some_and(|recorded| *recorded <= unreadable_by)
            {
                return Ok(Step::Keep(()));
            }
            register.unreadable_by.insert(key, unreadable_by);
            Ok(Step::Write(()))
        }).await
    }

    pub async fn end_lease(&self, session: [u8; 16]) -> Result<()> {
        self.update(|register| Ok(if register.sessions.remove(&session).is_some() { Step::Write(()) } else { Step::Keep(()) }))
            .await
    }

    /// Removes every session whose lease expired at or before `before`, so that the register stays bounded by the
    /// sessions still live.
    pub async fn prune_expired(&self, before: Timestamp) -> Result<()> {
        self.update(|register| {
            let live = register.sessions.len();
            register.sessions.retain(|_, lease| lease.expires > before);
            Ok(if register.sessions.len() == live { Step::Keep(()) } else { Step::Write(()) })
        }).await
    }

    /// The holder's own references to keys another register's owner destroys.
    pub async fn set_foreign_ref(&self, key: KeyName, held: bool) -> Result<()> {
        self.update(|register| {
            if held {
                register.require_available_key(key)?;
            }
            let changed = if held { register.foreign_refs.insert(key) } else { register.foreign_refs.remove(&key) };
            Ok(if changed { Step::Write(()) } else { Step::Keep(()) })
        }).await
    }

    /// The roots live leases hold at `now`.
    pub async fn leased_roots(&self, now: Timestamp) -> Result<BTreeSet<LeasedRoot>> {
        let (register, _) = self.read().await?;
        Ok(register.sessions.values().filter(|lease| lease.expires > now).flat_map(|lease| lease.roots.iter().copied()).collect())
    }

    /// Whether a lease live at `now` or a foreign reference names `key`.
    pub async fn named(&self, key: KeyName, now: Timestamp) -> Result<bool> {
        let (register, _) = self.read().await?;
        Ok(register.named(key, now))
    }

    /// The register's object name, which its grants' messages begin with.
    pub fn name(&self) -> &str { &self.name }

    /// The bytes a grant's signature covers in this register.
    pub fn grant_message(&self, key: KeyName) -> Vec<u8> {
        [format!("rtdb/key-grant/v1/{}\0", self.name).as_bytes(), &key.domain.0, &key.generation.to_be_bytes()].concat()
    }

    /// The grant that lets the key service destroy `key`, committed once with the signature `sign` makes over
    /// [`Self::grant_message`]; a retry returns the same grant and signature.
    /// Refuses with `rtdb.storage/key-ledger-session-live` while a live lease or a foreign reference names it.
    pub async fn condemn(
        &self,
        epoch: Epoch,
        producer: Incarnation,
        key: KeyName,
        now: Timestamp,
        sign: &(dyn Fn(&[u8]) -> Result<GrantSignature> + Send + Sync),
    ) -> Result<Condemned> {
        self.condemn_as(Condemnation::Clean, epoch, producer, key, now, sign).await
    }

    /// [`Self::condemn`], which under [`Condemnation::AtDeadline`] grants whatever still names the key.
    pub async fn condemn_as(
        &self,
        condemnation: Condemnation,
        epoch: Epoch,
        producer: Incarnation,
        key: KeyName,
        now: Timestamp,
        sign: &(dyn Fn(&[u8]) -> Result<GrantSignature> + Send + Sync),
    ) -> Result<Condemned> {
        self.condemn_under(condemnation, ErasureAuthority::Tenure(epoch), producer, key, now, sign).await
    }

    /// [`Self::condemn_as`] under `authority`.
    pub async fn condemn_under(
        &self,
        condemnation: Condemnation,
        authority: ErasureAuthority,
        producer: Incarnation,
        key: KeyName,
        now: Timestamp,
        sign: &(dyn Fn(&[u8]) -> Result<GrantSignature> + Send + Sync),
    ) -> Result<Condemned> {
        let name = Name::Key(key);
        let message = self.grant_message(key);
        self.update(|register| {
            let state = register.state(key.domain);
            let epoch = match authority {
                ErasureAuthority::Tenure(epoch) => epoch,
                ErasureAuthority::Descendant => state.epoch().unwrap_or_default(),
            };
            if state.is_settled(&name) {
                return Ok(Step::Keep(Condemned::Settled));
            }
            if condemnation == Condemnation::Clean && register.named(key, now) {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.storage/key-ledger-session-live",
                    "A live session lease or foreign reference still names the key"));
            }
            let (state, grant) = if let Some(grant) = state.retry_grant(&name) {
                if let Some(signature) = register.signatures.get(&key).filter(|signature| !signature.spki.is_empty()) {
                    let grant = CondemnedKey::from_committed(&state, grant).map_err(refusal)?;
                    return Ok(Step::Keep(Condemned::Grant(SignedGrant {
                        grant, signature: signature.clone(), message: message.clone(),
                    })));
                }
                (installed(&state, epoch)?, grant)
            } else {
                // An ended ancestor's own allocation is released in its name: nothing else will release it.
                let releaser = match authority {
                    ErasureAuthority::Tenure(_) => producer,
                    ErasureAuthority::Descendant => state.allocations().find(|(allocated, _)| **allocated == name)
                        .map_or(producer, |(_, record)| record.producer),
                };
                let state = if allocated(&state, &name) { installed(&state, epoch)? } else { allocate(&state, epoch, producer, key)? };
                let state = rtdb_reclaim::release_allocation(&state, releaser, &name).map_err(refusal)?;
                let (state, grants) = rtdb_reclaim::grant(state.require_installed(epoch).map_err(refusal)?, &NoEdges::default(),
                    std::slice::from_ref(&name));
                let grant = grants.into_iter().next().ok_or_else(|| Anomaly::fault("rtdb.storage/key-ledger-grant",
                    "The released key was not eligible for a grant"))?;
                (state, grant)
            };
            let condemned = CondemnedKey::from_committed(&state, grant).map_err(refusal)?;
            let signature = sign(&message)?;
            if signature.spki.is_empty() {
                return Err(Anomaly::fault(
                    "rtdb.storage/key-ledger-grant",
                    "A grant signature must carry the signing key",
                ));
            }
            register.put_state(key.domain, state);
            register.signatures.insert(key, signature.clone());
            Ok(Step::Write(Condemned::Grant(SignedGrant { grant: condemned, signature, message: message.clone() })))
        }).await
    }

    /// Records that the key service destroyed the key `grant` condemned; idempotent.
    pub async fn settle(&self, grant: &CondemnedKey) -> Result<()> {
        self.update(|register| {
            let state = register.state(grant.domain());
            if state.is_settled(grant.grant().name()) { return Ok(Step::Keep(())); }
            let next = rtdb_reclaim::settle(&state, grant.grant(), Settled::Deleted).map_err(refusal)?;
            register.put_state(grant.domain(), next);
            if let Name::Key(key) = grant.grant().name() {
                register.unreadable_by.remove(key);
            }
            Ok(Step::Write(()))
        }).await
    }

    async fn update<T>(&self, mut step: impl FnMut(&mut Register) -> Result<Step<T>>) -> Result<T> {
        loop {
            let (mut register, snapshot) = self.read().await?;
            let revision = snapshot.revision();
            match step(&mut register)? {
                Step::Keep(value) => return Ok(value),
                Step::Write(value) => {
                    let next = revision.checked_add(1).ok_or_else(|| Anomaly::fault("rtdb.storage/key-ledger",
                        "The key ledger exhausted its revisions"))?;
                    let bytes = self.cipher.seal(&self.binding(next), &register.encode()?)?;
                    match snapshot.cas(bytes).await? {
                        CasOutcome::Committed { .. } => return Ok(value),
                        CasOutcome::Conflict => continue,
                    }
                }
            }
        }
    }

    async fn read(&self) -> Result<(Register, super::ledger::LedgerSnapshot)> {
        let snapshot = self.storage.read().await?;
        let register = match snapshot.bytes() {
            None => Register::default(),
            Some(sealed) => {
                let plaintext = self.cipher.open(&self.binding(snapshot.revision()), sealed)
                    .map_err(|_| Anomaly::fault("rtdb.storage/key-ledger", "The key ledger does not open under this cipher"))?;
                Register::decode(&plaintext, snapshot.revision())?
            }
        };
        Ok((register, snapshot))
    }

    fn binding(&self, revision: u64) -> String {
        format!("rtdb/key-ledger/v1/{}/{revision}", self.name)
    }
}

impl Register {
    fn require_available_key(&self, key: KeyName) -> Result<()> {
        if self
            .states
            .get(&key.domain.0)
            .is_some_and(|(state, _)| state.retry_grant(Name::Key(key)).is_some())
        {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb.storage/key-ledger-key-retired",
                "The key has a committed destruction grant",
            ));
        }
        Ok(())
    }

    fn state(&self, domain: Incarnation) -> State {
        self.states.get(&domain.0).map_or_else(|| State::new(domain), |(state, _)| state.clone())
    }

    fn put_state(&mut self, domain: Incarnation, state: State) {
        self.states.entry(domain.0).or_insert_with(|| (State::new(domain), KeySettlements::default())).0 = state;
    }

    fn named(&self, key: KeyName, now: Timestamp) -> bool {
        self.foreign_refs.contains(&key) || self.sessions.values().any(|lease| lease.expires > now && lease.keys.contains(&key))
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let states = self.states.iter()
            .map(|(domain, (state, settlements))| Ok(WireState {
                domain: *domain,
                image: serde_json::from_slice(&image::encode(state, settlements)?).map_err(invalid)?,
            }))
            .collect::<Result<Vec<_>>>()?;
        serde_json::to_vec(&Wire {
            states,
            sessions: self.sessions.iter().map(|(session, lease)| WireLease {
                session: *session, expires: lease.expires, roots: lease.roots.iter().copied().collect(),
                keys: lease.keys.iter().copied().map(WireKey::from).collect(),
            }).collect(),
            foreign_refs: self.foreign_refs.iter().copied().map(WireKey::from).collect(),
            signatures: self.signatures.iter().map(|(key, signature)| (WireKey::from(*key), signature.clone())).collect(),
            unreadable_by: self.unreadable_by.iter().map(|(key, at)| (WireKey::from(*key), *at)).collect(),
        }).map_err(invalid)
    }

    fn decode(bytes: &[u8], revision: u64) -> Result<Self> {
        let wire: Wire = serde_json::from_slice(bytes).map_err(invalid)?;
        let mut states = BTreeMap::new();
        for WireState { domain, image } in wire.states {
            let bytes = serde_json::to_vec(&image).map_err(invalid)?;
            if states.insert(domain, image::decode(Incarnation(domain), revision, &bytes)?).is_some() {
                return Err(invalid("The key ledger repeats a key domain"));
            }
        }
        Ok(Self {
            states,
            sessions: wire.sessions.into_iter().map(|lease| (lease.session, SessionLease {
                expires: lease.expires, roots: lease.roots.into_iter().collect(),
                keys: lease.keys.into_iter().map(KeyName::from).collect(),
            })).collect(),
            foreign_refs: wire.foreign_refs.into_iter().map(KeyName::from).collect(),
            signatures: wire.signatures.into_iter().map(|(key, signature)| (KeyName::from(key), signature)).collect(),
            unreadable_by: wire.unreadable_by.into_iter().map(|(key, at)| (KeyName::from(key), at)).collect(),
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Wire {
    states: Vec<WireState>,
    sessions: Vec<WireLease>,
    foreign_refs: Vec<WireKey>,
    #[serde(default)]
    signatures: Vec<(WireKey, GrantSignature)>,
    #[serde(default)]
    unreadable_by: Vec<(WireKey, Timestamp)>,
}

#[derive(Serialize, Deserialize)]
struct WireLease {
    session: [u8; 16],
    expires: Timestamp,
    roots: Vec<LeasedRoot>,
    keys: Vec<WireKey>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct WireKey {
    domain: [u8; 32],
    generation: u64,
}

impl From<KeyName> for WireKey {
    fn from(key: KeyName) -> Self { Self { domain: key.domain.0, generation: key.generation } }
}

impl From<WireKey> for KeyName {
    fn from(key: WireKey) -> Self { Self { domain: Incarnation(key.domain), generation: key.generation } }
}

#[derive(Serialize, Deserialize)]
struct WireState {
    domain: [u8; 32],
    image: serde_json::Value,
}

fn allocated(state: &State, name: &Name) -> bool {
    state.allocations().any(|(allocated, _)| allocated == name)
}

fn allocate(state: &State, epoch: Epoch, producer: Incarnation, key: KeyName) -> Result<State> {
    let state = installed(state, epoch)?;
    state.allocate_key(state.require_installed(epoch).map_err(refusal)?, producer, key.domain, key.generation).map_err(refusal)
}

fn installed(state: &State, epoch: Epoch) -> Result<State> {
    if state.epoch() == Some(epoch) { return Ok(state.clone()); }
    rtdb_reclaim::install(state, epoch).map_err(refusal)
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.storage/key-ledger", format!("Invalid key ledger: {error}"))
}

/// Key names have no reference edges: what still needs a key is the register's leases and the holder's own checks.
#[derive(Default)]
struct NoEdges(BTreeMap<Src, SourcePosition>);

impl rtdb_reclaim::SourceWatermarks for NoEdges {
    fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> { None }
}

impl Edges for NoEdges {
    fn catalog(&self, _: std::ops::RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
    fn replica(&self, _: std::ops::RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
    fn source(&self, _: &Src, _: std::ops::RangeInclusive<SourcePosition>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
    fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> { Some(&self.0) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;

    fn ledger(store: &Arc<MemoryStore>) -> KeyLedger {
        let store: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
        KeyLedger::database(store, "test", uuid::Uuid::from_u128(7), Arc::new(Cipher::new(&[9; 32]).unwrap())).unwrap()
    }

    fn key(generation: u64) -> KeyName {
        KeyName { domain: rtdb_types::kernel::Incarnation([4; 32]), generation }
    }

    const HOLDER: Incarnation = Incarnation([1; 32]);

    fn sign_test_grant(message: &[u8]) -> Result<GrantSignature> {
        Ok(GrantSignature {
            key_digest: [3; 32],
            algorithm: "test".into(),
            spki: vec![3],
            signature: message.to_vec(),
        })
    }

    #[test]
    fn key_ledger_reopens_a_register_written_before_signatures() {
        let legacy = br#"{"states":[],"sessions":[],"foreign_refs":[]}"#;
        assert!(Register::decode(legacy, 1).unwrap().signatures.is_empty());
    }

    #[tokio::test]
    async fn a_condemnation_at_the_erasure_deadline_grants_a_key_a_live_session_names() {
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        let key = key(1);
        ledger.set_foreign_ref(key, true).await.unwrap();
        assert_eq!(ledger.condemn(2, HOLDER, key, Timestamp(10), &sign_test_grant).await.unwrap_err().code,
            "rtdb.storage/key-ledger-session-live");
        let granted = ledger.condemn_as(Condemnation::AtDeadline, 2, HOLDER, key, Timestamp(10), &sign_test_grant).await.unwrap();
        assert!(matches!(granted, Condemned::Grant(_)));
    }

    #[tokio::test]
    async fn a_current_holder_attests_a_legacy_grant_after_its_references_end() {
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        let key = key(1);
        let Condemned::Grant(original) = ledger
            .condemn(2, HOLDER, key, Timestamp(10), &sign_test_grant)
            .await
            .unwrap()
        else {
            panic!("a new condemnation must grant");
        };
        ledger
            .update(|register| {
                register.signatures.remove(&key);
                register.foreign_refs.insert(key);
                Ok(Step::Write(()))
            })
            .await
            .unwrap();
        let no_sign = |_: &[u8]| panic!("the caller must not sign here");
        let error = ledger
            .condemn(3, HOLDER, key, Timestamp(10), &no_sign)
            .await
            .unwrap_err();
        assert_eq!(error.code, "rtdb.storage/key-ledger-session-live");

        ledger.set_foreign_ref(key, false).await.unwrap();
        assert!(
            ledger
                .condemn(1, HOLDER, key, Timestamp(10), &no_sign)
                .await
                .is_err()
        );
        let sign = |message: &[u8]| {
            Ok(GrantSignature {
                key_digest: [8; 32],
                algorithm: "test".into(),
                spki: vec![8],
                signature: message.to_vec(),
            })
        };
        let Condemned::Grant(attested) = ledger
            .condemn(3, HOLDER, key, Timestamp(10), &sign)
            .await
            .unwrap()
        else {
            panic!("the holder must attest the legacy grant");
        };
        assert_eq!(attested.grant, original.grant);
        assert_eq!(attested.signature.key_digest, [8; 32]);
        assert_eq!(
            ledger.read().await.unwrap().0.state(key.domain).epoch(),
            Some(3)
        );
        let Condemned::Grant(retry) = ledger
            .condemn(3, HOLDER, key, Timestamp(10), &no_sign)
            .await
            .unwrap()
        else {
            panic!("the persisted attestation must be reusable");
        };
        assert_eq!(retry.signature, attested.signature);
    }

    #[tokio::test]
    async fn a_signature_written_before_spki_is_reattested() {
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        let key = key(1);
        let Condemned::Grant(original) = ledger
            .condemn(2, HOLDER, key, Timestamp(10), &sign_test_grant)
            .await
            .unwrap()
        else {
            panic!("a new condemnation must grant");
        };
        let mut wire = serde_json::to_value(&original.signature).unwrap();
        wire.as_object_mut().unwrap().remove("spki");
        let legacy: GrantSignature = serde_json::from_value(wire).unwrap();
        assert!(legacy.spki.is_empty());
        ledger
            .update(|register| {
                register.signatures.insert(key, legacy.clone());
                Ok(Step::Write(()))
            })
            .await
            .unwrap();
        let Condemned::Grant(attested) = ledger
            .condemn(3, HOLDER, key, Timestamp(10), &sign_test_grant)
            .await
            .unwrap()
        else {
            panic!("the holder must attest the legacy grant with its signing key");
        };
        assert_eq!(attested.grant, original.grant);
        assert_eq!(attested.signature, original.signature);
        let (register, _) = ledger.read().await.unwrap();
        assert_eq!(register.signatures.get(&key), Some(&attested.signature));
        assert_eq!(register.state(key.domain).epoch(), Some(3));
    }

    #[tokio::test]
    async fn a_signature_without_the_signing_key_does_not_commit_a_grant() {
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        let key = key(1);
        let revision = ledger.read().await.unwrap().1.revision();
        let sign = |message: &[u8]| {
            let mut signature = sign_test_grant(message)?;
            signature.spki.clear();
            Ok(signature)
        };
        let error = ledger
            .condemn(1, HOLDER, key, Timestamp(10), &sign)
            .await
            .unwrap_err();
        assert_eq!(error.code, "rtdb.storage/key-ledger-grant");
        assert_eq!(ledger.read().await.unwrap().1.revision(), revision);
        assert!(matches!(
            ledger
                .condemn(1, HOLDER, key, Timestamp(10), &sign_test_grant)
                .await
                .unwrap(),
            Condemned::Grant(_)
        ));
    }

    #[tokio::test]
    async fn lease_writers_and_holders_keep_committed_revision_slots() {
        let store = Arc::new(MemoryStore::default());
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let worker = LeaseLedger::database(Arc::clone(&shared), "test", uuid::Uuid::from_u128(7), Arc::new(Cipher::new(&[9; 32]).unwrap())).unwrap();
        let revisions = || async {
            store.list(Some(&ObjectKey::new(format!("data/test/ledger/{}", uuid::Uuid::from_u128(7).simple())).unwrap())).await.unwrap().len()
        };
        for expires in 1..=3 {
            worker.lease([1; 16], SessionLease { expires: Timestamp(expires), roots: BTreeSet::new(), keys: BTreeSet::new() }).await.unwrap();
        }
        assert_eq!(revisions().await, 3);
        ledger(&store).end_lease([1; 16]).await.unwrap();
        assert_eq!(revisions().await, 4);
    }

    #[tokio::test]
    async fn a_committed_key_grant_refuses_new_retention() {
        let store = Arc::new(MemoryStore::default());
        let (writer, reader) = (ledger(&store), ledger(&store));
        let retired = key(1);
        let available = key(2);
        let Condemned::Grant(grant) = writer
            .condemn(1, HOLDER, retired, Timestamp(10), &sign_test_grant)
            .await
            .unwrap()
        else {
            panic!("a new condemnation must grant");
        };
        let lease = SessionLease {
            expires: Timestamp(100),
            roots: BTreeSet::new(),
            keys: BTreeSet::from([retired, available]),
        };
        let error = reader.lease([7; 16], lease.clone()).await.unwrap_err();
        assert_eq!(error.code, "rtdb.storage/key-ledger-key-retired");
        assert!(!writer.named(available, Timestamp(10)).await.unwrap());
        let error = reader.set_foreign_ref(retired, true).await.unwrap_err();
        assert_eq!(error.code, "rtdb.storage/key-ledger-key-retired");

        writer.settle(&grant.grant).await.unwrap();
        let error = reader.lease([7; 16], lease).await.unwrap_err();
        assert_eq!(error.code, "rtdb.storage/key-ledger-key-retired");
        let error = reader.allocate(2, HOLDER, retired).await.unwrap_err();
        assert_eq!(error.code, "rtdb.storage/key-ledger-key-retired");
        assert!(!writer.named(retired, Timestamp(10)).await.unwrap());
    }

    #[tokio::test]
    async fn a_live_legacy_lease_defers_an_unsettled_grant_retry() {
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        let key = key(1);
        let Condemned::Grant(first) = ledger
            .condemn(1, HOLDER, key, Timestamp(10), &sign_test_grant)
            .await
            .unwrap()
        else {
            panic!("a new condemnation must grant");
        };
        ledger
            .update(|register| {
                register.sessions.insert(
                    [1; 16],
                    SessionLease {
                        expires: Timestamp(100),
                        roots: BTreeSet::new(),
                        keys: BTreeSet::from([key]),
                    },
                );
                Ok(Step::Write(()))
            })
            .await
            .unwrap();

        let error = ledger
            .condemn(2, HOLDER, key, Timestamp(99), &sign_test_grant)
            .await
            .unwrap_err();
        assert_eq!(error.code, "rtdb.storage/key-ledger-session-live");
        let Condemned::Grant(retry) = ledger
            .condemn(2, HOLDER, key, Timestamp(100), &sign_test_grant)
            .await
            .unwrap()
        else {
            panic!("the grant retries after the legacy lease expires");
        };
        assert_eq!(retry.grant, first.grant);
        assert_eq!(retry.signature, first.signature);
    }

    #[tokio::test]
    async fn a_descendant_condemns_an_ended_ancestors_key_whatever_epoch_the_ancestor_last_ran_at() {
        const ERASER: Incarnation = Incarnation([2; 32]);
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        assert!(matches!(ledger.condemn(5, HOLDER, key(1), Timestamp(10), &sign_test_grant).await.unwrap(), Condemned::Grant(_)),
            "the ancestor ran at epoch 5");
        ledger.allocate(5, HOLDER, key(3)).await.unwrap();
        assert!(ledger.condemn_as(Condemnation::AtDeadline, 1, ERASER, key(2), Timestamp(10), &sign_test_grant).await.is_err(),
            "a tenure below the installed epoch is still fenced");
        for generation in [2, 3] {
            let condemned = ledger.condemn_under(Condemnation::AtDeadline, ErasureAuthority::Descendant, ERASER, key(generation),
                Timestamp(10), &sign_test_grant).await.unwrap();
            assert!(matches!(condemned, Condemned::Grant(_)), "generation {generation}, allocated by the ancestor or not");
        }
    }

    #[tokio::test]
    async fn a_lease_on_a_key_due_for_destruction_ends_by_its_erasure_deadline() {
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        ledger.cap_leases(key(1), Timestamp(50)).await.unwrap();
        ledger.cap_leases(key(1), Timestamp(80)).await.unwrap();
        ledger.lease([1; 16], SessionLease { expires: Timestamp(100), roots: BTreeSet::new(), keys: BTreeSet::from([key(1), key(2)]) })
            .await.unwrap();
        ledger.lease([2; 16], SessionLease { expires: Timestamp(100), roots: BTreeSet::new(), keys: BTreeSet::from([key(2)]) })
            .await.unwrap();
        assert!(ledger.named(key(1), Timestamp(49)).await.unwrap());
        assert!(!ledger.named(key(1), Timestamp(50)).await.unwrap(), "the later deadline does not extend the recorded one");
        assert!(ledger.named(key(2), Timestamp(99)).await.unwrap(), "a lease on keys not due runs its full length");
    }

    #[tokio::test]
    async fn pruning_drops_only_the_sessions_expired_by_its_bound() {
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        let root = |through| LeasedRoot { inc: uuid::Uuid::from_u128(7), through, digest: [through as u8; 32] };
        for (session, expires) in [([1; 16], 10), ([2; 16], 20)] {
            ledger.lease(session, SessionLease { expires: Timestamp(expires), roots: BTreeSet::from([root(expires as u64)]), keys: BTreeSet::new() })
                .await.unwrap();
        }
        ledger.prune_expired(Timestamp(10)).await.unwrap();
        assert_eq!(ledger.leased_roots(Timestamp(0)).await.unwrap(), BTreeSet::from([root(20)]));
        ledger.prune_expired(Timestamp(10)).await.unwrap();
        assert_eq!(ledger.leased_roots(Timestamp(0)).await.unwrap(), BTreeSet::from([root(20)]), "pruning again changes nothing");
    }

    #[tokio::test]
    async fn concurrent_writers_retry_on_conflict_and_keep_both_changes() {
        let store = Arc::new(MemoryStore::default());
        let (first, second) = (ledger(&store), ledger(&store));
        let (a, b) = tokio::join!(
            first.lease([1; 16], SessionLease { expires: Timestamp(100), roots: BTreeSet::new(), keys: BTreeSet::from([key(1)]) }),
            second.lease([2; 16], SessionLease { expires: Timestamp(100), roots: BTreeSet::new(), keys: BTreeSet::from([key(2)]) }),
        );
        a.unwrap();
        b.unwrap();
        assert!(first.named(key(1), Timestamp(50)).await.unwrap() && first.named(key(2), Timestamp(50)).await.unwrap());
    }

    #[tokio::test]
    async fn a_grant_is_refused_while_a_session_lease_is_live_and_repeats_once_committed() {
        let store = Arc::new(MemoryStore::default());
        let ledger = ledger(&store);
        ledger.allocate(1, HOLDER, key(1)).await.unwrap();
        ledger.lease([1; 16], SessionLease { expires: Timestamp(100), roots: BTreeSet::new(), keys: BTreeSet::from([key(1)]) }).await.unwrap();
        let signed = std::sync::atomic::AtomicUsize::new(0);
        let sign = |message: &[u8]| {
            signed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            sign_test_grant(message)
        };
        assert_eq!(ledger.condemn(1, HOLDER, key(1), Timestamp(99), &sign).await.unwrap_err().code,
            "rtdb.storage/key-ledger-session-live");

        let Condemned::Grant(first) = ledger.condemn(1, HOLDER, key(1), Timestamp(100), &sign).await.unwrap() else {
            panic!("an expired lease stops counting");
        };
        assert_eq!(first.signature.signature, ledger.grant_message(key(1)), "the signature covers the register and the key");
        let Condemned::Grant(again) = ledger.condemn(1, HOLDER, key(1), Timestamp(100), &sign).await.unwrap() else {
            panic!("an unsettled grant retries");
        };
        assert_eq!(again.grant.grant(), first.grant.grant());
        assert_eq!(again.signature, first.signature, "a retry returns the committed signature");
        assert_eq!(signed.load(std::sync::atomic::Ordering::SeqCst), 1);
        ledger.settle(&first.grant).await.unwrap();
        assert!(matches!(ledger.condemn(1, HOLDER, key(1), Timestamp(100), &sign).await.unwrap(), Condemned::Settled));
    }
}
