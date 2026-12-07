use std::{collections::{BTreeMap, BTreeSet}, future::Future};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::{PublicKey, SignatureAlgorithm, Signer, signed::{Signable, Signed}};

use {rtdb_value::timestamp::Timestamp, rtdb_log::feed_key::FeedInterval};

pub trait RootRegisterRead: Send + Sync {
    fn current(&self) -> impl Future<Output = rtdb_value::error::Result<RootSet>> + Send;
}

pub trait RootRotationFeed: Send + Sync {
    fn after(&self, position: u64) -> impl Future<Output = rtdb_value::error::Result<Option<(u64, u64)>>> + Send;
}

pub trait SignerCustody: Send + Sync {
    fn stage(&self, version: u64) -> impl Future<Output = rtdb_value::error::Result<DueSigner>> + Send;
    fn open(&self, version: u64) -> impl Future<Output = rtdb_value::error::Result<DueSigner>> + Send;
}

pub const DUE_ROOT_ID: &str = "rtdb-due";
pub const DUE_TICKET_MICROS: i64 = 30_000_000;
pub const MAX_LINKS: usize = 8;
const MAX_KEYS: usize = 32;
const MAX_ROOTS: usize = 32;

#[derive(Serialize)]
struct KeyFields<'a> {
    algorithm: SignatureAlgorithm,
    public_key: &'a [u8],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DecodedKeyFields {
    algorithm: SignatureAlgorithm,
    public_key: Vec<u8>,
}

impl Serialize for PublicKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        KeyFields { algorithm: self.algorithm(), public_key: self.raw() }.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PublicKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = DecodedKeyFields::deserialize(deserializer)?;
        Self::from_raw(wire.algorithm, &wire.public_key).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "NamedKeyFields", into = "NamedKeyFields")]
pub struct NamedKey {
    pub key_id: String,
    pub key: PublicKey,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct NamedKeyFields {
    key_id: String,
    algorithm: SignatureAlgorithm,
    public_key: Vec<u8>,
}

impl TryFrom<NamedKeyFields> for NamedKey {
    type Error = rtdb_value::error::Anomaly;

    fn try_from(wire: NamedKeyFields) -> Result<Self, Self::Error> {
        Ok(Self { key_id: wire.key_id, key: PublicKey::from_raw(wire.algorithm, &wire.public_key)? })
    }
}

impl From<NamedKey> for NamedKeyFields {
    fn from(named: NamedKey) -> Self {
        Self {
            key_id: named.key_id,
            algorithm: named.key.algorithm(),
            public_key: named.key.raw().to_vec(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum RootRule {
    Single { key: PublicKey },
    #[serde(rename = "k-of-n")]
    KOfN { k: usize, keys: Vec<NamedKey> },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Signature {
    pub key_id: Option<String>,
    pub signature: Vec<u8>,
}

impl RootRule {
    fn valid(&self) -> bool {
        match self {
            Self::Single { .. } => true,
            Self::KOfN { k, keys } => {
                if *k == 0 || *k > keys.len() || keys.len() > MAX_KEYS { return false; }
                let mut ids = BTreeSet::new();
                let mut material = BTreeSet::new();
                keys.iter().all(|key| identity(&key.key_id) && ids.insert(&key.key_id) && material.insert(key.key.spki()))
            }
        }
    }

    fn verify(&self, bytes: &[u8], signatures: &[Signature]) -> bool {
        match self {
            Self::Single { key } => matches!(signatures, [signed]
                if signed.key_id.is_none() && key.verify_der_signature(bytes, &signed.signature)),
            Self::KOfN { k, keys } => {
                if signatures.len() < *k || signatures.len() > keys.len() { return false; }
                let mut seen = BTreeSet::new();
                signatures.iter().all(|signed| {
                    let Some(id) = &signed.key_id else { return false; };
                    seen.insert(id) && keys.iter().find(|key| key.key_id == *id)
                        .is_some_and(|key| key.key.verify_der_signature(bytes, &signed.signature))
                })
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Scope {
    Pool,
    FeedKey { start: Vec<u8>, end: Vec<u8> },
    DatabaseId { database_id: [u8; 16] },
    Footprint { scope: Box<Scope> },
}

impl Scope {
    pub fn coverage(&self) -> &Self {
        match self {
            Self::Footprint { scope } => scope,
            scope => scope,
        }
    }

    fn valid(&self) -> bool {
        match self {
            Self::FeedKey { start, end } => FeedInterval { start: start.clone(), end: Some(end.clone()) }.valid(),
            Self::DatabaseId { database_id } => *database_id != [0; 16],
            Self::Footprint { scope } => !matches!(scope.as_ref(), Self::Footprint { .. }) && scope.valid(),
            Self::Pool => true,
        }
    }

    fn contains(&self, scope: &Self, database: Option<([u8; 16], &[u8])>) -> bool {
        match (self, scope) {
            (ceiling, Self::Footprint { scope }) => ceiling.coverage().contains(scope, database),
            (Self::Footprint { .. }, _) => false,
            (Self::Pool, _) => true,
            (Self::FeedKey { start, end }, Self::FeedKey { start: lower, end: upper }) => start <= lower && upper <= end,
            (Self::FeedKey { start, end }, Self::DatabaseId { database_id }) => database
                .is_some_and(|(id, key)| id == *database_id && start.as_slice() <= key && key < end.as_slice()),
            (Self::DatabaseId { database_id }, Self::DatabaseId { database_id: other }) => database_id == other,
            _ => false,
        }
    }

    fn admits(&self, target: Target<'_>) -> bool {
        match target {
            Target::Database(id, key) => self.contains(&Self::DatabaseId { database_id: id }, Some((id, key))),
            Target::Feed(requested) => match self {
                Self::Pool => true,
                Self::FeedKey { start, end } => requested.iter().all(|range| &range.start >= start
                    && range.end.as_ref().is_some_and(|limit| limit <= end)),
                Self::DatabaseId { .. } => false,
                Self::Footprint { .. } => false,
            },
            Target::GrantRoots => !matches!(self, Self::Footprint { .. }),
            Target::Footprint(id, key) => matches!(self, Self::Footprint { scope }
                if scope.admits(Target::Database(id, key))),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Target<'a> {
    Database([u8; 16], &'a [u8]),
    Footprint([u8; 16], &'a [u8]),
    Feed(&'a [FeedInterval]),
    /// Discovering the pool's public trust roots requires a delegation in the pool.
    GrantRoots,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RootDefinition {
    pub maximum_scope: Scope,
    pub rule: RootRule,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Root {
    pub version: u64,
    pub definition: RootDefinition,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RootSet {
    pub version: u64,
    pub roots: BTreeMap<String, Root>,
}

pub enum RootEdit {
    Register { root_id: String, definition: RootDefinition },
    Remove { root_id: String },
    Widen { root_id: String, maximum_scope: Scope },
}

impl RootSet {
    pub fn valid(&self) -> bool {
        let due = usize::from(self.roots.contains_key(DUE_ROOT_ID));
        self.roots.len() <= MAX_ROOTS + due && self.roots.iter().all(|(id, root)| {
            identity(id) && root.version > 0 && root.version <= self.version
                && root.definition.maximum_scope.valid() && root.definition.rule.valid()
                && (id != DUE_ROOT_ID || is_due_root(&root.definition))
        })
    }

    pub fn replace(&self, version: u64, definitions: BTreeMap<String, RootDefinition>) -> Option<Self> {
        if self.version.checked_add(1)? != version || definitions.contains_key(DUE_ROOT_ID) { return None; }
        if definitions.iter().any(|(id, definition)| self.roots.get(id)
            .is_some_and(|root| root.definition.rule != definition.rule))
        {
            return None;
        }
        let mut roots: BTreeMap<_, _> = definitions.into_iter().map(|(id, definition)| {
            let version = self.roots.get(&id).filter(|root| root.definition == definition).map_or(version, |root| root.version);
            (id, Root { version, definition })
        }).collect();
        if let Some(due) = self.roots.get(DUE_ROOT_ID) {
            roots.insert(DUE_ROOT_ID.into(), due.clone());
        }
        let next = Self { version, roots };
        next.valid().then_some(next)
    }

    pub fn edit(&self, version: u64, edit: RootEdit, database: Option<([u8; 16], &[u8])>) -> Option<Self> {
        if self.version.checked_add(1)? != version { return None; }
        let mut next = self.clone();
        next.version = version;
        match edit {
            RootEdit::Register { root_id, definition } if root_id != DUE_ROOT_ID && !self.roots.contains_key(&root_id) => {
                next.roots.insert(root_id, Root { version, definition });
            }
            RootEdit::Remove { root_id } if root_id != DUE_ROOT_ID => { next.roots.remove(&root_id)?; }
            RootEdit::Widen { root_id, maximum_scope } if root_id != DUE_ROOT_ID => {
                let root = next.roots.get_mut(&root_id)?;
                let current = &root.definition.maximum_scope;
                if *current == maximum_scope || !maximum_scope.contains(current, database) { return None; }
                root.definition.maximum_scope = maximum_scope;
                root.version = version;
            }
            _ => return None,
        }
        next.valid().then_some(next)
    }

    pub fn replace_due(&self, root: Root) -> Option<Self> {
        if self.version.checked_add(1)? != root.version || !is_due_root(&root.definition)
            || self.roots.get(DUE_ROOT_ID).is_some_and(|prior| prior.definition == root.definition)
        {
            return None;
        }
        let mut next = self.clone();
        next.version = root.version;
        next.roots.insert(DUE_ROOT_ID.into(), root);
        next.valid().then_some(next)
    }

    pub fn rotate(&self, cell: &str, pool: &str, rotation: &Rotation) -> Option<Self> {
        if self.version.checked_add(1)? != rotation.version || rotation.root_id == DUE_ROOT_ID { return None; }
        let current = self.roots.get(&rotation.root_id)?;
        if rotation.definition.maximum_scope != current.definition.maximum_scope
            || rotation.definition.rule == current.definition.rule
            || !rotation.definition.rule.valid()
            || !current.definition.rule.verify(&rotation.signing_bytes(cell, pool)?, &rotation.signatures)
        {
            return None;
        }
        let mut next = self.clone();
        next.version = rotation.version;
        next.roots.insert(rotation.root_id.clone(), Root { version: next.version, definition: rotation.definition.clone() });
        Some(next)
    }
}

fn is_due_root(definition: &RootDefinition) -> bool {
    definition.maximum_scope == Scope::Pool
        && matches!(&definition.rule, RootRule::Single { key } if key.algorithm() == SignatureAlgorithm::Ed25519)
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rotation {
    pub root_id: String,
    pub version: u64,
    pub definition: RootDefinition,
    pub signatures: Vec<Signature>,
}

impl Rotation {
    pub fn signing_bytes(&self, cell: &str, pool: &str) -> Option<Vec<u8>> {
        let mut bytes = b"rtdb/capability-rotation/v1\0".to_vec();
        bytes.extend(serde_json::to_vec(&(cell, pool, &self.root_id, self.version, &self.definition)).ok()?);
        Some(bytes)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Confirmation {
    #[serde(rename = "x5t#S256")]
    pub thumbprint: String,
}

impl Confirmation {
    pub fn certificate(&self) -> Option<[u8; 32]> {
        URL_SAFE_NO_PAD.decode(&self.thumbprint).ok()?.try_into().ok()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Link {
    pub scope: Scope,
    pub expires_at_micros: i64,
    pub delegate: Option<PublicKey>,
    pub cnf: Option<Confirmation>,
    pub signatures: Vec<Signature>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Chain {
    pub cell: String,
    pub pool: String,
    pub root_id: String,
    pub root_version: u64,
    pub links: Vec<Link>,
}

impl Chain {
    pub fn valid(&self) -> bool {
        identity(&self.cell) && identity(&self.pool) && identity(&self.root_id)
            && self.root_version > 0
            && (1..=MAX_LINKS).contains(&self.links.len())
            && self.links.iter().all(|link| link.scope.valid()
                && link.expires_at_micros > 0
                && link.cnf.as_ref().is_none_or(|cnf| cnf.certificate().is_some())
                && (1..=MAX_KEYS).contains(&link.signatures.len())
                && link.signatures.iter().all(|signed| signed.signature.len() <= 72
                    && signed.key_id.as_deref().is_none_or(identity)))
    }

    fn link_bytes(&self, link: &Link, parent: [u8; 32]) -> Option<Vec<u8>> {
        let mut bytes = b"rtdb/capability-link/v1\0".to_vec();
        bytes.extend(serde_json::to_vec(&(
            &self.cell, &self.pool, &self.root_id, self.root_version, parent,
            &link.scope, link.expires_at_micros, &link.delegate, &link.cnf,
        )).ok()?);
        Some(bytes)
    }

    pub fn signing_bytes(&self, index: usize) -> Option<Vec<u8>> {
        let mut parent = [0; 32];
        for link in self.links.get(..index)? {
            parent = Sha256::digest(self.link_bytes(link, parent)?).into();
        }
        self.link_bytes(self.links.get(index)?, parent)
    }

    pub fn admit(
        &self, root: &Root, target: Target<'_>, certificate: [u8; 32], now: Timestamp,
    ) -> Option<Timestamp> {
        if self.root_version != root.version || !self.valid() { return None; }
        let leaf = self.links.last()?;
        if leaf.delegate.is_some() || leaf.cnf.as_ref()?.certificate()? != certificate { return None; }
        if self.root_id == DUE_ROOT_ID && (self.links.len() != 1
            || !matches!(leaf.scope, Scope::DatabaseId { .. })
            || leaf.expires_at_micros.saturating_sub(now.0) > DUE_TICKET_MICROS)
        {
            return None;
        }
        let database = match target {
            Target::Database(id, key) | Target::Footprint(id, key) => Some((id, key)),
            Target::Feed(_) | Target::GrantRoots => None,
        };
        let mut parent = [0; 32];
        let mut ceiling = &root.definition.maximum_scope;
        let mut expiry = i64::MAX;
        let mut delegate: Option<&PublicKey> = None;
        for (index, link) in self.links.iter().enumerate() {
            // Both scopes carry the same right to discover roots, independent of the database's birth key.
            let discover = matches!((target, ceiling, &link.scope), (Target::GrantRoots, Scope::FeedKey { .. }, Scope::DatabaseId { .. }));
            if !(discover || ceiling.contains(&link.scope, database)) || link.expires_at_micros > expiry || link.expires_at_micros <= now.0
                || link.cnf.as_ref().is_some_and(|cnf| cnf.certificate() != Some(certificate))
            {
                return None;
            }
            let bytes = self.link_bytes(link, parent)?;
            let valid = if index == 0 {
                root.definition.rule.verify(&bytes, &link.signatures)
            } else {
                matches!((delegate, link.signatures.as_slice()), (Some(key), [signed])
                    if signed.key_id.is_none() && key.verify_der_signature(&bytes, &signed.signature))
            };
            if !valid { return None; }
            parent = Sha256::digest(&bytes).into();
            ceiling = &link.scope;
            expiry = link.expires_at_micros;
            delegate = link.delegate.as_ref();
        }
        ceiling.admits(target).then_some(Timestamp(expiry))
    }
}

pub trait Attestable: Sized {
    const DOMAIN: &'static str;
    const MAX_PAYLOAD_BYTES: usize;

    fn encode_cbor(&self) -> Vec<u8>;
    fn decode_cbor(bytes: &[u8]) -> Option<Self>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Attestation<S> {
    pub activation: u64,
    pub expires_at: Timestamp,
    pub statement: S,
}

impl<S: Attestable> Signable for Attestation<S> {
    const DOMAIN: &'static str = S::DOMAIN;
    const MAX_PAYLOAD_BYTES: usize = S::MAX_PAYLOAD_BYTES.saturating_add(32);

    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = minicbor::Encoder::new(Vec::new());
        buffer.array(3).and_then(|b| b.u64(self.activation)?.i64(self.expires_at.0)?.bytes(&self.statement.encode_cbor()))
            .expect("Vec write");
        buffer.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = minicbor::Decoder::new(bytes);
        if decoder.array().ok()? != Some(3) {
            return None;
        }
        let activation = decoder.u64().ok()?;
        let expires_at = Timestamp(decoder.i64().ok()?);
        let encoded = decoder.bytes().ok()?;
        if encoded.len() > S::MAX_PAYLOAD_BYTES || decoder.position() != bytes.len() {
            return None;
        }
        let statement = S::decode_cbor(encoded)?;
        Some(Self { activation, expires_at, statement })
    }
}

impl<S: Attestable> Signed<Attestation<S>> {
    pub fn verify_at(&self, root: &Root, now: Timestamp) -> rtdb_value::error::Result<Attestation<S>> {
        let RootRule::Single { key } = &root.definition.rule else {
            return Err(crate::signed::invalid());
        };
        if key.algorithm() != SignatureAlgorithm::Ed25519 {
            return Err(crate::signed::invalid());
        }
        let attestation = self.verify(key)?;
        if attestation.activation != root.version || now >= attestation.expires_at {
            return Err(crate::signed::invalid());
        }
        Ok(attestation)
    }
}

pub struct DueSigner {
    version: u64,
    key: Ed25519KeyPair,
    public_key: PublicKey,
}

impl DueSigner {
    pub fn new(version: u64, seed: &[u8; 32]) -> Self {
        let key = Ed25519KeyPair::from_seed_unchecked(seed).expect("a 32-byte Ed25519 seed");
        let public_key = PublicKey::from_raw(SignatureAlgorithm::Ed25519, key.public_key().as_ref())
            .expect("generated Ed25519 public key");
        Self { version, key, public_key }
    }

    pub fn version(&self) -> u64 { self.version }

    pub fn root(&self) -> Root {
        Root { version: self.version, definition: RootDefinition {
            maximum_scope: Scope::Pool,
            rule: RootRule::Single { key: self.public_key.clone() },
        }}
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: Timestamp) -> Option<Signed<Attestation<S>>> {
        let expires_at = Timestamp(now.0.checked_add(DUE_TICKET_MICROS)?);
        Signed::sign(&Attestation { activation: self.version, expires_at, statement }, self).ok()
    }

    pub fn issue(&self, cell: &str, pool: &str, database_id: [u8; 16], certificate: [u8; 32], now: Timestamp) -> Option<Chain> {
        let mut chain = Chain {
            cell: cell.into(), pool: pool.into(), root_id: DUE_ROOT_ID.into(), root_version: self.version,
            links: vec![Link {
                scope: Scope::DatabaseId { database_id }, expires_at_micros: now.0.checked_add(DUE_TICKET_MICROS)?,
                delegate: None, cnf: Some(Confirmation { thumbprint: URL_SAFE_NO_PAD.encode(certificate) }),
                signatures: Vec::new(),
            }],
        };
        let signed = self.key.sign(&chain.signing_bytes(0)?);
        chain.links[0].signatures.push(Signature { key_id: None, signature: signed.as_ref().to_vec() });
        Some(chain)
    }
}

impl Signer for DueSigner {
    fn sign(&self, message: &[u8]) -> rtdb_value::error::Result<Vec<u8>> {
        Ok(self.key.sign(message).as_ref().to_vec())
    }

    fn sign_cose(&self, message: &[u8]) -> rtdb_value::error::Result<[u8; 64]> {
        self.key.sign(message).as_ref().try_into()
            .map_err(|_| rtdb_value::error::Anomaly::fault("rtdb.identity/sign", "Could not produce a COSE signature"))
    }

    fn public_key(&self) -> &PublicKey {
        &self.public_key
    }
}

fn identity(value: &str) -> bool {
    (1..=128).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

#[cfg(test)]
mod tests;
