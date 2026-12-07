use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::Future,
};

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use minicbor::{Decoder, Encoder, encode};
use rtdb_crypto::{
    KeyDigest, PublicKey, SignatureAlgorithm, Signer,
    signed::{Signable, Signed},
};
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    key_range::{KeyRange, MAX_KEY_RANGE_BYTES},
    labels::LabelScope,
    names::{CellName, PoolName, RootId},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    rights::{Right, RightSet},
    rotation::Rotation,
};

pub trait RootRegisterRead: Send + Sync {
    fn current(&self) -> impl Future<Output = Result<RootSet>> + Send;
}

pub trait RootRotationFeed: Send + Sync {
    fn after(&self, position: u64) -> impl Future<Output = Result<Option<(u64, u64)>>> + Send;
}

pub trait SignerCustody: Send + Sync {
    fn stage(&self, version: u64) -> impl Future<Output = Result<PoolSigner>> + Send;
    fn open(&self, version: u64) -> impl Future<Output = Result<PoolSigner>> + Send;
}

pub const DUE_TICKET_MICROS: i64 = 30_000_000;
pub const MAX_DELEGATIONS: usize = 7;
pub const MAX_LINKS: usize = MAX_DELEGATIONS + 1;
pub const MAX_COVERAGE_RANGES: usize = 16;
pub const MAX_CHAIN_BYTES: usize = 16 * 1024;
pub(crate) const MAX_KEYS: usize = 32;
const MAX_ROOTS: usize = 32;
const MAX_LABELS: usize = 256;
const MAX_LABEL_BYTES: usize = 1024;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LabelCoverage {
    #[default]
    All,
    Only(LabelScope),
}

impl LabelCoverage {
    pub fn valid(&self) -> bool {
        match self {
            Self::All => true,
            Self::Only(scope) => {
                [&scope.read, &scope.write].into_iter().all(|labels| {
                    labels.len() <= MAX_LABELS
                        && labels.iter().all(|label| !label.is_empty() && label.len() <= MAX_LABEL_BYTES)
                })
            }
        }
    }

    pub fn contains(&self, narrower: &Self) -> bool {
        match (self, narrower) {
            (Self::All, _) => true,
            (Self::Only(_), Self::All) => false,
            (Self::Only(outer), Self::Only(inner)) => {
                inner.read.is_subset(&outer.read) && inner.write.is_subset(&outer.write)
            }
        }
    }

    pub fn scope(&self) -> Option<&LabelScope> {
        match self {
            Self::All => None,
            Self::Only(scope) => Some(scope),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Coverage {
    Pool,
    KeyRanges { ranges: Vec<KeyRange> },
    Database { id: [u8; 16], birth_key: Vec<u8>, labels: LabelCoverage },
}

impl Coverage {
    pub fn valid(&self) -> bool {
        match self {
            Self::Pool => true,
            Self::KeyRanges { ranges } => (1..=MAX_COVERAGE_RANGES).contains(&ranges.len()),
            Self::Database { id, birth_key, labels } => {
                *id != [0; 16]
                    && !birth_key.is_empty()
                    && birth_key.len() <= MAX_KEY_RANGE_BYTES
                    && labels.valid()
            }
        }
    }

    pub fn contains(&self, narrower: &Self) -> bool {
        match (self, narrower) {
            (Self::Pool, _) => true,
            (Self::KeyRanges { ranges }, Self::KeyRanges { ranges: inner }) => {
                inner.iter().all(|range| ranges.iter().any(|outer| outer.covers(range)))
            }
            (Self::KeyRanges { ranges }, Self::Database { birth_key, .. }) => {
                ranges.iter().any(|range| range.contains(birth_key))
            }
            (
                Self::Database { id, birth_key, labels },
                Self::Database { id: inner_id, birth_key: inner_key, labels: inner_labels },
            ) => id == inner_id && birth_key == inner_key && labels.contains(inner_labels),
            _ => false,
        }
    }

    pub fn admits(&self, target: AccessTarget<'_>) -> bool {
        match target {
            AccessTarget::Pool => matches!(self, Self::Pool),
            AccessTarget::PublicRoots => true,
            AccessTarget::Feed(requested) => match self {
                Self::Pool => true,
                Self::KeyRanges { ranges } => {
                    requested.iter().all(|range| ranges.iter().any(|outer| outer.covers(range)))
                }
                Self::Database { .. } => false,
            },
            AccessTarget::Database { id, birth_key, labels } => match self {
                Self::Pool => true,
                Self::KeyRanges { ranges } => ranges.iter().any(|range| range.contains(birth_key)),
                Self::Database { id: cid, birth_key: ck, labels: cl } => {
                    *cid == id && ck.as_slice() == birth_key && cl.contains(labels)
                }
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessTarget<'a> {
    Pool,
    PublicRoots,
    Feed(&'a [KeyRange]),
    Database { id: [u8; 16], birth_key: &'a [u8], labels: &'a LabelCoverage },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum RootRule {
    Single { key: PublicKey },
    Threshold { k: usize, keys: Vec<PublicKey> },
}

impl RootRule {
    pub fn valid(&self) -> bool {
        match self {
            Self::Single { .. } => true,
            Self::Threshold { k, keys } => {
                if *k == 0 || *k > keys.len() || keys.len() > MAX_KEYS {
                    return false;
                }
                let mut digests = BTreeSet::new();
                keys.iter().all(|key| digests.insert(key.digest()))
            }
        }
    }

    pub(crate) fn verify_cose<T: Signable + PartialEq>(&self, signatures: &[Signed<T>]) -> Option<T> {
        match self {
            Self::Single { key } => match signatures {
                [signed] => signed.verify(key).ok(),
                _ => None,
            },
            Self::Threshold { k, keys } => {
                if signatures.len() < *k || signatures.len() > keys.len() {
                    return None;
                }
                let mut seen = BTreeSet::new();
                let mut expected: Option<T> = None;
                for signed in signatures {
                    let mut matched = None;
                    for key in keys {
                        let digest = key.digest();
                        if seen.contains(&digest) {
                            continue;
                        }
                        if let Ok(value) = signed.verify(key) {
                            matched = Some((digest, value));
                            break;
                        }
                    }
                    let (digest, value) = matched?;
                    seen.insert(digest);
                    match &expected {
                        Some(prior) if *prior != value => return None,
                        None => expected = Some(value),
                        _ => {}
                    }
                }
                expected
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootCeiling {
    pub coverage: Coverage,
    pub rights: RightSet,
}

impl RootCeiling {
    pub fn valid(&self) -> bool {
        self.coverage.valid() && !self.rights.is_empty()
    }

    pub fn contains(&self, narrower: &Self) -> bool {
        self.coverage.contains(&narrower.coverage) && narrower.rights.is_subset_of(self.rights)
    }

    pub fn strictly_wider_than(&self, prior: &Self) -> bool {
        self.contains(prior) && self != prior
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Root {
    version: u64,
    ceiling: RootCeiling,
    rule: RootRule,
}

impl Root {
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn ceiling(&self) -> &RootCeiling {
        &self.ceiling
    }

    pub fn rule(&self) -> &RootRule {
        &self.rule
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolSignerSlot {
    version: u64,
    key: PublicKey,
}

impl PoolSignerSlot {
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn key(&self) -> &PublicKey {
        &self.key
    }

    pub fn ceiling(&self) -> RootCeiling {
        RootCeiling { coverage: Coverage::Pool, rights: PoolSigner::RIGHTS }
    }

    pub fn rule(&self) -> RootRule {
        RootRule::Single { key: self.key.clone() }
    }

    fn valid(&self) -> bool {
        self.version > 0 && self.key.algorithm() == SignatureAlgorithm::Ed25519
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RootRef {
    PoolSigner,
    Operator(RootId),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignerActivation(PoolSignerSlot);

impl SignerActivation {
    pub(crate) fn new(slot: PoolSignerSlot) -> Self {
        Self(slot)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootTransition {
    Register { id: RootId, ceiling: RootCeiling, rule: RootRule },
    Widen { id: RootId, ceiling: RootCeiling },
    Remove { id: RootId },
    Rotate { cell: CellName, pool: PoolName, rotation: Rotation },
    ActivateSigner(SignerActivation),
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RootSetWire", into = "RootSetWire")]
pub struct RootSet {
    version: u64,
    pool_signer: Option<PoolSignerSlot>,
    roots: BTreeMap<RootId, Root>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootSetWire {
    version: u64,
    pool_signer: Option<PoolSignerSlot>,
    roots: BTreeMap<RootId, Root>,
}

impl TryFrom<RootSetWire> for RootSet {
    type Error = Anomaly;

    fn try_from(wire: RootSetWire) -> Result<Self> {
        let set = Self { version: wire.version, pool_signer: wire.pool_signer, roots: wire.roots };
        if !set.valid() {
            return Err(invalid_transition());
        }
        Ok(set)
    }
}

impl From<RootSet> for RootSetWire {
    fn from(set: RootSet) -> Self {
        Self { version: set.version, pool_signer: set.pool_signer, roots: set.roots }
    }
}

impl RootSet {
    pub fn genesis() -> Self {
        Self::default()
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn pool_signer(&self) -> Option<&PoolSignerSlot> {
        self.pool_signer.as_ref()
    }

    pub fn root(&self, id: &RootId) -> Option<&Root> {
        self.roots.get(id)
    }

    pub fn roots(&self) -> &BTreeMap<RootId, Root> {
        &self.roots
    }

    pub fn valid(&self) -> bool {
        let signer_valid = self.pool_signer.as_ref().is_none_or(|slot| slot.valid() && slot.version <= self.version);
        signer_valid
            && self.roots.len() <= MAX_ROOTS
            && self.roots.values().all(|root| {
                root.version > 0 && root.version <= self.version && root.ceiling.valid() && root.rule.valid()
            })
    }

    pub fn apply(&self, transition: RootTransition) -> Result<Self> {
        let version = self.version.checked_add(1).ok_or_else(invalid_transition)?;
        let mut next = self.clone();
        next.version = version;
        match transition {
            RootTransition::Register { id, ceiling, rule } => {
                if self.roots.contains_key(&id) || !ceiling.valid() || !rule.valid() {
                    return Err(invalid_transition());
                }
                next.roots.insert(id, Root { version, ceiling, rule });
            }
            RootTransition::Widen { id, ceiling } => {
                let root = next.roots.get_mut(&id).ok_or_else(invalid_transition)?;
                if !ceiling.valid() || !ceiling.strictly_wider_than(&root.ceiling) {
                    return Err(invalid_transition());
                }
                root.ceiling = ceiling;
                root.version = version;
            }
            RootTransition::Remove { id } => {
                next.roots.remove(&id).ok_or_else(invalid_transition)?;
            }
            RootTransition::Rotate { cell, pool, rotation } => {
                if rotation.version != version {
                    return Err(invalid_transition());
                }
                let current = self.roots.get(&rotation.root_id).ok_or_else(invalid_transition)?;
                if rotation.ceiling != current.ceiling
                    || rotation.rule == current.rule
                    || !rotation.rule.valid()
                    || !rotation.authorized_by(&current.rule, &cell, &pool)
                {
                    return Err(invalid_transition());
                }
                next.roots.insert(
                    rotation.root_id,
                    Root { version, ceiling: rotation.ceiling, rule: rotation.rule },
                );
            }
            RootTransition::ActivateSigner(SignerActivation(slot)) => {
                if slot.version != version
                    || !slot.valid()
                    || self.pool_signer.as_ref().is_some_and(|prior| prior.key == slot.key)
                {
                    return Err(invalid_transition());
                }
                next.pool_signer = Some(slot);
            }
        }
        if !next.valid() {
            return Err(invalid_transition());
        }
        Ok(next)
    }

    fn resolve(&self, root: &RootRef) -> Option<(u64, RootCeiling, RootRule)> {
        match root {
            RootRef::PoolSigner => self.pool_signer.as_ref().map(|slot| (slot.version, slot.ceiling(), slot.rule())),
            RootRef::Operator(id) => self.roots.get(id).map(|root| (root.version, root.ceiling.clone(), root.rule.clone())),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Delegation {
    pub cell: CellName,
    pub pool: PoolName,
    pub root: RootRef,
    pub root_version: u64,
    pub parent_digest: [u8; 32],
    pub delegate: PublicKey,
    pub coverage: Coverage,
    pub rights: RightSet,
    pub expires_at: Timestamp,
}

impl Signable for Delegation {
    const DOMAIN: &'static str = "rtdb.trust/capability-delegation/v1";
    const MAX_PAYLOAD_BYTES: usize = 8 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        encoder.array(9).expect("Vec write");
        encoder.str(self.cell.as_str()).and_then(|e| e.str(self.pool.as_str())).expect("Vec write");
        encode_root_ref(&mut encoder, &self.root).expect("Vec write");
        encoder.u64(self.root_version)
            .and_then(|e| e.bytes(&self.parent_digest))
            .and_then(|e| e.bytes(self.delegate.spki()))
            .expect("Vec write");
        encode_coverage(&mut encoder, &self.coverage).expect("Vec write");
        encoder.u8(self.rights.bits()).and_then(|e| e.i64(self.expires_at.0)).expect("Vec write");
        encoder.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(9) {
            return None;
        }
        let cell = CellName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let pool = PoolName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let root = decode_root_ref(&mut decoder)?;
        let root_version = decoder.u64().ok()?;
        let parent_digest = decoder.bytes().ok()?.try_into().ok()?;
        let delegate = PublicKey::from_spki(decoder.bytes().ok()?).ok()?;
        let coverage = decode_coverage(&mut decoder)?;
        let rights = RightSet::from_bits(decoder.u8().ok()?)?;
        let expires_at = Timestamp(decoder.i64().ok()?);
        if decoder.position() != bytes.len() || root_version == 0 || !coverage.valid() || rights.is_empty() || expires_at.0 <= 0 {
            return None;
        }
        Some(Self { cell, pool, root, root_version, parent_digest, delegate, coverage, rights, expires_at })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Leaf {
    pub cell: CellName,
    pub pool: PoolName,
    pub root: RootRef,
    pub root_version: u64,
    pub parent_digest: [u8; 32],
    pub subject_key: KeyDigest,
    pub coverage: Coverage,
    pub rights: RightSet,
    pub expires_at: Timestamp,
}

impl Signable for Leaf {
    const DOMAIN: &'static str = "rtdb.trust/capability-leaf/v1";
    const MAX_PAYLOAD_BYTES: usize = 8 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        encoder.array(9).expect("Vec write");
        encoder.str(self.cell.as_str()).and_then(|e| e.str(self.pool.as_str())).expect("Vec write");
        encode_root_ref(&mut encoder, &self.root).expect("Vec write");
        encoder.u64(self.root_version)
            .and_then(|e| e.bytes(&self.parent_digest))
            .and_then(|e| e.bytes(&self.subject_key))
            .expect("Vec write");
        encode_coverage(&mut encoder, &self.coverage).expect("Vec write");
        encoder.u8(self.rights.bits()).and_then(|e| e.i64(self.expires_at.0)).expect("Vec write");
        encoder.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(9) {
            return None;
        }
        let cell = CellName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let pool = PoolName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let root = decode_root_ref(&mut decoder)?;
        let root_version = decoder.u64().ok()?;
        let parent_digest = decoder.bytes().ok()?.try_into().ok()?;
        let subject_key = decoder.bytes().ok()?.try_into().ok()?;
        let coverage = decode_coverage(&mut decoder)?;
        let rights = RightSet::from_bits(decoder.u8().ok()?)?;
        let expires_at = Timestamp(decoder.i64().ok()?);
        if decoder.position() != bytes.len() || root_version == 0 || !coverage.valid() || rights.is_empty() || expires_at.0 <= 0 {
            return None;
        }
        Some(Self { cell, pool, root, root_version, parent_digest, subject_key, coverage, rights, expires_at })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Chain {
    cell: CellName,
    pool: PoolName,
    root: RootRef,
    root_version: u64,
    delegations: Vec<Vec<Signed<Delegation>>>,
    leaf: Vec<Signed<Leaf>>,
}

impl Chain {
    pub fn single_leaf(
        cell: CellName, pool: PoolName, root: RootRef, root_version: u64, leaf: Vec<Signed<Leaf>>,
    ) -> Result<Self> {
        Self::new(cell, pool, root, root_version, Vec::new(), leaf)
    }

    pub fn new(
        cell: CellName,
        pool: PoolName,
        root: RootRef,
        root_version: u64,
        delegations: Vec<Vec<Signed<Delegation>>>,
        leaf: Vec<Signed<Leaf>>,
    ) -> Result<Self> {
        let chain = Self { cell, pool, root, root_version, delegations, leaf };
        if !chain.well_formed() {
            return Err(invalid_capability());
        }
        Ok(chain)
    }

    pub fn cell(&self) -> &CellName {
        &self.cell
    }

    pub fn pool(&self) -> &PoolName {
        &self.pool
    }

    pub fn root(&self) -> &RootRef {
        &self.root
    }

    pub fn root_version(&self) -> u64 {
        self.root_version
    }

    pub fn delegation_count(&self) -> usize {
        self.delegations.len()
    }

    fn well_formed(&self) -> bool {
        if self.root_version == 0 || self.delegations.len() > MAX_DELEGATIONS {
            return false;
        }
        for (index, signatures) in self.delegations.iter().enumerate() {
            let max = if index == 0 { MAX_KEYS } else { 1 };
            if signatures.is_empty() || signatures.len() > max {
                return false;
            }
        }
        let max_leaf = if self.delegations.is_empty() { MAX_KEYS } else { 1 };
        !self.leaf.is_empty() && self.leaf.len() <= max_leaf
    }

    pub fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        encoder.array(6).expect("Vec write");
        encoder.str(self.cell.as_str()).and_then(|e| e.str(self.pool.as_str())).expect("Vec write");
        encode_root_ref(&mut encoder, &self.root).expect("Vec write");
        encoder.u64(self.root_version).expect("Vec write");
        encoder.array(self.delegations.len() as u64).expect("Vec write");
        for link in &self.delegations {
            encode_link_bytes(&mut encoder, link.iter().map(Signed::as_bytes)).expect("Vec write");
        }
        encode_link_bytes(&mut encoder, self.leaf.iter().map(Signed::as_bytes)).expect("Vec write");
        encoder.into_writer()
    }

    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_CHAIN_BYTES {
            return Err(invalid_capability());
        }
        let parsed = (|| -> Option<Self> {
            let mut decoder = Decoder::new(bytes);
            if decoder.array().ok()? != Some(6) {
                return None;
            }
            let cell = CellName::try_from(decoder.str().ok()?.to_owned()).ok()?;
            let pool = PoolName::try_from(decoder.str().ok()?.to_owned()).ok()?;
            let root = decode_root_ref(&mut decoder)?;
            let root_version = decoder.u64().ok()?;
            let delegation_count = usize::try_from(decoder.array().ok()??).ok()?;
            if delegation_count > MAX_DELEGATIONS {
                return None;
            }
            let mut delegations = Vec::with_capacity(delegation_count);
            for index in 0..delegation_count {
                let max = if index == 0 { MAX_KEYS } else { 1 };
                let link_len = usize::try_from(decoder.array().ok()??).ok()?;
                if link_len == 0 || link_len > max {
                    return None;
                }
                let mut signatures = Vec::with_capacity(link_len);
                for _ in 0..link_len {
                    signatures.push(Signed::<Delegation>::from_bytes(decoder.bytes().ok()?).ok()?);
                }
                delegations.push(signatures);
            }
            let max_leaf = if delegations.is_empty() { MAX_KEYS } else { 1 };
            let leaf_len = usize::try_from(decoder.array().ok()??).ok()?;
            if leaf_len == 0 || leaf_len > max_leaf {
                return None;
            }
            let mut leaf = Vec::with_capacity(leaf_len);
            for _ in 0..leaf_len {
                leaf.push(Signed::<Leaf>::from_bytes(decoder.bytes().ok()?).ok()?);
            }
            if decoder.position() != bytes.len() {
                return None;
            }
            Self::new(cell, pool, root, root_version, delegations, leaf).ok()
        })()
        .ok_or_else(invalid_capability)?;
        if parsed.encode_cbor().as_slice() != bytes {
            return Err(invalid_capability());
        }
        Ok(parsed)
    }

    pub fn encode_base64url(&self) -> String {
        URL_SAFE_NO_PAD.encode(self.encode_cbor())
    }

    pub fn decode_base64url(text: &[u8]) -> Result<Self> {
        let raw = URL_SAFE_NO_PAD.decode(text).map_err(|_| invalid_capability())?;
        Self::decode_cbor(&raw)
    }

    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(self.encode_cbor()).into()
    }

    pub fn link_digest<T: Signable>(signatures: &[Signed<T>]) -> [u8; 32] {
        let mut encoder = Encoder::new(Vec::new());
        encode_link_bytes(&mut encoder, signatures.iter().map(Signed::as_bytes)).expect("Vec write");
        Sha256::digest(encoder.into_writer()).into()
    }

    pub fn verify(&self, roots: &RootSet, proved_key: KeyDigest, now: Timestamp) -> Result<Leaf> {
        if !self.well_formed() {
            return Err(invalid_capability());
        }
        let (observed_version, mut ceiling, root_rule) = roots.resolve(&self.root).ok_or_else(invalid_capability)?;
        if self.root_version != observed_version {
            return Err(invalid_capability());
        }
        let mut parent_digest = [0u8; 32];
        let mut expiry = i64::MAX;
        let mut delegate: Option<PublicKey> = None;

        for (index, signatures) in self.delegations.iter().enumerate() {
            let link = if index == 0 {
                root_rule.verify_cose(signatures).ok_or_else(invalid_capability)?
            } else {
                let key = delegate.as_ref().ok_or_else(invalid_capability)?;
                match signatures.as_slice() {
                    [signed] => signed.verify(key).map_err(|_| invalid_capability())?,
                    _ => return Err(invalid_capability()),
                }
            };
            if link.cell != self.cell
                || link.pool != self.pool
                || link.root != self.root
                || link.root_version != self.root_version
                || link.parent_digest != parent_digest
                || !ceiling.coverage.contains(&link.coverage)
                || !link.rights.is_subset_of(ceiling.rights)
                || link.expires_at.0 > expiry
                || link.expires_at.0 <= now.0
            {
                return Err(invalid_capability());
            }
            parent_digest = Self::link_digest(signatures);
            ceiling = RootCeiling { coverage: link.coverage, rights: link.rights };
            expiry = link.expires_at.0;
            delegate = Some(link.delegate);
        }

        let leaf = if self.delegations.is_empty() {
            root_rule.verify_cose(&self.leaf).ok_or_else(invalid_capability)?
        } else {
            let key = delegate.as_ref().ok_or_else(invalid_capability)?;
            match self.leaf.as_slice() {
                [signed] => signed.verify(key).map_err(|_| invalid_capability())?,
                _ => return Err(invalid_capability()),
            }
        };

        if leaf.cell != self.cell
            || leaf.pool != self.pool
            || leaf.root != self.root
            || leaf.root_version != self.root_version
            || leaf.parent_digest != parent_digest
            || leaf.subject_key != proved_key
            || !ceiling.coverage.contains(&leaf.coverage)
            || !leaf.rights.is_subset_of(ceiling.rights)
            || leaf.expires_at.0 > expiry
            || leaf.expires_at.0 <= now.0
        {
            return Err(invalid_capability());
        }

        if matches!(self.root, RootRef::PoolSigner)
            && (!self.delegations.is_empty()
                || !matches!(leaf.coverage, Coverage::Database { .. })
                || leaf.expires_at.0.saturating_sub(now.0) > DUE_TICKET_MICROS)
        {
            return Err(invalid_capability());
        }

        Ok(leaf)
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
        let mut buffer = Encoder::new(Vec::new());
        buffer
            .array(3)
            .and_then(|b| b.u64(self.activation)?.i64(self.expires_at.0)?.bytes(&self.statement.encode_cbor()))
            .expect("Vec write");
        buffer.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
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

impl<S: Attestable> Attestation<S> {
    pub fn verify_at(signed: &Signed<Self>, slot: &PoolSignerSlot, now: Timestamp) -> Result<Self> {
        if !slot.valid() {
            return Err(invalid_attestation());
        }
        let attestation = signed.verify(slot.key())?;
        if attestation.activation != slot.version() || now >= attestation.expires_at {
            return Err(invalid_attestation());
        }
        Ok(attestation)
    }
}

pub struct PoolSigner {
    version: u64,
    key: Ed25519KeyPair,
    public_key: PublicKey,
}

impl PoolSigner {
    pub const RIGHTS: RightSet = RightSet::only(Right::Read)
        .with(Right::Write)
        .with(Right::ReadPublicRoots);

    pub fn new(version: u64, seed: &[u8; 32]) -> Self {
        let key = Ed25519KeyPair::from_seed_unchecked(seed).expect("a 32-byte Ed25519 seed");
        let public_key = PublicKey::from_raw(SignatureAlgorithm::Ed25519, key.public_key().as_ref())
            .expect("generated Ed25519 public key");
        Self { version, key, public_key }
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn slot(&self) -> PoolSignerSlot {
        PoolSignerSlot { version: self.version, key: self.public_key.clone() }
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: Timestamp) -> Option<Signed<Attestation<S>>> {
        let expires_at = Timestamp(now.0.checked_add(DUE_TICKET_MICROS)?);
        Signed::sign(&Attestation { activation: self.version, expires_at, statement }, self).ok()
    }

    pub fn issue(
        &self,
        cell: &CellName,
        pool: &PoolName,
        database_id: [u8; 16],
        birth_key: Vec<u8>,
        subject_key: KeyDigest,
        now: Timestamp,
    ) -> Result<Chain> {
        let expires_at = Timestamp(now.0.checked_add(DUE_TICKET_MICROS).ok_or_else(invalid_capability)?);
        let leaf = Leaf {
            cell: cell.clone(),
            pool: pool.clone(),
            root: RootRef::PoolSigner,
            root_version: self.version,
            parent_digest: [0; 32],
            subject_key,
            coverage: Coverage::Database { id: database_id, birth_key, labels: LabelCoverage::All },
            rights: Self::RIGHTS,
            expires_at,
        };
        let signed = Signed::sign(&leaf, self)?;
        Chain::single_leaf(cell.clone(), pool.clone(), RootRef::PoolSigner, self.version, vec![signed])
    }
}

impl Signer for PoolSigner {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
        Ok(self.key.sign(message).as_ref().to_vec())
    }

    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
        self.key
            .sign(message)
            .as_ref()
            .try_into()
            .map_err(|_| Anomaly::fault("rtdb.identity/sign", "Could not produce a COSE signature"))
    }

    fn public_key(&self) -> &PublicKey {
        &self.public_key
    }
}

fn encode_link_bytes<'a>(
    encoder: &mut Encoder<Vec<u8>>,
    signatures: impl ExactSizeIterator<Item = &'a [u8]>,
) -> std::result::Result<(), encode::Error<Infallible>> {
    encoder.array(signatures.len() as u64)?;
    for bytes in signatures {
        encoder.bytes(bytes)?;
    }
    Ok(())
}

pub(crate) fn encode_root_ref(
    encoder: &mut Encoder<Vec<u8>>,
    root: &RootRef,
) -> std::result::Result<(), encode::Error<Infallible>> {
    match root {
        RootRef::PoolSigner => {
            encoder.array(1)?.u8(0)?;
        }
        RootRef::Operator(id) => {
            encoder.array(2)?.u8(1)?.str(id.as_str())?;
        }
    }
    Ok(())
}

pub(crate) fn decode_root_ref(decoder: &mut Decoder<'_>) -> Option<RootRef> {
    let count = decoder.array().ok()??;
    match (decoder.u8().ok()?, count) {
        (0, 1) => Some(RootRef::PoolSigner),
        (1, 2) => Some(RootRef::Operator(RootId::try_from(decoder.str().ok()?.to_owned()).ok()?)),
        _ => None,
    }
}

pub(crate) fn encode_label_coverage(
    encoder: &mut Encoder<Vec<u8>>,
    labels: &LabelCoverage,
) -> std::result::Result<(), encode::Error<Infallible>> {
    match labels {
        LabelCoverage::All => {
            encoder.array(1)?.u8(0)?;
        }
        LabelCoverage::Only(scope) => {
            encoder.array(3)?.u8(1)?;
            encoder.array(scope.read.len() as u64)?;
            for label in &scope.read {
                encoder.bytes(label)?;
            }
            encoder.array(scope.write.len() as u64)?;
            for label in &scope.write {
                encoder.bytes(label)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn decode_label_coverage(decoder: &mut Decoder<'_>) -> Option<LabelCoverage> {
    let count = decoder.array().ok()??;
    match (decoder.u8().ok()?, count) {
        (0, 1) => Some(LabelCoverage::All),
        (1, 3) => {
            let read = decode_label_set(decoder)?;
            let write = decode_label_set(decoder)?;
            let labels = LabelCoverage::Only(LabelScope { read, write });
            labels.valid().then_some(labels)
        }
        _ => None,
    }
}

fn decode_label_set(decoder: &mut Decoder<'_>) -> Option<BTreeSet<Vec<u8>>> {
    let len = usize::try_from(decoder.array().ok()??).ok()?;
    if len > MAX_LABELS {
        return None;
    }
    let mut set = BTreeSet::new();
    let mut previous: Option<Vec<u8>> = None;
    for _ in 0..len {
        let label = decoder.bytes().ok()?.to_vec();
        if label.is_empty() || label.len() > MAX_LABEL_BYTES {
            return None;
        }
        if previous.as_ref().is_some_and(|prior| prior.as_slice() >= label.as_slice()) {
            return None;
        }
        previous = Some(label.clone());
        set.insert(label);
    }
    Some(set)
}

pub(crate) fn encode_coverage(
    encoder: &mut Encoder<Vec<u8>>,
    coverage: &Coverage,
) -> std::result::Result<(), encode::Error<Infallible>> {
    match coverage {
        Coverage::Pool => {
            encoder.array(1)?.u8(0)?;
        }
        Coverage::KeyRanges { ranges } => {
            encoder.array(2)?.u8(1)?.array(ranges.len() as u64)?;
            for range in ranges {
                match range.end() {
                    Some(end) => {
                        encoder.array(2)?.bytes(range.start())?.bytes(end)?;
                    }
                    None => {
                        encoder.array(1)?.bytes(range.start())?;
                    }
                }
            }
        }
        Coverage::Database { id, birth_key, labels } => {
            encoder.array(4)?.u8(2)?.bytes(id)?.bytes(birth_key)?;
            encode_label_coverage(encoder, labels)?;
        }
    }
    Ok(())
}

pub(crate) fn decode_coverage(decoder: &mut Decoder<'_>) -> Option<Coverage> {
    let count = decoder.array().ok()??;
    match (decoder.u8().ok()?, count) {
        (0, 1) => Some(Coverage::Pool),
        (1, 2) => {
            let len = usize::try_from(decoder.array().ok()??).ok()?;
            if !(1..=MAX_COVERAGE_RANGES).contains(&len) {
                return None;
            }
            let mut ranges = Vec::with_capacity(len);
            for _ in 0..len {
                let bounds = decoder.array().ok()??;
                let start = decoder.bytes().ok()?.to_vec();
                let end = match bounds {
                    1 => None,
                    2 => Some(decoder.bytes().ok()?.to_vec()),
                    _ => return None,
                };
                ranges.push(KeyRange::new(start, end).ok()?);
            }
            Some(Coverage::KeyRanges { ranges })
        }
        (2, 4) => {
            let id = decoder.bytes().ok()?.try_into().ok()?;
            let birth_key = decoder.bytes().ok()?.to_vec();
            let labels = decode_label_coverage(decoder)?;
            let coverage = Coverage::Database { id, birth_key, labels };
            coverage.valid().then_some(coverage)
        }
        _ => None,
    }
}

pub(crate) fn encode_ceiling(
    encoder: &mut Encoder<Vec<u8>>,
    ceiling: &RootCeiling,
) -> std::result::Result<(), encode::Error<Infallible>> {
    encoder.array(2)?;
    encode_coverage(encoder, &ceiling.coverage)?;
    encoder.u8(ceiling.rights.bits())?;
    Ok(())
}

pub(crate) fn decode_ceiling(decoder: &mut Decoder<'_>) -> Option<RootCeiling> {
    if decoder.array().ok()? != Some(2) {
        return None;
    }
    let coverage = decode_coverage(decoder)?;
    let rights = RightSet::from_bits(decoder.u8().ok()?)?;
    let ceiling = RootCeiling { coverage, rights };
    ceiling.valid().then_some(ceiling)
}

pub(crate) fn encode_rule(
    encoder: &mut Encoder<Vec<u8>>,
    rule: &RootRule,
) -> std::result::Result<(), encode::Error<Infallible>> {
    match rule {
        RootRule::Single { key } => {
            encoder.array(2)?.u8(0)?.bytes(key.spki())?;
        }
        RootRule::Threshold { k, keys } => {
            encoder.array(3)?.u8(1)?.u64(*k as u64)?.array(keys.len() as u64)?;
            for key in keys {
                encoder.bytes(key.spki())?;
            }
        }
    }
    Ok(())
}

pub(crate) fn decode_rule(decoder: &mut Decoder<'_>) -> Option<RootRule> {
    let count = decoder.array().ok()??;
    match (decoder.u8().ok()?, count) {
        (0, 2) => Some(RootRule::Single { key: PublicKey::from_spki(decoder.bytes().ok()?).ok()? }),
        (1, 3) => {
            let k = usize::try_from(decoder.u64().ok()?).ok()?;
            let key_count = usize::try_from(decoder.array().ok()??).ok()?;
            if key_count > MAX_KEYS {
                return None;
            }
            let mut keys = Vec::with_capacity(key_count);
            for _ in 0..key_count {
                keys.push(PublicKey::from_spki(decoder.bytes().ok()?).ok()?);
            }
            let rule = RootRule::Threshold { k, keys };
            rule.valid().then_some(rule)
        }
        _ => None,
    }
}

fn invalid_transition() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.cell/grant-root-change",
        "The requested grant root change is not authorized at the current version",
    )
}

fn invalid_capability() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.auth/workload-grant",
        "The capability chain is invalid",
    )
}

fn invalid_attestation() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.identity/signature",
        "Invalid pool signer attestation",
    )
}

#[cfg(test)]
mod tests;
