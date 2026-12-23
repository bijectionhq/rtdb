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
    signed::{Signable, Signed, SigningDomain},
};
use rtdb_value::{error::{Anomaly, Result}, key_range::{KeyRange, MAX_KEY_RANGE_BYTES}, labels::{BoundAuthority, DecisionVisibility, LabelScope, ReaderScope, RowAnswers, WriteLabels}, timestamp::Timestamp};
use rtdb_domain::admission::{AuthorityPosition};
use rtdb_domain::{
    names::{CellName, PoolName, RootId},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    access::{ASSIGNMENT_ROOT, Access},
    rights::{Right, RightSet},
    rotation::Rotation,
};

/// The read half of the registers one pool's nodes admit under: the cell's grant roots and the pool's own signer.
pub trait RootRegisterRead: Send + Sync {
    fn current(&self) -> impl Future<Output = Result<PoolRoots>> + Send;
}

pub trait SignerCustody: Send + Sync {
    fn stage(&self, version: u64) -> impl Future<Output = Result<PoolSigner>> + Send;
    fn open(&self, version: u64) -> impl Future<Output = Result<PoolSigner>> + Send;
}

pub const DUE_TICKET_MICROS: i64 = 30_000_000;
/// The longest a chain's leaf may live past the instant it is admitted: a leaf is minted per use.
pub const MAX_LEAF_MICROS: i64 = 300_000_000;
pub const MAX_DELEGATIONS: usize = 7;
pub const MAX_LINKS: usize = MAX_DELEGATIONS + 1;
pub const MAX_COVERAGE_RANGES: usize = 16;
pub const MAX_CHAIN_BYTES: usize = 16 * 1024;
/// The most keys a threshold rule names, and so the most signatures a root-signed link carries.
pub const MAX_KEYS: usize = 32;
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
    /// Effective visibility on an admitted database. Label coverage cannot substitute for ReadProtected.
    pub fn reader_scope(&self, rights: RightSet) -> ReaderScope {
        if !rights.contains(Right::ReadProtected) {
            return ReaderScope::PublicOnly;
        }
        match self {
            Self::All => ReaderScope::Unrestricted,
            Self::Only(labels) => ReaderScope::scoped(labels.clone()),
        }
    }

    pub fn decision_visibility(&self, rights: RightSet) -> DecisionVisibility {
        let write = rights.contains(Right::Write);
        let writes = match (write, self) {
            (true, Self::All) => WriteLabels::All,
            (true, Self::Only(labels)) => WriteLabels::Only(labels.write.clone()),
            (false, _) => WriteLabels::Only(Default::default()),
        };
        self.reader_scope(rights).for_decision().with_write_labels(writes)
            .with_bound_authority(if write { BoundAuthority::Write } else { BoundAuthority::None })
            .with_row_answers(if rights.contains(Right::Read) { RowAnswers::Given } else { RowAnswers::Refused })
    }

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
    /// Every database of the cell, in whichever of its pools serves it, and every pool-wide target.
    Cell,
    KeyRanges { ranges: Vec<KeyRange> },
    Database { id: [u8; 16], birth_key: Vec<u8>, labels: LabelCoverage },
}

impl Coverage {
    pub fn valid(&self) -> bool {
        match self {
            Self::Cell => true,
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
            (Self::Cell, _) => true,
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

    pub(crate) fn reach(&self) -> crate::access::Reach {
        match self {
            Self::Cell => crate::access::Reach::Cell,
            Self::KeyRanges { .. } => crate::access::Reach::Range,
            Self::Database { .. } => crate::access::Reach::Database,
        }
    }

    pub fn admits(&self, target: AccessTarget<'_>) -> bool {
        match target {
            AccessTarget::Pool | AccessTarget::Cell => matches!(self, Self::Cell),
            AccessTarget::Feed(requested) => match self {
                Self::Cell => true,
                Self::KeyRanges { ranges } => {
                    requested.iter().all(|range| ranges.iter().any(|outer| outer.covers(range)))
                }
                Self::Database { .. } => false,
            },
            AccessTarget::Database { id, birth_key, labels } => match self {
                Self::Cell => true,
                Self::KeyRanges { ranges } => ranges.iter().any(|range| range.contains(birth_key)),
                Self::Database { id: cid, birth_key: ck, labels: cl } => {
                    *cid == id && ck.as_slice() == birth_key && cl.contains(labels)
                }
            },
            AccessTarget::FeedOf { id, birth_key } => {
                self.admits(AccessTarget::Database { id, birth_key, labels: &LabelCoverage::All })
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessTarget<'a> {
    /// A pool-wide act at the pool that serves it.
    Pool,
    /// A cell-wide read any pool of the cell serves: the cell's route register and its journal, which name every
    /// database of the cell. Only whole-cell coverage admits it.
    Cell,
    Feed(&'a [KeyRange]),
    Database { id: [u8; 16], birth_key: &'a [u8], labels: &'a LabelCoverage },
    /// One database's changes delivered by a pool feed: covered as the database is, admitted to feed rights.
    FeedOf { id: [u8; 16], birth_key: &'a [u8] },
}

/// A root's signature rule over the links and rotations it signs: one key under `Single`, or any `k` distinct keys of
/// a `Threshold` rule's `n`. Every rule is valid by construction.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum RootRule {
    Single { key: PublicKey },
    Threshold(ThresholdRule),
}

impl RootRule {
    /// The one content `signed` carries when its signatures satisfy this rule: exactly one signature by the key of a
    /// `Single` rule, or between `k` and `n` signatures by distinct keys of a `Threshold` rule, all over the same
    /// canonical content.
    pub(crate) fn verify<T: Signable + PartialEq>(&self, signed: &RootSigned<T>) -> Option<T> {
        match self {
            Self::Single { key } => match signed.signatures() {
                [one] => one.verify(key).ok(),
                _ => None,
            },
            Self::Threshold(rule) => rule.verify(signed.signatures()),
        }
    }
}

/// A k-of-n rule: `2 <= n <= MAX_KEYS` distinct keys, held in ascending SPKI order, of which `1 <= k <= n` must sign.
/// One key is the `Single` rule, so a threshold rule always names at least two.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ThresholdWire", into = "ThresholdWire")]
pub struct ThresholdRule {
    k: usize,
    keys: Vec<PublicKey>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ThresholdWire {
    k: usize,
    keys: Vec<PublicKey>,
}

impl TryFrom<ThresholdWire> for ThresholdRule {
    type Error = Anomaly;

    fn try_from(wire: ThresholdWire) -> Result<Self> {
        Self::new(wire.k, wire.keys)
    }
}

impl From<ThresholdRule> for ThresholdWire {
    fn from(rule: ThresholdRule) -> Self {
        Self { k: rule.k, keys: rule.keys }
    }
}

impl ThresholdRule {
    pub fn new(k: usize, mut keys: Vec<PublicKey>) -> Result<Self> {
        keys.sort_by(|a, b| a.spki().cmp(b.spki()));
        let distinct = keys.is_sorted_by(|left, right| left.digest() != right.digest());
        if !(2..=MAX_KEYS).contains(&keys.len()) || k == 0 || k > keys.len() || !distinct {
            return Err(invalid_transition());
        }
        Ok(Self { k, keys })
    }

    pub fn k(&self) -> usize {
        self.k
    }

    pub fn keys(&self) -> &[PublicKey] {
        &self.keys
    }

    /// The content at least `k` and at most `n` signatures carry, each by a distinct key of the rule.
    /// A second signature by a key that already signed is refused, as is a signature by no key of the rule, or one
    /// over different content.
    fn verify<T: Signable + PartialEq>(&self, signatures: &[Signed<T>]) -> Option<T> {
        if signatures.len() < self.k || signatures.len() > self.keys.len() {
            return None;
        }
        let mut signers = BTreeSet::new();
        let mut content: Option<T> = None;
        for signed in signatures {
            let (signer, value) = self
                .keys
                .iter()
                .enumerate()
                .find_map(|(index, key)| signed.verify(key).ok().map(|value| (index, value)))?;
            if !signers.insert(signer) {
                return None;
            }
            match &content {
                Some(prior) if *prior != value => return None,
                Some(_) => {}
                None => content = Some(value),
            }
        }
        content
    }
}

/// A value its root's rule signs: a chain's first link or a rotation statement.
/// One COSE_Sign1 under a `Single` root; under a `Threshold` root, between `k` and `n` of them over the same canonical
/// content. The signatures are held in ascending byte order with no two equal, so one set has one encoding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootSigned<T: Signable> {
    signatures: Vec<Signed<T>>,
}

impl<T: Signable> From<Signed<T>> for RootSigned<T> {
    fn from(signed: Signed<T>) -> Self {
        Self { signatures: vec![signed] }
    }
}

impl<T: Signable> RootSigned<T> {
    pub fn new(mut signatures: Vec<Signed<T>>) -> Result<Self> {
        signatures.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        let repeated = !signatures.is_sorted_by(|left, right| left != right);
        if signatures.is_empty() || signatures.len() > MAX_KEYS || repeated {
            return Err(invalid_capability());
        }
        Ok(Self { signatures })
    }

    pub fn signatures(&self) -> &[Signed<T>] {
        &self.signatures
    }

    fn unverified_payload(&self) -> Result<T>
    where
        T: PartialEq,
    {
        let (first, rest) = self.signatures.split_first().ok_or_else(invalid_capability)?;
        let payload = first.unverified_payload().map_err(|_| invalid_capability())?;
        for signed in rest {
            if signed.unverified_payload().map_err(|_| invalid_capability())? != payload {
                return Err(invalid_capability());
            }
        }
        Ok(payload)
    }

    /// One signature encodes as its COSE_Sign1 bytes, the single-key form; several as an array of them.
    fn encode(&self, encoder: &mut Encoder<Vec<u8>>) -> std::result::Result<(), encode::Error<Infallible>> {
        match self.signatures.as_slice() {
            [one] => {
                encoder.bytes(one.as_bytes())?;
            }
            several => {
                encoder.array(several.len() as u64)?;
                for signed in several {
                    encoder.bytes(signed.as_bytes())?;
                }
            }
        }
        Ok(())
    }

    /// Decodes the canonical form only: an array holds at least two signatures, in strictly ascending byte order.
    fn decode(decoder: &mut Decoder<'_>) -> Option<Self> {
        if decoder.datatype().ok()? == minicbor::data::Type::Bytes {
            return Some(Signed::<T>::from_bytes(decoder.bytes().ok()?).ok()?.into());
        }
        let count = usize::try_from(decoder.array().ok()??).ok()?;
        if !(2..=MAX_KEYS).contains(&count) {
            return None;
        }
        let mut signatures: Vec<Signed<T>> = Vec::with_capacity(count);
        for _ in 0..count {
            let signed = Signed::<T>::from_bytes(decoder.bytes().ok()?).ok()?;
            if signatures.last().is_some_and(|prior| prior.as_bytes() >= signed.as_bytes()) {
                return None;
            }
            signatures.push(signed);
        }
        Some(Self { signatures })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootCeiling {
    pub pool_ceiling: PoolCeiling,
    pub coverage: Coverage,
    pub rights: RightSet,
}

impl RootCeiling {
    pub fn valid(&self) -> bool {
        self.coverage.valid() && !self.rights.is_empty()
    }

    pub fn contains(&self, narrower: &Self) -> bool {
        self.pool_ceiling.contains(&narrower.pool_ceiling)
            && self.coverage.contains(&narrower.coverage) && narrower.rights.is_subset_of(self.rights)
    }

    pub fn strictly_wider_than(&self, prior: &Self) -> bool {
        self.contains(prior) && self != prior
    }
}

/// A separate ceiling on logical serving pools, independent of database and feed coverage.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PoolCeiling {
    CellWide,
    Pools { pools: NonemptyPools },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<PoolName>", into = "Vec<PoolName>")]
pub struct NonemptyPools(Vec<PoolName>);

impl TryFrom<Vec<PoolName>> for NonemptyPools {
    type Error = Anomaly;

    fn try_from(mut pools: Vec<PoolName>) -> Result<Self> {
        pools.sort_unstable();
        if pools.is_empty() || !pools.is_sorted_by(|left, right| left < right) {
            return Err(invalid_capability());
        }
        Ok(Self(pools))
    }
}

impl From<NonemptyPools> for Vec<PoolName> {
    fn from(pools: NonemptyPools) -> Self { pools.0 }
}

impl PoolCeiling {
    pub fn only(pool: PoolName) -> Self {
        Self::Pools { pools: NonemptyPools(vec![pool]) }
    }

    pub fn admits(&self, pool: &PoolName) -> bool {
        match self {
            Self::CellWide => true,
            Self::Pools { pools } => pools.0.binary_search(pool).is_ok(),
        }
    }

    pub fn contains(&self, child: &Self) -> bool {
        match (self, child) {
            (Self::CellWide, _) => true,
            (Self::Pools { .. }, Self::CellWide) => false,
            (Self::Pools { .. }, Self::Pools { pools }) => pools.0.iter().all(|pool| self.admits(pool)),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Root {
    version: u64,
    ceiling: RootCeiling,
    rule: RootRule,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rotated_from: Option<RotationPredecessor>,
}

/// The preceding rule can authenticate a replay of the installed transition only.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RotationPredecessor {
    version: u64,
    rule: RootRule,
}

pub(crate) enum RotationDecision {
    Publish(RootSet),
    Replay(u64),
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

    /// The signer's ceiling in its authenticated logical pool.
    fn ceiling(&self, pool: PoolName) -> RootCeiling {
        RootCeiling { pool_ceiling: PoolCeiling::only(pool), coverage: Coverage::Cell, rights: PoolSigner::RIGHTS }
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
    /// The named pool's own signer: its chains admit only in that pool.
    PoolSigner { pool: PoolName },
    /// A root of the cell's grant root set: its chains admit in every pool of the cell.
    Operator(RootId),
}

impl RootRef {
    pub(crate) fn refused(&self, error: Anomaly, version: u64, current_version: Option<u64>) -> Anomaly {
        let (id, pool) = match self {
            Self::Operator(id) => (id.as_str(), None),
            Self::PoolSigner { pool } => ("pool-signer", Some(pool.as_str())),
        };
        error.with_rejected_grant_root(rtdb_value::error::RejectedGrantRoot { id, version, current_version, pool })
    }
}

/// A pool signer key staged in custody and re-opened from it, which only `TrustRootAdmin` constructs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignerActivation(PoolSignerSlot);

impl SignerActivation {
    pub(crate) fn new(slot: PoolSignerSlot) -> Self {
        Self(slot)
    }

    /// The slot this activation installs after `prior`: the next activation version, under a key `prior` does not hold.
    pub fn after(self, prior: Option<&PoolSignerSlot>) -> Result<PoolSignerSlot> {
        let Self(slot) = self;
        let expected = prior.map_or(Some(1), |prior| prior.version.checked_add(1));
        if Some(slot.version) != expected || !slot.valid() || prior.is_some_and(|prior| prior.key == slot.key) {
            return Err(invalid_transition());
        }
        Ok(slot)
    }
}

impl PoolSignerSlot {
    /// A slot as its pool's register holds it: valid, or refused.
    pub fn checked(self) -> Result<Self> {
        if self.valid() { Ok(self) } else { Err(invalid_transition()) }
    }
}

/// One edit of the cell's grant root set.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootTransition {
    Register { id: RootId, ceiling: RootCeiling, rule: RootRule },
    Widen { id: RootId, ceiling: RootCeiling },
    Remove { id: RootId },
}

/// The cell's grant root set: every root a chain of any pool of the cell may name, registered once for the cell and
/// rotated in-band, the latest ordered revision of the cell's configured access policy, and every terminal principal
/// revocation Control has accepted, so that data hosts observe them in the snapshot they already read. A pool's own
/// signer is not in it.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RootSetWire", into = "RootSetWire")]
pub struct RootSet {
    version: u64,
    roots: BTreeMap<RootId, Root>,
    configured_policy: Option<PolicyRevision>,
    revocations: Vec<rtdb_domain::principal_revocation::TerminalPrincipalRevocation>,
}

/// The digest of the cell's effective configured access policy and the root-set version that recorded it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyRevision {
    digest: [u8; 32],
    version: u64,
}

impl PolicyRevision {
    pub fn digest(&self) -> &[u8; 32] { &self.digest }

    pub fn version(&self) -> u64 { self.version }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootSetWire {
    version: u64,
    roots: BTreeMap<RootId, Root>,
    configured_policy: Option<PolicyRevision>,
    revocations: Vec<rtdb_domain::principal_revocation::TerminalPrincipalRevocation>,
}

impl TryFrom<RootSetWire> for RootSet {
    type Error = Anomaly;

    fn try_from(wire: RootSetWire) -> Result<Self> {
        let set = Self { version: wire.version, roots: wire.roots, configured_policy: wire.configured_policy, revocations: wire.revocations };
        if !set.valid() {
            return Err(invalid_transition());
        }
        Ok(set)
    }
}

impl From<RootSet> for RootSetWire {
    fn from(set: RootSet) -> Self {
        Self { version: set.version, roots: set.roots, configured_policy: set.configured_policy, revocations: set.revocations }
    }
}

impl RootSet {
    pub fn genesis() -> Self {
        Self::default()
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn root(&self, id: &RootId) -> Option<&Root> {
        self.roots.get(id)
    }

    pub fn roots(&self) -> &BTreeMap<RootId, Root> {
        &self.roots
    }

    /// The latest recorded revision of the cell's configured access policy.
    pub fn configured_policy(&self) -> Option<&PolicyRevision> {
        self.configured_policy.as_ref()
    }

    /// The successor that records `digest` as the cell's configured access policy at the next version. Recording the
    /// policy already current is refused, so each revision is created once.
    pub fn record_policy(&self, digest: [u8; 32]) -> Result<Self> {
        if digest == [0; 32] || self.configured_policy.is_some_and(|current| current.digest == digest) {
            return Err(invalid_transition());
        }
        let version = rtdb_value::counter::next_u64(self.version, invalid_transition)?;
        let next = Self { version, configured_policy: Some(PolicyRevision { digest, version }), ..self.clone() };
        if !next.valid() {
            return Err(invalid_transition());
        }
        Ok(next)
    }

    /// Every terminal principal revocation Control accepted, in canonical principal order.
    pub fn revocations(&self) -> &[rtdb_domain::principal_revocation::TerminalPrincipalRevocation] {
        &self.revocations
    }

    /// The successor that carries every row of Control's accepted terminal revocation snapshot `accepted` at the next
    /// version. Rows are never removed or replaced, and a snapshot that adds nothing is refused, so each carried row
    /// is recorded once.
    pub fn record_revocations(&self, accepted: &rtdb_domain::principal_revocation::PrincipalRevocations) -> Result<Self> {
        let mut carried = rtdb_domain::principal_revocation::PrincipalRevocations::empty(accepted.cell().to_owned());
        for row in &self.revocations {
            carried.observe(row.clone())?;
        }
        if carried.delta(accepted)?.is_empty() {
            return Err(invalid_transition());
        }
        for row in accepted.rows() {
            carried.observe(row.clone())?;
        }
        let version = rtdb_value::counter::next_u64(self.version, invalid_transition)?;
        let next = Self { version, revocations: carried.rows().cloned().collect(), ..self.clone() };
        if !next.valid() {
            return Err(invalid_transition());
        }
        Ok(next)
    }

    pub fn valid(&self) -> bool {
        self.revocations.is_sorted_by(|left, right| left.principal() < right.principal() && left.cell() == right.cell())
            && self.revocations.iter().all(|row| !row.revocation_id().is_nil())
            && self.configured_policy.is_none_or(|policy| policy.digest != [0; 32] && policy.version > 0 && policy.version <= self.version)
            && self.roots.len() <= MAX_ROOTS
            && self.roots.iter().all(|(id, root)| {
                root.version > 0
                    && root.version <= self.version
                    && root.rotated_from.as_ref().is_none_or(|prior| {
                        prior.version > 0 && prior.version < root.version && prior.rule != root.rule
                    })
                    && root.ceiling.valid()
                    && (id.as_str() != ASSIGNMENT_ROOT || root.ceiling.coverage == Coverage::Cell)
            })
    }

    pub fn apply(&self, transition: RootTransition) -> Result<Self> {
        let version = rtdb_value::counter::next_u64(self.version, invalid_transition)?;
        let mut next = self.clone();
        next.version = version;
        match transition {
            RootTransition::Register { id, ceiling, rule } => {
                if self.roots.contains_key(&id) || !ceiling.valid() {
                    return Err(invalid_transition());
                }
                next.roots.insert(id, Root { version, ceiling, rule, rotated_from: None });
            }
            RootTransition::Widen { id, ceiling } => {
                let root = next.roots.get_mut(&id).ok_or_else(invalid_transition)?;
                if !ceiling.valid() || !ceiling.strictly_wider_than(&root.ceiling) {
                    return Err(invalid_transition());
                }
                root.ceiling = ceiling;
                root.version = version;
                root.rotated_from = None;
            }
            RootTransition::Remove { id } => {
                next.roots.remove(&id).ok_or_else(invalid_transition)?;
            }
        }
        if !next.valid() {
            return Err(invalid_transition());
        }
        Ok(next)
    }

    pub(crate) fn rotate(&self, cell: &CellName, rotation: &Rotation) -> Result<RotationDecision> {
        let current = self.root(&rotation.root_id);
        let stale = || {
            let error = Anomaly::from_code(crate::errors::ROOT_ROTATION_STALE, "The grant root has changed");
            match current {
                Some(root) => error.with_context("current-root-version", root.version.into()),
                None => error,
            }
        };
        let invalid = || Anomaly::from_code(
            crate::errors::ROOT_ROTATION_SIGNATURES, "The grant root's rule did not authorize the rotation",
        );
        let current = current.ok_or_else(&stale)?;
        if let Some(prior) = &current.rotated_from
            && rotation.from_version == prior.version
            && rotation.ceiling == current.ceiling
            && rotation.rule == current.rule
        {
            if !rotation.authorized_by(&prior.rule, cell) {
                return Err(invalid());
            }
            return Ok(RotationDecision::Replay(current.version));
        }
        if rotation.from_version != current.version {
            return Err(stale());
        }
        if rotation.ceiling != current.ceiling || rotation.rule == current.rule
            || !rotation.authorized_by(&current.rule, cell)
        {
            return Err(invalid());
        }
        let version = rtdb_value::counter::next_u64(self.version, invalid_transition)?;
        let mut next = self.clone();
        next.version = version;
        next.roots.insert(rotation.root_id.clone(), Root {
            version,
            ceiling: rotation.ceiling.clone(),
            rule: rotation.rule.clone(),
            rotated_from: Some(RotationPredecessor { version: current.version, rule: current.rule.clone() }),
        });
        Ok(RotationDecision::Publish(next))
    }
}

/// The versions of what one pool's nodes admit under: the cell's grant root set and the pool signer's activation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub struct RootVersions {
    pub cell: u64,
    pub signer: u64,
}

impl RootVersions {
    /// Whether these versions are at or past `required` in both parts.
    pub fn reach(self, required: Self) -> bool {
        self.cell >= required.cell && self.signer >= required.signer
    }

    /// The least versions that reach both `self` and `other`.
    pub fn join(self, other: Self) -> Self {
        Self { cell: self.cell.max(other.cell), signer: self.signer.max(other.signer) }
    }

    /// The least versions at which `root`'s definition at `version` can be observed.
    pub fn naming(root: &RootRef, version: u64) -> Self {
        match root {
            RootRef::PoolSigner { .. } => Self { cell: 0, signer: version },
            RootRef::Operator(_) => Self { cell: version, signer: 0 },
        }
    }
}

/// The authenticated grant-root stream and the active authority incarnation that one observation belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RootStream {
    source: [u8; 32],
    incarnation: [u8; 16],
}

impl RootStream {
    /// The root authority epoch that every grant-root stream position belongs to.
    pub const EPOCH: u64 = 1;

    pub fn new(source: [u8; 32], incarnation: [u8; 16]) -> Result<Self> {
        if source == [0; 32] || incarnation == [0; 16] {
            return Err(invalid_transition());
        }
        Ok(Self { source, incarnation })
    }

    /// The stream position of the root set at `version`; version zero is the authenticated empty predecessor.
    pub fn position(self, version: u64) -> Result<AuthorityPosition> {
        AuthorityPosition::from_coordinates(Self::EPOCH, self.source, self.incarnation, version)
    }
}

/// What one pool's nodes admit chains under: the cell's grant root set, shared by every pool, and the pool's own
/// signer slot, which only this pool trusts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolRoots {
    cell: CellName,
    pool: PoolName,
    roots: RootSet,
    signer: Option<PoolSignerSlot>,
    stream: Option<RootStream>,
}

impl PoolRoots {
    /// An observation outside any active authority epoch: it admits no use that records a stream position.
    pub fn new(cell: CellName, pool: PoolName, roots: RootSet, signer: Option<PoolSignerSlot>) -> Self {
        Self { cell, pool, roots, signer, stream: None }
    }

    /// The observation as read from the active epoch's authenticated grant-root stream.
    pub fn in_stream(mut self, stream: RootStream) -> Self {
        self.stream = Some(stream);
        self
    }

    pub fn stream(&self) -> Option<RootStream> {
        self.stream
    }

    /// The observed root set's position in the active epoch's grant-root stream.
    pub fn position(&self) -> Option<Result<AuthorityPosition>> {
        self.stream.map(|stream| stream.position(self.roots.version))
    }

    /// The terminal principal revocations Control accepted, as this observation carries them: a data host decides an
    /// operator Permit against them exactly as Control does.
    pub fn revocations(&self) -> Result<rtdb_domain::principal_revocation::PrincipalRevocations> {
        let mut observed = rtdb_domain::principal_revocation::PrincipalRevocations::empty(self.cell.as_str().to_owned());
        for row in self.roots.revocations() {
            observed.observe(row.clone())?;
        }
        Ok(observed)
    }

    /// The position of the configured access policy `digest` in this observation's grant-root stream: the root-set
    /// version that recorded it as the latest revision. A node whose policy differs from that revision has drifted:
    /// it admits no configured grant and refuses with the definite configuration-drift identity. A stream that has
    /// recorded no revision yet is unavailable, as the grant roots are.
    pub fn configured_position(&self, digest: &[u8; 32]) -> Result<AuthorityPosition> {
        let stream = self.stream.ok_or_else(crate::trust_roots::unavailable)?;
        match self.roots.configured_policy() {
            Some(policy) if policy.digest() == digest => stream.position(policy.version()),
            Some(_) => Err(Anomaly::from_code(crate::errors::CONFIGURATION_DRIFT,
                "The node's configured access policy differs from the cell's recorded revision")),
            None => Err(Anomaly::from_code(crate::errors::GRANT_ROOTS,
                "The cell has recorded no configured access policy revision")),
        }
    }

    pub fn cell(&self) -> &CellName {
        &self.cell
    }

    pub fn pool(&self) -> &PoolName {
        &self.pool
    }

    /// The cell's grant root set.
    pub fn roots(&self) -> &RootSet {
        &self.roots
    }

    pub fn pool_signer(&self) -> Option<&PoolSignerSlot> {
        self.signer.as_ref()
    }

    /// The installed signer's maximum authority in this observed logical pool.
    pub fn pool_signer_ceiling(&self) -> Option<RootCeiling> {
        self.signer.as_ref().map(|slot| slot.ceiling(self.pool.clone()))
    }

    pub fn versions(&self) -> RootVersions {
        RootVersions { cell: self.roots.version, signer: self.signer.as_ref().map_or(0, PoolSignerSlot::version) }
    }

    /// The version, ceiling and rule of `root` here: a cell root in every pool, a pool signer only in its own pool.
    fn resolve(&self, root: &RootRef) -> Option<(u64, RootCeiling, RootRule)> {
        match root {
            RootRef::PoolSigner { pool } if *pool == self.pool => {
                self.signer.as_ref().map(|slot| (slot.version, slot.ceiling(pool.clone()), slot.rule()))
            }
            RootRef::PoolSigner { .. } => None,
            RootRef::Operator(id) => self.roots.roots.get(id).map(|root| (root.version, root.ceiling.clone(), root.rule.clone())),
        }
    }

    /// The installed version of the named root in this observation.
    pub(crate) fn root_version(&self, root: &RootRef) -> Option<u64> {
        match root {
            RootRef::PoolSigner { pool } if *pool == self.pool => self.signer.as_ref().map(PoolSignerSlot::version),
            RootRef::PoolSigner { .. } => None,
            RootRef::Operator(id) => self.roots.roots.get(id).map(|root| root.version),
        }
    }

    /// Whether `root`'s definition here is still the one installed at `version`.
    pub fn holds(&self, root: &RootRef, version: u64) -> bool {
        self.root_version(root) == Some(version)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Delegation {
    pub cell: CellName,
    pub root: RootRef,
    pub root_version: u64,
    pub parent_digest: [u8; 32],
    pub delegate: PublicKey,
    pub pool_ceiling: PoolCeiling,
    pub coverage: Coverage,
    pub rights: RightSet,
    pub expires_at: Timestamp,
    /// Present on every link of a chain under the assignment root, absent under every other root.
    pub access: Option<Access>,
}

impl Signable for Delegation {
    const DOMAIN: SigningDomain = SigningDomain::CapabilityDelegation;
    const MAX_PAYLOAD_BYTES: usize = 8 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        written(encoder.array(link_len(self.access)));
        written(encoder.str(self.cell.as_str()));
        written(encode_root_ref(&mut encoder, &self.root));
        written(encoder.u64(self.root_version)
            .and_then(|e| e.bytes(&self.parent_digest))
            .and_then(|e| e.bytes(self.delegate.spki())));
        written(encode_pool_ceiling(&mut encoder, &self.pool_ceiling));
        written(encode_coverage(&mut encoder, &self.coverage));
        written(encoder.u16(self.rights.bits()).and_then(|e| e.i64(self.expires_at.0)));
        written(encode_access(&mut encoder, self.access));
        encoder.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        let len = decoder.array().ok()??;
        let cell = CellName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let root = decode_root_ref(&mut decoder)?;
        let root_version = decoder.u64().ok()?;
        let parent_digest = decoder.bytes().ok()?.try_into().ok()?;
        let delegate = PublicKey::from_spki(decoder.bytes().ok()?).ok()?;
        let pool_ceiling = decode_pool_ceiling(&mut decoder)?;
        let coverage = decode_coverage(&mut decoder)?;
        let rights = RightSet::from_bits(decoder.u16().ok()?)?;
        let expires_at = Timestamp(decoder.i64().ok()?);
        let access = decode_access(&mut decoder, len)?;
        if decoder.position() != bytes.len() || root_version == 0 || !coverage.valid() || rights.is_empty() || expires_at.0 <= 0 {
            return None;
        }
        Some(Self { cell, root, root_version, parent_digest, delegate, pool_ceiling, coverage, rights, expires_at, access })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Leaf {
    pub cell: CellName,
    pub root: RootRef,
    pub root_version: u64,
    pub parent_digest: [u8; 32],
    pub subject_key: KeyDigest,
    pub pool_ceiling: PoolCeiling,
    pub coverage: Coverage,
    pub rights: RightSet,
    pub expires_at: Timestamp,
    /// Present on every link of a chain under the assignment root, absent under every other root.
    pub access: Option<Access>,
}

impl Leaf {
    /// A cell-wide lifecycle grant must expressly name pool retirement.
    pub fn admits_pool_retirement(&self, pool: &PoolName) -> bool {
        self.pool_ceiling.admits(pool) && self.coverage.admits(AccessTarget::Cell)
            && self.rights.contains(Right::RetirePool)
            && self.access.is_none_or(|access| access.contains(Access::RECOVER))
    }
}

impl Signable for Leaf {
    const DOMAIN: SigningDomain = SigningDomain::CapabilityLeaf;
    const MAX_PAYLOAD_BYTES: usize = 8 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        written(encoder.array(link_len(self.access)));
        written(encoder.str(self.cell.as_str()));
        written(encode_root_ref(&mut encoder, &self.root));
        written(encoder.u64(self.root_version)
            .and_then(|e| e.bytes(&self.parent_digest))
            .and_then(|e| e.bytes(&self.subject_key)));
        written(encode_pool_ceiling(&mut encoder, &self.pool_ceiling));
        written(encode_coverage(&mut encoder, &self.coverage));
        written(encoder.u16(self.rights.bits()).and_then(|e| e.i64(self.expires_at.0)));
        written(encode_access(&mut encoder, self.access));
        encoder.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        let len = decoder.array().ok()??;
        let cell = CellName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let root = decode_root_ref(&mut decoder)?;
        let root_version = decoder.u64().ok()?;
        let parent_digest = decoder.bytes().ok()?.try_into().ok()?;
        let subject_key = decoder.bytes().ok()?.try_into().ok()?;
        let pool_ceiling = decode_pool_ceiling(&mut decoder)?;
        let coverage = decode_coverage(&mut decoder)?;
        let rights = RightSet::from_bits(decoder.u16().ok()?)?;
        let expires_at = Timestamp(decoder.i64().ok()?);
        let access = decode_access(&mut decoder, len)?;
        if decoder.position() != bytes.len() || root_version == 0 || !coverage.valid() || rights.is_empty() || expires_at.0 <= 0 {
            return None;
        }
        Some(Self { cell, root, root_version, parent_digest, subject_key, pool_ceiling, coverage, rights, expires_at, access })
    }
}

/// A capability chain under one root of its cell, with every link signing its logical pool ceiling.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Chain {
    coordinates: Coordinates,
    links: Links,
}

/// A chain's signed links. The root's rule signs the first link, with one signature under a `Single` root and `k` to
/// `n` under a `Threshold` root; each delegate then signs the next link with its one key.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Links {
    Leaf(RootSigned<Leaf>),
    Delegated { delegations: Delegations, leaf: Signed<Leaf> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Coordinates {
    cell: CellName,
    root: RootRef,
    root_version: u64,
}

impl Coordinates {
    fn new(cell: CellName, root: RootRef, root_version: u64) -> Result<Self> {
        if root_version == 0 {
            return Err(invalid_capability());
        }
        Ok(Self { cell, root, root_version })
    }

    fn encode(&self, encoder: &mut Encoder<Vec<u8>>) {
        written(encoder.str(self.cell.as_str()));
        written(encode_root_ref(encoder, &self.root));
        written(encoder.u64(self.root_version));
    }

    fn decode(decoder: &mut Decoder<'_>) -> Option<Self> {
        let cell = CellName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let root = decode_root_ref(decoder)?;
        Self::new(cell, root, decoder.u64().ok()?).ok()
    }

    fn assigned(&self) -> bool {
        matches!(&self.root, RootRef::Operator(id) if id.as_str() == ASSIGNMENT_ROOT)
    }

    fn verify_at_root<T>(
        &self, roots: &PoolRoots, verify: impl FnOnce(RootCeiling, RootRule) -> Result<T>,
    ) -> Result<T> {
        if self.cell != *roots.cell() {
            return Err(self.root.refused(invalid_capability(), self.root_version, None));
        }
        let (observed_version, ceiling, root_rule) = roots.resolve(&self.root)
            .ok_or_else(|| self.root.refused(invalid_capability(), self.root_version, None))?;
        let verified = if self.root_version == observed_version && ceiling.pool_ceiling.admits(roots.pool()) {
            verify(ceiling, root_rule)
        } else {
            Err(invalid_capability())
        };
        verified.map_err(|error| self.root.refused(error, self.root_version, Some(observed_version)))
    }

    fn verify_delegations(
        &self, delegations: &Delegations, ceiling: &RootCeiling, root_rule: &RootRule, now: Timestamp,
    ) -> Result<(KeyDigest, Delegation)> {
        let mut link = root_rule.verify(&delegations.first).ok_or_else(invalid_capability)?;
        self.admit_delegation(&link, Parent::root(ceiling, self.assigned()), now)?;
        let member = link.delegate.digest();
        for signed in &delegations.rest {
            let child = signed.verify(&link.delegate).map_err(|_| invalid_capability())?;
            self.admit_delegation(&child, Parent::delegation(&link), now)?;
            link = child;
        }
        Ok((member, link))
    }

    fn admit_delegation(&self, link: &Delegation, parent: Parent<'_>, now: Timestamp) -> Result<()> {
        if link.cell != self.cell
            || link.root != self.root
            || link.root_version != self.root_version
            || link.parent_digest != parent.digest
            || !parent.pool_ceiling.contains(&link.pool_ceiling)
            || !parent.coverage.contains(&link.coverage)
            || !link.rights.is_subset_of(parent.rights)
            || link.expires_at.0 > parent.expiry
            || link.expires_at.0 <= now.0
            || !access_narrows(self.assigned(), parent.access, link.access)
        {
            return Err(invalid_capability());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Delegations {
    first: RootSigned<Delegation>,
    rest: Vec<Signed<Delegation>>,
}

impl Delegations {
    fn new(first: RootSigned<Delegation>, rest: Vec<Signed<Delegation>>) -> Result<Self> {
        if rest.len() >= MAX_DELEGATIONS {
            return Err(invalid_capability());
        }
        Ok(Self { first, rest })
    }

    fn len(&self) -> usize {
        1 + self.rest.len()
    }

    fn encode(&self, encoder: &mut Encoder<Vec<u8>>) {
        written(encoder.array(self.len() as u64));
        written(self.first.encode(encoder));
        for link in &self.rest {
            written(encoder.bytes(link.as_bytes()));
        }
    }

    fn decode(decoder: &mut Decoder<'_>, count: usize) -> Option<Self> {
        if !(1..=MAX_DELEGATIONS).contains(&count) {
            return None;
        }
        let first = RootSigned::decode(decoder)?;
        let mut rest = Vec::with_capacity(count - 1);
        for _ in 1..count {
            rest.push(Signed::<Delegation>::from_bytes(decoder.bytes().ok()?).ok()?);
        }
        Some(Self { first, rest })
    }
}

/// What admission carries from one link to the next: the parent's content digest, ceiling, expiry and access.
struct Parent<'a> {
    digest: [u8; 32],
    pool_ceiling: &'a PoolCeiling,
    coverage: &'a Coverage,
    rights: RightSet,
    expiry: i64,
    access: Option<Access>,
}

/// The rights a chain under the assignment root may carry beyond its ceiling. Each applies at a database only where
/// that exact birth extends it to the chain's stable assigned key ([`Chain::birth_gated`]); the ceiling never grants
/// either, and no aggregate includes them.
pub const BIRTH_GATED: RightSet = RightSet::only(Right::Erase).with(Right::Export);

impl<'a> Parent<'a> {
    /// The root as a parent: under the assignment root a link may also carry the birth-gated rights.
    fn root(ceiling: &'a RootCeiling, assigned: bool) -> Self {
        let rights = if assigned { ceiling.rights.union(BIRTH_GATED) } else { ceiling.rights };
        Self { digest: [0; 32], pool_ceiling: &ceiling.pool_ceiling, coverage: &ceiling.coverage, rights, expiry: i64::MAX, access: None }
    }

    fn delegation(link: &'a Delegation) -> Self {
        Self {
            digest: Chain::link_digest(link),
            pool_ceiling: &link.pool_ceiling,
            coverage: &link.coverage,
            rights: link.rights,
            expiry: link.expires_at.0,
            access: link.access,
        }
    }
}

/// A leafless chain with at least one signed delegation under an operator root.
/// A delegate may add a delegation or finish the prefix with a leaf for presentation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Prefix {
    coordinates: Coordinates,
    delegations: Delegations,
}

impl Prefix {
    pub fn new(
        cell: CellName, root: RootRef, root_version: u64, first: impl Into<RootSigned<Delegation>>,
    ) -> Result<Self> {
        let coordinates = Coordinates::new(cell, root, root_version)?;
        let delegations = Delegations::new(first.into(), Vec::new())?;
        let prefix = Self::from_parts(coordinates, delegations).ok_or_else(invalid_capability)?;
        check_chain_size(prefix.encode_cbor().len())?;
        Ok(prefix)
    }

    fn from_parts(coordinates: Coordinates, delegations: Delegations) -> Option<Self> {
        matches!(&coordinates.root, RootRef::Operator(_)).then_some(Self { coordinates, delegations })
    }

    pub fn cell(&self) -> &CellName {
        &self.coordinates.cell
    }

    pub fn root(&self) -> &RootRef {
        &self.coordinates.root
    }

    pub fn root_version(&self) -> u64 {
        self.coordinates.root_version
    }

    pub fn delegation_count(&self) -> usize {
        self.delegations.len()
    }

    /// Parses the canonical delegation payloads in route order for use before trusted roots are available.
    /// Use the prefix verifier to validate signatures and authority.
    pub fn unverified_delegations(&self) -> Result<Vec<Delegation>> {
        let first = self.delegations.first.unverified_payload()?;
        let mut links = Vec::with_capacity(self.delegation_count());
        links.push(first);
        for signed in &self.delegations.rest {
            links.push(signed.unverified_payload().map_err(|_| invalid_capability())?);
        }
        Ok(links)
    }

    /// Appends a delegation envelope. Verification checks its signature and attenuation.
    pub fn delegate(mut self, next: Signed<Delegation>) -> Result<Self> {
        if self.delegation_count() == MAX_DELEGATIONS {
            return Err(invalid_capability());
        }
        self.delegations.rest.push(next);
        check_chain_size(self.encode_cbor().len())?;
        Ok(self)
    }

    /// Appends the leaf envelope. The resulting chain still requires verification.
    pub fn finish(self, leaf: Signed<Leaf>) -> Result<Chain> {
        let chain = Chain {
            coordinates: self.coordinates,
            links: Links::Delegated { delegations: self.delegations, leaf },
        };
        check_chain_size(chain.encode_cbor().len())?;
        Ok(chain)
    }

    /// The prefix's canonical CBOR: [cell, root, root_version, [delegation links...]].
    pub fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        written(encoder.array(4));
        self.coordinates.encode(&mut encoder);
        self.delegations.encode(&mut encoder);
        encoder.into_writer()
    }

    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        check_chain_size(bytes.len())?;
        let parsed = (|| -> Option<Self> {
            let mut decoder = Decoder::new(bytes);
            if decoder.array().ok()? != Some(4) {
                return None;
            }
            let coordinates = Coordinates::decode(&mut decoder)?;
            let count = usize::try_from(decoder.array().ok()??).ok()?;
            let delegations = Delegations::decode(&mut decoder, count)?;
            if decoder.position() != bytes.len() {
                return None;
            }
            Self::from_parts(coordinates, delegations)
        })()
        .ok_or_else(invalid_capability)?;
        if parsed.encode_cbor().as_slice() != bytes {
            return Err(invalid_capability());
        }
        Ok(parsed)
    }

    /// Verifies the prefix against the current roots and returns its last delegation.
    pub fn verify(&self, roots: &PoolRoots, now: Timestamp) -> Result<Delegation> {
        self.coordinates.verify_at_root(roots, |ceiling, root_rule| {
            let (_, last) = self.coordinates.verify_delegations(&self.delegations, &ceiling, &root_rule, now)?;
            last.pool_ceiling.admits(roots.pool()).then_some(last).ok_or_else(invalid_capability)
        })
    }
}

impl Chain {
    /// A one-link chain: the root signs the leaf.
    pub fn single_leaf(
        cell: CellName, root: RootRef, root_version: u64, leaf: impl Into<RootSigned<Leaf>>,
    ) -> Result<Self> {
        let coordinates = Coordinates::new(cell, root, root_version)?;
        Ok(Self { coordinates, links: Links::Leaf(leaf.into()) })
    }

    /// A delegated chain: the root signs `first`, and each delegate signs the next of `rest` and then the leaf.
    pub fn delegated(
        cell: CellName,
        root: RootRef,
        root_version: u64,
        first: impl Into<RootSigned<Delegation>>,
        rest: Vec<Signed<Delegation>>,
        leaf: Signed<Leaf>,
    ) -> Result<Self> {
        let coordinates = Coordinates::new(cell, root, root_version)?;
        let delegations = Delegations::new(first.into(), rest)?;
        Ok(Self { coordinates, links: Links::Delegated { delegations, leaf } })
    }

    pub fn cell(&self) -> &CellName {
        &self.coordinates.cell
    }

    pub fn root(&self) -> &RootRef {
        &self.coordinates.root
    }

    pub fn root_version(&self) -> u64 {
        self.coordinates.root_version
    }

    pub fn delegation_count(&self) -> usize {
        match &self.links {
            Links::Leaf(_) => 0,
            Links::Delegated { delegations, .. } => delegations.len(),
        }
    }

    /// Reads the canonical leaf payload before trusted roots are available.
    /// Use the chain verifier to validate its signature and authority.
    pub fn unverified_leaf(&self) -> Result<Leaf> {
        match &self.links {
            Links::Leaf(leaf) => leaf.unverified_payload(),
            Links::Delegated { leaf, .. } => leaf.unverified_payload().map_err(|_| invalid_capability()),
        }
    }

    /// The chain's CBOR: [cell, root, root_version, [delegation links...], leaf link].
    /// A link the root signs is its one COSE_Sign1's bytes, or under a threshold root an array of two or more in
    /// ascending byte order; a link a delegate signs is its one COSE_Sign1's bytes.
    pub fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());
        written(encoder.array(5));
        self.coordinates.encode(&mut encoder);
        match &self.links {
            Links::Leaf(leaf) => {
                written(encoder.array(0));
                written(leaf.encode(&mut encoder));
            }
            Links::Delegated { delegations, leaf } => {
                delegations.encode(&mut encoder);
                written(encoder.bytes(leaf.as_bytes()));
            }
        }
        encoder.into_writer()
    }

    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        check_chain_size(bytes.len())?;
        let parsed = (|| -> Option<Self> {
            let mut decoder = Decoder::new(bytes);
            if decoder.array().ok()? != Some(5) {
                return None;
            }
            let coordinates = Coordinates::decode(&mut decoder)?;
            let delegation_count = usize::try_from(decoder.array().ok()??).ok()?;
            let links = if delegation_count == 0 {
                Links::Leaf(RootSigned::decode(&mut decoder)?)
            } else {
                let delegations = Delegations::decode(&mut decoder, delegation_count)?;
                let leaf = Signed::<Leaf>::from_bytes(decoder.bytes().ok()?).ok()?;
                Links::Delegated { delegations, leaf }
            };
            (decoder.position() == bytes.len()).then_some(Self { coordinates, links })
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

    /// A child link's `parent_digest`: SHA-256 of the parent link's domain and canonical signed content, so the parent
    /// has one digest however many signatures it carries.
    pub fn link_digest<T: Signable>(content: &T) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(T::DOMAIN.as_str().as_bytes());
        hash.update([0u8]);
        hash.update(content.encode_cbor());
        hash.finalize().into()
    }

    /// The leaf this chain grants the holder of `proved_key` at `now`, under the roots of the pool admitting it.
    /// The leaf must expire within [`MAX_LEAF_MICROS`] of `now`, and a pool signer's within [`DUE_TICKET_MICROS`].
    pub fn verify(&self, roots: &PoolRoots, proved_key: KeyDigest, now: Timestamp) -> Result<Leaf> {
        self.verify_member(roots, proved_key, now).map(|(leaf, _)| leaf)
    }

    /// The rights of `leaf` beyond its root's ceiling. Only a chain under the assignment root has any, and only the
    /// [`BIRTH_GATED`] rights.
    pub(crate) fn birth_gated(&self, roots: &PoolRoots, leaf: &Leaf) -> RightSet {
        if !self.coordinates.assigned() { return RightSet::NONE; }
        let Some((_, ceiling, _)) = roots.resolve(self.root()) else { return BIRTH_GATED };
        BIRTH_GATED.iter().filter(|right| leaf.rights.contains(*right) && !ceiling.rights.contains(*right)).collect()
    }

    /// Verify the chain once and return the tenant candidate from that same verification.
    /// Operator roots identify the first delegate (the proved holder for a direct leaf).
    /// Pool tickets have no tenant. This does not establish database birth entitlement.
    pub fn verify_member(
        &self, roots: &PoolRoots, proved_key: KeyDigest, now: Timestamp,
    ) -> Result<(Leaf, Option<KeyDigest>)> {
        self.coordinates.verify_at_root(roots, |ceiling, root_rule| {
            let verified = self.verify_links(ceiling, root_rule, proved_key, now)?;
            verified.0.pool_ceiling.admits(roots.pool()).then_some(verified).ok_or_else(invalid_capability)
        })
    }

    fn verify_links(
        &self, ceiling: RootCeiling, root_rule: RootRule, proved_key: KeyDigest, now: Timestamp,
    ) -> Result<(Leaf, Option<KeyDigest>)> {
        let last;
        let (leaf, parent, member) = match &self.links {
            Links::Leaf(leaf) => (
                root_rule.verify(leaf).ok_or_else(invalid_capability)?,
                Parent::root(&ceiling, self.coordinates.assigned()),
                proved_key,
            ),
            Links::Delegated { delegations, leaf } => {
                let (member, delegation) = self.coordinates.verify_delegations(delegations, &ceiling, &root_rule, now)?;
                last = delegation;
                (
                    leaf.verify(&last.delegate).map_err(|_| invalid_capability())?,
                    Parent::delegation(&last),
                    member,
                )
            }
        };

        if leaf.cell != *self.cell()
            || leaf.root != *self.root()
            || leaf.root_version != self.root_version()
            || leaf.parent_digest != parent.digest
            || leaf.subject_key != proved_key
            || !parent.pool_ceiling.contains(&leaf.pool_ceiling)
            || !parent.coverage.contains(&leaf.coverage)
            || !leaf.rights.is_subset_of(parent.rights)
            || leaf.expires_at.0 > parent.expiry
            || leaf.expires_at.0 <= now.0
            || leaf.expires_at.0.saturating_sub(now.0) > MAX_LEAF_MICROS
            || !access_narrows(self.coordinates.assigned(), parent.access, leaf.access)
        {
            return Err(invalid_capability());
        }

        if matches!(self.root(), RootRef::PoolSigner { .. })
            && (self.delegation_count() != 0
                || !matches!(leaf.coverage, Coverage::Database { .. })
                || leaf.expires_at.0.saturating_sub(now.0) > DUE_TICKET_MICROS)
        {
            return Err(invalid_capability());
        }

        let member = match self.root() {
            RootRef::Operator(_) => Some(member),
            RootRef::PoolSigner { .. } => None,
        };
        Ok((leaf, member))
    }
}

fn check_chain_size(len: usize) -> Result<()> {
    if len > MAX_CHAIN_BYTES {
        return Err(invalid_capability());
    }
    Ok(())
}

/// Whether a link's access fits its chain: present on every link under the assignment root and never wider than
/// its parent's, absent under every other root.
fn access_narrows(assigned: bool, parent: Option<Access>, link: Option<Access>) -> bool {
    match (assigned, parent, link) {
        (false, _, None) => true,
        (false, _, Some(_)) | (true, _, None) => false,
        (true, None, Some(_)) => true,
        (true, Some(parent), Some(link)) => link.is_subset_of(parent),
    }
}

pub trait Attestable: Sized {
    const DOMAIN: SigningDomain;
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
    const DOMAIN: SigningDomain = S::DOMAIN;
    const MAX_PAYLOAD_BYTES: usize = S::MAX_PAYLOAD_BYTES.saturating_add(32);

    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = Encoder::new(Vec::new());
        written(buffer
            .array(3)
            .and_then(|b| b.u64(self.activation)?.i64(self.expires_at.0)?.bytes(&self.statement.encode_cbor())));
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
        .with(Right::Write);

    #[allow(clippy::expect_used, reason = "The type fixes the seed at 32 bytes, and the public key is the one of the pair just made.")]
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
        let root = RootRef::PoolSigner { pool: pool.clone() };
        let leaf = Leaf {
            cell: cell.clone(),
            root: root.clone(),
            root_version: self.version,
            parent_digest: [0; 32],
            subject_key,
            pool_ceiling: PoolCeiling::only(pool.clone()),
            coverage: Coverage::Database { id: database_id, birth_key, labels: LabelCoverage::All },
            rights: Self::RIGHTS,
            expires_at,
            access: None,
        };
        let signed = Signed::sign(&leaf, self)?;
        Chain::single_leaf(cell.clone(), root, self.version, signed)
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
            .map_err(|_| Anomaly::from_code(crate::errors::SIGN, "Could not produce a COSE signature"))
    }

    fn public_key(&self) -> &PublicKey {
        &self.public_key
    }
}

/// A signed link carries nine mandatory fields and an optional assignment access bitset.
/// Ends a write of CBOR into a vector.
#[allow(clippy::expect_used, reason = "A vector takes every write. A payload cut short must not be signed or sent.")]
pub(crate) fn written<T>(write: std::result::Result<T, encode::Error<Infallible>>) {
    write.expect("Vec write");
}

fn link_len(access: Option<Access>) -> u64 {
    if access.is_some() { 10 } else { 9 }
}

fn encode_access(
    encoder: &mut Encoder<Vec<u8>>,
    access: Option<Access>,
) -> std::result::Result<(), encode::Error<Infallible>> {
    if let Some(access) = access {
        encoder.u16(access.bits())?;
    }
    Ok(())
}

/// A link with ten fields must carry a valid assignment access bitset.
fn decode_access(decoder: &mut Decoder<'_>, len: u64) -> Option<Option<Access>> {
    match len {
        9 => Some(None),
        10 => Access::from_bits(decoder.u16().ok()?).map(Some),
        _ => None,
    }
}

pub(crate) fn encode_root_ref(
    encoder: &mut Encoder<Vec<u8>>,
    root: &RootRef,
) -> std::result::Result<(), encode::Error<Infallible>> {
    match root {
        RootRef::PoolSigner { pool } => {
            encoder.array(2)?.u8(0)?.str(pool.as_str())?;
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
        (0, 2) => Some(RootRef::PoolSigner { pool: PoolName::try_from(decoder.str().ok()?.to_owned()).ok()? }),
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
        Coverage::Cell => {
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
        (0, 1) => Some(Coverage::Cell),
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
    encoder.array(4)?.u8(1)?;
    encode_pool_ceiling(encoder, &ceiling.pool_ceiling)?;
    encode_coverage(encoder, &ceiling.coverage)?;
    encoder.u16(ceiling.rights.bits())?;
    Ok(())
}

pub(crate) fn decode_ceiling(decoder: &mut Decoder<'_>) -> Option<RootCeiling> {
    if decoder.array().ok()? != Some(4) || decoder.u8().ok()? != 1 {
        return None;
    }
    let pool_ceiling = decode_pool_ceiling(decoder)?;
    let coverage = decode_coverage(decoder)?;
    let rights = RightSet::from_bits(decoder.u16().ok()?)?;
    let ceiling = RootCeiling { pool_ceiling, coverage, rights };
    ceiling.valid().then_some(ceiling)
}

pub(crate) fn encode_pool_ceiling(
    encoder: &mut Encoder<Vec<u8>>, ceiling: &PoolCeiling,
) -> std::result::Result<(), encode::Error<Infallible>> {
    match ceiling {
        PoolCeiling::CellWide => { encoder.array(1)?.u8(0)?; }
        PoolCeiling::Pools { pools } => {
            encoder.array(2)?.u8(1)?.array(pools.0.len() as u64)?;
            for pool in &pools.0 {
                encoder.str(pool.as_str())?;
            }
        }
    }
    Ok(())
}

fn decode_pool_ceiling(decoder: &mut Decoder<'_>) -> Option<PoolCeiling> {
    let length = decoder.array().ok()??;
    match (decoder.u8().ok()?, length) {
        (0, 1) => Some(PoolCeiling::CellWide),
        (1, 2) => {
            let count = usize::try_from(decoder.array().ok()??).ok()?;
            if count == 0 || count > decoder.input().len().saturating_sub(decoder.position()) {
                return None;
            }
            let mut pools = Vec::new();
            for _ in 0..count {
                let pool = PoolName::try_from(decoder.str().ok()?.to_owned()).ok()?;
                if pools.last().is_some_and(|prior| prior >= &pool) {
                    return None;
                }
                pools.push(pool);
            }
            Some(PoolCeiling::Pools { pools: NonemptyPools(pools) })
        }
        _ => None,
    }
}

pub(crate) fn encode_rule(
    encoder: &mut Encoder<Vec<u8>>,
    rule: &RootRule,
) -> std::result::Result<(), encode::Error<Infallible>> {
    match rule {
        RootRule::Single { key } => {
            encoder.array(2)?.u8(0)?.bytes(key.spki())?;
        }
        RootRule::Threshold(rule) => {
            encoder.array(3)?.u8(1)?.u64(rule.k as u64)?.array(rule.keys.len() as u64)?;
            for key in &rule.keys {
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
                let key = PublicKey::from_spki(decoder.bytes().ok()?).ok()?;
                if keys.last().is_some_and(|prior: &PublicKey| prior.spki() >= key.spki()) {
                    return None;
                }
                keys.push(key);
            }
            Some(RootRule::Threshold(ThresholdRule::new(k, keys).ok()?))
        }
        _ => None,
    }
}

fn invalid_transition() -> Anomaly {
    Anomaly::from_code(crate::errors::GRANT_ROOT_CHANGE, "The requested grant root change is not authorized at the current version")
}

fn invalid_capability() -> Anomaly {
    Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The capability chain is invalid")
}

fn invalid_attestation() -> Anomaly {
    Anomaly::from_code(crate::errors::SIGNATURE, "Invalid pool signer attestation")
}

#[cfg(test)]
mod tests;
