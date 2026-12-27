use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
};

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::{
    KeyDigest, PublicKey, SignatureAlgorithm, Signer,
    signed::{Signable, Signed, SigningDomain},
};
use rtdb_value::{error::{Anomaly, Result}, key_range::{KeyRange, MAX_KEY_RANGE_BYTES}, scope::{DecisionScope, ScopeGrant, ScopeFilter, RowAnswers, RowWrites, WriteLabels}, timestamp::Timestamp};
use rtdb_domain::admission::{AuthorityPosition};
use rtdb_domain::{
    names::{CellName, PoolName, RootId},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    access::{ASSIGNMENT_ROOT, Access, LeafRights},
    rights::{Right, RightSet},
    rotation::Rotation,
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod narrowing;
mod attenuation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod capability_w31_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod chain_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod link_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod root_change;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod threshold_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod versions;
pub use attenuation::ReadGrant;
pub use chain_step::MAX_CHAIN_BYTES;

/// Transport metadata carrying the encoded capability chain.
pub const CAPABILITY_CHAIN_HEADER: &str = "x-rtdb-capability-chain";
/// Byte budget of the header value, distinct from the decoded chain limit.
pub const MAX_CAPABILITY_CHAIN_HEADER_BYTES: usize = 7_168;
pub use narrowing::{DUE_TICKET_MICROS, MAX_CAPABILITY_HORIZON_MICROS, MAX_LEAF_MICROS};
pub use threshold_step::MAX_KEYS;
pub use versions::RootVersions;
use chain_step::{Answers, Grant, Labels, Place};
use narrowing::{Extent, Issuer, Passed};
use root_change::{Asked, Edit, Standing, Under};

/// The coverage of labels that a cell-wide or a range grant has.
static EVERY_LABEL: LabelCoverage = LabelCoverage::All;

/// The read half of the registers one pool's nodes admit under: the cell's grant roots and the pool's own signer.
pub trait RootRegisterRead: Send + Sync {
    fn current(&self) -> impl Future<Output = Result<PoolRoots>> + Send;
}

pub trait SignerCustody: Send + Sync {
    fn stage(&self, version: u64) -> impl Future<Output = Result<PoolSigner>> + Send;
    fn open(&self, version: u64) -> impl Future<Output = Result<PoolSigner>> + Send;
}

pub const MAX_DELEGATIONS: usize = 7;
pub const MAX_LINKS: usize = MAX_DELEGATIONS + 1;
pub const MAX_COVERAGE_RANGES: usize = 16;
const MAX_ROOTS: usize = 32;
const MAX_LABELS: usize = 256;
const MAX_LABEL_BYTES: usize = 1024;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LabelCoverage {
    #[default]
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
    All,
    Only(ScopeGrant),
}

impl LabelCoverage {
    /// Effective visibility on an admitted database. Label coverage cannot substitute for ReadProtected.
    pub fn reader_scope(&self, rights: RightSet) -> ScopeFilter {
        if !rights.contains(Right::ReadProtected) {
            return ScopeFilter::PublicOnly;
        }
        match self {
            Self::All => ScopeFilter::Unrestricted,
            Self::Only(labels) => ScopeFilter::scoped(labels.clone()),
        }
    }

    pub fn decision_visibility(&self, rights: RightSet) -> DecisionScope {
        let write = rights.contains(Right::Write);
        let writes = match (write, self) {
            (true, Self::All) => WriteLabels::All,
            (true, Self::Only(labels)) => WriteLabels::Only(labels.write.clone()),
            (false, _) => WriteLabels::Only(Default::default()),
        };
        self.reader_scope(rights).for_decision().with_write_labels(writes)
            .with_row_writes(if write { RowWrites::Given } else { RowWrites::Refused })
            .with_row_answers(if rights.contains(Right::Read) { RowAnswers::Given } else { RowAnswers::Refused })
    }

    pub fn valid(&self) -> bool {
        match self {
            Self::All => true,
            Self::Only(scope) => {
                [&scope.read, &scope.write].into_iter()
                    .all(|labels| chain_step::names_valid(&in_order(labels), MAX_LABELS, MAX_LABEL_BYTES))
            }
        }
    }

    pub fn contains(&self, narrower: &Self) -> bool {
        chain_step::labels_cover(
            self.listed().as_ref().map(LabelLists::labels), narrower.listed().as_ref().map(LabelLists::labels),
        )
    }

    fn listed(&self) -> Option<LabelLists<'_>> {
        self.scope().map(|scope| LabelLists { read: in_order(&scope.read), write: in_order(&scope.write) })
    }

    pub fn scope(&self) -> Option<&ScopeGrant> {
        match self {
            Self::All => None,
            Self::Only(scope) => Some(scope),
        }
    }
}

/// The labels of a scope, each list in the ascending order that [`chain_step`] compares in.
struct LabelLists<'a> {
    read: Vec<&'a [u8]>,
    write: Vec<&'a [u8]>,
}

impl LabelLists<'_> {
    fn labels(&self) -> Labels<'_> {
        Labels { read: &self.read, write: &self.write }
    }
}

fn in_order(names: &BTreeSet<Vec<u8>>) -> Vec<&[u8]> {
    names.iter().map(Vec::as_slice).collect()
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Coverage {
    /// Every database of the cell, in whichever of its pools serves it, and every pool-wide target.
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
    Cell,
    KeyRanges { ranges: Vec<KeyRange> },
    Database { id: [u8; 16], birth_key: Vec<u8>, labels: LabelCoverage },
}

impl Coverage {
    pub fn valid(&self) -> bool {
        chain_step::extent_valid(self.extent(), MAX_COVERAGE_RANGES, MAX_KEY_RANGE_BYTES) && self.labels().valid()
    }

    pub fn contains(&self, narrower: &Self) -> bool {
        narrowing::covers(self.extent(), narrower.extent()) && self.labels().contains(narrower.labels())
    }

    fn extent(&self) -> Extent<'_> {
        match self {
            Self::Cell => Extent::Cell,
            Self::KeyRanges { ranges } => Extent::Ranges(ranges),
            Self::Database { id, birth_key, .. } => Extent::Database { id, birth_key },
        }
    }

    fn labels(&self) -> &LabelCoverage {
        match self {
            Self::Cell | Self::KeyRanges { .. } => &EVERY_LABEL,
            Self::Database { labels, .. } => labels,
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
        narrowing::covers(self.extent(), target.extent()) && self.labels().contains(target.labels())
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

impl AccessTarget<'_> {
    /// What a grant must reach to admit this target.
    fn extent(&self) -> Extent<'_> {
        match self {
            Self::Pool | Self::Cell => Extent::Cell,
            Self::Feed(ranges) => Extent::Ranges(ranges),
            Self::Database { id, birth_key, .. } | Self::FeedOf { id, birth_key } => Extent::Database { id, birth_key },
        }
    }

    fn labels(&self) -> &LabelCoverage {
        match self {
            Self::Pool | Self::Cell | Self::Feed(_) | Self::FeedOf { .. } => &EVERY_LABEL,
            Self::Database { labels, .. } => labels,
        }
    }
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
        if !threshold_step::is_rule(k, keys.len(), distinct) {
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
        let mut signers = Vec::with_capacity(signatures.len());
        let mut content: Option<T> = None;
        for signed in signatures {
            let (signer, value) = self
                .keys
                .iter()
                .enumerate()
                .find_map(|(index, key)| signed.verify(key).ok().map(|value| (index, value)))?;
            signers.push(signer);
            match &content {
                Some(prior) if *prior != value => return None,
                Some(_) => {}
                None => content = Some(value),
            }
        }
        if threshold_step::enough(&signers, self.k, self.keys.len()) { content } else { None }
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
        let distinct = signatures.is_sorted_by(|left, right| left != right);
        if !link_step::root_signed_new_valid(signatures.len(), MAX_KEYS, distinct) {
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
    fn encode(&self, encoder: &mut Writer) {
        match self.signatures.as_slice() {
            [one] => {
                encoder.bytes(one.as_bytes());
            }
            several => {
                encoder.array(several.len() as u64);
                for signed in several {
                    encoder.bytes(signed.as_bytes());
                }
            }
        }
    }

    /// Decodes the canonical form only: an array holds at least two signatures, in strictly ascending byte order.
    fn decode(decoder: &mut Reader<'_>) -> Option<Self> {
        if decoder.at_bytes()? {
            return Some(decode_signed::<T>(decoder)?.into());
        }
        let count = decode_usize(decoder.array()?)?;
        if !link_step::root_signed_count_valid(count, MAX_KEYS) {
            return None;
        }
        let mut signatures: Vec<Signed<T>> = Vec::with_capacity(count);
        for _ in 0..count {
            let signed = decode_signed::<T>(decoder)?;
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
        link_step::ceiling_valid(self.coverage.valid(), self.rights.is_empty())
    }

    pub fn contains(&self, narrower: &Self) -> bool {
        capability_w31_step::contains_ceiling(
            self.pool_ceiling.contains(&narrower.pool_ceiling), self.coverage.contains(&narrower.coverage),
            narrower.rights.is_subset_of(self.rights),
        )
    }

    pub fn strictly_wider_than(&self, prior: &Self) -> bool {
        link_step::strictly_wider(self.contains(prior), self == prior)
    }
}

/// A separate ceiling on logical serving pools, independent of database and feed coverage.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PoolCeiling {
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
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
        chain_step::names_admit(self.names().as_deref(), pool.as_str().as_bytes())
    }

    pub fn contains(&self, child: &Self) -> bool {
        chain_step::names_cover(self.names().as_deref(), child.names().as_deref())
    }

    /// The names of the pools in ascending order, or none for every pool of the cell.
    fn names(&self) -> Option<Vec<&[u8]>> {
        match self {
            Self::CellWide => None,
            Self::Pools { pools } => Some(pools.0.iter().map(|pool| pool.as_str().as_bytes()).collect()),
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
        link_step::pool_signer_valid(self.version, self.key.algorithm() == SignatureAlgorithm::Ed25519)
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
    fn signer(&self) -> chain_step::Signer<'_> {
        match self {
            Self::PoolSigner { pool } => chain_step::Signer::Pool(pool.as_str().as_bytes()),
            Self::Operator(id) => chain_step::Signer::Operator(id.as_str().as_bytes()),
        }
    }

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
        let same_key = prior.is_some_and(|prior| prior.key == slot.key);
        if !root_change::may_sign_next(prior.map(PoolSignerSlot::version), slot.version, slot.valid(), same_key) {
            return Err(invalid_transition());
        }
        Ok(slot)
    }
}

impl PoolSignerSlot {
    /// The signer under the activation that its pool names. Whoever makes one has the key from a source that it authenticated.
    pub fn new(version: u64, key: PublicKey) -> Result<Self> { Self { version, key }.checked() }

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
        let already = self.configured_policy.is_some_and(|current| current.digest == digest);
        if !root_change::may_record_policy(digest != [0; 32], already) {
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
        let (ordered, identified) = self.revocations_valid();
        let policy_ok = self.configured_policy.is_none_or(|policy| {
            root_change::policy_stands(policy.digest != [0; 32], policy.version, self.version)
        });
        root_change::root_set_valid(ordered, identified, policy_ok, self.roots.len(), MAX_ROOTS, self.roots_valid())
    }

    fn revocations_valid(&self) -> (bool, bool) {
        let ordered = self.revocations.is_sorted_by(|left, right| left.principal() < right.principal() && left.cell() == right.cell());
        let identified = self.revocations.iter().all(|row| !row.revocation_id().is_nil());
        (ordered, identified)
    }

    fn roots_valid(&self) -> bool {
        self.roots.iter().all(|(id, root)| {
            let before = root.rotated_from.as_ref()
                .map(|prior| versions::Before { version: prior.version, same_rule: prior.rule == root.rule });
            let stands = versions::root_stands(root.version, self.version, before);
            root_change::root_entry_valid(
                stands, root.ceiling.valid(), id.as_str() == ASSIGNMENT_ROOT, root.ceiling.coverage == Coverage::Cell,
            )
        })
    }

    pub fn apply(&self, transition: RootTransition) -> Result<Self> {
        let version = rtdb_value::counter::next_u64(self.version, invalid_transition)?;
        let mut next = self.clone();
        next.version = version;
        next.apply_edit(version, transition)?;
        if !next.valid() {
            return Err(invalid_transition());
        }
        Ok(next)
    }

    fn apply_edit(&mut self, version: u64, transition: RootTransition) -> Result<()> {
        match transition {
            RootTransition::Register { id, ceiling, rule } => {
                if !root_change::may_edit(self.roots.contains_key(&id), Edit::Register { valid: ceiling.valid() }) {
                    return Err(invalid_transition());
                }
                self.roots.insert(id, Root { version, ceiling, rule, rotated_from: None });
            }
            RootTransition::Widen { id, ceiling } => {
                let root = self.roots.get_mut(&id).ok_or_else(invalid_transition)?;
                let edit = Edit::Widen { valid: ceiling.valid(), wider: ceiling.strictly_wider_than(&root.ceiling) };
                if !root_change::may_edit(true, edit) {
                    return Err(invalid_transition());
                }
                root.ceiling = ceiling;
                root.version = version;
                root.rotated_from = None;
            }
            RootTransition::Remove { id } => {
                if !root_change::may_edit(self.roots.remove(&id).is_some(), Edit::Remove) {
                    return Err(invalid_transition());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn rotate(&self, cell: &CellName, rotation: &Rotation) -> Result<RotationDecision> {
        let current = self.root(&rotation.root_id);
        let stale = || {
            let error = Anomaly::from_code(crate::errors::ROOT_ROTATION_STALE, "The grant root has changed");
            match current {
                Some(root) => error.with_current_root_version(root.version),
                None => error,
            }
        };
        let invalid = || Anomaly::from_code(
            crate::errors::ROOT_ROTATION_SIGNATURES, "The grant root's rule did not authorize the rotation",
        );
        let current = current.ok_or_else(&stale)?;
        let signed_under = |rule: &RootRule| if rotation.authorized_by(rule, cell) { Ok(()) } else { Err(invalid()) };
        let standing = Standing { version: current.version, before: current.rotated_from.as_ref().map(|prior| prior.version) };
        let asked = Asked {
            from: rotation.from_version,
            same_ceiling: rotation.ceiling == current.ceiling,
            same_rule: rotation.rule == current.rule,
        };
        match (root_change::rotation_under(standing, asked), &current.rotated_from) {
            (Under::Moved, _) => return Err(stale()),
            (Under::Before, Some(prior)) => {
                signed_under(&prior.rule)?;
                return Ok(RotationDecision::Replay(current.version));
            }
            (Under::Refused, _) | (Under::Before, None) => return Err(invalid()),
            (Under::Current, _) => signed_under(&current.rule)?,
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

impl RootVersions {
    /// The least versions at which `root`'s definition at `version` can be observed.
    pub fn naming(root: &RootRef, version: u64) -> Self {
        Self::of_root(matches!(root, RootRef::PoolSigner { .. }), version)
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
        if !link_step::root_stream_valid(&source, &incarnation) {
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

/// What a pool's observation holds for a root that a chain names.
enum Installed<'a> {
    Signer(&'a PoolSignerSlot),
    Root(&'a Root),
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
        match self.installed(root)? {
            Installed::Signer(slot) => Some((slot.version, slot.ceiling(self.pool.clone()), slot.rule())),
            Installed::Root(root) => Some((root.version, root.ceiling.clone(), root.rule.clone())),
        }
    }

    /// What stands here for `root`. Nothing stands for a root that was never registered or for the signer of another pool.
    fn installed(&self, root: &RootRef) -> Option<Installed<'_>> {
        match (chain_step::answers_for(root.signer(), self.pool.as_str().as_bytes()), root) {
            (Answers::OwnSigner, _) => self.signer.as_ref().map(Installed::Signer),
            (Answers::RootSet, RootRef::Operator(id)) => self.roots.roots.get(id).map(Installed::Root),
            (Answers::RootSet | Answers::Nobody, _) => None,
        }
    }

    /// The installed version of the named root in this observation.
    pub(crate) fn root_version(&self, root: &RootRef) -> Option<u64> {
        match self.installed(root)? {
            Installed::Signer(slot) => Some(slot.version),
            Installed::Root(root) => Some(root.version),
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

impl Delegation {
    fn passed(&self) -> Passed {
        Passed { rights: self.rights, access: self.access.map(Access::bits), expires_at: self.expires_at.0 }
    }
}

impl Signable for Delegation {
    const DOMAIN: SigningDomain = SigningDomain::CapabilityDelegation;
    const MAX_PAYLOAD_BYTES: usize = 8 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Writer::new();
        encoder.array(link_step::fields(self.access.is_some()));
        encoder.str(self.cell.as_str());
        encode_root_ref(&mut encoder, &self.root);
        encoder.u64(self.root_version).bytes(&self.parent_digest).bytes(self.delegate.spki());
        encode_pool_ceiling(&mut encoder, &self.pool_ceiling);
        encode_coverage(&mut encoder, &self.coverage);
        encoder.u16(self.rights.bits()).i64(self.expires_at.0);
        encode_access(&mut encoder, self.access);
        encoder.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        let len = decoder.array()?;
        let cell = CellName::try_from(decoder.str()?.to_owned()).ok()?;
        let root = decode_root_ref(&mut decoder)?;
        let root_version = decoder.u64()?;
        let parent_digest = decoder.bytes()?.try_into().ok()?;
        let delegate = PublicKey::from_spki(decoder.bytes()?).ok()?;
        let pool_ceiling = decode_pool_ceiling(&mut decoder)?;
        let coverage = decode_coverage(&mut decoder)?;
        let rights = RightSet::from_bits(decoder.u16()?)?;
        let expires_at = Timestamp(decoder.i64()?);
        let access = decode_access(&mut decoder, len)?;
        if !link_step::well_formed(link_step::Said {
            ends: decoder.finished(), root_version, coverage_valid: coverage.valid(), no_right: rights.is_empty(), expires_at: expires_at.0,
        }) {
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
    fn passed(&self) -> Passed {
        Passed { rights: self.rights, access: self.access.map(Access::bits), expires_at: self.expires_at.0 }
    }

    /// A cell-wide lifecycle grant must expressly name pool retirement.
    pub fn admits_pool_retirement(&self, pool: &PoolName) -> bool {
        LeafRights::retires_pool(self.rights, self.access, self.pool_ceiling.admits(pool), self.coverage.admits(AccessTarget::Cell))
    }

    /// What the leaf holds. Which of its rights wait for a birth depends on its root, so the caller must say it
    /// ([`Chain::birth_gated`]): the leaf alone does not know, and none may be told as free by silence.
    pub(crate) fn held(&self, gated: RightSet) -> LeafRights {
        LeafRights { signed: self.rights, access: self.access, gated }
    }
}

impl Signable for Leaf {
    const DOMAIN: SigningDomain = SigningDomain::CapabilityLeaf;
    const MAX_PAYLOAD_BYTES: usize = 8 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Writer::new();
        encoder.array(link_step::fields(self.access.is_some()));
        encoder.str(self.cell.as_str());
        encode_root_ref(&mut encoder, &self.root);
        encoder.u64(self.root_version).bytes(&self.parent_digest).bytes(&self.subject_key);
        encode_pool_ceiling(&mut encoder, &self.pool_ceiling);
        encode_coverage(&mut encoder, &self.coverage);
        encoder.u16(self.rights.bits()).i64(self.expires_at.0);
        encode_access(&mut encoder, self.access);
        encoder.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        let len = decoder.array()?;
        let cell = CellName::try_from(decoder.str()?.to_owned()).ok()?;
        let root = decode_root_ref(&mut decoder)?;
        let root_version = decoder.u64()?;
        let parent_digest = decoder.bytes()?.try_into().ok()?;
        let subject_key = decoder.bytes()?.try_into().ok()?;
        let pool_ceiling = decode_pool_ceiling(&mut decoder)?;
        let coverage = decode_coverage(&mut decoder)?;
        let rights = RightSet::from_bits(decoder.u16()?)?;
        let expires_at = Timestamp(decoder.i64()?);
        let access = decode_access(&mut decoder, len)?;
        if !link_step::well_formed(link_step::Said {
            ends: decoder.finished(), root_version, coverage_valid: coverage.valid(), no_right: rights.is_empty(), expires_at: expires_at.0,
        }) {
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
        if !link_step::coordinates_valid(root_version) {
            return Err(invalid_capability());
        }
        Ok(Self { cell, root, root_version })
    }

    fn encode(&self, encoder: &mut Writer) {
        encoder.str(self.cell.as_str());
        encode_root_ref(encoder, &self.root);
        encoder.u64(self.root_version);
    }

    fn decode(decoder: &mut Reader<'_>) -> Option<Self> {
        let cell = CellName::try_from(decoder.str()?.to_owned()).ok()?;
        let root = decode_root_ref(decoder)?;
        Self::new(cell, root, decoder.u64()?).ok()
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

    /// Whether the `links`, whose signatures stand, hang together under a root with this ceiling.
    fn join_delegations(&self, links: &[Delegation], ceiling: &RootCeiling, now: Timestamp) -> Result<()> {
        let bounds = Listed::root(ceiling, self.assigned());
        let checked = Checked::every(links);
        let checked: Vec<chain_step::Link<'_>> = checked.iter().map(Checked::link).collect();
        if !chain_step::delegations_join(self.assigned(), self.under_root(&bounds), &checked, now.0) {
            return Err(invalid_capability());
        }
        Ok(())
    }

    fn under_root<'a>(&'a self, bounds: &'a Listed<'_>) -> chain_step::Root<'a> {
        let at = Place {
            cell: self.cell.as_str().as_bytes(), signer: self.root.signer(), root_version: self.root_version, parent: &NO_PARENT,
        };
        chain_step::Root { at, grant: bounds.grant() }
    }
}

/// What a link directly under the root names as the digest of its parent.
static NO_PARENT: [u8; 32] = [0; 32];

#[derive(Clone, Debug, Eq, PartialEq)]
struct Delegations {
    first: RootSigned<Delegation>,
    rest: Vec<Signed<Delegation>>,
}

impl Delegations {
    fn new(first: RootSigned<Delegation>, rest: Vec<Signed<Delegation>>) -> Result<Self> {
        if !link_step::delegations_count_valid(1usize.saturating_add(rest.len()), MAX_DELEGATIONS) {
            return Err(invalid_capability());
        }
        Ok(Self { first, rest })
    }

    fn len(&self) -> usize {
        1 + self.rest.len()
    }

    /// Every link in order, once its signature stands: the first under the root's rule, each later one under the key of the
    /// link directly above. What the links say is not compared here.
    fn signed(&self, root_rule: &RootRule) -> Result<Vec<Delegation>> {
        let mut links = Vec::with_capacity(self.len());
        let mut link = root_rule.verify(&self.first).ok_or_else(invalid_capability)?;
        for signed in &self.rest {
            let child = signed.verify(&link.delegate).map_err(|_| invalid_capability())?;
            links.push(std::mem::replace(&mut link, child));
        }
        links.push(link);
        Ok(links)
    }

    fn encode(&self, encoder: &mut Writer) {
        encoder.array(self.len() as u64);
        self.first.encode(encoder);
        for link in &self.rest {
            encoder.bytes(link.as_bytes());
        }
    }

    fn decode(decoder: &mut Reader<'_>, count: usize) -> Option<Self> {
        if !link_step::delegations_count_valid(count, MAX_DELEGATIONS) {
            return None;
        }
        let first = RootSigned::decode(decoder)?;
        let mut rest = Vec::with_capacity(count - 1);
        for _ in 1..count {
            rest.push(decode_signed::<Delegation>(decoder)?);
        }
        Some(Self { first, rest })
    }
}

/// The rights a chain under the assignment root may carry beyond its ceiling. Each applies at a database only where
/// that exact birth extends it to the chain's stable assigned key ([`Chain::birth_gated`]); the ceiling never grants
/// either, and no aggregate includes them.
pub const BIRTH_GATED: RightSet = RightSet::only(Right::Erase).with(Right::Export);

/// All that a root or a link passes on, with its pools and labels as lists.
struct Listed<'a> {
    pools: Option<Vec<&'a [u8]>>,
    extent: Extent<'a>,
    labels: Option<LabelLists<'a>>,
    passed: Passed,
}

impl<'a> Listed<'a> {
    /// What a root passes on: under the assignment root a link may also carry the birth-gated rights.
    fn root(ceiling: &'a RootCeiling, assigned: bool) -> Self {
        let rights = if assigned { ceiling.rights.union(BIRTH_GATED) } else { ceiling.rights };
        Self::new(&ceiling.pool_ceiling, &ceiling.coverage, Passed { rights, access: None, expires_at: i64::MAX })
    }

    fn new(pool_ceiling: &'a PoolCeiling, coverage: &'a Coverage, passed: Passed) -> Self {
        Self { pools: pool_ceiling.names(), extent: coverage.extent(), labels: coverage.labels().listed(), passed }
    }

    fn grant(&self) -> Grant<'_> {
        Grant {
            pools: self.pools.as_deref(), extent: self.extent, labels: self.labels.as_ref().map(LabelLists::labels), passed: self.passed,
        }
    }
}

/// A delegation whose signature stands, with the digest that the link under it has to name.
struct Checked<'a> {
    digest: [u8; 32],
    at: Place<'a>,
    bounds: Listed<'a>,
}

impl<'a> Checked<'a> {
    fn delegation(link: &'a Delegation) -> Self {
        Self {
            digest: Chain::link_digest(link),
            at: Place {
                cell: link.cell.as_str().as_bytes(), signer: link.root.signer(), root_version: link.root_version, parent: &link.parent_digest,
            },
            bounds: Listed::new(&link.pool_ceiling, &link.coverage, link.passed()),
        }
    }

    /// All links, in their order.
    fn every(links: &'a [Delegation]) -> Vec<Self> {
        links.iter().map(Self::delegation).collect()
    }

    fn link(&self) -> chain_step::Link<'_> {
        chain_step::Link { at: self.at, digest: &self.digest, grant: self.bounds.grant() }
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
        let mut encoder = Writer::new();
        encoder.array(4);
        self.coordinates.encode(&mut encoder);
        self.delegations.encode(&mut encoder);
        encoder.finish()
    }

    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        check_chain_size(bytes.len())?;
        let parsed = (|| -> Option<Self> {
            let mut decoder = Reader::new(bytes);
            if decoder.array()? != 4 {
                return None;
            }
            let coordinates = Coordinates::decode(&mut decoder)?;
            let count = usize::try_from(decoder.array()?).ok()?;
            let delegations = Delegations::decode(&mut decoder, count)?;
            if !decoder.finished() {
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
            let mut links = self.delegations.signed(&root_rule)?;
            self.coordinates.join_delegations(&links, &ceiling, now)?;
            let last = links.pop().ok_or_else(invalid_capability)?;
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
        let mut encoder = Writer::new();
        encoder.array(5);
        self.coordinates.encode(&mut encoder);
        match &self.links {
            Links::Leaf(leaf) => {
                encoder.array(0);
                leaf.encode(&mut encoder);
            }
            Links::Delegated { delegations, leaf } => {
                delegations.encode(&mut encoder);
                encoder.bytes(leaf.as_bytes());
            }
        }
        encoder.finish()
    }

    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        check_chain_size(bytes.len())?;
        let parsed = decode_chain_body(bytes).ok_or_else(invalid_capability)?;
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
    /// Each delegation must expire within [`MAX_CAPABILITY_HORIZON_MICROS`] of `now`.
    /// The leaf must expire within [`MAX_LEAF_MICROS`] of `now`, and a pool signer's within [`DUE_TICKET_MICROS`].
    pub fn verify(&self, roots: &PoolRoots, proved_key: KeyDigest, now: Timestamp) -> Result<Leaf> {
        self.verify_member(roots, proved_key, now).map(|(leaf, _)| leaf)
    }

    /// The rights of `leaf` beyond its root's ceiling. Only a chain under the assignment root has any, and only the
    /// [`BIRTH_GATED`] rights.
    pub(crate) fn birth_gated(&self, roots: &PoolRoots, leaf: &Leaf) -> RightSet {
        let ceiling = roots.resolve(self.root()).map(|(_, ceiling, _)| ceiling.rights);
        BIRTH_GATED.iter()
            .filter(|right| chain_step::waits_for_birth(self.coordinates.assigned(), ceiling, leaf.rights, *right)).collect()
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
        let (links, leaf) = match &self.links {
            Links::Leaf(leaf) => (Vec::new(), root_rule.verify(leaf).ok_or_else(invalid_capability)?),
            Links::Delegated { delegations, leaf } => {
                let links = delegations.signed(&root_rule)?;
                let last = links.last().ok_or_else(invalid_capability)?;
                let leaf = leaf.verify(&last.delegate).map_err(|_| invalid_capability())?;
                (links, leaf)
            }
        };

        let issuer = self.issuer_for(&leaf);
        let assigned = self.coordinates.assigned();
        let root = Listed::root(&ceiling, assigned);
        let checked = Checked::every(&links);
        let checked: Vec<chain_step::Link<'_>> = checked.iter().map(Checked::link).collect();
        let bounds = Listed::new(&leaf.pool_ceiling, &leaf.coverage, leaf.passed());
        let named = Place {
            cell: leaf.cell.as_str().as_bytes(), signer: leaf.root.signer(), root_version: leaf.root_version, parent: &leaf.parent_digest,
        };
        let last = chain_step::Leaf { at: named, holder: &leaf.subject_key, grant: bounds.grant() };
        if !chain_step::chain_joins(assigned, self.coordinates.under_root(&root), &checked, last, &proved_key, now.0, issuer) {
            return Err(invalid_capability());
        }

        // The first delegate is the tenant, or the holder of a leaf directly under the root.
        let member = match self.root() {
            RootRef::Operator(_) => Some(links.first().map_or(proved_key, |first| first.delegate.digest())),
            RootRef::PoolSigner { .. } => None,
        };
        Ok((leaf, member))
    }

    fn issuer_for(&self, leaf: &Leaf) -> Issuer {
        match self.root() {
            RootRef::Operator(_) => Issuer::Operator,
            RootRef::PoolSigner { .. } => Issuer::PoolSigner {
                direct: self.delegation_count() == 0,
                one_database: matches!(leaf.coverage, Coverage::Database { .. }),
            },
        }
    }
}

fn decode_chain_body(bytes: &[u8]) -> Option<Chain> {
    let mut decoder = Reader::new(bytes);
    if decoder.array()? != 5 {
        return None;
    }
    let coordinates = Coordinates::decode(&mut decoder)?;
    let links = decode_chain_links(&mut decoder)?;
    decoder.finished().then_some(Chain { coordinates, links })
}

fn decode_chain_links(decoder: &mut Reader<'_>) -> Option<Links> {
    let delegation_count = decode_usize(decoder.array()?)?;
    if delegation_count == 0 {
        Some(Links::Leaf(RootSigned::decode(decoder)?))
    } else {
        let delegations = Delegations::decode(decoder, delegation_count)?;
        let leaf = decode_signed::<Leaf>(decoder)?;
        Some(Links::Delegated { delegations, leaf })
    }
}

fn check_chain_size(len: usize) -> Result<()> {
    if chain_step::size_fits(len) { Ok(()) } else { Err(invalid_capability()) }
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
        let mut buffer = Writer::new();
        buffer.array(3).u64(self.activation).i64(self.expires_at.0).bytes(&self.statement.encode_cbor());
        buffer.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if decoder.array()? != 3 {
            return None;
        }
        let activation = decoder.u64()?;
        let expires_at = Timestamp(decoder.i64()?);
        let encoded = decoder.bytes()?;
        if !link_step::attestation_payload_valid(encoded.len(), S::MAX_PAYLOAD_BYTES, decoder.finished()) {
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
        if !link_step::statement_counts(attestation.activation, slot.version(), now.0, attestation.expires_at.0) {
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

fn encode_access(
    encoder: &mut Writer,
    access: Option<Access>,
) {
    if let Some(access) = access {
        encoder.u16(access.bits());
    }
}

/// A link with ten fields must carry a valid assignment access bitset.
fn decode_access(decoder: &mut Reader<'_>, len: u64) -> Option<Option<Access>> {
    if link_step::has_access(len)? { Access::from_bits(decoder.u16()?).map(Some) } else { Some(None) }
}

pub(crate) fn encode_root_ref(
    encoder: &mut Writer,
    root: &RootRef,
) {
    match root {
        RootRef::PoolSigner { pool } => {
            encoder.array(2).u8(0).str(pool.as_str());
        }
        RootRef::Operator(id) => {
            encoder.array(2).u8(1).str(id.as_str());
        }
    }
}

pub(crate) fn decode_root_ref(decoder: &mut Reader<'_>) -> Option<RootRef> {
    let count = decoder.array()?;
    match link_step::root_ref_kind(decoder.u8()?, count)? {
        link_step::RootRefKind::PoolSigner => Some(RootRef::PoolSigner { pool: decode_pool_name(decoder)? }),
        link_step::RootRefKind::Operator => Some(RootRef::Operator(decode_root_id(decoder)?)),
    }
}

pub(crate) fn encode_label_coverage(
    encoder: &mut Writer,
    labels: &LabelCoverage,
) {
    match labels {
        LabelCoverage::All => {
            encoder.array(1).u8(0);
        }
        LabelCoverage::Only(scope) => {
            encoder.array(3).u8(1);
            encoder.array(scope.read.len() as u64);
            for label in &scope.read {
                encoder.bytes(label);
            }
            encoder.array(scope.write.len() as u64);
            for label in &scope.write {
                encoder.bytes(label);
            }
        }
    }
}

pub(crate) fn decode_label_coverage(decoder: &mut Reader<'_>) -> Option<LabelCoverage> {
    let count = decoder.array()?;
    match link_step::label_coverage_kind(decoder.u8()?, count)? {
        link_step::LabelCoverageKind::All => Some(LabelCoverage::All),
        link_step::LabelCoverageKind::Only => {
            let read = decode_label_set(decoder)?;
            let write = decode_label_set(decoder)?;
            let labels = LabelCoverage::Only(ScopeGrant { read, write });
            labels.valid().then_some(labels)
        }
    }
}

fn decode_label_set(decoder: &mut Reader<'_>) -> Option<BTreeSet<Vec<u8>>> {
    let len = decode_usize(decoder.array()?)?;
    if len > MAX_LABELS {
        return None;
    }
    let mut set = BTreeSet::new();
    let mut previous: Option<Vec<u8>> = None;
    for _ in 0..len {
        let label = decoder.bytes()?.to_vec();
        let strictly_after = previous.as_ref().is_none_or(|prior| prior.as_slice() < label.as_slice());
        if !link_step::label_item_valid(label.len(), MAX_LABEL_BYTES, strictly_after) {
            return None;
        }
        previous = Some(label.clone());
        set.insert(label);
    }
    Some(set)
}

pub(crate) fn encode_coverage(
    encoder: &mut Writer,
    coverage: &Coverage,
) {
    match coverage {
        Coverage::Cell => {
            encoder.array(1).u8(0);
        }
        Coverage::KeyRanges { ranges } => {
            encoder.array(2).u8(1).array(ranges.len() as u64);
            for range in ranges {
                match range.end() {
                    Some(end) => {
                        encoder.array(2).bytes(range.start()).bytes(end);
                    }
                    None => {
                        encoder.array(1).bytes(range.start());
                    }
                }
            }
        }
        Coverage::Database { id, birth_key, labels } => {
            encoder.array(4).u8(2).bytes(id).bytes(birth_key);
            encode_label_coverage(encoder, labels);
        }
    }
}

pub(crate) fn decode_coverage(decoder: &mut Reader<'_>) -> Option<Coverage> {
    let count = decoder.array()?;
    match link_step::coverage_kind(decoder.u8()?, count)? {
        link_step::CoverageKind::Cell => Some(Coverage::Cell),
        link_step::CoverageKind::KeyRanges => Some(Coverage::KeyRanges { ranges: decode_key_ranges(decoder)? }),
        link_step::CoverageKind::Database => decode_database_coverage(decoder),
    }
}

fn decode_key_ranges(decoder: &mut Reader<'_>) -> Option<Vec<KeyRange>> {
    let len = decode_usize(decoder.array()?)?;
    if !link_step::range_count_valid(len, MAX_COVERAGE_RANGES) {
        return None;
    }
    let mut ranges = Vec::with_capacity(len);
    for _ in 0..len {
        ranges.push(decode_key_range(decoder)?);
    }
    Some(ranges)
}

fn decode_key_range(decoder: &mut Reader<'_>) -> Option<KeyRange> {
    let has_end = link_step::range_bound_has_end(decoder.array()?)?;
    let start = decoder.bytes()?.to_vec();
    let end = if has_end { Some(decoder.bytes()?.to_vec()) } else { None };
    KeyRange::new(start, end).ok()
}

fn decode_database_coverage(decoder: &mut Reader<'_>) -> Option<Coverage> {
    let id = decode_fixed::<16>(decoder)?;
    let birth_key = decoder.bytes()?.to_vec();
    let labels = decode_label_coverage(decoder)?;
    let coverage = Coverage::Database { id, birth_key, labels };
    coverage.valid().then_some(coverage)
}

pub(crate) fn encode_ceiling(
    encoder: &mut Writer,
    ceiling: &RootCeiling,
) {
    encoder.array(4).u8(1);
    encode_pool_ceiling(encoder, &ceiling.pool_ceiling);
    encode_coverage(encoder, &ceiling.coverage);
    encoder.u16(ceiling.rights.bits());
}

pub(crate) fn decode_ceiling(decoder: &mut Reader<'_>) -> Option<RootCeiling> {
    if decoder.array()? != 4 || decoder.u8()? != 1 {
        return None;
    }
    let pool_ceiling = decode_pool_ceiling(decoder)?;
    let coverage = decode_coverage(decoder)?;
    let rights = RightSet::from_bits(decoder.u16()?)?;
    let ceiling = RootCeiling { pool_ceiling, coverage, rights };
    ceiling.valid().then_some(ceiling)
}

pub(crate) fn encode_pool_ceiling(
    encoder: &mut Writer, ceiling: &PoolCeiling,
) {
    match ceiling {
        PoolCeiling::CellWide => { encoder.array(1).u8(0); }
        PoolCeiling::Pools { pools } => {
            encoder.array(2).u8(1).array(pools.0.len() as u64);
            for pool in &pools.0 {
                encoder.str(pool.as_str());
            }
        }
    }
}

fn decode_pool_ceiling(decoder: &mut Reader<'_>) -> Option<PoolCeiling> {
    let length = decoder.array()?;
    match link_step::pool_ceiling_kind(decoder.u8()?, length)? {
        link_step::PoolCeilingKind::CellWide => Some(PoolCeiling::CellWide),
        link_step::PoolCeilingKind::Pools => {
            let count = usize::try_from(decoder.array()?).ok()?;
            if count == 0 {
                return None;
            }
            let mut pools = Vec::new();
            for _ in 0..count {
                let pool = decode_pool_name(decoder)?;
                if pools.last().is_some_and(|prior| prior >= &pool) {
                    return None;
                }
                pools.push(pool);
            }
            Some(PoolCeiling::Pools { pools: NonemptyPools(pools) })
        }
    }
}

pub(crate) fn encode_rule(
    encoder: &mut Writer,
    rule: &RootRule,
) {
    match rule {
        RootRule::Single { key } => {
            encoder.array(2).u8(0).bytes(key.spki());
        }
        RootRule::Threshold(rule) => {
            encoder.array(3).u8(1).u64(rule.k as u64).array(rule.keys.len() as u64);
            for key in &rule.keys {
                encoder.bytes(key.spki());
            }
        }
    }
}

pub(crate) fn decode_rule(decoder: &mut Reader<'_>) -> Option<RootRule> {
    let count = decoder.array()?;
    match link_step::rule_kind(decoder.u8()?, count)? {
        link_step::RuleKind::Single => Some(RootRule::Single { key: decode_public_key(decoder)? }),
        link_step::RuleKind::Threshold => decode_threshold_rule(decoder).map(RootRule::Threshold),
    }
}

fn decode_threshold_rule(decoder: &mut Reader<'_>) -> Option<ThresholdRule> {
    let k = decode_usize(decoder.u64()?)?;
    let key_count = decode_usize(decoder.array()?)?;
    if key_count > MAX_KEYS {
        return None;
    }
    let mut keys = Vec::with_capacity(key_count);
    for _ in 0..key_count {
        let key = decode_public_key(decoder)?;
        if keys.last().is_some_and(|prior: &PublicKey| prior.spki() >= key.spki()) {
            return None;
        }
        keys.push(key);
    }
    ThresholdRule::new(k, keys).ok()
}

fn decode_usize(value: u64) -> Option<usize> {
    usize::try_from(value).ok()
}

fn decode_fixed<const N: usize>(decoder: &mut Reader<'_>) -> Option<[u8; N]> {
    decoder.bytes()?.try_into().ok()
}

fn decode_signed<T: Signable>(decoder: &mut Reader<'_>) -> Option<Signed<T>> {
    Signed::<T>::from_bytes(decoder.bytes()?).ok()
}

fn decode_public_key(decoder: &mut Reader<'_>) -> Option<PublicKey> {
    PublicKey::from_spki(decoder.bytes()?).ok()
}

fn decode_pool_name(decoder: &mut Reader<'_>) -> Option<PoolName> {
    PoolName::try_from(decoder.str()?.to_owned()).ok()
}

fn decode_root_id(decoder: &mut Reader<'_>) -> Option<RootId> {
    RootId::try_from(decoder.str()?.to_owned()).ok()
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
