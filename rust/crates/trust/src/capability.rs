use std::{
    collections::BTreeSet,
    future::Future,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::{
    KeyDigest, PublicKey, SignatureAlgorithm, Signer, SigningKey,
    signed::{Signable, Signed, SigningDomain},
};
use {rtdb_value::{error::{Anomaly, Result}, key_range::{KeyRange, MAX_KEY_RANGE_BYTES}, timestamp::Timestamp}, rtdb_domain::scope::{DecisionScope, ScopeGrant, ScopeFilter, RowAnswers, RowWrites, WriteLabels}};
use rtdb_domain::{
    names::{CellName, PoolName, RootId},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    access::{ASSIGNMENT_ROOT, Access, LeafRights},
    rights::{Right, RightSet},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod capability_w46_step;
use capability_w46_step::PolicyCheck;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod link_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod policy;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod revision;
pub use revision::RootVersions;

pub const DUE_TICKET_MICROS: i64 = 30_000_000;
pub const MAX_TOKEN_MICROS: i64 = 300_000_000;
pub const MAX_TOKEN_BYTES: usize = 2048;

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

pub const MAX_COVERAGE_RANGES: usize = 16;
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
        self.scope().is_none_or(|scope| [&scope.read, &scope.write].iter().all(|set|
            set.len() <= MAX_LABELS && set.iter().all(|name| !name.is_empty() && name.len() <= MAX_LABEL_BYTES)))
    }

    pub fn contains(&self, requested: &Self) -> bool {
        match (self, requested) {
            (Self::All, _) => true,
            (Self::Only(a), Self::Only(b)) => b.read.is_subset(&a.read) && b.write.is_subset(&a.write),
            (Self::Only(_), Self::All) => false,
        }
    }

    pub fn scope(&self) -> Option<&ScopeGrant> {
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
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
    Cell,
    KeyRanges { ranges: Vec<KeyRange> },
    Database { id: [u8; 16], birth_key: Vec<u8>, labels: LabelCoverage },
}


impl Coverage {
    pub fn valid(&self) -> bool {
        match self {
            Self::Cell => true,
            Self::KeyRanges { ranges } => !ranges.is_empty() && ranges.len() <= MAX_COVERAGE_RANGES,
            Self::Database { id, birth_key, labels } => *id != [0; 16] && !birth_key.is_empty()
                && birth_key.len() <= MAX_KEY_RANGE_BYTES && labels.valid(),
        }
    }

    pub fn contains(&self, requested: &Self) -> bool {
        match requested {
            Self::Cell => self.admits(AccessTarget::Cell),
            Self::KeyRanges { ranges } => self.admits(AccessTarget::Feed(ranges)),
            Self::Database { id, birth_key, labels } => self.admits(AccessTarget::Database { id: *id, birth_key, labels }),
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
        match (self, target) {
            (Self::Cell, _) => true,
            (Self::KeyRanges { ranges }, AccessTarget::Feed(asked)) =>
                asked.iter().all(|key| ranges.iter().any(|range| range.covers(key))),
            (Self::KeyRanges { ranges }, AccessTarget::Database { birth_key, .. } | AccessTarget::FeedOf { birth_key, .. }) =>
                ranges.iter().any(|range| range.contains(birth_key)),
            (Self::Database { id, birth_key, .. }, AccessTarget::Database { id: asked, birth_key: key, .. }
                | AccessTarget::FeedOf { id: asked, birth_key: key }) =>
                link_step::database_target_step(*id == asked, birth_key == key, self.labels().contains(target.labels())),
            _ => false,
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

impl AccessTarget<'_> {
    fn labels(&self) -> &LabelCoverage {
        match self {
            Self::Pool | Self::Cell | Self::Feed(_) | Self::FeedOf { .. } => &EVERY_LABEL,
            Self::Database { labels, .. } => labels,
        }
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
        match self {
            Self::CellWide => true,
            Self::Pools { pools } => pools.0.contains(pool),
        }
    }

    pub fn contains(&self, child: &Self) -> bool {
        match child {
            Self::CellWide => matches!(self, Self::CellWide),
            Self::Pools { pools } => pools.0.iter().all(|pool| self.admits(pool)),
        }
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
        if !policy::may_sign_next(prior.map(PoolSignerSlot::version), slot.version, slot.valid(), same_key) {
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


/// The issuer key is fixed at cell creation. The policy revision and pool signer are independent.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RootSetWire", into = "RootSetWire")]
pub struct RootSet {
    version: u64,
    issuer: Option<PublicKey>,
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
    issuer: Option<PublicKey>,
    configured_policy: Option<PolicyRevision>,
    revocations: Vec<rtdb_domain::principal_revocation::TerminalPrincipalRevocation>,
}

impl TryFrom<RootSetWire> for RootSet {
    type Error = Anomaly;

    fn try_from(wire: RootSetWire) -> Result<Self> {
        let set = Self { version: wire.version, issuer: wire.issuer, configured_policy: wire.configured_policy, revocations: wire.revocations };
        if !set.valid() {
            return Err(invalid_transition());
        }
        Ok(set)
    }
}

impl From<RootSet> for RootSetWire {
    fn from(set: RootSet) -> Self {
        Self { version: set.version, issuer: set.issuer, configured_policy: set.configured_policy, revocations: set.revocations }
    }
}

impl RootSet {
    pub fn genesis() -> Self {
        Self::default()
    }

    pub fn version(&self) -> u64 {
        self.version
    }


    pub fn issuer(&self) -> Option<&PublicKey> { self.issuer.as_ref() }

    /// The latest recorded revision of the cell's configured access policy.
    pub fn configured_policy(&self) -> Option<&PolicyRevision> {
        self.configured_policy.as_ref()
    }

    /// The successor that records `digest` as the cell's configured access policy at the next version. Recording the
    /// policy already current is refused, so each revision is created once.
    pub fn record_policy(&self, digest: [u8; 32]) -> Result<Self> {
        let already = self.configured_policy.is_some_and(|current| current.digest == digest);
        if !policy::may_record_policy(digest != [0; 32], already) {
            return Err(invalid_transition());
        }
        let version = rtdb_storage_encoding::counter::next_u64(self.version, invalid_transition)?;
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
        let version = rtdb_storage_encoding::counter::next_u64(self.version, invalid_transition)?;
        let next = Self { version, revocations: carried.rows().cloned().collect(), ..self.clone() };
        if !next.valid() {
            return Err(invalid_transition());
        }
        Ok(next)
    }

    pub fn valid(&self) -> bool {
        let (ordered, identified) = self.revocations_valid();
        let policy_ok = self.configured_policy.is_none_or(|policy| {
            policy::policy_stands(policy.digest != [0; 32], policy.version, self.version)
        });
        ordered && identified && policy_ok && (self.issuer.is_none() || self.version >= 1)
    }

    fn revocations_valid(&self) -> (bool, bool) {
        let ordered = self.revocations.is_sorted_by(|left, right| left.principal() < right.principal() && left.cell() == right.cell());
        let identified = self.revocations.iter().all(|row| !row.revocation_id().is_nil());
        (ordered, identified)
    }


    pub fn with_issuer(&self, issuer: &crate::access::AssignmentRoot) -> Result<Self> {
        let version = capability_w46_step::issuer_version(self.version).ok_or_else(invalid_transition)?;
        let mut next = self.clone();
        next.version = version;
        next.issuer = Some(issuer.key().clone());
        Ok(next)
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
    pub fn new(source: [u8; 32], incarnation: [u8; 16]) -> Result<Self> {
        if !link_step::root_stream_valid(&source, &incarnation) {
            return Err(invalid_transition());
        }
        Ok(Self { source, incarnation })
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
    Issuer(&'a PublicKey),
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


    /// The terminal principal revocations Control accepted, as this observation carries them: a data host decides an
    /// operator Permit against them exactly as Control does.
    pub fn revocations(&self) -> Result<rtdb_domain::principal_revocation::PrincipalRevocations> {
        let mut observed = rtdb_domain::principal_revocation::PrincipalRevocations::empty(self.cell.as_str().to_owned());
        for row in self.roots.revocations() {
            observed.observe(row.clone())?;
        }
        Ok(observed)
    }

    pub fn require_policy(&self, digest: &[u8; 32]) -> Result<()> {
        let agrees = self.roots.configured_policy().map(|policy| policy.digest() == digest);
        match capability_w46_step::check_policy(self.stream.is_some(), agrees) {
            PolicyCheck::Unavailable => Err(crate::trust_roots::unavailable()),
            PolicyCheck::Current => Ok(()),
            PolicyCheck::Drift => Err(Anomaly::from_code(crate::errors::CONFIGURATION_DRIFT,
                "The node's configured access policy differs from the cell's recorded revision")),
            PolicyCheck::Missing => Err(Anomaly::from_code(crate::errors::GRANT_ROOTS,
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
    fn resolve(&self, root: &RootRef) -> Option<(u64, RootCeiling, PublicKey)> {
        match self.installed(root)? {
            Installed::Signer(slot) => Some((slot.version, slot.ceiling(self.pool.clone()), slot.key.clone())),
            Installed::Issuer(key) => Some((1, crate::access::AssignmentRoot::ceiling(), key.clone())),
        }
    }

    /// What stands here for `root`. Nothing stands for a root that was never registered or for the signer of another pool.
    fn installed(&self, root: &RootRef) -> Option<Installed<'_>> {
        match root {
            RootRef::PoolSigner { pool } if pool == &self.pool => self.signer.as_ref().map(Installed::Signer),
            RootRef::PoolSigner { .. } => None,
            RootRef::Operator(id) if id.as_str() == ASSIGNMENT_ROOT => self.roots.issuer().map(Installed::Issuer),
            RootRef::Operator(_) => None,
        }
    }

    /// The installed version of the named root in this observation.
    pub(crate) fn root_version(&self, root: &RootRef) -> Option<u64> {
        match self.installed(root)? {
            Installed::Signer(slot) => Some(slot.version),
            Installed::Issuer(_) => Some(1),
        }
    }

    /// Whether `root`'s definition here is still the one installed at `version`.
    pub fn holds(&self, root: &RootRef, version: u64) -> bool {
        self.root_version(root) == Some(version)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatabaseClaims {
    pub cell: CellName,
    pub root: RootRef,
    pub root_version: u64,
    pub issued_at: Timestamp,
    pub subject_key: KeyDigest,
    pub pool_ceiling: PoolCeiling,
    pub coverage: Coverage,
    pub rights: RightSet,
    pub expires_at: Timestamp,
    /// Optional lifecycle permissions issued by the cell.
    pub access: Option<Access>,
}

impl DatabaseClaims {

    /// The database rights subject to the database birth policy
    /// when evaluating a database role.
    pub(crate) fn held(&self, gated: RightSet) -> LeafRights {
        LeafRights { signed: self.rights, access: self.access, gated }
    }
}

impl Signable for DatabaseClaims {
    const DOMAIN: SigningDomain = SigningDomain::DatabaseBearer;
    const MAX_PAYLOAD_BYTES: usize = MAX_TOKEN_BYTES;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Writer::new();
        encoder.array(link_step::fields(self.access.is_some()));
        encoder.str(self.cell.as_str());
        encode_root_ref(&mut encoder, &self.root);
        encoder.u64(self.root_version).i64(self.issued_at.0).bytes(&self.subject_key);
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
        let issued_at = Timestamp(decoder.i64()?);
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
        Some(Self { cell, root, root_version, issued_at, subject_key, pool_ceiling, coverage, rights, expires_at, access })
    }
}

/// One COSE Sign1 database credential. The untrusted claims only select the verification key.
#[derive(Clone)]
pub struct DatabaseToken {
    signed: Signed<DatabaseClaims>,
    claims: DatabaseClaims,
}

impl DatabaseToken {
    pub fn sign(claims: &DatabaseClaims, issuer: &dyn Signer) -> Result<Self> {
        Self::decode_cbor(Signed::sign(claims, issuer)?.as_bytes())
    }

    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        if !capability_w46_step::wire_size(bytes.len(), MAX_TOKEN_BYTES) { return Err(invalid_capability()); }
        Self::from_signed(Signed::<DatabaseClaims>::from_bytes(bytes)?)
    }

    pub fn from_signed(signed: Signed<DatabaseClaims>) -> Result<Self> {
        if !capability_w46_step::signed_size(signed.as_bytes().len(), MAX_TOKEN_BYTES) { return Err(invalid_capability()); }
        let claims = signed.unverified_payload()?;
        Ok(Self { signed, claims })
    }

    pub fn decode_base64url(text: &[u8]) -> Result<Self> {
        if text.len() > MAX_TOKEN_BYTES * 4 / 3 + 2 { return Err(invalid_capability()); }
        Self::decode_cbor(&URL_SAFE_NO_PAD.decode(text).map_err(|_| invalid_capability())?)
    }

    pub fn cell(&self) -> &CellName { &self.claims.cell }
    pub fn root(&self) -> &RootRef { &self.claims.root }
    pub fn root_version(&self) -> u64 { self.claims.root_version }
    pub fn subject(&self) -> KeyDigest { self.claims.subject_key }
    pub fn encode_cbor(&self) -> Vec<u8> { self.signed.as_bytes().to_vec() }
    pub fn encode_base64url(&self) -> String { URL_SAFE_NO_PAD.encode(self.signed.as_bytes()) }
    pub fn digest(&self) -> [u8; 32] { Sha256::digest(self.signed.as_bytes()).into() }

    pub fn verify(&self, roots: &PoolRoots, subject: KeyDigest, now: Timestamp) -> Result<DatabaseClaims> {
        let (version, ceiling, key) = roots.resolve(self.root()).ok_or_else(invalid_capability)?;
        let claims = self.signed.verify(&key)?;
        let pool = matches!(claims.root, RootRef::PoolSigner { .. });
        if !link_step::token_identity_step(
            version, claims.root_version, &claims.cell == roots.cell(), claims.subject_key == subject, subject != [0; 32],
        ) { return Err(invalid_capability()); }
        if !link_step::token_window_step(
            claims.issued_at.0, now.0, claims.expires_at.0, pool, DUE_TICKET_MICROS, MAX_TOKEN_MICROS,
        ) { return Err(invalid_capability()); }
        if !claims.within_ceiling(roots, &ceiling, pool) { return Err(invalid_capability()); }
        Ok(claims)
    }
}

impl DatabaseClaims {
    fn within_ceiling(&self, roots: &PoolRoots, ceiling: &RootCeiling, pool: bool) -> bool {
        link_step::token_ceiling_step(
            self.pool_ceiling.admits(roots.pool()), ceiling.pool_ceiling.contains(&self.pool_ceiling),
            ceiling.coverage.contains(&self.coverage), self.rights.is_subset_of(ceiling.rights),
        ) && link_step::token_shape_step(
            pool, self.access.is_some(), matches!(self.coverage.labels(), LabelCoverage::All),
            matches!(self.coverage, Coverage::Database { .. }),
        )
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
    key: SigningKey,
}

impl PoolSigner {
    pub const RIGHTS: RightSet = RightSet::only(Right::Read)
        .with(Right::Write);

    pub fn new(version: u64, seed: &[u8; 32]) -> Self {
        Self { version, key: SigningKey::from_ed25519_seed(seed) }
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn slot(&self) -> PoolSignerSlot {
        PoolSignerSlot { version: self.version, key: self.key.public_key().clone() }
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
    ) -> Result<DatabaseToken> {
        let expires_at = Timestamp(now.0.checked_add(DUE_TICKET_MICROS).ok_or_else(invalid_capability)?);
        let root = RootRef::PoolSigner { pool: pool.clone() };
        let leaf = DatabaseClaims {
            cell: cell.clone(),
            root: root.clone(),
            root_version: self.version,
            issued_at: now,
            subject_key,
            pool_ceiling: PoolCeiling::only(pool.clone()),
            coverage: Coverage::Database { id: database_id, birth_key, labels: LabelCoverage::All },
            rights: Self::RIGHTS,
            expires_at,
            access: None,
        };
        DatabaseToken::sign(&leaf, self)
    }
}

impl Signer for PoolSigner {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
        self.key.sign(message)
    }

    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
        self.key.sign_cose(message)
    }

    fn public_key(&self) -> &PublicKey {
        self.key.public_key()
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

fn decode_usize(value: u64) -> Option<usize> {
    usize::try_from(value).ok()
}

fn decode_fixed<const N: usize>(decoder: &mut Reader<'_>) -> Option<[u8; N]> {
    decoder.bytes()?.try_into().ok()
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
mod tests {
    use super::*;

    #[test]
    fn issuer_installation_consumes_genesis() {
        let signer = PoolSigner::new(1, &[1; 32]);
        let issuer = crate::access::AssignmentRoot::new(signer.slot().key().clone());
        let installed = RootSet::genesis().with_issuer(&issuer).unwrap();
        assert_eq!(installed.version(), 1);
        assert_eq!(installed.issuer(), Some(issuer.key()));
        assert!(installed.with_issuer(&issuer).is_err());
    }

    #[test]
    fn only_a_policy_observed_in_stream_can_drift() {
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let stream = RootStream::new([1; 32], [2; 16]).unwrap();
        let roots = PoolRoots::new(cell, pool, RootSet::genesis(), None);
        let missing = roots.clone().in_stream(stream).require_policy(&[3; 32]).unwrap_err();
        assert_eq!(missing.code.name, crate::errors::GRANT_ROOTS.name);
        let recorded = roots.roots().record_policy([3; 32]).unwrap();
        let observed = PoolRoots { roots: recorded, ..roots };
        assert_eq!(observed.require_policy(&[4; 32]).unwrap_err().code.name, crate::errors::GRANT_ROOTS.name);
        assert!(observed.require_policy(&[3; 32]).is_err());
        let active = observed.in_stream(stream);
        active.require_policy(&[3; 32]).unwrap();
        assert_eq!(active.require_policy(&[4; 32]).unwrap_err().code.name, crate::errors::CONFIGURATION_DRIFT.name);
    }

    #[test]
    fn wire_tokens_must_be_nonempty_and_both_limits_are_inclusive() {
        use capability_w46_step::{signed_size, wire_size};

        assert!(!wire_size(0, MAX_TOKEN_BYTES));
        assert!(signed_size(0, MAX_TOKEN_BYTES));
        for check in [wire_size, signed_size] {
            assert!(check(MAX_TOKEN_BYTES, MAX_TOKEN_BYTES));
            assert!(!check(MAX_TOKEN_BYTES + 1, MAX_TOKEN_BYTES));
        }
    }

    #[test]
    fn database_bearer_checks_signature_subject_pool_and_lifetime() {
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let signer = PoolSigner::new(1, &[1; 32]);
        let roots = PoolRoots::new(cell.clone(), pool.clone(), RootSet::genesis(), Some(signer.slot()));
        let token = signer.issue(&cell, &pool, [2; 16], vec![3], [4; 32], Timestamp(10)).unwrap();
        let encoded = token.encode_base64url();
        let opened = DatabaseToken::decode_base64url(encoded.as_bytes()).unwrap();
        assert_eq!(opened.verify(&roots, [4; 32], Timestamp(10)).unwrap().subject_key, [4; 32]);
        assert!(opened.verify(&roots, [5; 32], Timestamp(10)).is_err());
        assert!(opened.verify(&roots, [4; 32], Timestamp(9)).is_err());
        assert!(opened.verify(&roots, [4; 32], Timestamp(10 + DUE_TICKET_MICROS)).is_err());
        let other = PoolRoots::new(cell.clone(), PoolName::try_from("other".to_owned()).unwrap(), RootSet::genesis(), Some(signer.slot()));
        assert!(opened.verify(&other, [4; 32], Timestamp(10)).is_err());
        let wrong = PoolRoots::new(cell, pool, RootSet::genesis(), Some(PoolSigner::new(1, &[2; 32]).slot()));
        assert!(opened.verify(&wrong, [4; 32], Timestamp(10)).is_err());
        let mut modified = token.encode_cbor();
        *modified.last_mut().unwrap() ^= 1;
        assert!(DatabaseToken::decode_cbor(&modified).and_then(|token| token.verify(&roots, [4; 32], Timestamp(10))).is_err());
        assert!(DatabaseToken::decode_cbor(&[0; MAX_TOKEN_BYTES + 1]).is_err());
    }
}
