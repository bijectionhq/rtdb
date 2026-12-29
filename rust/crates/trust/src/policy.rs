//! The cell ACL revision, terminal revocations and evidence signer slot.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision;

use decision::Agreement;
pub use decision::{PolicyRevision, PolicyVersions};
use std::future::Future;
use rtdb_crypto::{PublicKey, evidence::PoolSignerSlot};
use rtdb_domain::names::{CellName, PoolName};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// The read half of the registers one pool's nodes admit under: the cell's grant roots and the pool's own signer.
pub trait PolicyRead: Send + Sync {
    fn current(&self) -> impl Future<Output = Result<PoolPolicy>> + Send;
}

/// The issuer key is fixed at cell creation. The policy revision and pool signer are independent.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "CellPolicyWire", into = "CellPolicyWire")]
pub struct CellPolicySnapshot {
    version: u64,
    issuer: Option<PublicKey>,
    configured_policy: Option<PolicyRevision>,
    revocations: Vec<rtdb_domain::principal_revocation::TerminalPrincipalRevocation>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CellPolicyWire {
    version: u64,
    issuer: Option<PublicKey>,
    configured_policy: Option<PolicyRevision>,
    revocations: Vec<rtdb_domain::principal_revocation::TerminalPrincipalRevocation>,
}

impl TryFrom<CellPolicyWire> for CellPolicySnapshot {
    type Error = Anomaly;

    fn try_from(wire: CellPolicyWire) -> Result<Self> {
        let set = Self { version: wire.version, issuer: wire.issuer, configured_policy: wire.configured_policy, revocations: wire.revocations };
        if !set.valid() {
            return Err(invalid_transition());
        }
        Ok(set)
    }
}

impl From<CellPolicySnapshot> for CellPolicyWire {
    fn from(set: CellPolicySnapshot) -> Self {
        Self { version: set.version, issuer: set.issuer, configured_policy: set.configured_policy, revocations: set.revocations }
    }
}

impl CellPolicySnapshot {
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
        let revision = decision::next_revision(self.version, self.configured_policy, digest).ok_or_else(invalid_transition)?;
        let next = Self { version: revision.version(), configured_policy: Some(revision), ..self.clone() };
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
        if !decision::extends_revocations(carried.delta(accepted)?.len()) {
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
        decision::snapshot_valid(self.version, self.issuer.is_some(), self.configured_policy, ordered, identified)
    }

    fn revocations_valid(&self) -> (bool, bool) {
        let ordered = self.revocations.is_sorted_by(|left, right| {
            decision::follows(left.cell() == right.cell(), left.principal() < right.principal())
        });
        let identified = self.revocations.iter().all(|row| !row.revocation_id().is_nil());
        (ordered, identified)
    }

    pub fn with_issuer(&self, issuer: &crate::access::AssignmentRoot) -> Result<Self> {
        if !decision::installs_issuer(self.version) { return Err(invalid_transition()); }
        let mut next = self.clone();
        next.version = 1;
        next.issuer = Some(issuer.key().clone());
        Ok(next)
    }
}

/// The authenticated grant-root stream and the active authority incarnation that one observation belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PolicyStream {
    source: [u8; 32],
    incarnation: [u8; 16],
}

impl PolicyStream {
    pub fn new(source: [u8; 32], incarnation: [u8; 16]) -> Result<Self> {
        if !decision::stream_valid(&source, &incarnation) {
            return Err(invalid_transition());
        }
        Ok(Self { source, incarnation })
    }
}

/// One consistent observation of the cell policy and pool evidence key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolPolicy {
    cell: CellName,
    pool: PoolName,
    roots: CellPolicySnapshot,
    signer: Option<PoolSignerSlot>,
    stream: Option<PolicyStream>,
}

impl PoolPolicy {
    /// An observation outside any active authority epoch: it admits no use that records a stream position.
    pub fn new(cell: CellName, pool: PoolName, roots: CellPolicySnapshot, signer: Option<PoolSignerSlot>) -> Self {
        Self { cell, pool, roots, signer, stream: None }
    }

    /// The observation as read from the active epoch's authenticated grant-root stream.
    pub fn in_stream(mut self, stream: PolicyStream) -> Self {
        self.stream = Some(stream);
        self
    }

    pub fn stream(&self) -> Option<PolicyStream> {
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
        match decision::agreement(self.stream.is_some(), self.roots.configured_policy, digest) {
            Agreement::Inactive => Err(unavailable()),
            Agreement::Current => Ok(()),
            Agreement::Drift => Err(Anomaly::from_code(crate::errors::CONFIGURATION_DRIFT,
                "The node's configured access policy differs from the cell's recorded revision")),
            Agreement::Missing => Err(Anomaly::from_code(crate::errors::GRANT_ROOTS,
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
    pub fn roots(&self) -> &CellPolicySnapshot {
        &self.roots
    }

    pub fn pool_signer(&self) -> Option<&PoolSignerSlot> {
        self.signer.as_ref()
    }

    pub fn versions(&self) -> PolicyVersions {
        PolicyVersions::observed(self.roots.version, self.signer.as_ref().map(PoolSignerSlot::version))
    }
}

fn invalid_transition() -> Anomaly {
    Anomaly::from_code(crate::errors::GRANT_ROOT_CHANGE, "The requested grant root change is not authorized at the current version")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_crypto::evidence::PoolSigner;

    #[test]
    fn default_observation_reaches_neither_first_revision() {
        let initial = PolicyVersions::default();
        assert_eq!(initial, PolicyVersions { cell: 0, signer: 0 });
        assert!(!initial.reach(PolicyVersions { cell: 1, signer: 0 }));
        assert!(!initial.reach(PolicyVersions { cell: 0, signer: 1 }));
    }

    #[test]
    fn absence_of_a_signer_cannot_advance_a_signer_observation() {
        let signed = PolicyVersions::observed(3, Some(1));
        let unsigned = PolicyVersions::observed(4, None);
        assert_eq!(unsigned, PolicyVersions { cell: 4, signer: 0 });
        assert!(!unsigned.reach(signed));
        assert_eq!(unsigned.join(signed), PolicyVersions { cell: 4, signer: 1 });
        assert!(signed.reach(signed));
        assert!(PolicyVersions::observed(u64::MAX, Some(u64::MAX)).reach(signed));
    }

    #[test]
    fn joined_observations_keep_both_high_water_marks() {
        let cell = PolicyVersions { cell: 7, signer: 2 };
        let signer = PolicyVersions { cell: 4, signer: 8 };
        let joined = cell.join(signer);
        assert_eq!(joined, PolicyVersions { cell: 7, signer: 8 });
        assert!(joined.reach(cell) && joined.reach(signer));
        assert!(!cell.reach(joined) && !signer.reach(joined));
    }

    #[test]
    fn issuer_installation_consumes_genesis() {
        let signer = PoolSigner::new(1, &[1; 32]);
        let issuer = crate::access::AssignmentRoot::new(signer.slot().key().clone());
        let installed = CellPolicySnapshot::genesis().with_issuer(&issuer).unwrap();
        assert_eq!(installed.version(), 1);
        assert_eq!(installed.issuer(), Some(issuer.key()));
        assert!(installed.with_issuer(&issuer).is_err());
    }

    #[test]
    fn revisions_keep_all_digest_bytes_and_advance_the_snapshot_once() {
        let mut digest = [0; 32];
        digest[31] = 1;
        let genesis = CellPolicySnapshot::genesis();
        assert!(genesis.record_policy([0; 32]).is_err());
        let first = genesis.record_policy(digest).unwrap();
        assert!(first.record_policy(digest).is_err());
        digest[31] = 2;
        let second = first.record_policy(digest).unwrap();
        let revision = second.configured_policy().unwrap();
        assert_eq!(revision.digest(), &digest);
        assert_eq!(revision.version(), 2);
        assert_eq!(second.version(), 2);
        assert!(!CellPolicySnapshot { version: 1, ..second.clone() }.valid());
        assert!(CellPolicySnapshot { version: u64::MAX, ..second }.record_policy([1; 32]).is_err());
    }

    #[test]
    fn both_stream_coordinates_must_be_named() {
        let mut source = [0; 32];
        let mut incarnation = [0; 16];
        source[31] = 1;
        incarnation[15] = 1;
        assert!(PolicyStream::new(source, incarnation).is_ok());
        assert!(PolicyStream::new([0; 32], incarnation).is_err());
        assert!(PolicyStream::new(source, [0; 16]).is_err());
    }

    #[test]
    fn only_a_policy_observed_in_stream_can_drift() {
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let stream = PolicyStream::new([1; 32], [2; 16]).unwrap();
        let roots = PoolPolicy::new(cell, pool, CellPolicySnapshot::genesis(), None);
        let missing = roots.clone().in_stream(stream).require_policy(&[3; 32]).unwrap_err();
        assert_eq!(missing.code.name, crate::errors::GRANT_ROOTS.name);
        let recorded = roots.roots().record_policy([3; 32]).unwrap();
        let observed = PoolPolicy { roots: recorded, ..roots };
        assert_eq!(observed.require_policy(&[4; 32]).unwrap_err().code.name, crate::errors::GRANT_ROOTS.name);
        assert!(observed.require_policy(&[3; 32]).is_err());
        let active = observed.in_stream(stream);
        active.require_policy(&[3; 32]).unwrap();
        assert_eq!(active.require_policy(&[4; 32]).unwrap_err().code.name, crate::errors::CONFIGURATION_DRIFT.name);
    }
}

pub fn unavailable() -> Anomaly {
    Anomaly::from_code(crate::errors::GRANT_ROOTS, "The cell's grant roots or the pool's signer are unavailable")
}

