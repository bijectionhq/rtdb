//! The authority of an authenticated framed Cell operator.
//!
//! [`authorize`] is the one decision that admits a framed operator operation.
//! It joins the actor's certified control membership, its exclusive certificate cutoff, the cell's accepted terminal
//! revocations and the typed target and effect of the exact request into one [`Permit`].
//! Each later use (dispatch, receipt issue, owner effect and reply release) advances that same permit against a fresh
//! observation and wall sample.

use rtdb_crypto::KeyDigest;
use rtdb_effects::WallTime;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::CellName, principal_revocation::PrincipalRevocations};
use sha2::{Digest, Sha256};

use crate::errors::OPERATOR_DENIED;

/// A certified control-pool member of one cell, as its admitted mTLS channel proved it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FramedOperator {
    cell: CellName,
    node: [u8; 16],
    key: KeyDigest,
    not_after: WallTime,
}

impl FramedOperator {
    /// Only the Cell peer listener's admitted control channel supplies these facts.
    pub fn authenticated_control_member(cell: CellName, node: [u8; 16], key: KeyDigest, not_after: WallTime) -> Self {
        Self { cell, node, key, not_after }
    }

    /// The stable lifecycle caller and receipt principal, independent of leaf renewal.
    pub fn principal(&self) -> String {
        format!("control-peer.{}.{}", self.cell, uuid_text(&self.node))
    }

    /// The terminal revocation principal of this control member.
    pub fn revocation_principal(&self) -> [u8; 32] {
        let cell = self.cell.as_str().as_bytes();
        Sha256::new_with_prefix(b"rtdb.authz/framed-control-member/v1\0")
            .chain_update((cell.len() as u64).to_be_bytes())
            .chain_update(cell)
            .chain_update(self.node)
            .finalize().into()
    }

    /// The key this handshake proved, which a framed Create records as the possession-backed creator.
    pub fn proved_key(&self) -> KeyDigest {
        self.key
    }

    pub fn cell(&self) -> &CellName {
        &self.cell
    }
}

/// Whether an operation can change durable state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperatorEffect {
    Read,
    Write,
}

/// The exact Cell, founder, fence, database, route or extension target a framed operation names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperatorTarget {
    FounderTrust,
    Founder { founder: [u8; 16] },
    FenceLineage { actor: [u8; 32], lineage: String },
    Create { pool: String, name: String },
    Fork { parent: String, child: String },
    Database { name: String },
    Quarantine { name: String, database: Option<[u8; 16]> },
    Move { name: String, to_pool: String },
    Route { name: String, pool: String },
    PoolSigner { name: String, pool: String },
    Extension { family: String },
}

/// One framed request's exact target, effect and canonical request digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorOperation {
    pub target: OperatorTarget,
    pub effect: OperatorEffect,
    pub request: [u8; 32],
}

/// An admitted framed operator operation: the same actor, exact operation and certificate cutoff for every use.
#[derive(Debug)]
pub struct Permit {
    actor: FramedOperator,
    operation: OperatorOperation,
}

/// Admits `operation` for `actor` on `cell` at `now` under the cell's accepted terminal revocations.
pub fn authorize(
    cell: &CellName, actor: FramedOperator, operation: OperatorOperation, accepted: &PrincipalRevocations, now: WallTime,
) -> Result<Permit> {
    if actor.cell != *cell || !control_member_grant(&operation) {
        return Err(denied("The operator holds no framed authority for this operation"));
    }
    let permit = Permit { actor, operation };
    permit.advance(accepted, now)?;
    Ok(permit)
}

/// A certified control member of the exact cell holds Cell control for every typed framed target and effect.
/// The match is exhaustive so that a new target needs its own decision here.
fn control_member_grant(operation: &OperatorOperation) -> bool {
    match &operation.target {
        OperatorTarget::FounderTrust | OperatorTarget::Founder { .. } | OperatorTarget::FenceLineage { .. }
        | OperatorTarget::Create { .. } | OperatorTarget::Fork { .. } | OperatorTarget::Database { .. }
        | OperatorTarget::Quarantine { .. } | OperatorTarget::Move { .. } | OperatorTarget::Route { .. }
        | OperatorTarget::PoolSigner { .. } | OperatorTarget::Extension { .. } => true,
    }
}

impl Permit {
    /// Requires the permit's certificate cutoff to be strictly after `now` and the actor to be unrevoked in the
    /// cell's current accepted terminal observation.
    pub fn advance(&self, accepted: &PrincipalRevocations, now: WallTime) -> Result<()> {
        self.require_live(now)?;
        if accepted.cell() != self.actor.cell.as_str() || accepted.get(&self.actor.revocation_principal()).is_some() {
            return Err(denied("The control peer's authority is not current"));
        }
        Ok(())
    }

    /// Requires the certificate cutoff alone, for a use already ordered under an accepted observation.
    pub fn require_live(&self, now: WallTime) -> Result<()> {
        if now >= self.actor.not_after {
            return Err(denied("The control peer certificate has expired"));
        }
        Ok(())
    }

    pub fn actor(&self) -> &FramedOperator {
        &self.actor
    }

    pub fn operation(&self) -> &OperatorOperation {
        &self.operation
    }

    pub fn writes(&self) -> bool {
        self.operation.effect == OperatorEffect::Write
    }
}

fn uuid_text(node: &[u8; 16]) -> String {
    let hex = node.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    format!("{}-{}-{}-{}-{}", &hex[0..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..32])
}

fn denied(message: &'static str) -> Anomaly {
    Anomaly::from_code(OPERATOR_DENIED, message)
}

#[cfg(test)]
mod tests {
    use rtdb_domain::principal_revocation::TerminalPrincipalRevocation;

    use super::*;

    fn cell(name: &str) -> CellName {
        CellName::try_from(name.to_owned()).unwrap()
    }

    fn operator(node: u8, cutoff: i64) -> FramedOperator {
        FramedOperator::authenticated_control_member(cell("cell-one"), [node; 16], [0x51; 32], WallTime::from_micros(cutoff))
    }

    fn operation(effect: OperatorEffect) -> OperatorOperation {
        OperatorOperation { target: OperatorTarget::Database { name: "orders".into() }, effect, request: [7; 32] }
    }

    #[test]
    fn one_decision_admits_only_a_live_unrevoked_operator_of_the_exact_cell() {
        let now = WallTime::from_micros(1_000_000);
        let empty = PrincipalRevocations::empty("cell-one".to_owned());
        let permit = authorize(&cell("cell-one"), operator(1, 2_000_000), operation(OperatorEffect::Write), &empty, now).unwrap();
        assert!(permit.writes());
        assert_eq!(permit.actor().principal(), "control-peer.cell-one.01010101-0101-0101-0101-010101010101");

        let foreign = authorize(&cell("cell-two"), operator(1, 2_000_000), operation(OperatorEffect::Read), &empty, now);
        assert_eq!(foreign.unwrap_err().code, OPERATOR_DENIED);
        let at_cutoff = authorize(&cell("cell-one"), operator(1, 1_000_000), operation(OperatorEffect::Read), &empty, now);
        assert_eq!(at_cutoff.unwrap_err().code, OPERATOR_DENIED);
        let other_cell = PrincipalRevocations::empty("cell-two".to_owned());
        assert_eq!(permit.advance(&other_cell, now).unwrap_err().code, OPERATOR_DENIED);

        let mut revoked = empty;
        revoked.observe(TerminalPrincipalRevocation::new(
            "cell-one".to_owned(), permit.actor().revocation_principal(), uuid::Uuid::from_u128(1),
        ).unwrap()).unwrap();
        assert_eq!(permit.advance(&revoked, now).unwrap_err().code, OPERATOR_DENIED);
        assert!(authorize(&cell("cell-one"), operator(2, 2_000_000), operation(OperatorEffect::Read), &revoked, now).is_ok());
        assert_eq!(permit.require_live(WallTime::from_micros(2_000_000)).unwrap_err().code, OPERATOR_DENIED);
    }

    #[test]
    fn renewal_keeps_the_principal_and_revocation_identity() {
        let renewed = FramedOperator::authenticated_control_member(cell("cell-one"), [1; 16], [0x52; 32], WallTime::from_micros(9));
        assert_eq!(renewed.principal(), operator(1, 2).principal());
        assert_eq!(renewed.revocation_principal(), operator(1, 2).revocation_principal());
        assert_ne!(operator(2, 2).revocation_principal(), operator(1, 2).revocation_principal());
    }

}
