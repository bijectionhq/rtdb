//! The authority of an authenticated Cell operator.
//!
//! [`authorize`] is the one decision that admits an operator operation.
//! It joins the actor's certified operator identity, its exclusive certificate cutoff, the cell's accepted terminal
//! revocations and the typed target and effect of the exact request into one [`Permit`].
//! Each later use (dispatch, receipt issue, owner effect and reply release) advances that same permit against a fresh
//! observation and wall sample.

use rtdb_crypto::KeyDigest;
use bijection_effects::WallTime;
use rtdb_effects::certificate::certificate_cutoff;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::CellName, principal_revocation::PrincipalRevocations};
use sha2::{Digest, Sha256};

use crate::{errors::OPERATOR_DENIED, operator_step::{self, Use}};

pub use crate::operator_step::{OperatorEffect, OperatorTarget};

/// A named operator of one cell, as its admitted mTLS channel proved it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorActor {
    cell: CellName,
    name: String,
    key: KeyDigest,
    not_after: WallTime,
}

impl OperatorActor {
    /// The operator `name` of `cell`, whose handshake proved `key` under a certificate chain that ends at `not_after`.
    /// Only the listener that verified that chain may say so.
    pub fn from_handshake(cell: CellName, name: String, key: KeyDigest, not_after: WallTime) -> Self {
        Self { cell, name, key, not_after }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(cell: CellName, name: String, key: KeyDigest, not_after: WallTime) -> Self {
        Self { cell, name, key, not_after }
    }

    /// The stable lifecycle caller and receipt principal, independent of leaf renewal.
    pub fn principal(&self) -> String {
        format!("operator.{}.{}", self.cell, self.name)
    }

    /// The terminal revocation principal of this operator.
    pub fn revocation_principal(&self) -> [u8; 32] {
        let cell = self.cell.as_str().as_bytes();
        Sha256::new_with_prefix(b"rtdb.authz/operator/v1\0")
            .chain_update((cell.len() as u64).to_be_bytes())
            .chain_update(cell)
            .chain_update(self.name.as_bytes())
            .finalize().into()
    }

    /// The key this handshake proved, which a Create records as the possession-backed creator.
    pub fn proved_key(&self) -> KeyDigest {
        self.key
    }

    pub fn cell(&self) -> &CellName {
        &self.cell
    }
}

/// Hash the compact UTF-8 administrative wire value with every object recursively sorted by key.
/// Array order is significant. An encoding failure denies admission before a permit can be made.
pub fn request_digest(request: &impl serde::Serialize) -> Result<[u8; 32]> {
    let invalid = |_| denied("The operator request cannot be encoded");
    let mut value = serde_json::to_value(request).map_err(invalid)?;
    value.sort_all_objects();
    let mut bytes = Vec::new();
    serde_json::to_writer(&mut bytes, &value).map_err(invalid)?;
    Ok(Sha256::new_with_prefix(rtdb_crypto::signed::SigningDomain::OperatorRequest.as_bytes())
        .chain_update(bytes).finalize().into())
}

/// One request's exact target, effect and canonical request digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorOperation {
    pub target: OperatorTarget,
    pub effect: OperatorEffect,
    pub request: [u8; 32],
}

/// An admitted operator operation: the same actor, exact operation and certificate cutoff for every use.
#[derive(Debug)]
pub struct Permit {
    actor: OperatorActor,
    operation: OperatorOperation,
}

/// Admits `operation` for `actor` on `cell` at `now` under the cell's accepted terminal revocations.
pub fn authorize(
    cell: &CellName, actor: OperatorActor, operation: OperatorOperation, accepted: &PrincipalRevocations, now: WallTime,
) -> Result<Permit> {
    if !operator_step::operator_admitted(actor.cell.as_str(), cell.as_str(), &operation.target) {
        return Err(denied("The operator holds no authority for this operation"));
    }
    let permit = Permit { actor, operation };
    permit.advance(accepted, now)?;
    Ok(permit)
}

impl Permit {
    /// Requires the permit's certificate to be live at `now` ([`Self::require_live`]) and the actor to be unrevoked in the
    /// cell's current accepted terminal observation.
    pub fn advance(&self, accepted: &PrincipalRevocations, now: WallTime) -> Result<()> {
        let cutoff = certificate_cutoff(self.actor.not_after);
        let revoked = accepted.get(&self.actor.revocation_principal()).is_some();
        match operator_step::permit_use(now.as_micros(), cutoff.as_micros(), accepted.cell(), self.actor.cell.as_str(), revoked) {
            Use::Ended => Err(certificate_expired()),
            Use::Withdrawn => Err(denied("The operator's authority is not current")),
            Use::Stands => Ok(()),
        }
    }

    /// Requires the certificate alone, for a use already ordered under an accepted observation. It is refused once its end
    /// can have passed, although the host's wall clock is behind ([`certificate_cutoff`]).
    pub fn require_live(&self, now: WallTime) -> Result<()> {
        if !operator_step::is_live(now.as_micros(), certificate_cutoff(self.actor.not_after).as_micros()) {
            return Err(certificate_expired());
        }
        Ok(())
    }

    pub fn actor(&self) -> &OperatorActor {
        &self.actor
    }

    pub fn operation(&self) -> &OperatorOperation {
        &self.operation
    }

    pub fn writes(&self) -> bool {
        self.operation.effect.is_write()
    }
}

fn certificate_expired() -> Anomaly { denied("The operator certificate has expired") }

fn denied(message: &'static str) -> Anomaly {
    Anomaly::from_code(OPERATOR_DENIED, message)
}

#[cfg(test)]
mod tests {
    use rtdb_domain::principal_revocation::TerminalPrincipalRevocation;

    use super::*;

    #[test]
    fn operator_digest_orders_nested_maps_and_preserves_sequence_order() {
        let first = serde_json::json!({"b": {"z": 1, "a": 2}, "a": [1, 2]});
        let second = serde_json::json!({"a": [1, 2], "b": {"a": 2, "z": 1}});
        let swapped = serde_json::json!({"a": [2, 1], "b": {"a": 2, "z": 1}});
        assert_eq!(request_digest(&first).unwrap(), request_digest(&second).unwrap());
        assert_ne!(request_digest(&first).unwrap(), request_digest(&swapped).unwrap());
    }

    fn cell(name: &str) -> CellName {
        CellName::try_from(name.to_owned()).unwrap()
    }

    fn operator(node: u8, cutoff: i64) -> OperatorActor {
        OperatorActor::fixture(cell("cell-one"), format!("ops-{node}"), [0x51; 32], WallTime::from_micros(cutoff))
    }

    fn operation(effect: OperatorEffect) -> OperatorOperation {
        OperatorOperation { target: OperatorTarget::Database { name: "orders".into() }, effect, request: [7; 32] }
    }

    #[test]
    fn operator_targets_and_revocations_require_the_exact_certified_cell() {
        for target in [OperatorTarget::StoreAdmission, OperatorTarget::Members { pool: None },
            OperatorTarget::Database { name: "orders".into() }] {
            assert!(operator_step::operator_admitted("cell-one", "cell-one", &target));
            assert!(!operator_step::operator_admitted("cell-one", "cell-one-a", &target));
        }
        assert!(matches!(operator_step::permit_use(1, 2, "cell-one", "cell-one-a", false), Use::Withdrawn));
        assert!(matches!(operator_step::permit_use(2, 2, "cell-one", "cell-one-a", true), Use::Ended));
    }

    #[test]
    fn one_decision_admits_only_a_live_unrevoked_operator_of_the_exact_cell() {
        let now = WallTime::from_micros(1_000_000);
        let empty = PrincipalRevocations::empty("cell-one".to_owned());
        let permit = authorize(&cell("cell-one"), operator(1, 2_000_000), operation(OperatorEffect::Write), &empty, now).unwrap();
        assert!(permit.writes());
        assert_eq!(permit.actor().principal(), "operator.cell-one.ops-1");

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
    fn a_permit_ends_as_soon_as_its_certificate_can_have_ended() {
        let empty = PrincipalRevocations::empty("cell-one".to_owned());
        let permit = authorize(
            &cell("cell-one"), operator(1, 2_000_000), operation(OperatorEffect::Write), &empty, WallTime::from_micros(1_000_000),
        ).unwrap();
        let cutoff = 2_000_000 - i64::try_from(rtdb_effects::certificate::HOST_WALL_BEHIND.as_micros()).unwrap();
        assert!(permit.require_live(WallTime::from_micros(cutoff - 1)).is_ok());
        assert_eq!(permit.require_live(WallTime::from_micros(cutoff)).unwrap_err().code, OPERATOR_DENIED);
    }

    #[test]
    fn renewal_keeps_the_principal_and_revocation_identity() {
        let renewed = OperatorActor::fixture(cell("cell-one"), "ops-1".into(), [0x52; 32], WallTime::from_micros(9));
        assert_eq!(renewed.principal(), operator(1, 2).principal());
        assert_eq!(renewed.revocation_principal(), operator(1, 2).revocation_principal());
        assert_ne!(operator(2, 2).revocation_principal(), operator(1, 2).revocation_principal());
    }

}
