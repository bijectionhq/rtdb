//! External movements on a declared total bound.

use std::num::NonZeroU64;

use serde::Serialize;

use crate::{
    fence::{FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceNamespace, FenceRegister, FenceValue},
    model::TableName,
    submit::{BoundGroup, PutRow},
};

pub use rtdb_budget::escrow::tenure::{
    AccountId, BlockKey, FenceOwner, Identity, Receipt, Refusal, ReleaseAuthority,
    Reservation, ReservationEffect, SettlementReason,
};

fn escrow_activation_complete() -> bool {
    // Activation requires the loss barrier and restore/loss reconciliation,
    // atomic refunds on fence ends, and ordered reads of principal revocations.
    false
}

pub fn require_escrow_activation() -> rtdb_value::error::Result<()> {
    if escrow_activation_complete() {
        return Ok(());
    }
    let code = crate::errors::ESCROW_ACTIVATION_INCOMPLETE;
    let feature = code.name;
    Err(rtdb_value::error::Anomaly::from_code(code, "External escrow activation is incomplete")
        .with_context("feature", feature.into()))
}

pub const ABANDON_FEATURE: &str = "escrow-abandon";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct Request {
    pub account: AccountId,
    pub declaration_generation: NonZeroU64,
    pub action: Action,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum Action {
    Issue { holder: Identity, units: u64, fence: FenceId },
    Redeem { reservation: Identity, units: u64, fence: FenceId },
    Release(ChargeRef),
    SettleCapacity { units: u64 },
    AbandonCharge(ChargeRef),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct ChargeRef {
    pub reservation: Identity,
    pub original_claim: FenceClaim,
    pub original_incarnation: FenceIncarnation,
}

impl ChargeRef {
    pub fn from_owner(reservation: Identity, owner: FenceOwner) -> Self {
        Self {
            reservation,
            original_claim: FenceClaim {
                fence: FenceId { namespace: FenceNamespace(owner.namespace), key: FenceKey::from_bytes(owner.fence) },
                value: owner.generation,
            },
            original_incarnation: FenceIncarnation::from_bytes(owner.incarnation),
        }
    }

    pub fn owner(self) -> FenceOwner {
        fence_owner(self.original_claim, self.original_incarnation)
    }
}

pub fn fence_owner(claim: FenceClaim, incarnation: FenceIncarnation) -> FenceOwner {
    FenceOwner {
        namespace: claim.fence.namespace.0, fence: claim.fence.key.bytes(),
        generation: claim.value, incarnation: incarnation.bytes(),
    }
}

pub fn fence_ended(owner: FenceOwner, register: &FenceRegister, incarnation: FenceIncarnation) -> bool {
    let fence = FenceId { namespace: FenceNamespace(owner.namespace), key: FenceKey::from_bytes(owner.fence) };
    owner.incarnation != incarnation.bytes()
        || register.get(fence).is_none_or(|state| state.value != FenceValue::At(owner.generation))
        || register.enrollment(fence.namespace, fence.key.lineage.ledger)
            .is_none_or(|issuer| issuer.lineage != fence.key.lineage)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Movement {
    pub bound: BoundGroup,
    pub request: Request,
}

impl Movement {
    /// Opens the one claim selected by the movement, from the common request premises.
    pub fn selected_owner(&self, claims: &[FenceClaim], incarnation: Option<FenceIncarnation>) -> Option<FenceOwner> {
        let (Action::Issue { fence, .. } | Action::Redeem { fence, .. }) = self.request.action else { return None };
        if fence.namespace != FenceNamespace::of_principal(self.request.account.issuer) {
            return None;
        }
        let mut selected = claims.iter().filter(|claim| claim.fence == fence);
        let claim = *selected.next()?;
        if selected.next().is_some() {
            return None;
        }
        Some(fence_owner(claim, incarnation?))
    }

    pub fn block_key(&self, claim: FenceClaim, incarnation: FenceIncarnation) -> BlockKey {
        self.key_for_owner(fence_owner(claim, incarnation))
    }

    pub fn key_for_owner(&self, owner: FenceOwner) -> BlockKey {
        BlockKey {
            bound: self.bound.bound_key().canonical_bytes(),
            declaration_generation: self.request.declaration_generation,
            account: self.request.account,
            owner,
        }
    }
}

/// The application effects that are contingent on a single escrow movement.
pub enum Order<'a> {
    Standalone(&'a Movement),
    Reservation {
        movement: &'a Movement,
        table: &'a TableName,
        row: &'a PutRow,
        fit: &'a BoundGroup,
    },
    Release {
        movement: &'a Movement,
        table: &'a TableName,
        place: &'a [u8],
        id: &'a [u8],
    },
}

impl<'a> Order<'a> {
    pub fn movement(&self) -> &'a Movement {
        match self {
            Self::Standalone(movement) | Self::Reservation { movement, .. } | Self::Release { movement, .. } => movement,
        }
    }
}

pub fn reservation_address(table: &TableName, key: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new_with_prefix(b"rtdb.escrow/reservation/v1\0");
    let table = table.to_string();
    digest.update((table.len() as u64).to_be_bytes());
    digest.update(table.as_bytes());
    digest.update(key);
    digest.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fence::{FenceLineage, FenceNamespace};
    use rtdb_value::coord::{DatabaseId, Version};

    #[test]
    fn selected_escrow_owner_binds_the_named_claim_and_original_incarnation() {
        let issuer = [3; 32];
        let database = DatabaseId([4; 16]);
        let incarnation = FenceIncarnation { database, marker: Version(7) };
        let fence = FenceId {
            namespace: FenceNamespace::of_principal(issuer),
            key: FenceKey { lineage: FenceLineage::first(database), slot: 2 },
        };
        let claim = FenceClaim { fence, value: NonZeroU64::new(8).unwrap() };
        let unrelated = FenceClaim { fence: FenceId { key: FenceKey { slot: 1, ..fence.key }, ..fence }, ..claim };
        let reservation = [5; 32];
        let mut movement = Movement {
            bound: BoundGroup { table: TableName::new("app", "jobs").unwrap(), index: "cap".into(), scope: Vec::new() },
            request: Request {
                account: AccountId { issuer, account: [6; 32] }, declaration_generation: NonZeroU64::MIN,
                action: Action::Redeem { reservation, units: 1, fence },
            },
        };

        let owner = movement.selected_owner(&[unrelated, claim], Some(incarnation)).unwrap();
        let recovered = ChargeRef::from_owner(reservation, owner);
        assert_eq!(recovered, ChargeRef { reservation, original_claim: claim, original_incarnation: incarnation });
        assert_eq!(recovered.owner(), owner);
        assert_eq!(movement.selected_owner(&[unrelated], Some(incarnation)), None);
        assert_eq!(movement.selected_owner(&[claim], None), None);
        assert_eq!(movement.selected_owner(&[claim, claim], Some(incarnation)), None);
        movement.request.account.issuer = [9; 32];
        assert_eq!(movement.selected_owner(&[claim], Some(incarnation)), None);
    }
}
