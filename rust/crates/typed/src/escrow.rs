//! External movements on a declared total bound.

use std::num::NonZeroU64;

use rtdb_budget::escrow::tenure::{Accounts, Charge};
use rtdb_value::{coord::TimedCut, principal_revocation::TerminalPrincipalRevocation, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use crate::{
    fence::{FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceNamespace, FenceRegister, FenceValue},
    model::TableName,
    submit::{BoundGroup, PutRow},
};

pub use rtdb_budget::escrow::tenure::{
    AccountId, BlockKey, ChargeState, FenceOwner, Identity, Receipt, Refusal, ReleaseAuthority,
    Reservation, ReservationEffect, SettlementReason,
};

const ORDERED_PRINCIPAL_REVOCATION_ADMISSION_COMPLETE: bool = false;

fn escrow_activation_complete() -> bool {
    ORDERED_PRINCIPAL_REVOCATION_ADMISSION_COMPLETE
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

/// Internal receipt scope assigned by the same-cell Control mTLS mount.
pub const OPERATOR_PRINCIPAL: Identity = *b"rtdb.typed.v1/escrow-operator\0\0\0";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum OperatorAction {
    Seal(FenceNamespace),
    Abandon {
        bound: BoundGroup,
        account: AccountId,
        declaration_generation: NonZeroU64,
        charge: ChargeRef,
    },
}

impl OperatorAction {
    pub fn mutation(self) -> crate::submit::Mutation {
        use crate::{fence::FenceWrite, submit::Mutation};
        match self {
            Self::Seal(namespace) => Mutation::Fence(FenceWrite::OperatorSeal { namespace }),
            Self::Abandon { bound, account, declaration_generation, charge } => Mutation::ExternalEscrow(Movement {
                bound,
                request: Request { account, declaration_generation, action: Action::AbandonCharge(charge) },
            }),
        }
    }
}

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

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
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

/// A durable floor has passed this exact generation, or this database has permanently cut the incarnation.
pub fn fence_permanently_retired(owner: FenceOwner, register: &FenceRegister, incarnation: FenceIncarnation) -> bool {
    let original = FenceIncarnation::from_bytes(owner.incarnation);
    let fence = FenceId { namespace: FenceNamespace(owner.namespace), key: FenceKey::from_bytes(owner.fence) };
    (original.database == incarnation.database && original.marker < incarnation.marker)
        || register.get(fence).is_some_and(|state| state.value > FenceValue::At(owner.generation))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveredCharge {
    Absent,
    Present { units: u64, state: ChargeState },
}

/// The exact historical charge addressed by an issuer recovery query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChargeRecovery {
    pub bound: BoundGroup,
    pub account: AccountId,
    pub declaration_generation: NonZeroU64,
    pub charge: ChargeRef,
    pub fence_end: TimedCut,
    pub possible_since: Timestamp,
}

impl ChargeRecovery {
    pub fn block(&self) -> BlockKey {
        BlockKey {
            bound: self.bound.bound_key().canonical_bytes(), declaration_generation: self.declaration_generation,
            account: self.account, owner: self.charge.owner(),
        }
    }
}

/// The protected charge and fence state opened together at an authenticated cut.
pub struct ChargeStateRead<'a> {
    pub accounts: &'a Accounts,
    pub fences: &'a FenceRegister,
    pub incarnation: FenceIncarnation,
    pub cut: TimedCut,
    pub retry_floor: Timestamp,
}

impl ChargeStateRead<'_> {
    /// `possible_since` is the earliest cut at which the authenticated attempt could have charged.
    pub fn recover(
        &self, block: &BlockKey, reservation: Identity, fence_end: TimedCut, possible_since: Timestamp,
    ) -> Result<RecoveredCharge, Refusal> {
        let owner = FenceIncarnation::from_bytes(block.owner.incarnation);
        let fence = FenceId { namespace: FenceNamespace(block.owner.namespace), key: FenceKey::from_bytes(block.owner.fence) };
        let ended_by_cut = owner.database == self.incarnation.database && owner.marker < self.incarnation.marker
            && self.incarnation.marker <= fence_end.basis.version()
            || self.fences.get(fence).is_some_and(|state| {
                state.raised_at <= fence_end.basis.version() && state.value > FenceValue::At(block.owner.generation)
            });
        if fence_end.basis.database_id() != self.incarnation.database.0
            || self.cut.basis.database_id() != self.incarnation.database.0
            || self.cut.basis.position() < fence_end.basis.position() || self.cut.system_time < fence_end.system_time
            || !ended_by_cut || self.accounts.block(block).is_some() || possible_since > fence_end.system_time
        {
            return Err(Refusal::ReceiptUnknown);
        }
        match self.accounts.charge(block, reservation) {
            Some(charge) => Ok(RecoveredCharge::Present { units: charge.units, state: charge.state }),
            None if possible_since >= self.retry_floor => Ok(RecoveredCharge::Absent),
            None => Err(Refusal::ReceiptUnknown),
        }
    }
}

/// A checked standalone charge and the terminal rows the operator decision must retain.
pub struct StandaloneAbandonment<'a> {
    block: BlockKey,
    reservation: Identity,
    charge: Charge,
    revocations: Vec<&'a TerminalPrincipalRevocation>,
}

impl<'a> StandaloneAbandonment<'a> {
    /// The caller has already admitted the cell operator independently of the revocation facts.
    pub fn select(
        block: BlockKey, reservation: Identity, accounts: &Accounts,
        terminal_revocation: impl Fn(&Identity) -> Option<&'a TerminalPrincipalRevocation>,
    ) -> Result<Self, Refusal> {
        let charge = accounts.charge(&block, reservation).ok_or(Refusal::Fenced)?;
        let principals = std::collections::BTreeSet::from([block.account.issuer, charge.holder]);
        let revocations = principals.iter().map(|principal| {
            terminal_revocation(principal).filter(|row| row.principal() == *principal).ok_or(Refusal::Unauthorized)
        }).collect::<Result<Vec<_>, _>>()?;
        if charge.reservation.is_some() || charge.state != ChargeState::Held {
            return Err(Refusal::Invalid);
        }
        Ok(Self { block, reservation, charge: *charge, revocations })
    }

    pub fn revocations(&self) -> &[&TerminalPrincipalRevocation] { &self.revocations }

    pub fn settle(
        self, parent: &mut rtdb_budget::escrow::bound::BoundRow, home: &mut rtdb_budget::escrow::bound::BlockRow,
        at: Timestamp,
    ) -> Result<Receipt, Refusal> {
        if parent.external.charge(&self.block, self.reservation) != Some(&self.charge) {
            return Err(Refusal::Invalid);
        }
        parent.abandon_external(&self.block, self.reservation, 0, home, at.0)
    }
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
    use rtdb_budget::escrow::bound::BoundRow;
    use rtdb_value::coord::{Basis, DatabaseId, Version};

    #[test]
    fn fresh_escrow_stays_closed_pending_ordered_revocation_admission() {
        assert_eq!(require_escrow_activation().unwrap_err().code, crate::errors::ESCROW_ACTIVATION_INCOMPLETE);
    }

    #[test]
    fn charge_recovery_requires_a_post_end_cut_and_a_retained_absence_horizon() {
        let database = DatabaseId([4; 16]);
        let incarnation = FenceIncarnation { database, marker: Version(2) };
        let namespace = FenceNamespace([5; 32]);
        let fence = FenceId { namespace, key: FenceKey { lineage: FenceLineage::first(database), slot: 2 } };
        let owner = fence_owner(FenceClaim { fence, value: NonZeroU64::MIN }, incarnation);
        let block = BlockKey {
            bound: vec![1], declaration_generation: NonZeroU64::MIN,
            account: AccountId { issuer: namespace.0, account: [6; 32] }, owner,
        };
        let holder = [7; 32];
        let reservation = [8; 32];
        let cut = |at| TimedCut { basis: Basis::new(database.0, at), system_time: Timestamp(at as i64) };
        let mut fences = FenceRegister::default();
        fences.raise(fence, FenceValue::At(owner.generation), Version(3));
        let mut parent = BoundRow::new(10);
        parent.issue_external(block.clone(), holder, 10).unwrap();
        let before = ChargeStateRead { accounts: &parent.external, fences: &fences, incarnation, cut: cut(4), retry_floor: Timestamp(3) };
        assert_eq!(before.recover(&block, reservation, cut(5), Timestamp(3)), Err(Refusal::ReceiptUnknown));

        parent.redeem_external(&block, holder, reservation, 4, 4, ReservationEffect::Standalone).unwrap();
        fences.raise(fence, FenceValue::Sealed, Version(5));
        assert_eq!(parent.end_external_blocks([&block]), Ok(6));
        let after = ChargeStateRead { accounts: &parent.external, fences: &fences, incarnation, cut: cut(5), retry_floor: Timestamp(3) };
        assert_eq!(after.recover(&block, reservation, cut(5), Timestamp(3)), Ok(RecoveredCharge::Present { units: 4, state: ChargeState::Held }));
        assert_eq!(after.recover(&block, [9; 32], cut(5), Timestamp(3)), Ok(RecoveredCharge::Absent));
        assert_eq!(after.recover(&block, [9; 32], cut(5), Timestamp(2)), Err(Refusal::ReceiptUnknown));
    }

    #[test]
    fn abandonment_does_not_spend_until_both_exact_principals_are_terminal() {
        use rtdb_budget::escrow::bound::BlockRow;
        use rtdb_value::principal_revocation::PrincipalRevocations;

        let issuer = [3; 32];
        let holder = [4; 32];
        let reservation = [5; 32];
        let block = BlockKey {
            bound: vec![1], declaration_generation: NonZeroU64::MIN,
            account: AccountId { issuer, account: [6; 32] },
            owner: FenceOwner { namespace: issuer, fence: [7; 32], generation: NonZeroU64::MIN, incarnation: [8; 24] },
        };
        let mut parent = BoundRow::new(10);
        parent.issue_external(block.clone(), holder, 10).unwrap();
        parent.redeem_external(&block, holder, reservation, 4, 1, ReservationEffect::Standalone).unwrap();
        let mut revoked = PrincipalRevocations::empty("cell-one".into());
        revoked.observe(TerminalPrincipalRevocation::new("cell-one".into(), holder, uuid::Uuid::from_u128(1)).unwrap()).unwrap();
        assert!(matches!(StandaloneAbandonment::select(block.clone(), reservation, &parent.external, |principal| revoked.get(principal)),
            Err(Refusal::Unauthorized)));
        revoked.observe(TerminalPrincipalRevocation::new("cell-one".into(), issuer, uuid::Uuid::from_u128(2)).unwrap()).unwrap();
        let selected = StandaloneAbandonment::select(block.clone(), reservation, &parent.external, |principal| revoked.get(principal)).unwrap();
        assert!(selected.revocations().iter().map(|row| row.principal()).eq([issuer, holder]));
        let mut home = BlockRow::default();
        assert_eq!(selected.settle(&mut parent, &mut home, Timestamp(2)), Ok(Receipt::Abandoned { reservation, units: 4 }));
        assert_eq!((parent.free, parent.debt, home.spent, parent.external.spent()), (0, 0, 4, Some(0)));
        assert!(matches!(StandaloneAbandonment::select(block, reservation, &parent.external, |principal| revoked.get(principal)),
            Err(Refusal::Invalid)));
        assert!(parent.accounts().unwrap().conserved());
    }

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
