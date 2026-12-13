//! Passive accounting for blocks owned by exact R84 fence claims.

use std::{collections::BTreeMap, num::NonZeroU64};

use serde::{Deserialize, Serialize};

use super::bound::{BlockRow, BoundRow, Mode};

mod codec;

pub type Identity = [u8; 32];

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct AccountId {
    pub issuer: Identity,
    pub account: Identity,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FenceOwner {
    pub namespace: Identity,
    pub fence: [u8; 32],
    pub generation: NonZeroU64,
    pub incarnation: [u8; 24],
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct BlockKey {
    pub bound: Vec<u8>,
    pub declaration_generation: NonZeroU64,
    pub account: AccountId,
    pub owner: FenceOwner,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HoldGrant {
    pub block: BlockKey,
    pub holder: Identity,
}

impl HoldGrant {
    fn admits(&self, block: &BlockKey, principal: Identity) -> bool {
        self.block == *block && self.holder == principal
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Receipt {
    Issued { units: u64 },
    Redeemed { reservation: Identity, units: u64 },
    Released { reservation: Identity, returned: u64 },
    CapacitySettled { fits: bool },
    Abandoned { reservation: Identity, units: u64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reservation {
    pub address: Identity,
    pub created_at: i64,
    pub deadline: i64,
    pub installation_bound: Identity,
}

/// Evidence from the ordered row judge, never an address or deadline trusted from the movement alone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReservationEffect {
    Standalone,
    Create(Reservation),
    End { address: Identity, stored: Option<Reservation> },
}

pub enum ReleaseAuthority {
    /// The deciding writer authenticated the current issuer for this database and epoch.
    CurrentIssuer,
    Holder(Identity),
    Due { deadline: i64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SettlementReason {
    NotLending,
    DueCharges,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Refusal {
    Unauthorized,
    Fenced,
    Exhausted,
    Invalid,
    ReceiptUnknown,
    SettlementRequired { reason: SettlementReason },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Block {
    pub remaining: u64,
    pub grant: HoldGrant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Charge {
    pub holder: Identity,
    pub units: u64,
    pub state: ChargeState,
    pub reservation: Option<Reservation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChargeState {
    Held,
    Released { at: i64 },
    Abandoned { at: i64 },
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Accounts {
    // All keys identify blocks, including charge keys retained after the block ends.
    blocks: BTreeMap<BlockKey, Block>,
    charges: BTreeMap<(BlockKey, Identity), Charge>,
    // These units are already included in the native Home block.
    abandoned_spent: u64,
}

impl Accounts {
    pub fn spent(&self) -> Option<u64> {
        self.charges.values().filter(|charge| charge.state == ChargeState::Held)
            .try_fold(0u64, |total, charge| total.checked_add(charge.units))
    }

    pub fn granted(&self) -> Option<u64> {
        self.blocks.values().try_fold(self.spent()?, |total, block| total.checked_add(block.remaining))
    }

    pub fn abandoned_spent(&self) -> u64 { self.abandoned_spent }

    pub fn blocks(&self) -> impl Iterator<Item = &Block> { self.blocks.values() }

    pub fn charges(&self) -> impl Iterator<Item = (&BlockKey, Identity, &Charge)> {
        self.charges.iter().map(|((block, reservation), charge)| (block, *reservation, charge))
    }

    pub fn block(&self, key: &BlockKey) -> Option<&Block> { self.blocks.get(key) }

    pub fn charge(&self, key: &BlockKey, reservation: Identity) -> Option<&Charge> {
        self.charges.get(&(key.clone(), reservation))
    }

    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty() && self.charges.is_empty() && self.abandoned_spent == 0
    }

    pub fn has_retained_obligations(&self) -> bool {
        !self.blocks.is_empty() || !self.charges.is_empty()
    }

    pub fn has_open_obligations(&self) -> bool {
        !self.blocks.is_empty() || self.charges.values().any(|charge| charge.state == ChargeState::Held)
    }

    pub fn has_due_reservations(&self, now: i64) -> bool {
        self.charges.values().any(|charge| {
            charge.state == ChargeState::Held && charge.reservation.is_some_and(|binding| now >= binding.deadline)
        })
    }

    /// Retire only past the retry floor and, for linked charges, past every cut that could revive the row.
    pub fn retire_terminal(
        &mut self, witnessed_now: i64, retry_floor: i64, restore_floor: i64,
        permanently_retired: impl Fn(&BlockKey) -> bool,
    ) {
        self.charges.retain(|(key, _), charge| {
            let at = match charge.state {
                ChargeState::Held => return true,
                ChargeState::Released { at } | ChargeState::Abandoned { at } => at,
            };
            at >= retry_floor || !permanently_retired(key)
                || charge.reservation.is_some_and(|binding| witnessed_now < binding.deadline || at >= restore_floor)
        });
    }
}

impl BoundRow {
    /// Called after ordered issuer, loss, incarnation and exact-claim admission.
    pub fn issue_external(&mut self, key: BlockKey, holder: Identity, units: u64) -> Result<Receipt, Refusal> {
        if self.external.blocks.contains_key(&key) { return Err(Refusal::Fenced); }
        if units == 0 { return Err(Refusal::Invalid); }
        if self.mode != Mode::Lending {
            return Err(Refusal::SettlementRequired { reason: SettlementReason::NotLending });
        }
        let free = self.free.checked_sub(units).ok_or(Refusal::Exhausted)?;
        let grant = HoldGrant { block: key.clone(), holder };
        self.external.blocks.insert(key, Block { remaining: units, grant });
        self.free = free;
        Ok(Receipt::Issued { units })
    }

    /// Moves an admitted block's remaining units into a Held charge at the same parent.
    pub fn redeem_external(
        &mut self, key: &BlockKey, principal: Identity, reservation: Identity, units: u64,
        now: i64, effect: ReservationEffect,
    ) -> Result<Receipt, Refusal> {
        let block = self.external.blocks.get_mut(key).ok_or(Refusal::Fenced)?;
        if !block.grant.admits(key, principal) { return Err(Refusal::Unauthorized); }
        if units == 0 { return Err(Refusal::Invalid); }
        let charge_key = (key.clone(), reservation);
        if self.external.charges.contains_key(&charge_key) { return Err(Refusal::Invalid); }
        let binding = match effect {
            ReservationEffect::Standalone => None,
            ReservationEffect::Create(binding) if binding.address == reservation
                && binding.created_at == now && binding.deadline > now
                && !self.external.charges.values().any(|charge| charge.reservation
                    .is_some_and(|linked| linked.address == binding.address)) => Some(binding),
            _ => return Err(Refusal::Invalid),
        };
        if self.debt != 0 { return Err(Refusal::Exhausted); }
        block.remaining = block.remaining.checked_sub(units).ok_or(Refusal::Exhausted)?;
        self.external.charges.insert(charge_key, Charge {
            holder: principal, units, state: ChargeState::Held, reservation: binding,
        });
        Ok(Receipt::Redeemed { reservation, units })
    }

    /// Credits all ended blocks on this parent, including zero-remaining blocks.
    /// The caller supplies the complete set from the ordered fence transition.
    pub fn end_external_blocks<'a>(&mut self, ended: impl IntoIterator<Item = &'a BlockKey>) -> Result<u64, Refusal> {
        let ended = ended.into_iter().collect::<std::collections::BTreeSet<_>>();
        let returned = ended.iter().filter_map(|key| self.external.blocks.get(*key))
            .try_fold(0u64, |total, block| total.checked_add(block.remaining)).ok_or(Refusal::Invalid)?;
        self.credit_external(returned)?;
        for key in ended {
            self.external.blocks.remove(key);
        }
        Ok(returned)
    }

    pub fn release_external(
        &mut self, key: &BlockKey, reservation: Identity, now: i64, effect: ReservationEffect, authority: ReleaseAuthority,
    ) -> Result<Receipt, Refusal> {
        let charge_key = (key.clone(), reservation);
        let charge = *self.external.charges.get(&charge_key).ok_or(Refusal::Fenced)?;
        let authorized = match authority {
            ReleaseAuthority::CurrentIssuer => true,
            ReleaseAuthority::Holder(principal) => charge.holder == principal
                && self.external.block(key).is_some_and(|block| block.grant.admits(key, principal)),
            ReleaseAuthority::Due { deadline } => charge.reservation.is_some_and(|binding| binding.deadline == deadline && now >= deadline),
        };
        if !authorized { return Err(Refusal::Unauthorized); }
        match (charge.reservation, effect) {
            (None, ReservationEffect::Standalone) => {}
            (Some(binding), ReservationEffect::End { address, stored }) if address == binding.address
                && stored.map_or(now >= binding.deadline, |stored| stored == binding) => {}
            _ => return Err(Refusal::Invalid),
        }
        match charge.state {
            ChargeState::Held => {}
            ChargeState::Released { .. } => return Ok(Receipt::Released { reservation, returned: 0 }),
            ChargeState::Abandoned { .. } => return Err(Refusal::Invalid),
        }
        self.credit_external(charge.units)?;
        self.external.charges.insert(charge_key, Charge { state: ChargeState::Released { at: now }, ..charge });
        Ok(Receipt::Released { reservation, returned: charge.units })
    }

    /// Called after the operator and both charge principals' terminal revocations are admitted.
    pub fn abandon_external(
        &mut self, key: &BlockKey, reservation: Identity, home: u64, home_block: &mut BlockRow, now: i64,
    ) -> Result<Receipt, Refusal> {
        let charge = self.external.charges.get_mut(&(key.clone(), reservation)).ok_or(Refusal::Fenced)?;
        if charge.reservation.is_some() || charge.state != ChargeState::Held { return Err(Refusal::Invalid); }
        if self.blocks.get(&home).copied().unwrap_or(0) != home_block.granted() {
            return Err(Refusal::Invalid);
        }
        let units = charge.units;
        let spent = home_block.spent.checked_add(units).ok_or(Refusal::Invalid)?;
        let granted = spent.checked_add(home_block.headroom).ok_or(Refusal::Invalid)?;
        let abandoned = self.external.abandoned_spent.checked_add(units).ok_or(Refusal::Invalid)?;
        home_block.spent = spent;
        self.blocks.insert(home, granted);
        self.external.abandoned_spent = abandoned;
        charge.state = ChargeState::Abandoned { at: now };
        Ok(Receipt::Abandoned { reservation, units })
    }

    fn credit_external(&mut self, units: u64) -> Result<(), Refusal> {
        let paid = units.min(self.debt);
        self.free = self.free.checked_add(units - paid).ok_or(Refusal::Invalid)?;
        self.debt -= paid;
        if units != 0 { self.reopen_after_credit(); }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> BlockKey {
        BlockKey {
            bound: b"app.rows/count".to_vec(),
            declaration_generation: NonZeroU64::MIN,
            account: AccountId { issuer: [1; 32], account: [2; 32] },
            owner: FenceOwner { namespace: [1; 32], fence: [3; 32], generation: NonZeroU64::MIN, incarnation: [4; 24] },
        }
    }

    #[test]
    fn fence_end_refunds_remaining_units_and_current_issuer_settles_the_original_charge_once() {
        let key = key();
        let holder = [5; 32];
        let reservation = [6; 32];
        let mut parent = BoundRow::new(10);
        assert_eq!(parent.issue_external(key.clone(), holder, 10), Ok(Receipt::Issued { units: 10 }));
        parent.enter_exact(&mut BTreeMap::new()).unwrap();
        assert_eq!(parent.free, 0);
        assert_eq!(parent.redeem_external(&key, [8; 32], reservation, 4, 1, ReservationEffect::Standalone), Err(Refusal::Unauthorized));
        assert_eq!(parent.redeem_external(&key, holder, reservation, 4, 1, ReservationEffect::Standalone),
            Ok(Receipt::Redeemed { reservation, units: 4 }));
        assert_eq!(parent.end_external_blocks([&key]), Ok(6));
        assert_eq!(parent.end_external_blocks([&key]), Ok(0));
        assert_eq!(parent.free, 6);
        assert_eq!(parent.external.spent(), Some(4));
        assert_eq!(parent.redeem_external(&key, holder, [7; 32], 1, 2, ReservationEffect::Standalone), Err(Refusal::Fenced));
        assert_eq!(parent.release_external(&key, reservation, 3, ReservationEffect::Standalone, ReleaseAuthority::Holder(holder)),
            Err(Refusal::Unauthorized));
        for returned in [4, 0] {
            assert_eq!(parent.release_external(&key, reservation, 3, ReservationEffect::Standalone,
                ReleaseAuthority::CurrentIssuer), Ok(Receipt::Released { reservation, returned }));
        }
        assert_eq!(parent.free, 10);
    }

    #[test]
    fn zero_remaining_block_round_trips_and_precedes_shape_and_stock_refusals() {
        let key = key();
        let holder = [5; 32];
        let mut parent = BoundRow::new(1);
        parent.issue_external(key.clone(), holder, 1).unwrap();
        parent.redeem_external(&key, holder, [6; 32], 1, 1, ReservationEffect::Standalone).unwrap();
        let encoded = parent.external.encode();
        assert_eq!(encoded[0], 5);
        assert_eq!(Accounts::decode(&encoded), Some(parent.external.clone()));
        assert_eq!(parent.external.block(&key).unwrap().remaining, 0);
        parent.enter_exact(&mut BTreeMap::new()).unwrap();
        assert_eq!(parent.issue_external(key.clone(), holder, 0), Err(Refusal::Fenced));
        let mut next = key;
        next.owner.generation = NonZeroU64::new(2).unwrap();
        assert_eq!(parent.issue_external(next.clone(), holder, 0), Err(Refusal::Invalid));
        assert_eq!(parent.issue_external(next, holder, 2), Err(Refusal::SettlementRequired { reason: SettlementReason::NotLending }));
        assert_eq!(Accounts::decode(&[4, 0]), None);
        assert_eq!(Accounts::decode(&[4]), Some(Accounts::default()));
    }

    #[test]
    fn abandonment_changes_held_stock_to_native_spent_without_a_credit() {
        let key = key();
        let holder = [5; 32];
        let reservation = [6; 32];
        let mut parent = BoundRow::new(10);
        let mut home = BlockRow::default();
        parent.issue_external(key.clone(), holder, 10).unwrap();
        parent.redeem_external(&key, holder, reservation, 4, 1, ReservationEffect::Standalone).unwrap();
        parent.end_external_blocks([&key]).unwrap();
        assert_eq!(parent.abandon_external(&key, reservation, 0, &mut home, 2), Ok(Receipt::Abandoned { reservation, units: 4 }));
        assert_eq!((parent.free, parent.external.spent(), home.spent), (6, Some(0), 4));
        assert_eq!(parent.external.abandoned_spent(), 4);
        assert_eq!(parent.release_external(&key, reservation, 2, ReservationEffect::Standalone,
            ReleaseAuthority::CurrentIssuer), Err(Refusal::Invalid));
        assert_eq!(parent.abandon_external(&key, reservation, 0, &mut home, 2), Err(Refusal::Invalid));

        parent.external.retire_terminal(4, 3, 0, |_| true);
        assert!(parent.external.charge(&key, reservation).is_none());
        let reopened = Accounts::decode(&parent.external.encode()).unwrap();
        assert_eq!(reopened.abandoned_spent(), home.spent);
        assert_eq!(reopened.spent(), Some(0));
        assert!(parent.accounts().unwrap().conserved());
    }

    #[test]
    fn a_linked_tombstone_survives_each_live_retry_deadline_and_restore_horizon() {
        let key = key();
        let holder = [5; 32];
        let reservation = Reservation { address: [6; 32], created_at: 1, deadline: 9, installation_bound: [7; 32] };
        let mut parent = BoundRow::new(10);
        parent.issue_external(key.clone(), holder, 10).unwrap();
        parent.redeem_external(&key, holder, reservation.address, 4, 1, ReservationEffect::Create(reservation)).unwrap();
        let effect = ReservationEffect::End { address: reservation.address, stored: Some(reservation) };
        parent.release_external(&key, reservation.address, 3, effect, ReleaseAuthority::CurrentIssuer).unwrap();

        for (now, retry_floor, restore_floor, permanent) in [(12, 3, 12, true), (8, 4, 12, true), (12, 4, 3, true), (12, 4, 12, false)] {
            parent.external.retire_terminal(now, retry_floor, restore_floor, |_| permanent);
            assert!(parent.external.charge(&key, reservation.address).is_some());
        }
        parent.external.retire_terminal(12, 4, 4, |block| block == &key);
        assert!(parent.external.charge(&key, reservation.address).is_none());
    }

    #[test]
    fn end_and_release_pay_debt_before_reopening_lending() {
        let key = key();
        let holder = [5; 32];
        let reservation = [6; 32];
        let mut parent = BoundRow::new(16);
        parent.issue_external(key.clone(), holder, 16).unwrap();
        parent.redeem_external(&key, holder, reservation, 12, 1, ReservationEffect::Standalone).unwrap();
        parent.set_max(10);
        parent.enter_exact(&mut BTreeMap::new()).unwrap();

        assert_eq!(parent.end_external_blocks([&key, &key]), Ok(4));
        assert_eq!((parent.free, parent.debt, parent.mode), (0, 2, Mode::Exact));
        assert_eq!(parent.end_external_blocks([&key]), Ok(0));
        assert_eq!(parent.release_external(&key, reservation, 2, ReservationEffect::Standalone,
            ReleaseAuthority::CurrentIssuer), Ok(Receipt::Released { reservation, returned: 12 }));
        assert_eq!((parent.free, parent.debt, parent.mode), (10, 0, Mode::Lending));
        assert!(parent.accounts().unwrap().conserved());
    }
}
