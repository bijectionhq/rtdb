//! External leases on a bound's parent.
//! Every redemption is ordered against the lease's current issuer, holder and tenure.

use std::collections::BTreeMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::bound::{BoundRow, LEASE_MICROS, Mode};

pub type Identity = [u8; 32];

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct AccountId {
    pub issuer: Identity,
    pub account: Identity,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Request {
    pub account: AccountId,
    pub generation: u64,
    pub action: Action,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Action {
    Issue { holder: Identity, units: u64 },
    Redeem { reservation: Identity, units: u64 },
    Reclaim,
    Release { reservation: Identity },
    SettleCapacity { units: u64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Receipt {
    Issued { units: u64, expires: i64 },
    Redeemed { reservation: Identity, units: u64 },
    Reclaimed { returned: u64, seal: Option<ReclaimSeal> },
    Released { reservation: Identity, returned: u64 },
    CapacitySettled { fits: bool },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReclaimSeal {
    pub generation: u64,
    pub reservations: Identity,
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

enum ReleaseAuthority {
    Principal(Identity),
    Due { deadline: i64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Refusal {
    Unauthorized,
    Fenced,
    Exhausted,
    Invalid,
    LeaseUnavailable,
    ReceiptUnknown,
    SettlementRequired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Lease {
    holder: Identity,
    incarnation: Identity,
    expires: i64,
    lent_under: u64,
    remaining: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Charge {
    generation: u64,
    holder: Identity,
    units: u64,
    state: ChargeState,
    reservation: Option<Reservation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ChargeState {
    Held,
    Released { at: i64 },
    LegacyReleased,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Account {
    generation: u64,
    lease: Option<Lease>,
    charges: BTreeMap<Identity, Charge>,
    sealed: BTreeMap<u64, Sealed>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Sealed {
    returned: u64,
    reservations: Identity,
}

impl Sealed {
    fn receipt(self, generation: u64) -> Receipt {
        Receipt::Reclaimed {
            returned: self.returned,
            seal: Some(ReclaimSeal { generation, reservations: self.reservations }),
        }
    }
}

impl Account {
    fn seal(&mut self, id: AccountId) -> Sealed {
        let returned = self.lease.take().map_or(0, |lease| lease.remaining);
        let mut reservations = Sha256::new_with_prefix(b"rtdb.escrow/reclaim/v2\0");
        reservations.update(id.issuer);
        reservations.update(id.account);
        reservations.update(self.generation.to_be_bytes());
        for (reservation, charge) in &self.charges {
            if charge.generation == self.generation && charge.state == ChargeState::Held {
                reservations.update(reservation);
                reservations.update(charge.holder);
                reservations.update(charge.units.to_be_bytes());
                match charge.reservation {
                    Some(binding) => {
                        reservations.update([1]);
                        reservations.update(binding.address);
                        reservations.update(binding.created_at.to_be_bytes());
                        reservations.update(binding.deadline.to_be_bytes());
                        reservations.update(binding.installation_bound);
                    }
                    None => reservations.update([0]),
                }
            }
        }
        let sealed = Sealed { returned, reservations: reservations.finalize().into() };
        self.sealed.insert(self.generation, sealed);
        sealed
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Accounts(BTreeMap<AccountId, Account>);

impl Accounts {
    pub fn spent(&self) -> u64 {
        self.0.values().flat_map(|account| account.charges.values()).filter(|charge| charge.state == ChargeState::Held)
            .fold(0u64, |total, charge| total.saturating_add(charge.units))
    }

    pub fn granted(&self) -> u64 {
        self.0.values().filter_map(|account| account.lease)
            .fold(self.spent(), |total, lease| total.saturating_add(lease.remaining))
    }

    pub(super) fn seal_all(&mut self) -> u64 {
        self.0.iter_mut().filter(|(_, account)| account.lease.is_some())
            .fold(0u64, |total, (&id, account)| total.saturating_add(account.seal(id).returned))
    }

    pub fn has_leases(&self) -> bool { self.0.values().any(|account| account.lease.is_some()) }

    pub fn has_due_reservations(&self, now: i64) -> bool {
        self.0.values().flat_map(|account| account.charges.values()).any(|charge| {
            charge.state == ChargeState::Held && charge.reservation.is_some_and(|binding| now >= binding.deadline)
        })
    }

    pub fn reclaim_receipt(&self, id: AccountId, generation: u64) -> Option<Receipt> {
        Some(self.0.get(&id)?.sealed.get(&generation)?.receipt(generation))
    }

    pub fn reservation(&self, id: AccountId, generation: u64, reservation: Identity) -> Option<Reservation> {
        let charge = self.0.get(&id)?.charges.get(&reservation)?;
        (charge.generation == generation && charge.state == ChargeState::Held).then_some(charge.reservation).flatten()
    }

    pub fn released_reservation(&self, id: AccountId, generation: u64, reservation: Identity) -> Option<Reservation> {
        let charge = self.0.get(&id)?.charges.get(&reservation)?;
        (charge.generation == generation && charge.state != ChargeState::Held).then_some(charge.reservation).flatten()
    }

    /// A released charge can be forgotten only after its retry horizon and once its generation can no longer debit.
    pub fn retire_released(&mut self, now: i64, retry_floor: i64) {
        for account in self.0.values_mut() {
            let live_generation = account.lease.filter(|lease| now < lease.expires).map(|_| account.generation);
            account.charges.retain(|_, charge| {
                match charge.state {
                    ChargeState::Held => true,
                    ChargeState::LegacyReleased => {
                        charge.state = ChargeState::Released { at: now };
                        true
                    }
                    ChargeState::Released { at } => at >= retry_floor || live_generation == Some(charge.generation)
                        || charge.reservation.is_some_and(|binding| now < binding.deadline),
                }
            });
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = vec![4];
        for (id, account) in &self.0 {
            bytes.extend(id.issuer);
            bytes.extend(id.account);
            bytes.extend(account.generation.to_be_bytes());
            match account.lease {
                None => bytes.push(0),
                Some(lease) => {
                    bytes.push(1);
                    bytes.extend(lease.holder);
                    bytes.extend(lease.incarnation);
                    bytes.extend(lease.expires.to_be_bytes());
                    bytes.extend(lease.lent_under.to_be_bytes());
                    bytes.extend(lease.remaining.to_be_bytes());
                }
            }
            bytes.extend((account.charges.len() as u64).to_be_bytes());
            for (reservation, charge) in &account.charges {
                bytes.extend(reservation);
                bytes.extend(charge.generation.to_be_bytes());
                bytes.extend(charge.holder);
                bytes.extend(charge.units.to_be_bytes());
                match charge.state {
                    ChargeState::Held => bytes.push(0),
                    ChargeState::LegacyReleased => bytes.push(1),
                    ChargeState::Released { at } => {
                        bytes.push(2);
                        bytes.extend(at.to_be_bytes());
                    }
                }
                match charge.reservation {
                    Some(binding) => {
                        bytes.push(1);
                        bytes.extend(binding.address);
                        bytes.extend(binding.created_at.to_be_bytes());
                        bytes.extend(binding.deadline.to_be_bytes());
                        bytes.extend(binding.installation_bound);
                    }
                    None => bytes.push(0),
                }
            }
            bytes.extend((account.sealed.len() as u64).to_be_bytes());
            for (generation, sealed) in &account.sealed {
                bytes.extend(generation.to_be_bytes());
                bytes.extend(sealed.returned.to_be_bytes());
                bytes.extend(sealed.reservations);
            }
        }
        bytes
    }

    pub fn decode(mut bytes: &[u8]) -> Option<Self> {
        fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
            let (field, rest) = bytes.split_first_chunk()?;
            *bytes = rest;
            Some(*field)
        }

        let [version @ (1..=4)] = take::<1>(&mut bytes)? else { return None };
        let mut accounts = BTreeMap::new();
        while !bytes.is_empty() {
            let id = AccountId { issuer: take(&mut bytes)?, account: take(&mut bytes)? };
            let generation = u64::from_be_bytes(take(&mut bytes)?);
            let lease = match take(&mut bytes)? {
                [0] => None,
                [1] => Some(Lease {
                    holder: take(&mut bytes)?,
                    incarnation: take(&mut bytes)?,
                    expires: i64::from_be_bytes(take(&mut bytes)?),
                    lent_under: u64::from_be_bytes(take(&mut bytes)?),
                    remaining: u64::from_be_bytes(take(&mut bytes)?),
                }),
                _ => return None,
            };
            let count = u64::from_be_bytes(take(&mut bytes)?);
            let mut charges = BTreeMap::new();
            for _ in 0..count {
                let id = take(&mut bytes)?;
                let generation = u64::from_be_bytes(take(&mut bytes)?);
                let holder = take(&mut bytes)?;
                let units = u64::from_be_bytes(take(&mut bytes)?);
                let state = match take(&mut bytes)? {
                    [0] => ChargeState::Held,
                    [1] => ChargeState::LegacyReleased,
                    [2] if version >= 3 => ChargeState::Released { at: i64::from_be_bytes(take(&mut bytes)?) },
                    _ => return None,
                };
                let reservation = if version >= 4 {
                    match take(&mut bytes)? {
                        [0] => None,
                        [1] => {
                            let address = take(&mut bytes)?;
                            let created_at = i64::from_be_bytes(take(&mut bytes)?);
                            let deadline = i64::from_be_bytes(take(&mut bytes)?);
                            let installation_bound = take(&mut bytes)?;
                            if deadline <= created_at { return None; }
                            Some(Reservation { address, created_at, deadline, installation_bound })
                        }
                        _ => return None,
                    }
                } else {
                    None
                };
                if generation == 0 || units == 0 || charges.insert(id, Charge { generation, holder, units, state, reservation }).is_some() {
                    return None;
                }
            }
            let mut sealed = BTreeMap::new();
            if version >= 2 {
                let count = u64::from_be_bytes(take(&mut bytes)?);
                for _ in 0..count {
                    let sealed_generation = u64::from_be_bytes(take(&mut bytes)?);
                    let receipt = Sealed { returned: u64::from_be_bytes(take(&mut bytes)?), reservations: take(&mut bytes)? };
                    if sealed_generation == 0 || sealed_generation > generation
                        || sealed_generation == generation && lease.is_some()
                        || sealed.insert(sealed_generation, receipt).is_some()
                    {
                        return None;
                    }
                }
            }
            if generation == 0 || charges.values().any(|charge| charge.generation > generation)
                || accounts.insert(id, Account { generation, lease, charges, sealed }).is_some()
            {
                return None;
            }
        }
        Some(Self(accounts))
    }
}

impl BoundRow {
    /// Applies a movement after the caller has authenticated its principal at the ordered predecessor.
    pub fn move_external(
        &mut self, principal: Identity, incarnation: Identity, request: Request, now: i64, effect: ReservationEffect,
    ) -> Result<Receipt, Refusal> {
        let Request { account: id, generation, action } = request;
        let issuer = principal == id.issuer;
        if generation == 0 {
            return Err(Refusal::Invalid);
        }
        if matches!(action, Action::Issue { .. } | Action::Reclaim) && !issuer {
            return Err(Refusal::Unauthorized);
        }
        if let Action::Issue { holder, units } = action {
            if units == 0 {
                return Err(Refusal::Invalid);
            }
            let current = self.external.0.get(&id);
            if current.is_some_and(|account| generation <= account.generation) {
                return Err(Refusal::Fenced);
            }
            let returned = current.and_then(|account| account.lease).map_or(0, |lease| lease.remaining);
            let available = self.free.saturating_add(returned.saturating_sub(self.debt));
            if self.mode != Mode::Lending || units > available {
                return Err(Refusal::LeaseUnavailable);
            }
            let expires = now.saturating_add(LEASE_MICROS);
            if expires <= now {
                return Err(Refusal::Invalid);
            }
            if let Some(account) = self.external.0.get_mut(&id).filter(|account| account.lease.is_some()) {
                account.seal(id);
            }
            self.returned(returned);
            self.free -= units;
            let account = self.external.0.entry(id).or_default();
            account.generation = generation;
            account.lease = Some(Lease { holder, incarnation, expires, lent_under: self.max, remaining: units });
            return Ok(Receipt::Issued { units, expires });
        }
        if let ReservationEffect::Create(binding) = effect
            && self.external.0.values().any(|account| account.charges.contains_key(&binding.address))
        {
            return Err(Refusal::Invalid);
        }
        let account = self.external.0.get_mut(&id).ok_or(Refusal::Fenced)?;
        match action {
            Action::Redeem { reservation, units } => {
                if units == 0 {
                    return Err(Refusal::Invalid);
                }
                let lease = account.lease.as_mut().filter(|lease| account.generation == generation
                    && lease.incarnation == incarnation && now < lease.expires && lease.lent_under <= self.max)
                    .ok_or(Refusal::Fenced)?;
                if lease.holder != principal {
                    return Err(Refusal::Unauthorized);
                }
                if account.charges.contains_key(&reservation) {
                    return Err(Refusal::Invalid);
                }
                if units > lease.remaining {
                    return Err(Refusal::LeaseUnavailable);
                }
                let binding = match effect {
                    ReservationEffect::Standalone => None,
                    ReservationEffect::Create(binding) if binding.address == reservation
                        && binding.created_at == now && binding.deadline > now => Some(binding),
                    _ => return Err(Refusal::Invalid),
                };
                lease.remaining -= units;
                account.charges.insert(reservation, Charge {
                    generation, holder: principal, units, state: ChargeState::Held, reservation: binding,
                });
                Ok(Receipt::Redeemed { reservation, units })
            }
            Action::Reclaim => {
                if let Some(sealed) = account.sealed.get(&generation) {
                    return Ok(sealed.receipt(generation));
                }
                if account.generation != generation {
                    return Err(Refusal::Fenced);
                }
                let sealed = account.seal(id);
                self.returned(sealed.returned);
                if sealed.returned != 0 {
                    self.reopen_after_credit();
                }
                Ok(sealed.receipt(generation))
            }
            Action::Release { reservation } =>
                self.release_reservation(id, generation, reservation, now, effect, ReleaseAuthority::Principal(principal)),
            Action::Issue { .. } => unreachable!("issuance was handled before opening an account"),
            Action::SettleCapacity { .. } => Err(Refusal::Invalid),
        }
    }

    /// Releases an exact linked charge under the runtime's witnessed deadline, including after its generation is sealed.
    pub fn release_due_reservation(&mut self, request: Request, now: i64, deadline: i64, effect: ReservationEffect) -> Result<Receipt, Refusal> {
        let Request { account, generation, action: Action::Release { reservation } } = request else { return Err(Refusal::Invalid); };
        if generation == 0 { return Err(Refusal::Invalid); }
        self.release_reservation(account, generation, reservation, now, effect, ReleaseAuthority::Due { deadline })
    }

    fn release_reservation(
        &mut self, id: AccountId, generation: u64, reservation: Identity, now: i64, effect: ReservationEffect,
        authority: ReleaseAuthority,
    ) -> Result<Receipt, Refusal> {
        let charge = self.external.0.get_mut(&id).and_then(|account| account.charges.get_mut(&reservation))
            .filter(|charge| charge.generation == generation).ok_or(Refusal::Fenced)?;
        let authorized = match authority {
            ReleaseAuthority::Principal(principal) => principal == id.issuer || principal == charge.holder,
            ReleaseAuthority::Due { deadline } => charge.reservation.is_some_and(|binding| binding.deadline == deadline && now >= deadline),
        };
        if !authorized { return Err(Refusal::Unauthorized); }
        match (charge.reservation, effect) {
            (None, ReservationEffect::Standalone) => {}
            (Some(binding), ReservationEffect::End { address, stored }) if address == binding.address
                && match stored {
                    Some(stored) => stored == binding,
                    None => now >= binding.deadline,
                } => {}
            _ => return Err(Refusal::Invalid),
        }
        let returned = match charge.state {
            ChargeState::Held => {
                charge.state = ChargeState::Released { at: now };
                charge.units
            }
            ChargeState::Released { .. } | ChargeState::LegacyReleased => 0,
        };
        self.returned(returned);
        if returned != 0 {
            self.reopen_after_credit();
        }
        Ok(Receipt::Released { reservation, returned })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ISSUER: Identity = [1; 32];
    const HOLDER: Identity = [2; 32];
    const INCARNATION: Identity = [3; 32];

    fn request(generation: u64, action: Action) -> Request {
        Request { account: AccountId { issuer: ISSUER, account: [4; 32] }, generation, action }
    }

    #[test]
    fn reclaim_seals_unspent_credit_while_reservations_survive_the_tenure() {
        let mut parent = BoundRow::new(100);
        let issue = Action::Issue { holder: HOLDER, units: 70 };
        let redeem = Action::Redeem { reservation: [5; 32], units: 30 };
        assert_eq!(parent.move_external(ISSUER, INCARNATION, request(1, issue), 0, ReservationEffect::Standalone),
            Ok(Receipt::Issued { units: 70, expires: LEASE_MICROS }));
        assert_eq!(parent.move_external([7; 32], INCARNATION, request(1, redeem), 1, ReservationEffect::Standalone), Err(Refusal::Unauthorized));
        assert_eq!(parent.move_external(HOLDER, [8; 32], request(1, redeem), 1, ReservationEffect::Standalone), Err(Refusal::Fenced));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, redeem), 1, ReservationEffect::Standalone),
            Ok(Receipt::Redeemed { reservation: [5; 32], units: 30 }));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, redeem), 1, ReservationEffect::Standalone), Err(Refusal::Invalid));
        let reclaim = parent.move_external(ISSUER, INCARNATION, request(1, Action::Reclaim), 2, ReservationEffect::Standalone).unwrap();
        assert!(matches!(reclaim, Receipt::Reclaimed { returned: 40, seal: Some(ReclaimSeal { generation: 1, .. }) }));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, redeem), 2, ReservationEffect::Standalone), Err(Refusal::Fenced));
        assert_eq!(parent.move_external(ISSUER, INCARNATION, request(1, issue), 2, ReservationEffect::Standalone), Err(Refusal::Fenced));
        assert_eq!((parent.free, parent.external.granted()), (70, 30));
        assert!(parent.accounts().conserved());
        assert_eq!(Accounts::decode(&parent.external.encode()), Some(parent.external.clone()));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, Action::Release { reservation: [5; 32] }), 3, ReservationEffect::Standalone),
            Ok(Receipt::Released { reservation: [5; 32], returned: 30 }));
        assert_eq!((parent.free, parent.external.granted()), (100, 0));
        assert_eq!(parent.move_external(ISSUER, INCARNATION, request(2, issue), 4, ReservationEffect::Standalone),
            Ok(Receipt::Issued { units: 70, expires: 4 + LEASE_MICROS }));
        parent.external = Accounts::decode(&parent.external.encode()).unwrap();
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, Action::Reclaim), 5, ReservationEffect::Standalone), Err(Refusal::Unauthorized));
        assert_eq!(parent.move_external(ISSUER, INCARNATION, request(1, Action::Reclaim), 5, ReservationEffect::Standalone), Ok(reclaim));
        assert_eq!((parent.free, parent.external.granted()), (30, 70));
        assert!(parent.accounts().conserved());
    }

    #[test]
    fn closing_lending_fences_external_headroom_and_preserves_a_redeemed_reservation() {
        let mut parent = BoundRow::new(10);
        parent.move_external(ISSUER, INCARNATION, request(1, Action::Issue { holder: HOLDER, units: 10 }), 0, ReservationEffect::Standalone).unwrap();
        parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: [5; 32], units: 7 }), 1, ReservationEffect::Standalone).unwrap();
        parent.enter_exact(&mut BTreeMap::new()).unwrap();
        assert_eq!((parent.mode, parent.free, parent.external.granted()), (Mode::Exact, 3, 7));
        assert!(parent.accounts().conserved());
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: [6; 32], units: 1 }), 2, ReservationEffect::Standalone),
            Err(Refusal::Fenced));
    }

    #[test]
    fn charge_retirement_waits_for_the_retry_floor_and_for_the_generation_to_stop_spending() {
        let mut parent = BoundRow::new(10);
        let issue = Action::Issue { holder: HOLDER, units: 7 };
        let released = [5; 32];
        let held = [6; 32];
        parent.move_external(ISSUER, INCARNATION, request(1, issue), 0, ReservationEffect::Standalone).unwrap();
        for reservation in [released, held] {
            parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation, units: 2 }), 1, ReservationEffect::Standalone).unwrap();
        }
        let release = Action::Release { reservation: released };
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, release), 2, ReservationEffect::Standalone),
            Ok(Receipt::Released { reservation: released, returned: 2 }));
        parent.external = Accounts::decode(&parent.external.encode()).unwrap();

        parent.external.retire_released(5, 3);
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, release), 5, ReservationEffect::Standalone),
            Ok(Receipt::Released { reservation: released, returned: 0 }));
        parent.move_external(ISSUER, INCARNATION, request(1, Action::Reclaim), 6, ReservationEffect::Standalone).unwrap();
        parent.external.retire_released(7, 2);
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, release), 7, ReservationEffect::Standalone),
            Ok(Receipt::Released { reservation: released, returned: 0 }));
        parent.external.retire_released(8, 3);
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, release), 8, ReservationEffect::Standalone), Err(Refusal::Fenced));
        assert_eq!(parent.external.spent(), 2);
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: released, units: 2 }), 8, ReservationEffect::Standalone),
            Err(Refusal::Fenced));
        assert!(parent.accounts().conserved());
    }

    #[test]
    fn sealed_charge_requires_the_exact_reservation_or_its_deadline() {
        let mut parent = BoundRow::new(10);
        let address = [5; 32];
        let reservation = Reservation { address, created_at: 1, deadline: 20, installation_bound: [7; 32] };
        parent.move_external(ISSUER, INCARNATION, request(1, Action::Issue { holder: HOLDER, units: 7 }), 0,
            ReservationEffect::Standalone).unwrap();
        parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: address, units: 2 }), 1,
            ReservationEffect::Create(reservation)).unwrap();
        parent.move_external(ISSUER, INCARNATION, request(1, Action::Reclaim), 2, ReservationEffect::Standalone).unwrap();
        parent.external = Accounts::decode(&parent.external.encode()).unwrap();

        let release = request(1, Action::Release { reservation: address });
        let absent = ReservationEffect::End { address, stored: None };
        assert_eq!(parent.move_external(ISSUER, INCARNATION, release, 19, absent), Err(Refusal::Invalid));
        let different = ReservationEffect::End { address, stored: Some(Reservation { created_at: 3, ..reservation }) };
        assert_eq!(parent.move_external(ISSUER, INCARNATION, release, 19, different), Err(Refusal::Invalid));
        assert_eq!((parent.free, parent.external.spent()), (8, 2));
        assert_eq!(parent.move_external(ISSUER, INCARNATION, release, 20, absent),
            Ok(Receipt::Released { reservation: address, returned: 2 }));
        assert_eq!(parent.move_external(ISSUER, INCARNATION, release, 20, absent),
            Ok(Receipt::Released { reservation: address, returned: 0 }));
        assert!(parent.accounts().conserved());
    }

    #[test]
    fn a_native_reclaim_can_spend_revoked_credit_but_cannot_reclaim_a_reservation() {
        use super::super::bound::{BlockRow, Judged, OnFull, judge};
        let mut parent = BoundRow::new(10);
        parent.move_external(ISSUER, INCARNATION, request(1, Action::Issue { holder: HOLDER, units: 8 }), 0, ReservationEffect::Standalone).unwrap();
        parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: [5; 32], units: 2 }), 1, ReservationEffect::Standalone).unwrap();
        let Judged::Borrowed { bound: mut parent, block } =
            judge(0, BlockRow::default(), 7, 10, 2, Some(&parent), None, OnFull::Refuse)
            else { panic!("the native charge fits once unspent credit is returned") };
        assert_eq!((parent.free, block.spent, parent.external.granted()), (1, 7, 2));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: [7; 32], units: 1 }), 2, ReservationEffect::Standalone),
            Err(Refusal::Fenced));
        assert!(parent.accounts().conserved());
    }
}
