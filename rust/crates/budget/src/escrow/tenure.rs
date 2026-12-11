//! External leases on a bound's parent.
//! Every redemption is ordered against the lease's current issuer, holder and tenure.

use std::collections::BTreeMap;
use serde::{Deserialize, Serialize};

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
    Reclaimed { returned: u64 },
    Released { reservation: Identity, returned: u64 },
    CapacitySettled { fits: bool },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Refusal {
    Unauthorized,
    Fenced,
    Exhausted,
    Invalid,
    LeaseUnavailable,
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
    released: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Account {
    generation: u64,
    lease: Option<Lease>,
    charges: BTreeMap<Identity, Charge>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Accounts(BTreeMap<AccountId, Account>);

impl Accounts {
    pub fn spent(&self) -> u64 {
        self.0.values().flat_map(|account| account.charges.values()).filter(|charge| !charge.released)
            .fold(0u64, |total, charge| total.saturating_add(charge.units))
    }

    pub fn granted(&self) -> u64 {
        self.0.values().filter_map(|account| account.lease)
            .fold(self.spent(), |total, lease| total.saturating_add(lease.remaining))
    }

    pub(super) fn seal_all(&mut self) -> u64 {
        self.0.values_mut().filter_map(|account| account.lease.take())
            .fold(0u64, |total, lease| total.saturating_add(lease.remaining))
    }

    pub fn has_leases(&self) -> bool { self.0.values().any(|account| account.lease.is_some()) }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = vec![1];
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
                bytes.push(u8::from(charge.released));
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

        if take(&mut bytes)? != [1] {
            return None;
        }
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
                let released = match take(&mut bytes)? { [0] => false, [1] => true, _ => return None };
                if generation == 0 || units == 0 || charges.insert(id, Charge { generation, holder, units, released }).is_some() {
                    return None;
                }
            }
            if generation == 0 || charges.values().any(|charge| charge.generation > generation)
                || accounts.insert(id, Account { generation, lease, charges }).is_some()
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
        &mut self, principal: Identity, incarnation: Identity, request: Request, now: i64,
    ) -> Result<Receipt, Refusal> {
        let Request { account: id, generation, action } = request;
        let issuer = principal == id.issuer;
        if generation == 0 {
            return Err(Refusal::Invalid);
        }
        if let Action::Issue { holder, units } = action {
            if !issuer {
                return Err(Refusal::Unauthorized);
            }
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
            self.returned(returned);
            self.free -= units;
            let account = self.external.0.entry(id).or_default();
            account.generation = generation;
            account.lease = Some(Lease { holder, incarnation, expires, lent_under: self.max, remaining: units });
            return Ok(Receipt::Issued { units, expires });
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
                lease.remaining -= units;
                account.charges.insert(reservation, Charge { generation, holder: principal, units, released: false });
                Ok(Receipt::Redeemed { reservation, units })
            }
            Action::Reclaim => {
                if !issuer {
                    return Err(Refusal::Unauthorized);
                }
                if account.generation != generation {
                    return Err(Refusal::Fenced);
                }
                let returned = account.lease.take().map_or(0, |lease| lease.remaining);
                self.returned(returned);
                if returned != 0 {
                    self.reopen_after_credit();
                }
                Ok(Receipt::Reclaimed { returned })
            }
            Action::Release { reservation } => {
                let charge = account.charges.get_mut(&reservation).filter(|charge| charge.generation == generation)
                    .ok_or(Refusal::Fenced)?;
                if !issuer && charge.holder != principal {
                    return Err(Refusal::Unauthorized);
                }
                let returned = if charge.released { 0 } else { charge.units };
                charge.released = true;
                self.returned(returned);
                if returned != 0 {
                    self.reopen_after_credit();
                }
                Ok(Receipt::Released { reservation, returned })
            }
            Action::Issue { .. } => unreachable!("issuance was handled before opening an account"),
            Action::SettleCapacity { .. } => Err(Refusal::Invalid),
        }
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
        assert_eq!(parent.move_external(ISSUER, INCARNATION, request(1, issue), 0),
            Ok(Receipt::Issued { units: 70, expires: LEASE_MICROS }));
        assert_eq!(parent.move_external([7; 32], INCARNATION, request(1, redeem), 1), Err(Refusal::Unauthorized));
        assert_eq!(parent.move_external(HOLDER, [8; 32], request(1, redeem), 1), Err(Refusal::Fenced));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, redeem), 1),
            Ok(Receipt::Redeemed { reservation: [5; 32], units: 30 }));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, redeem), 1), Err(Refusal::Invalid));
        assert_eq!(parent.move_external(ISSUER, INCARNATION, request(1, Action::Reclaim), 2),
            Ok(Receipt::Reclaimed { returned: 40 }));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, redeem), 2), Err(Refusal::Fenced));
        assert_eq!(parent.move_external(ISSUER, INCARNATION, request(1, issue), 2), Err(Refusal::Fenced));
        assert_eq!((parent.free, parent.external.granted()), (70, 30));
        assert!(parent.accounts().conserved());
        assert_eq!(Accounts::decode(&parent.external.encode()), Some(parent.external.clone()));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, Action::Release { reservation: [5; 32] }), 3),
            Ok(Receipt::Released { reservation: [5; 32], returned: 30 }));
        assert_eq!((parent.free, parent.external.granted()), (100, 0));
    }

    #[test]
    fn closing_lending_fences_external_headroom_and_preserves_a_redeemed_reservation() {
        let mut parent = BoundRow::new(10);
        parent.move_external(ISSUER, INCARNATION, request(1, Action::Issue { holder: HOLDER, units: 10 }), 0).unwrap();
        parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: [5; 32], units: 7 }), 1).unwrap();
        parent.enter_exact(&mut BTreeMap::new()).unwrap();
        assert_eq!((parent.mode, parent.free, parent.external.granted()), (Mode::Exact, 3, 7));
        assert!(parent.accounts().conserved());
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: [6; 32], units: 1 }), 2),
            Err(Refusal::Fenced));
    }

    #[test]
    fn a_native_reclaim_can_spend_revoked_credit_but_cannot_reclaim_a_reservation() {
        use super::super::bound::{BlockRow, Judged, OnFull, judge};
        let mut parent = BoundRow::new(10);
        parent.move_external(ISSUER, INCARNATION, request(1, Action::Issue { holder: HOLDER, units: 8 }), 0).unwrap();
        parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: [5; 32], units: 2 }), 1).unwrap();
        let Judged::Borrowed { bound: mut parent, block } =
            judge(0, BlockRow::default(), 7, 10, 2, Some(&parent), None, OnFull::Refuse)
            else { panic!("the native charge fits once unspent credit is returned") };
        assert_eq!((parent.free, block.spent, parent.external.granted()), (1, 7, 2));
        assert_eq!(parent.move_external(HOLDER, INCARNATION, request(1, Action::Redeem { reservation: [7; 32], units: 1 }), 2),
            Err(Refusal::Fenced));
        assert!(parent.accounts().conserved());
    }
}
