//! How much may be reserved at once: a number of turns, and the sum of the leases they were granted.
//!
//! `verification/verus/reservation_book` mounts this file.

#![allow(unexpected_cfgs)]

use std::num::{NonZeroU32, NonZeroU64};

use rtdb_value::error::{ReservationStock, ReservationStockExhaustion};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Refusal;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Limits {
    pub outstanding: NonZeroU32,
    pub attempt_lease_micros: NonZeroU64,
}

/// Absolute stock limits for live attempts and the sum of their admitted lease durations.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct StockLimit {
    pub count: NonZeroU32,
    pub lease_micros: NonZeroU64,
}

/// Absolute issuance limits fixed at birth for one dedicated database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct ChargingLimits {
    pub attempt_lease_micros: NonZeroU64,
    pub stock: StockLimit,
}

/// One live turn's stock charge.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LiveCharge {
    pub lease_micros: u64,
}

struct StockLeft {
    count: u32,
    lease_micros: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The leases of the first `n` turns together.
pub open spec fn leased(live: Seq<LiveCharge>, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { leased(live, n - 1) + live[n - 1].lease_micros }
}

impl StockLimit {
    /// Whether `turns` turns with `micros` of leases together are within the stock.
    pub open spec fn holds(self, turns: int, micros: int) -> bool {
        turns <= self.count@ && micros <= self.lease_micros@
    }
}

pub proof fn more_turns_lease_more(live: Seq<LiveCharge>, n: int, all: int)
    requires 0 <= n <= all,
    ensures 0 <= leased(live, n) <= leased(live, all),
    decreases all,
{
    if n < all {
        more_turns_lease_more(live, n, all - 1);
    } else if n > 0 {
        more_turns_lease_more(live, n - 1, n - 1);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StockLeft {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> old(self).count > 0 && lease_micros <= old(self).lease_micros,
        out is Ok ==> final(self).count == old(self).count - 1 && final(self).lease_micros == old(self).lease_micros - lease_micros,
        out matches Err(refusal) ==> refusal == Refusal::StockExhausted(ReservationStockExhaustion {
            stock: if old(self).count == 0 { ReservationStock::Count } else { ReservationStock::LeaseTime },
        }),
    ))]
    fn take(&mut self, lease_micros: u64) -> Result<(), Refusal> {
        if self.count == 0 {
            return Err(Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::Count }));
        }
        if self.lease_micros < lease_micros {
            return Err(Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::LeaseTime }));
        }
        self.count -= 1;
        self.lease_micros -= lease_micros;
        Ok(())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ChargingLimits {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.outstanding == self.stock.count, out.attempt_lease_micros == self.attempt_lease_micros,
    ))]
    pub fn turn_limits(self) -> Limits {
        Limits { outstanding: self.stock.count, attempt_lease_micros: self.attempt_lease_micros }
    }

    /// Admits the new charge beside every live one against the database limits at the same ordered cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.stock.holds((live@.len() + 1) as int, leased(live@, live@.len() as int) + proposed.lease_micros),
        out matches Err(refusal) ==> refusal is StockExhausted,
    ))]
    pub fn require_stock(self, proposed: LiveCharge, live: &[LiveCharge]) -> Result<(), Refusal> {
        let mut stock = StockLeft { count: self.stock.count.get(), lease_micros: self.stock.lease_micros.get() };
        #[cfg(verus_keep_ghost)]
        proof! { more_turns_lease_more(live@, 0, live@.len() as int); }
        let mut out = stock.take(proposed.lease_micros);
        if out.is_ok() {
            let mut at: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at <= live@.len(),
                    out is Ok ==> stock.count == self.stock.count@ - 1 - at,
                    out is Ok ==> stock.lease_micros == self.stock.lease_micros@ - proposed.lease_micros - leased(live@, at as int),
                    out matches Err(refusal) ==> refusal is StockExhausted
                        && !self.stock.holds((live@.len() + 1) as int, leased(live@, live@.len() as int) + proposed.lease_micros),
                ensures
                    out is Ok ==> at == live@.len(),
                decreases live@.len() - at,
            ))]
            while out.is_ok() && at < live.len() {
                #[cfg(verus_keep_ghost)]
                proof! { more_turns_lease_more(live@, at + 1, live@.len() as int); }
                if let Err(full) = stock.take(live[at].lease_micros) {
                    out = Err(full);
                    break;
                }
                at += 1;
            }
        }
        out
    }
}
