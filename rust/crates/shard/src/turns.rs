//! Home's durable reservation book as the writer's [`TurnAuthority`] (SHARD-v2 R40, Bijection K1).
//!
//! The adapter's reserve verb, its check of a submit's turn and its end of a settled attempt's turn reach home's book through
//! [`Plane::turns`](rtdb_writer::plane::Plane::turns), which answers this at N > 1 and the writer's own book at N = 1
//! ([`WriterCore::local_turns`](rtdb_writer::WriterCore::local_turns)): one path at every N. It holds home and nothing of the
//! writer actor, so a reservation that waits for home's lease renewal ([`Home::reserve`]) blocks no writer request.
//!
//! **Time is home's, never the requester's.** No method takes the instant it is judged at: each reads the authority's clock,
//! which [`Home::judged`] floors at the newest keeper-witnessed lower bound of home's log, and a requester's deadline only
//! shortens its own turn. The production clock is the runtime's own: grants take their time from keeper-witnessed bounds at home
//! and never from this node's wall clock, so it reads nothing and the witnessed bound alone judges a lapse.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_typed::reservation::{AfterConflict, ChargingLimits, Check, Requirement, Grant, Limits, StockLimit, Ticket, Turn};
use rtdb_value::{error::Result, hash::Digest, timestamp::Timestamp};
use rtdb_writer::turns::{ReservationLimitsSource, TurnAuthority, TurnClock};

use super::Home;

/// Home's reservation book, as the writer's authority over it.
pub struct HomeTurns {
    home: Arc<Home>,
    clock: TurnClock,
}

impl HomeTurns {
    /// The authority over `home`'s book, judging on the keepers' witness alone (the runtime reads no wall clock).
    pub fn new(home: Arc<Home>) -> Self { Self::with_clock(home, Arc::new(|| Timestamp::MIN)) }

    /// The authority over `home`'s book, judging on `clock` floored at the keepers' witness. A test ticks the clock without
    /// sleeping.
    pub fn with_clock(home: Arc<Home>, clock: TurnClock) -> Self { Self { home, clock } }
}

#[async_trait]
impl TurnAuthority for HomeTurns {
    async fn reserve(&self, conflict: AfterConflict, requirement: Requirement, deadline: Timestamp) -> Result<Grant> {
        self.home.reserve(conflict, requirement, (self.clock)(), deadline).await
    }

    async fn redeem_conflict(&self, conflict: AfterConflict, requirement: Requirement, deadline: Timestamp) -> Result<Grant> {
        self.home.redeem_conflict(conflict, requirement, (self.clock)(), deadline).await
    }

    fn check_turn(&self, principal: Digest, turn: &Turn) -> Result<Check> {
        self.home.check_turn(self.home.database_id(), principal, turn, (self.clock)())
    }

    fn end_turn(&self, ticket: &Ticket) { self.home.finish_turn(ticket) }

    /// Fixes home's policy at `limits`: the turn count and attempt lease, with stocks that bind nothing beyond them (every turn
    /// holds at most one attempt lease). The live deployment policy replaces it at the runtime's start ([`Home::set_reservation_policy`]).
    fn set_limits(&self, limits: Limits) { self.home.set_reservation_policy(ReservationLimitsSource::fixed(Some(turn_only(limits)))) }
}

/// The charging policy that admits exactly what `limits` admits.
fn turn_only(limits: Limits) -> ChargingLimits {
    let stock = StockLimit {
        count: limits.outstanding,
        lease_micros: limits.attempt_lease_micros.saturating_mul(std::num::NonZeroU64::from(limits.outstanding)),
    };
    ChargingLimits { attempt_lease_micros: limits.attempt_lease_micros, holder: stock, tier: stock }
}
