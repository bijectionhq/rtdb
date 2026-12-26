//! A discard names the original fork key, child and feed in the reservation pool.
//! These inputs come from the request and its authenticated route, including on replay.

use rtdb_history::{certificate::Invalid, fence_evidence::verify_unborn};
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use crate::cell::v1::{ForkDiscarded, ForkRequest, ForkReservationQuery, RouteReply, RouteRequest, fork_discarded::Fence, route_reply::Outcome};

/// Only an authorized replay identifies the child as ended. A loss can
/// identify a successor before any shared prefix has been established.
#[derive(Debug, PartialEq)]
pub enum ForkEnd {
    Spent,
    Lost { successor: [u8; 16], surviving_prefix: Option<crate::data::v1::Cut> },
}

impl ForkRequest {
    pub fn admit_ended_child(&self, echoed: &[u8], end: crate::data::v1::refusal::Gone) -> Result<ForkEnd> {
        use crate::{cell::v1::LifecycleMode, data::v1::refusal::GoneCause};
        let malformed = || Invalid::Malformed.anomaly();
        if self.mode != LifecycleMode::ReplayOnly as i32 || self.child_database_id.as_ref() != echoed
            || echoed.len() != 16 || echoed == [0; 16] || end.current_scope.is_some()
        {
            return Err(Invalid::Identity.anomaly());
        }
        match GoneCause::try_from(end.cause).map_err(|_| malformed())? {
            GoneCause::Dropped | GoneCause::Ended if end.rescope.is_none() => Ok(ForkEnd::Spent),
            GoneCause::Lost => {
                let target = end.rescope.ok_or_else(malformed)?;
                let successor: [u8; 16] = target.database_id.as_deref().ok_or_else(malformed)?
                    .try_into().map_err(|_| malformed())?;
                if successor == [0; 16] || successor == echoed || target.certificate.is_some()
                    || target.surviving_prefix.as_ref().is_some_and(|cut| {
                        cut.database_id.as_ref() != echoed || cut.position.is_none_or(|v| v != 0 && cut.time_micros.is_none())
                    })
                {
                    return Err(Invalid::Identity.anomaly());
                }
                Ok(ForkEnd::Lost { successor, surviving_prefix: target.surviving_prefix })
            }
            GoneCause::Dropped | GoneCause::Ended | GoneCause::Unspecified | GoneCause::Rebound => Err(malformed()),
        }
    }

    /// The directory read that recovers this fork's preparation pool. The
    /// order, including its original key and evidence, stays with the caller.
    pub fn reservation_route(&self) -> Result<RouteRequest> {
        let parent = self.parent_cut.as_ref().ok_or_else(|| Invalid::Malformed.anomaly())?;
        Ok(RouteRequest {
            database_id: parent.database_id.clone(),
            fork_reservation: Some(ForkReservationQuery {
                child_database_id: self.child_database_id.clone(),
                parent_cut: Some(parent.clone()),
                feed_key: self.feed_key.clone(),
            }),
        })
    }

    /// The pool to ask, independently of any subsequent discard receipt.
    /// A parent route on a miss is a destination only, never a fork decision.
    pub fn reservation_pool(&self, reply: RouteReply) -> Result<std::result::Result<String, crate::data::v1::Refusal>> {
        let asked = self.reservation_route()?;
        if reply.database_id != asked.database_id { return Err(Invalid::Identity.anomaly()); }
        let pool = match reply.outcome {
            Some(Outcome::ForkReservation(route)) if route.query == asked.fork_reservation => route.pool,
            Some(Outcome::Route(route)) if route.route_generation != 0 => route.pool,
            Some(Outcome::Refusal(refusal)) => return Ok(Err(refusal)),
            _ => return Err(Invalid::Identity.anomaly()),
        };
        if pool.is_empty() { return Err(Invalid::Malformed.anomaly()); }
        Ok(Ok(pool))
    }
}

#[derive(Clone, Copy)]
pub struct Order<'a> {
    pub cell: &'a str,
    pub pool: &'a str,
    pub child: [u8; 16],
    pub feed_key: &'a [u8],
    pub retry_key: [u8; 32],
}

pub struct Digests {
    pub reservation: [u8; 32],
    pub decision: [u8; 32],
}

impl Order<'_> {
    /// What the Cell puts in its discard claim and the Logkeeper retirement.
    pub fn digests(&self) -> Digests {
        let reservation: [u8; 32] = Sha256::new()
            .chain_update(b"rtdb/fork-reservation/v1\0")
            .chain_update(self.cell.as_bytes())
            .chain_update([0])
            .chain_update(self.pool.as_bytes())
            .chain_update([0])
            .chain_update(self.child)
            .chain_update(self.feed_key)
            .chain_update(self.retry_key)
            .finalize()
            .into();
        let decision = Sha256::new()
            .chain_update(b"rtdb/fork-discard/v1\0")
            .chain_update(reservation)
            .finalize()
            .into();
        Digests { reservation, decision }
    }

    /// Bind the answer to this order before opening either kind of fence.
    /// For an ended head the caller still authenticates its birth against the parent cut.
    pub fn verify(&self, receipt: ForkDiscarded) -> Result<(Digests, Fence)> {
        let expected = self.digests();
        if self.cell.is_empty() || self.pool.is_empty()
            || receipt.cell != self.cell || receipt.pool != self.pool
            || receipt.database_id.as_ref() != self.child || receipt.feed_key.as_ref() != self.feed_key
            || receipt.reservation.as_ref() != expected.reservation || receipt.decision.as_ref() != expected.decision
        {
            return Err(Invalid::Identity.anomaly());
        }
        let fence = receipt.fence.ok_or_else(|| Invalid::Malformed.anomaly())?;
        if let Fence::RetiredUnborn(bytes) = &fence {
            // An omitted wire key becomes the database id at birth.
            let key = if self.feed_key.is_empty() { &self.child[..] } else { self.feed_key };
            verify_unborn(bytes, self.cell, self.pool, self.child, key, expected.reservation, expected.decision)
                .map_err(Invalid::anomaly)?;
        }
        Ok((expected, fence))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use crate::cell::v1::{DiscardedForkHead, discarded_fork_head::Birth};

    #[test]
    fn replay_binds_even_a_prefixless_loss_to_its_child() {
        use crate::{cell::v1::LifecycleMode, data::v1::{Cut, refusal::{Gone, GoneCause, Rescope}}};
        let child = [7; 16];
        let mut fork = ForkRequest {
            child_database_id: Bytes::copy_from_slice(&child),
            mode: LifecycleMode::ReplayOnly as i32,
            ..Default::default()
        };
        let mut gone = Gone { cause: GoneCause::Ended as i32, ..Default::default() };
        assert_eq!(fork.admit_ended_child(&child, gone.clone()).unwrap(), ForkEnd::Spent);
        gone.cause = GoneCause::Lost as i32;
        gone.rescope = Some(Rescope { database_id: Some(Bytes::from_static(&[8; 16])), ..Default::default() });
        assert_eq!(fork.admit_ended_child(&child, gone.clone()).unwrap(),
            ForkEnd::Lost { successor: [8; 16], surviving_prefix: None });
        assert!(fork.admit_ended_child(&[1; 16], gone.clone()).is_err());
        gone.rescope.as_mut().unwrap().surviving_prefix = Some(Cut {
            database_id: Bytes::from_static(&[1; 16]), position: Some(5), time_micros: Some(6),
        });
        assert!(fork.admit_ended_child(&child, gone.clone()).is_err());
        gone.rescope.as_mut().unwrap().surviving_prefix.as_mut().unwrap().database_id = fork.child_database_id.clone();
        assert!(fork.admit_ended_child(&child, gone.clone()).is_ok());
        fork.mode = LifecycleMode::Order as i32;
        assert!(fork.admit_ended_child(&child, gone).is_err());
    }

    #[test]
    fn only_a_route_for_the_same_fork_names_its_reservation_pool() {
        let fork = ForkRequest {
            child_database_id: Bytes::from_static(&[7; 16]),
            parent_cut: Some(crate::data::v1::Cut {
                database_id: Bytes::from_static(&[1; 16]), position: Some(5), time_micros: Some(9),
            }),
            feed_key: Bytes::from_static(b"fork"),
            ..Default::default()
        };
        let request = fork.reservation_route().unwrap();
        let reply = RouteReply {
            database_id: request.database_id,
            outcome: Some(Outcome::ForkReservation(crate::cell::v1::ForkReservationRoute {
                query: request.fork_reservation, pool: "original".to_owned(),
            })),
        };
        assert_eq!(fork.reservation_pool(reply.clone()).unwrap().unwrap(), "original");
        let mut other = fork.clone();
        other.parent_cut.as_mut().unwrap().time_micros = Some(10);
        assert!(other.reservation_pool(reply.clone()).is_err());
        other = fork.clone();
        other.child_database_id = Bytes::from_static(&[8; 16]);
        assert!(other.reservation_pool(reply.clone()).is_err());
        other = fork;
        other.feed_key = Bytes::from_static(b"another");
        assert!(other.reservation_pool(reply).is_err());
    }

    fn answer(order: Order<'_>) -> ForkDiscarded {
        let expected = order.digests();
        ForkDiscarded {
            database_id: Bytes::copy_from_slice(&order.child),
            cell: order.cell.to_owned(),
            pool: order.pool.to_owned(),
            feed_key: Bytes::copy_from_slice(order.feed_key),
            reservation: Bytes::copy_from_slice(&expected.reservation),
            decision: Bytes::copy_from_slice(&expected.decision),
            fence: Some(Fence::Ended(DiscardedForkHead {
                head_version: 1,
                position: 7,
                unreadable_by_micros: Some(100),
                birth: Some(Birth::EndedBeforeBirthSeal(Default::default())),
            })),
        }
    }

    #[test]
    fn a_consistent_discard_under_another_fork_key_is_no_receipt_for_this_order() {
        let order = Order { cell: "cell", pool: "pool", child: [7; 16], feed_key: b"feed", retry_key: [1; 32] };
        assert!(order.verify(answer(order)).is_ok());
        for other in [
            Order { retry_key: [2; 32], ..order },
            Order { cell: "other", ..order },
            Order { pool: "other", ..order },
            Order { child: [8; 16], ..order },
            Order { feed_key: b"other", ..order },
        ] {
            assert!(order.verify(answer(other)).is_err());
        }
        let mut redirected = answer(order);
        redirected.pool = "other".to_owned();
        assert!(order.verify(redirected).is_err());
        let mut substituted = answer(order);
        substituted.reservation = Bytes::from_static(&[0; 32]);
        assert!(order.verify(substituted).is_err());
        let mut missing = answer(order);
        missing.fence = None;
        assert!(order.verify(missing).is_err());
        let mut malformed = answer(order);
        malformed.fence = Some(Fence::RetiredUnborn(Bytes::from_static(b"bad")));
        assert!(order.verify(malformed).is_err());
        let mut wrong = answer(order);
        wrong.decision = Bytes::from_static(&[0; 32]);
        assert!(order.verify(wrong).is_err());
    }
}
