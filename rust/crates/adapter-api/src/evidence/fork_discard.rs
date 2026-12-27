//! A discard names the original fork key, child and feed in the reservation pool.
//! These inputs come from the request and its authenticated route, including on replay.

use rtdb_frame_evidence::{certificate::Invalid, fence_evidence::{DiscardOrder, Digests, verify_unborn}};
use rtdb_value::error::Result;

use crate::cell::v1::{ForkDiscarded, ForkRequest, ForkReservationQuery, RouteReply, RouteRequest, fork_discarded::Fence, route_reply::Outcome};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route;

/// Only an authorized replay identifies the child as ended. A loss can
/// identify a successor before any shared prefix has been established.
#[derive(Debug, PartialEq)]
pub enum ForkEnd {
    Spent,
    Lost { successor: [u8; 16], surviving_prefix: Option<crate::data::v1::Cut> },
}

fn end_cause(cause: crate::data::v1::refusal::GoneCause) -> route::Cause {
    use crate::data::v1::refusal::GoneCause;
    match cause {
        GoneCause::Dropped => route::Cause::Dropped,
        GoneCause::Ended => route::Cause::Ended,
        GoneCause::Lost => route::Cause::Lost,
        GoneCause::Rebound => route::Cause::Rebound,
        GoneCause::Unspecified => route::Cause::Unspecified,
    }
}

impl ForkRequest {
    /// An expiry certificate is a reply to the resolution read alone.
    /// A refusal, including a missing reservation on Attach, is never that certificate.
    pub fn admit_fork_reply(&self, reply: crate::cell::v1::ForkReply) -> Result<crate::cell::v1::fork_reply::Outcome> {
        use crate::cell::v1::{ForkMode, fork_reply::Outcome};
        let answer = reply.outcome.ok_or_else(|| Invalid::Malformed.anomaly())?;
        let permitted = match &answer {
            Outcome::NeverAdmitted(_) | Outcome::NeverAttached(_) => self.mode() == ForkMode::ResolveForkExpiry,
            Outcome::EndedChild(_) => matches!(self.mode(), ForkMode::ReplayOnly | ForkMode::ResolveForkExpiry),
            Outcome::Forked(_) | Outcome::Refusal(_) => true,
        };
        if !permitted || reply.database_id != self.child_database_id || reply.database_id.len() != 16
            || reply.database_id.as_ref() == [0; 16]
        {
            return Err(Invalid::Identity.anomaly());
        }
        Ok(answer)
    }

    pub fn admit_ended_child(&self, echoed: &[u8], end: crate::data::v1::refusal::Gone) -> Result<ForkEnd> {
        use crate::{cell::v1::ForkMode, data::v1::refusal::GoneCause};
        let malformed = || Invalid::Malformed.anomaly();
        if !route::replay_child(
            matches!(self.mode(), ForkMode::ReplayOnly | ForkMode::ResolveForkExpiry),
            self.child_database_id.as_ref() == echoed,
            echoed.len(), echoed == [0; 16], end.current_scope.is_some(),
        ) {
            return Err(Invalid::Identity.anomaly());
        }
        let cause = end_cause(GoneCause::try_from(end.cause).map_err(|_| malformed())?);
        let Some(target) = route::ending(cause, end.rescope).map_err(|()| malformed())? else {
            return Ok(ForkEnd::Spent);
        };
        let successor: [u8; 16] = target.database_id.as_deref().ok_or_else(malformed)?
            .try_into().map_err(|_| malformed())?;
        let prefix = target.surviving_prefix.as_ref().map(|cut| (
            cut.database_id.as_ref() == echoed, cut.position, cut.time_micros.is_some(),
        ));
        if !route::successor(successor == [0; 16], successor == echoed, target.certificate.is_some(), prefix) {
            return Err(Invalid::Identity.anomaly());
        }
        Ok(ForkEnd::Lost { successor, surviving_prefix: target.surviving_prefix })
    }
}

impl From<&ForkRequest> for ForkReservationQuery {
    fn from(order: &ForkRequest) -> Self {
        Self {
            child_database_id: order.child_database_id.clone(),
            parent_cut: order.parent_cut.clone(),
            feed_key: order.feed_key.clone(),
        }
    }
}

impl ForkReservationQuery {
    /// The directory read that recovers this fork's preparation pool. The
    /// order, including its original key and evidence, stays with the caller.
    pub fn reservation_route(&self) -> Result<RouteRequest> {
        let (parent, child, feed) = route::query(self.parent_cut.as_ref(), &self.child_database_id, &self.feed_key)
            .ok_or_else(|| Invalid::Malformed.anomaly())?;
        Ok(RouteRequest {
            database_id: parent.database_id.clone(),
            fork_reservation: Some(ForkReservationQuery {
                child_database_id: child.clone(),
                parent_cut: Some(parent.clone()),
                feed_key: feed.clone(),
            }),
        })
    }

    /// The pool to ask, independently of any subsequent discard receipt.
    /// A parent route on a miss is a destination only, never a fork decision.
    pub fn reservation_pool(&self, reply: RouteReply) -> Result<std::result::Result<String, crate::data::v1::Refusal>> {
        let asked = self.reservation_route()?;
        let outcome = match reply.outcome {
            Some(Outcome::ForkReservation(route)) => route::Reply::Reservation {
                exact: route.query == asked.fork_reservation, pool: route.pool,
            },
            Some(Outcome::Route(route)) => route::Reply::Parent { generation: route.route_generation, pool: route.pool },
            Some(Outcome::Refusal(refusal)) => route::Reply::Refused(refusal),
            None => route::Reply::Missing,
        };
        match route::destination(reply.database_id == asked.database_id, outcome) {
            None => Err(Invalid::Identity.anomaly()),
            Some(Err(refusal)) => Ok(Err(refusal)),
            Some(Ok(pool)) => route::named(pool.len(), pool).map(Ok).ok_or_else(|| Invalid::Malformed.anomaly()),
        }
    }
}

/// Bind the answer to this order before opening either kind of fence.
/// For an ended head the caller still authenticates its birth against the parent cut.
pub fn verify(order: DiscardOrder<'_>, receipt: ForkDiscarded) -> Result<(Digests, Fence)> {
    let expected = order.digests();
    if !route::receipt_matches(
        (order.cell.is_empty(), order.pool.is_empty()),
        (receipt.cell == order.cell, receipt.pool == order.pool),
        (receipt.database_id.as_ref() == order.child, receipt.feed_key.as_ref() == order.feed_key),
        (receipt.reservation.as_ref() == expected.reservation, receipt.decision.as_ref() == expected.decision),
    ) {
        return Err(Invalid::Identity.anomaly());
    }
    let fence = receipt.fence.ok_or_else(|| Invalid::Malformed.anomaly())?;
    if let Fence::RetiredUnborn(bytes) = &fence {
        // An omitted wire key becomes the database id at birth.
        let key = rtdb_domain::birth::feed_key(order.feed_key, &order.child);
        verify_unborn(bytes, order.cell, order.pool, order.child, key, expected.reservation, expected.decision)
            .map_err(Invalid::anomaly)?;
    }
    Ok((expected, fence))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use crate::cell::v1::{DiscardedForkHead, discarded_fork_head::Birth};

    #[test]
    fn only_resolution_of_the_named_child_accepts_closure() {
        use crate::cell::v1::{ForkMode, ForkReply, fork_reply::Outcome};
        let child = Bytes::from_static(&[7; 16]);
        for outcome in [Outcome::NeverAdmitted(Default::default()), Outcome::NeverAttached(Default::default())] {
            let mut reply = ForkReply { database_id: child.clone(), outcome: Some(outcome) };
            let mut request = ForkRequest { child_database_id: child.clone(), ..Default::default() };
            for mode in [ForkMode::Order, ForkMode::ReplayOnly, ForkMode::Unspecified] {
                request.mode = mode as i32;
                assert!(request.admit_fork_reply(reply.clone()).is_err());
            }
            request.mode = ForkMode::ResolveForkExpiry as i32;
            assert!(request.admit_fork_reply(reply.clone()).is_ok());
            reply.database_id = Bytes::from_static(&[8; 16]);
            assert!(request.admit_fork_reply(reply).is_err());
        }
    }

    #[test]
    fn replay_binds_even_a_prefixless_loss_to_its_child() {
        use crate::{cell::v1::ForkMode, data::v1::{Cut, refusal::{Gone, GoneCause, Rescope}}};
        let child = [7; 16];
        let mut fork = ForkRequest {
            child_database_id: Bytes::copy_from_slice(&child),
            mode: ForkMode::ReplayOnly as i32,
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
        for (position, timed, accepted) in [
            (None, false, false), (None, true, false), (Some(0), false, true), (Some(0), true, false),
            (Some(1), false, false), (Some(1), true, true),
        ] {
            let prefix = gone.rescope.as_mut().unwrap().surviving_prefix.as_mut().unwrap();
            prefix.position = position;
            prefix.time_micros = timed.then_some(0);
            assert_eq!(fork.admit_ended_child(&child, gone.clone()).is_ok(), accepted);
        }
        let mut spent = gone.clone();
        spent.cause = GoneCause::Dropped as i32;
        assert!(fork.admit_ended_child(&child, spent.clone()).is_err());
        spent.rescope = None;
        assert_eq!(fork.admit_ended_child(&child, spent).unwrap(), ForkEnd::Spent);
        let mut missing = gone.clone();
        missing.rescope = None;
        assert!(fork.admit_ended_child(&child, missing).is_err());
        fork.mode = ForkMode::ResolveForkExpiry as i32;
        assert!(fork.admit_ended_child(&child, gone.clone()).is_ok());
        assert!(fork.admit_ended_child(&[1; 16], gone.clone()).is_err());
        fork.mode = ForkMode::Order as i32;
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
        let query = ForkReservationQuery::from(&fork);
        let request = query.reservation_route().unwrap();
        let reply = RouteReply {
            database_id: request.database_id,
            outcome: Some(Outcome::ForkReservation(crate::cell::v1::ForkReservationRoute {
                query: request.fork_reservation, pool: "original".to_owned(),
            })),
        };
        assert_eq!(query.reservation_pool(reply.clone()).unwrap().unwrap(), "original");
        let mut other = query.clone();
        other.parent_cut.as_mut().unwrap().time_micros = Some(10);
        assert!(other.reservation_pool(reply.clone()).is_err());
        other = query.clone();
        other.child_database_id = Bytes::from_static(&[8; 16]);
        assert!(other.reservation_pool(reply.clone()).is_err());
        other = query;
        other.feed_key = Bytes::from_static(b"another");
        assert!(other.reservation_pool(reply).is_err());
    }

    #[test]
    fn a_parent_lookup_requires_a_named_generation_and_binds_the_refusal_to_its_database() {
        let database_id = Bytes::from_static(&[1; 16]);
        let mut fork = ForkReservationQuery::default();
        assert!(fork.reservation_route().is_err());
        fork.parent_cut = Some(crate::data::v1::Cut { database_id: database_id.clone(), ..Default::default() });
        let parent = |pool: &str, route_generation| RouteReply {
            database_id: database_id.clone(),
            outcome: Some(Outcome::Route(crate::cell::v1::DatabaseRoute { pool: pool.into(), route_generation })),
        };
        assert_eq!(fork.reservation_pool(parent("source", 1)).unwrap().unwrap(), "source");
        assert!(fork.reservation_pool(parent("source", 0)).is_err());
        assert!(fork.reservation_pool(parent("", 1)).is_err());
        let mut reply = RouteReply { database_id: database_id.clone(), outcome: None };
        assert!(fork.reservation_pool(reply.clone()).is_err());
        reply.outcome = Some(Outcome::Refusal(Default::default()));
        assert!(fork.reservation_pool(reply.clone()).unwrap().is_err());
        reply.database_id = Bytes::from_static(&[2; 16]);
        assert!(fork.reservation_pool(reply).is_err());
    }

    fn answer(order: DiscardOrder<'_>) -> ForkDiscarded {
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
        use rtdb_frame_evidence::fence_evidence::ForkSource;
        let cut = rtdb_value::coord::TerminalCut { position: 7, time_micros: Some(12) };
        let source = ForkSource { parent: [8; 16], cut, filtered: false };
        let order = DiscardOrder { source, cell: "cell", pool: "pool", child: [7; 16], feed_key: b"feed", retry_key: [1; 32] };
        assert!(verify(order, answer(order)).is_ok());
        for other in [
            DiscardOrder { source: ForkSource { parent: [4; 16], ..source }, ..order },
            DiscardOrder { source: ForkSource { filtered: true, ..source }, ..order },
            DiscardOrder { source: ForkSource { cut: rtdb_value::coord::TerminalCut { position: 6, ..cut }, ..source }, ..order },
            DiscardOrder { source: ForkSource { cut: rtdb_value::coord::TerminalCut { time_micros: Some(13), ..cut }, ..source }, ..order },
            DiscardOrder { retry_key: [2; 32], ..order },
            DiscardOrder { cell: "other", ..order },
            DiscardOrder { pool: "other", ..order },
            DiscardOrder { child: [8; 16], ..order },
            DiscardOrder { feed_key: b"other", ..order },
        ] {
            assert!(verify(order, answer(other)).is_err());
        }
        let mut redirected = answer(order);
        redirected.pool = "other".to_owned();
        assert!(verify(order, redirected).is_err());
        let mut substituted = answer(order);
        substituted.reservation = Bytes::from_static(&[0; 32]);
        assert!(verify(order, substituted).is_err());
        let mut missing = answer(order);
        missing.fence = None;
        assert!(verify(order, missing).is_err());
        let mut malformed = answer(order);
        malformed.fence = Some(Fence::RetiredUnborn(Bytes::from_static(b"bad")));
        assert!(verify(order, malformed).is_err());
        let mut wrong = answer(order);
        wrong.decision = Bytes::from_static(&[0; 32]);
        assert!(verify(order, wrong).is_err());
    }
}
