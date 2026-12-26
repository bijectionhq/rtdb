//! A discard names the original fork key, child and feed in the reservation pool.
//! These inputs come from the request and its authenticated route, including on replay.

use rtdb_history::{certificate::Invalid, fence_evidence::verify_unborn};
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use crate::cell::v1::{ForkDiscarded, fork_discarded::Fence};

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
