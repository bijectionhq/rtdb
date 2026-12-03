//! The control plane's side of `rtdb_db::FormatGate` (IDEAL L8): the formats the members of this node's pool advertise
//! in `member/<pool>/` as `reads_up_to`, nodes and workers alike. S3 listings and reads are strongly consistent, so a
//! member that has just advertised is never missed by a listing.
//!
//! The gate needs every member, so it is the one reader of the whole pool, and it keeps that listing off the writers'
//! path: one listing answers every writer of the node for [`GATE_EVERY`]. A member that joined since reads at most that
//! late; one that cannot read a format a writer raised refuses the install, which redirects and never poisons.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rtdb_directory::{Pool, Registers, now_ms, records_format_gate};

use crate::cell::seam::Fut;

/// How long one listing of the pool answers the gate.
pub const GATE_EVERY: Duration = Duration::from_secs(10);

pub struct PoolFormatGate {
    registers: Registers,
    pool: Pool,
    every: Duration,
    /// The last listing's answer and when it was taken.
    read: Mutex<Option<(Instant, Option<u32>)>>,
}

impl PoolFormatGate {
    pub fn new(registers: Registers, pool: Pool) -> Arc<Self> { Self::every(registers, pool, GATE_EVERY) }

    pub fn every(registers: Registers, pool: Pool, every: Duration) -> Arc<Self> {
        Arc::new(Self { registers, pool, every, read: Mutex::new(None) })
    }
}

impl rtdb_db::FormatGate for PoolFormatGate {
    fn pool_reads(&self) -> Fut<'_, Option<u32>> {
        Box::pin(async move {
            if let Some((at, reads)) = *self.read.lock()
                && at.elapsed() < self.every
            {
                return Ok(reads);
            }
            let members = self.registers.members(&self.pool).await?;
            let reads = records_format_gate(members.iter().map(|(_, record)| record), now_ms());
            *self.read.lock() = Some((Instant::now(), reads));
            Ok(reads)
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_db::FormatGate as _;
    use rtdb_directory::{FileStore, MemberRecord, MemberRole, NodeId};

    use super::*;

    fn record(reads_up_to: u32) -> MemberRecord {
        MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "n:1".into(), key_digest: "00".into(), peer_cache: None, cache: None,
            reads_up_to, draining: false, utilization: 0.0, expires_at: now_ms() + 60_000,
        }
    }

    #[tokio::test]
    async fn one_listing_answers_the_gate_until_it_is_due_again() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let pool = Pool::new("p");
        registers.advertise_member(&pool, &NodeId::new("a"), &record(3)).await.unwrap();
        let cached = PoolFormatGate::every(registers.clone(), pool.clone(), Duration::from_secs(3_600));
        assert_eq!(cached.pool_reads().await.unwrap(), Some(3));
        registers.advertise_member(&pool, &NodeId::new("b"), &record(2)).await.unwrap();
        assert_eq!(cached.pool_reads().await.unwrap(), Some(3), "the writers' path does not list the pool again");
        let fresh = PoolFormatGate::every(registers, pool, Duration::ZERO);
        assert_eq!(fresh.pool_reads().await.unwrap(), Some(2), "a listing that is due sees the new member");
    }
}
