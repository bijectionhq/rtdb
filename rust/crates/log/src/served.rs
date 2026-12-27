//! Bind the node's served-claim journal to a checked Logkeeper head.
use std::{sync::Arc, time::Duration};

use {logkeeper_proto::{BoxFuture, Head}, logkeeper_contract::{Lsn, NodeId, SegmentId}};
use bijection_effects::Monotonic;
use rtdb_domain::{names::CellName, placement::{DbRef, PoolId}};
use rtdb_effects::HeldSince;
use rtdb_served::served::{ClaimDomain, Failure, Revocations, ServedClaim, ServedLogError, served_step};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

pub struct LogDomain;

/// Constructed only after this log's head evidence has been checked.
pub struct CheckedHead<'a>(pub(crate) &'a DbRef, pub(crate) &'a Head);

impl ClaimDomain for LogDomain {
    type Checked<'a> = CheckedHead<'a>;

    fn checked<'a>(checked: Self::Checked<'a>) -> (&'a DbRef, &'a Head) {
        (checked.0, checked.1)
    }

    fn address(database: &DbRef) -> logkeeper_contract::LogRef {
        crate::log_address::log_ref(database)
    }

    fn failure(error: Failure) -> Anomaly {
        match error {
            Failure::Journal(error) => served_log_error(error),
            Failure::MissingHead => crate::no_head(),
            Failure::NotOpen => Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, "The served log is not open"),
            Failure::Revoked { position, segment, frontier } => not_served(position, segment, frontier),
        }
    }
}

/// How long a position stays served once its claim is kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServedStanding {
    /// This process keeps the claim itself, or the position needs none.
    Kept,
    /// A pool node keeps the claim: the reader stops serving the position [`SERVED_CLAIM_LEASE`] after it asked, a
    /// host suspend included, unless it asks again.
    Asked(HeldSince),
}

impl ServedStanding {
    pub fn lapsed(self, clock: &dyn Monotonic) -> bool {
        match self {
            Self::Kept => served_step::standing_lapsed(true, false),
            Self::Asked(asked) => served_step::standing_lapsed(false, asked.until(SERVED_CLAIM_LEASE, clock).is_some()),
        }
    }
}

/// How long a reader serves a position on one pool node's answer, from before it asked.
/// The claim itself outlives this: the node keeps it until the segment's end settles it.
pub const SERVED_CLAIM_LEASE: Duration = Duration::from_secs(30);

/// A node of the reader's pool that keeps its claims, for a process that writes no database.
pub trait PoolClaims: Send + Sync {
    /// Returns once a node of the pool holds the claim on `segment` of `db` through `position` in its served log.
    /// Asking again for a claim already held adds nothing, so a lost reply is asked again.
    fn keep(&self, db: Uuid, segment: SegmentId, position: Lsn) -> BoxFuture<'_, Result<()>>;
}

/// Who keeps the claims this process raises: closed, by the role its certificate names.
#[derive(Clone)]
pub enum ClaimKeeper {
    /// A pool member keeps its own served log.
    Own(Arc<Revocations<LogDomain>>),
    /// A read follower or an analytical reader writes nothing and asks a node of its pool.
    Pool(Arc<dyn PoolClaims>),
}

impl ClaimKeeper {
    /// Keeps `claim` before a reader serves its position ([`Revocations::serve`]).
    pub(crate) async fn serve(
        &self, clock: &dyn Monotonic, db: Uuid, segment: SegmentId, base: Lsn, claim: ServedClaim,
    ) -> Result<ServedStanding> {
        match self {
            Self::Own(revocations) => revocations.serve(db, segment, base, claim).await.map(|()| ServedStanding::Kept),
            Self::Pool(pool) => {
                let asked = HeldSince::now(clock);
                pool.keep(db, segment, claim.position).await?;
                Ok(ServedStanding::Asked(asked))
            }
        }
    }

    /// Settles this process's own claims by a checked head. A pool node settles the claims it keeps for others by the
    /// heads it reads itself.
    pub(crate) fn settle(&self, database: &DbRef, head: &Head) {
        if let Self::Own(revocations) = self { revocations.settle(CheckedHead(database, head)); }
    }

    pub fn own(&self) -> Option<&Arc<Revocations<LogDomain>>> {
        match self {
            Self::Own(revocations) => Some(revocations),
            Self::Pool(_) => None,
        }
    }
}

impl crate::PoolLog {
    /// Keeps, in this node's served log, what a reader of the pool is about to serve from `segment` of `db` through
    /// `position`. The node decides from the head it reads now: the database is in this pool and awake on `segment`,
    /// whose own genesis gives the claim its base. A position below that base lies on sealed predecessors and needs no
    /// claim. The position is the reader's word: one never served can only raise an incident, and none hides one.
    pub async fn keep_for_reader(&self, db: Uuid, segment: SegmentId, position: Lsn) -> Result<()> {
        let own = self.claims().own().ok_or_else(|| Anomaly::from_code(
            crate::errors::REFUSED_FORBIDDEN, "This process keeps no served log",
        ))?;
        let log = self.database(db);
        let head = log.head().await.map_err(crate::log_error)?;
        if !log.holds_pool(&head) {
            return Err(crate::log_error(logkeeper_proto::Cause::NotInScope));
        }
        crate::checked_head(&log, &head.value)?;
        let hot = head.value.segment().filter(|hot| served_step::same_segment(hot.id.0, segment.0)).ok_or_else(|| Anomaly::from_code(
            crate::errors::LOG_UNAVAILABLE, format!("The database's head does not name segment {segment}"),
        ))?;
        if !served_step::needs_claim(position.0, hot.genesis.base.0) { return Ok(()); }
        own.serve(db, segment, hot.genesis.base, ServedClaim { position }).await
    }
}

/// The refusal of a position above a recorded loss frontier: its store was revoked, so it is not served.
fn not_served(position: Lsn, segment: SegmentId, frontier: Lsn) -> Anomaly {
    Anomaly::from_code(
        crate::errors::REFUSED_FORBIDDEN,
        format!("Position {} of segment {} is above its declared loss's frontier {}: not served", position.0, segment, frontier.0),
    )
}

fn served_log_error(error: ServedLogError) -> Anomaly {
    match error {
        ServedLogError::Read(refusal) => crate::log_error(refusal),
        ServedLogError::Write(error) => crate::write_error(error),
        invalid @ (ServedLogError::Undecodable { .. } | ServedLogError::Parked { .. }) =>
            Anomaly::from_code(crate::errors::LOG_FORMAT, invalid.to_string()),
        ServedLogError::NoWriter => Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, "The served log requires a fresh writer and replay"),
    }
}

/// The served log of the node named `node` in `pool` of `cell`: one database per node, the same across its restarts, so
/// a restarted process replays what it served before it died. Its id is the first 16 bytes of
/// `SHA-256("rtdb/served-log\0" ‖ cell ‖ "\0" ‖ node)`.
pub fn node_served_log(cell: CellName, pool: PoolId, node: NodeId) -> DbRef {
    node_log(b"rtdb/served-log\0", cell, pool, node)
}

/// A database that `node` keeps for itself, named by `domain`.
pub(crate) fn node_log(
    domain: &[u8], cell: CellName, pool: PoolId, node: NodeId,
) -> DbRef {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update(cell.as_str().as_bytes());
    hasher.update(b"\0");
    hasher.update(Uuid::from_u128(node.0).to_string().as_bytes());
    let digest = hasher.finalize();
    DbRef { cell, pool, db: Uuid::from_u128(u128::from_le_bytes(served_step::database_bytes(&digest))) }
}


#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use {logkeeper_law::ClockBounds, logkeeper_proto::{DurablePoint, EndCause, HeadReads, Heads, SealedCut}};
    use logkeeper_testkit::MemoryLog;

    use super::*;
    use crate::{log_address::{self, cluster, group_id}, memory::named};

    const DB: Uuid = Uuid::from_u128(1);
    /// The served database `id` as its log names it.
    fn database(id: Uuid) -> DbRef {
        named("c", "p").db(id)
    }

    #[test]
    fn reopening_uses_the_same_served_database_only_for_the_same_node() {
        let scope = named("c", "p");
        let world = world();
        let address = |node: u8| {
            let handle = MemoryLog::handle(
                &world, [node; 32], NodeId(node.into()), cluster(&scope.cell), group_id(&scope.pool),
            );
            let keys = world.lock().unwrap().segment_keys();
            let verifier = world.lock().unwrap().identities();
            let log = crate::PoolLog::over(
                rtdb_effects::system::monotonic(), Arc::new(logkeeper_testkit::FaultLog::new(handle)),
                keys, verifier, crate::CellLimits::TEST_DEFAULT,
                scope.clone(),
            );
            log.claims().own().unwrap().database()
        };
        let first = address(1);
        assert_eq!(first, address(1));
        assert_ne!(first, address(2));
    }

    /// One memory world, shared by every process (restart) of the test.
    fn world() -> Arc<std::sync::Mutex<logkeeper_testkit::MemoryLogWorld>> {
        MemoryLog::world(std::time::Duration::from_millis(50))
    }

    /// A process of the node: its revocations over its served log in `world`, and the log as segment reads.
    fn process(world: &Arc<std::sync::Mutex<logkeeper_testkit::MemoryLogWorld>>) -> (Revocations<LogDomain>, Arc<MemoryLog>) {
        let scope = named("c", "p");
        let log = Arc::new(MemoryLog::handle(world, [1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool)));
        let served = node_served_log(scope.cell, scope.pool, logkeeper_contract::LogNode::log_node(&log));
        let verifier = world.lock().unwrap().identities();
        (Revocations::<LogDomain>::over(
            log.clone(), log.clone(), served, verifier, rtdb_effects::system::monotonic(), ClockBounds::DEFAULT,
        ), log)
    }

    /// A database lost on segment 5 before its first checkpoint: the frontier is 0.
    fn lost_on_five() -> Head {
        let certificate = logkeeper_proto::LossCertificate {
            segment: SegmentId(5),
            round: 1,
            members: Vec::new(),
            evidence: logkeeper_proto::LossEvidence { keepers: Vec::new(), statement: Bytes::new() },
            fences: logkeeper_contract::FenceCertificate::default(),
        };
        Head::Ended { cut: SealedCut::empty([0; 32]), cause: EndCause::Lost { durable: DurablePoint::Empty, certificate } }
    }

    fn claim(position: u64) -> ServedClaim { ServedClaim { position: Lsn(position) } }

    #[tokio::test]
    async fn a_loss_after_the_node_ended_is_told_by_the_node_that_ends_its_log() {
        let world = world();
        let (ended, _) = process(&world);
        ended.serve(DB, SegmentId(5), Lsn(1), claim(2)).await.unwrap();
        drop(ended);

        let scope = named("c", "p");
        let log = Arc::new(MemoryLog::handle(&world, [2; 32], NodeId(2), cluster(&scope.cell), group_id(&scope.pool)));
        let heads = Arc::new(crate::node_heads::NodeHeads::ended(log.clone(), scope.cell, scope.pool, NodeId(1)));
        let served = heads.served().clone();
        let verifier = world.lock().unwrap().identities();
        let settler = Revocations::<LogDomain>::over(
            heads.clone(), log.clone(), served.clone(), verifier, rtdb_effects::system::monotonic(), ClockBounds::DEFAULT,
        );
        assert_eq!(settler.open().await.unwrap(), vec![DB]);
        assert!(settler.replayed_head().await.unwrap().1, "the claim is open, so the log can't end");

        settler.settle(CheckedHead(&database(DB), &lost_on_five()));
        assert!(settler.owes() && settler.raised().is_empty());
        settler.settle_owed(log.as_ref()).await.unwrap();
        assert_eq!(settler.raised().len(), 1, "the incident is told before the log ends");
        let (head, open) = settler.replayed_head().await.unwrap();
        assert!(!open);
        let Head::Open { genesis, .. } = &head.value else { panic!("the replay leaves a segment of this node") };
        assert_eq!(genesis.writer_node, NodeId(2));
        let end = logkeeper_proto::Ending::Closed { expected_end: Lsn(genesis.base.0 - 1), memo: Bytes::new() };
        let served = log_address::log_ref(&served);
        heads.seal(logkeeper_proto::SealEnvelope::new(&served, head.version, logkeeper_proto::Next::End(end))).await.unwrap();
        assert!(matches!(log.head(&served).await.unwrap().unwrap().value, Head::Ended { .. }));
    }

}
