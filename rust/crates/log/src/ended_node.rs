//! The two logs of a node that has ended, in the hands of another node of its pool.
//!
//! An ended node can't settle what its served log still owes, and nobody else drops its logs from the keepers. So another
//! node takes the served log over, settles it, tells what a loss revoked, and ends both logs for good. A log that was never
//! born is made impossible instead ([`EndedNodeLogs::spend`]). An ended log and a spent one stay so, and a later process with
//! the same node ID can then keep no claim. ECS never gives a task ID twice, and the task ID is the node ID.
//!
//! The caller knows from the node's row that these logs are of an ended node. The register takes an end only for those
//! ([`crate::scoped_head`]).

#[path = "ended_node_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_node_step;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use logkeeper_contract::{
    ClockBounds, Ending, FeedKey, Head, HeadReads, Heads, HeadVersion, Lsn, Next, NodeId, Refusal, SealEnvelope, WriteError,
};
use rtdb_domain::placement::DbRef;
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

use crate::log_address::{log_id, log_ref};
use crate::node_heads::NodeHeads;
use crate::probe::node_probe_log;
use crate::scoped_head::ScopedHeadRegisters;
use crate::served::{CheckedHead, LogDomain, node_served_log};
use rtdb_served::served::{Revocations, Silence, fence_wait, served_step, settle_step};
use crate::unborn::{RetireUnborn, RetireUnbornOutcome};
use covered_end::covered_end;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod covered_end;

/// How many steps along the lineages one settlement takes. Each reads up to `MAX_LINEAGE_WALK` segments.
const SETTLE_ROUNDS: u8 = 16;

/// One of a node's two own logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeLog { Served, Probe }

/// What the head register shows of a log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// No head. A birth that is still on its way can land.
    Unborn,
    Open,
    /// The log ended for good.
    Ended,
    /// The birth was made impossible, so there never was a segment.
    Spent,
}

/// What is left of the claims of an ended node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claims {
    /// Each has its end in the log.
    Settled,
    /// Each open one is on a segment that is still written, so its end comes later.
    Waiting,
    /// An open one can't be decided now, for example because its database's head or history can't be read.
    Undecided,
}

/// Passive Object: the logs of one ended node.
pub struct EndedNodeLogs {
    client: Arc<logkeeper::Log>,
    registers: Arc<ScopedHeadRegisters>,
    heads: Arc<NodeHeads>,
    silence: Silence,
}

impl EndedNodeLogs {
    /// The logs of `node`, which has ended. `registers` takes heads of them from here on. `client` writes for the pool that
    /// the node was in.
    pub fn of(
        client: Arc<logkeeper::Log>, registers: &Arc<ScopedHeadRegisters>, node: NodeId, bounds: ClockBounds,
    ) -> Result<Self> {
        if !ended_node_step::can_take_over(client.node().0, node.0) {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        let owner = registers.served_database(&client, client.node()).map_err(crate::log_error)?;
        let heads = Arc::new(NodeHeads::ended(client.clone(), owner.cell, owner.pool, node));
        registers.settle_ended_node(heads.served(), heads.probe());
        Ok(Self { client, registers: Arc::clone(registers), heads, silence: Silence::assumed(bounds) })
    }

    /// The cell's quiet window, from which a seal takes the total time it waits for the ended node.
    pub fn with_quiet_ms(mut self, quiet_ms: u64) -> Self {
        self.silence.quiet_ms = quiet_ms;
        self
    }

    pub fn database(&self, log: NodeLog) -> &DbRef {
        ended_node_step::address(self.heads.served(), self.heads.probe(), matches!(log, NodeLog::Served))
    }

    pub async fn standing(&self, log: NodeLog) -> Result<Standing> {
        match HeadReads::head(self.client.as_ref(), &log_ref(self.database(log))).await {
            Ok(None) => Ok(Standing::Unborn),
            Ok(Some(head)) if matches!(head.value, Head::Ended { .. }) => Ok(Standing::Ended),
            Ok(Some(_)) => Ok(Standing::Open),
            Err(refusal) if crate::refusal::is_retired_unborn(&refusal) => Ok(Standing::Spent),
            Err(refusal) => Err(crate::log_error(refusal)),
        }
    }

    /// Makes the birth of `log` impossible: its head key is taken for good. `false` where the birth came first.
    pub async fn spend(&self, log: NodeLog) -> Result<bool> {
        let child = self.database(log).clone();
        let feed_key = FeedKey::new(child.db.as_bytes().to_vec()).ok_or_else(|| crate::log_error(Refusal::InvalidBasis))?;
        let named = |domain: &[u8]| -> [u8; 32] { Sha256::digest(domain).into() };
        let order = RetireUnborn {
            child, feed_key, reservation: named(b"rtdb/ended-node-reservation\0"), decision: named(b"rtdb/ended-node-decision\0"),
        };
        match self.registers.retire_unborn(order).await.map_err(crate::write_error)? {
            RetireUnbornOutcome::RetiredUnborn(_) => Ok(true),
            RetireUnbornOutcome::Occupied(_) => Ok(false),
        }
    }

    /// The node's claims. Opening them takes the served log over from the ended node, and tells every incident in it.
    pub fn claims(&self) -> Revocations<LogDomain> {
        Revocations::<LogDomain>::over(
            self.heads.clone(), Arc::clone(&self.client) as Arc<dyn HeadReads>, self.heads.served().clone(), self.client.shared_evidence_verifier(),
            self.client.monotonic().clone(), self.silence.bounds,
        )
        .with_quiet_ms(self.silence.quiet_ms)
    }

    /// Decides the open claims of `claims` by the heads of their databases, which `pool` reads. An error says that the log
    /// itself could not be opened or written.
    pub async fn settle(&self, claims: &Revocations<LogDomain>, pool: &crate::PoolLog) -> Result<Claims> {
        let unended = self.read_claims(claims, pool).await?;
        self.settle_history(claims, pool).await?;
        let open = claims.open_databases();
        let waiting = open.iter().filter(|db| unended.contains(db)).count();
        Ok(match settle_step::open(open.len(), waiting) {
            settle_step::Open::Settled => Claims::Settled,
            settle_step::Open::Waiting => Claims::Waiting,
            settle_step::Open::Undecided => Claims::Undecided,
        })
    }

    async fn read_claims(&self, claims: &Revocations<LogDomain>, pool: &crate::PoolLog) -> Result<std::collections::BTreeSet<uuid::Uuid>> {
        let mut unended = std::collections::BTreeSet::new();
        for db in claims.open().await? {
            let log = pool.database(db);
            let read = match log.head().await {
                Ok(head) => log.check_head(&head.value).map(|()| head),
                Err(refusal) => Err(refusal),
            };
            match read {
                Ok(head) => {
                    if claims.only_unended(log_id(db), &head.value) { unended.insert(db); }
                    claims.settle(CheckedHead(&log.db, &head.value));
                }
                Err(refusal) => tracing::warn!(%db, %refusal, "The head of a database that an ended node read could not be read"),
            }
        }
        Ok(unended)
    }

    async fn settle_history(&self, claims: &Revocations<LogDomain>, pool: &crate::PoolLog) -> Result<()> {
        let mut round = 0;
        while ended_node_step::settle_more(round, SETTLE_ROUNDS) {
            if !claims.owes() { break; }
            round = ended_node_step::next_round(round);
            if let Err(error) = claims.settle_owed(pool.segments().as_ref()).await {
                if claims.broken().is_some() { return Err(error); }
                tracing::warn!(code = %error.code.name, "The history of a database that an ended node read could not be read");
                break;
            }
        }
        Ok(())
    }

    /// Ends the served log, once a fresh replay in this process shows no open claim, or with `given_up` also over open ones.
    /// The replay tells its incidents first. `false` where a claim is owed or another process has the log. An error says
    /// nothing: the log can have ended.
    ///
    /// The seal names the version that was read and the last position that was replayed, so a claim that another process
    /// added after the replay refuses it.
    pub async fn end_served(&self, claims: &Revocations<LogDomain>, given_up: bool) -> Result<bool> {
        if !ended_node_step::same_served_log(claims.database().as_u128(), self.heads.served().db.as_u128()) {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        let (head, open) = claims.replayed_head().await?;
        let end = match &head.value {
            Head::Open { genesis, .. } => covered_end(
                ended_node_step::owns_head(genesis.writer_node.0, self.client.node().0), genesis.base.0, open, given_up,
            ),
            _ => None,
        };
        let Some(end) = end else { return Ok(false) };
        self.seal(self.heads.served(), head.version, Lsn(end)).await?;
        Ok(true)
    }

    /// Ends the probe log, which never holds a record.
    pub async fn end_probe(&self) -> Result<()> {
        let head = HeadReads::head(self.client.as_ref(), &log_ref(self.heads.probe())).await.map_err(crate::log_error)?.ok_or_else(crate::no_head)?;
        self.seal(self.heads.probe(), head.version, Lsn(0)).await
    }

    async fn seal(&self, db: &DbRef, version: HeadVersion, end: Lsn) -> Result<()> {
        let log = log_ref(db);
        let mut waits = 0;
        let mut spent = Duration::ZERO;
        loop {
            let ending = Next::End(Ending::Closed { expected_end: end, memo: Bytes::new() });
            match self.heads.seal(SealEnvelope::new(&log, version, ending)).await {
                Ok(_) => return Ok(()),
                Err(error @ WriteError::Definite(Refusal::NotSilent { remaining_ms })) if served_step::waits_again(waits) => {
                    let Some(wait) = fence_wait(&mut spent, remaining_ms, self.silence) else { return Err(crate::write_error(error)); };
                    waits = ended_node_step::waited_once(waits);
                    self.client.monotonic().sleep(wait).await;
                }
                Err(error) => return Err(crate::write_error(error)),
            }
        }
    }
}

impl crate::DatabaseLog {
    /// Proof that this log is one of `node`'s own two and has ended, so nothing needs its segments any more.
    pub async fn ended_own_log(&self, node: NodeId) -> Result<crate::database_scope::EndedLog> {
        let served = node_served_log(self.db.cell.clone(), self.db.pool.clone(), node);
        let probe = node_probe_log(self.db.cell.clone(), self.db.pool.clone(), node);
        if !ended_node_step::is_own_log(self.db == served, self.db == probe) {
            return Err(Anomaly::from_code(crate::errors::NOT_ENDED, "The database is no log of that node"));
        }
        self.admit_ended().await.map_err(crate::log_error)
    }
}
