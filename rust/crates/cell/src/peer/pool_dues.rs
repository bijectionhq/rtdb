//! How a node has a due armed in another pool of its cell, and what it admits when another pool asks it.
//!
//! The policy of a node lets it write only its own pool's queue. So it asks a node of the pool that holds the database
//! ([`crate::maintenance::asked_dues`]), and that one decides from its own records
//! ([`crate::lifecycle::seats::Seats::arm_asked_dues`]).

#[path = "pool_dues_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_dues_step;

use std::collections::BTreeMap;
use std::sync::Arc;

use logkeeper_effects::{Monotonic, Tick, WallClock};
use logkeeper_contract::{Refusal};
use crate::maintenance::{asked_dues::{AskedDues, PoolDues}, asked_step::{self, Window}};
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::Membership};
use rtdb_cell_registers::records::ControlRecords;
use rtdb_log::PoolLog;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result, UnavailableKind};

use super::{Answer, CANDIDATES, Dialer, Request, refusal_step::Refused};

/// The asking end of one node.
pub struct PeerPoolDues {
    cell: Cell,
    pool: Pool,
    /// The log of the node's own pool. It reads the head of any database of the cell.
    own: PoolLog,
    records: ControlRecords,
    dialer: Dialer,
    origin: Tick,
    refused: parking_lot::Mutex<BTreeMap<(Pool, Db), Refused>>,
}

/// The milliseconds that passed since `origin`.
fn millis_since(monotonic: &Arc<dyn Monotonic>, origin: Tick) -> u64 {
    pool_dues_step::clock_millis((monotonic.now() - origin).as_millis())
}

impl PeerPoolDues {
    pub fn new(cell: Cell, pool: Pool, own: PoolLog, records: ControlRecords, dialer: Dialer) -> Self {
        let origin = dialer.monotonic().now();
        Self { cell, pool, own, records, dialer, origin, refused: parking_lot::Mutex::default() }
    }

    /// Asks the ranked nodes of `pool` in turn. One that refused may lack what the next one has, so each is asked.
    async fn ask_ranked(&self, pool: &Pool, asked: &AskedDues) -> Result<()> {
        let silent = || Anomaly::from_code(Kind::Unavailable(UnavailableKind::PeerIo).code(),
            format!("No live node of {pool} is published, so its dues of {} cannot be asked for", asked.database));
        let view = Membership::published(&self.records, pool).await?.ok_or_else(silent)?;
        let now = rtdb_cell_registers::timing::wall_millis(self.dialer.wall());
        let request = Request::ArmDues(asked.clone());
        let budget = DispatchBudget::standard(self.dialer.monotonic());
        let mut last = silent();
        let peers = view.writer_peers(&self.cell, pool, &asked.database.to_string(), now, None);
        let count = pool_dues_step::candidate_count(peers.len(), CANDIDATES);
        for node in peers.into_iter().take(count) {
            last = match self.dialer.request_writer_peer(&node, &request, &budget).await {
                Ok(Answer::Done) => return Ok(()),
                Ok(Answer::Refused(error)) => error,
                Ok(_) => Anomaly::from_code(rtdb_cell_registers::errors::PEER_IDENTITY, "The node answered another request"),
                Err(error) => error,
            };
        }
        Err(last)
    }

    /// Counts a refusal, and tells a person about one that lasts. The caller keeps its due and asks again, so a pool that
    /// never answers holds up the erase or the collection that the due stands for, and nothing else says so.
    fn note(&self, pool: &Pool, asked: &AskedDues, asked_of: &Result<()>) {
        let key = (pool.clone(), asked.database);
        let mut refused = self.refused.lock();
        let Err(error) = asked_of else {
            refused.remove(&key);
            return;
        };
        let now = millis_since(self.dialer.monotonic(), self.origin);
        refused.retain(|_, standing| standing.stands(now));
        let (standing, tells) = Refused::again(refused.get(&key).copied(), now);
        refused.insert(key, standing);
        if let Some(minutes) = pool_dues_step::incident_minutes(tells, now, standing.since) {
            tracing::error!(target: "rtdb::incident", database = %asked.database, asker = %asked.asker, pool = %pool, code = %error.code.name,
                minutes = minutes,
                "A pool has not armed the dues that this node asked it for. Its erases and collections wait. Check that the pool runs, that it published its membership, and why its log refuses the request");
        }
    }
}

#[async_trait::async_trait]
impl PoolDues for PeerPoolDues {
    fn own(&self) -> (&Cell, &Pool) { (&self.cell, &self.pool) }

    async fn holder(&self, database: Db) -> Result<Option<Pool>> {
        let log = self.own.database(database.0);
        match log.head().await {
            Ok(head) => {
                rtdb_log::checked_head(&log, &head.value)?;
                rtdb_cell_registers::pool_name::holder(&head).map(Some)
            }
            Err(Refusal::NotFound) => Ok(None),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }

    async fn ask(&self, pool: &Pool, asked: &AskedDues) -> Result<()> {
        let answer = self.ask_ranked(pool, asked).await;
        self.note(pool, asked, &answer);
        answer
    }
}

/// What each pool asked this node for in its present window ([`asked_step::take`]).
pub struct AskedWindows {
    monotonic: Arc<dyn Monotonic>,
    origin: Tick,
    windows: parking_lot::Mutex<BTreeMap<Pool, Window>>,
}

impl AskedWindows {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        let origin = monotonic.now();
        Self { monotonic, origin, windows: parking_lot::Mutex::default() }
    }

    /// Counts `works` against `pool`, all of them or none.
    pub(crate) fn take(&self, pool: &Pool, works: usize) -> Result<()> {
        let now = millis_since(&self.monotonic, self.origin);
        let works = pool_dues_step::work_count(works);
        let mut windows = self.windows.lock();
        let Some(window) = asked_step::take(windows.get(pool).copied(), now, works) else {
            return Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "This pool asked for its share of dues for now; ask again in a minute"));
        };
        windows.insert(pool.clone(), window);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_that_lasts_is_told_after_an_hour_and_every_hour_until_it_ends() {
        let at = |minutes: u64| minutes * 60_000;
        let mut standing = None;
        let mut told = Vec::new();
        for minutes in (0..=180).step_by(20) {
            let (next, tells) = Refused::again(standing, at(minutes));
            if tells { told.push(minutes); }
            standing = Some(next);
        }
        assert_eq!(told, [60, 120, 180]);
        let (fresh, tells) = Refused::again(standing, at(180 + 24 * 60));
        assert!(!tells, "an old refusal is another trouble");
        assert_eq!(fresh.since, at(180 + 24 * 60));
    }

    #[test]
    fn one_pool_cannot_spend_the_share_of_another() {
        let windows = AskedWindows::new(Arc::clone(rtdb_effects::system::effects().monotonic()));
        let (a, b) = (Pool::new("pool-a"), Pool::new("pool-b"));
        let share = asked_step::WINDOW_WORKS as usize;
        windows.take(&a, share).unwrap();
        assert!(matches!(windows.take(&a, 1).unwrap_err().code.kind, Kind::Busy(_)));
        windows.take(&b, share).unwrap();
    }
}
