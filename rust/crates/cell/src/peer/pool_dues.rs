//! How a node has a due armed in another pool of its cell, and what it admits when another pool asks it.
//!
//! The policy of a node lets it write only its own pool's queue. So it asks a node of the pool that holds the database
//! ([`rtdb_cell_due::asked_dues`]), and that one decides from its own records
//! ([`crate::lifecycle::seats::Seats::arm_asked_dues`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::{Refusal, effects::{Monotonic, Tick, WallClock}};
use rtdb_cell_due::{asked_dues::{AskedDues, PoolDues}, asked_step::{self, Window}};
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::{MemberStatus, Membership}};
use rtdb_cell_records::records::ControlRecords;
use rtdb_log::PoolLog;
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result, UnavailableKind};

use super::{Answer, CANDIDATES, Dialer, Request};

/// How long a pool may refuse the same database, without one success between, before a person is told, and how long until
/// they are told again while it lasts.
const TOLD_EVERY: Duration = Duration::from_secs(3_600);
/// A refusal older than this belongs to an earlier trouble. A due that fails is tried again well within it.
const FORGOTTEN_AFTER: Duration = Duration::from_secs(24 * 3_600);

/// The asking end of one node.
pub struct PeerPoolDues {
    cell: Cell,
    pool: Pool,
    /// The log of the node's own pool. It reads the head of any database of the cell.
    own: PoolLog,
    records: ControlRecords,
    dialer: Dialer,
    refused: parking_lot::Mutex<BTreeMap<(Pool, Db), Refused>>,
}

/// One pool's unbroken refusals of one database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Refused {
    since: Tick,
    last: Tick,
    told: Option<Tick>,
}

impl Refused {
    /// The refusals with one more at `now`, and whether a person is told now.
    fn again(standing: Option<Self>, now: Tick) -> (Self, bool) {
        let standing = standing.filter(|refused| now - refused.last < FORGOTTEN_AFTER).unwrap_or(Self { since: now, last: now, told: None });
        let tells = now - standing.told.unwrap_or(standing.since) >= TOLD_EVERY;
        (Self { last: now, told: if tells { Some(now) } else { standing.told }, ..standing }, tells)
    }
}

impl PeerPoolDues {
    pub fn new(cell: Cell, pool: Pool, own: PoolLog, records: ControlRecords, dialer: Dialer) -> Self {
        Self { cell, pool, own, records, dialer, refused: parking_lot::Mutex::default() }
    }

    /// Asks the ranked nodes of `pool` in turn. One that refused may lack what the next one has, so each is asked.
    async fn ask_ranked(&self, pool: &Pool, asked: &AskedDues) -> Result<()> {
        let silent = || Anomaly::from_code(Kind::Unavailable(UnavailableKind::PeerIo).code(),
            format!("No live node of {pool} is published, so its dues of {} cannot be asked for", asked.database));
        let view = Membership::published(&self.records, pool).await?.ok_or_else(silent)?;
        let now = rtdb_cell_records::timing::wall_millis(self.dialer.wall());
        let request = Request::ArmDues(asked.clone());
        let budget = DispatchBudget::standard(self.dialer.monotonic());
        let mut last = silent();
        for node in view.writer_peers(&self.cell, pool, &asked.database.to_string(), now, None).into_iter().take(CANDIDATES) {
            last = match self.dialer.request_writer_peer(&node, &request, &budget).await {
                Ok(Answer::Done) => return Ok(()),
                Ok(Answer::Refused(error)) => error,
                Ok(_) => Anomaly::from_code(rtdb_cell_records::errors::PEER_IDENTITY, "The node answered another request"),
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
        let now = self.dialer.monotonic().now();
        refused.retain(|_, standing| now - standing.last < FORGOTTEN_AFTER);
        let (standing, tells) = Refused::again(refused.get(&key).copied(), now);
        refused.insert(key, standing);
        if tells {
            tracing::error!(target: "rtdb::incident", database = %asked.database, asker = %asked.asker, pool = %pool, code = %error.code.name,
                minutes = (now - standing.since).as_secs() / 60,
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
                Ok(Some(Pool::new(head.pool.name.as_str())))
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

/// Whether `peer`, a certified member of another data pool of `cell`, is live. A node may not read the member records of
/// another pool, so this reads the view that the pool published. A pool that published none is refused, and its nodes ask
/// again.
pub(crate) async fn admits_member(
    records: &ControlRecords, cell: &Cell, wall: &dyn WallClock, peer: &rtdb_identity::Certified,
) -> Result<bool> {
    if peer.scope.cell.as_str() != cell.as_str() || !peer.scope.is_data() || peer.role != rtdb_identity::PoolRole::Member {
        return Ok(false);
    }
    let Some(view) = Membership::published(records, &Pool::new(peer.scope.pool())).await? else { return Ok(false) };
    let now = rtdb_cell_records::timing::wall_millis(wall);
    Ok(matches!(view.by_node(&NodeId::new(peer.node.to_string()), now),
        MemberStatus::Live(member) if member.writer_key() == Some(peer.key)))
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
        let now = u64::try_from((self.monotonic.now() - self.origin).as_millis()).unwrap_or(u64::MAX);
        let works = u32::try_from(works).unwrap_or(u32::MAX);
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
        let start = rtdb_effects::system::effects().monotonic().now();
        let at = |minutes: u64| start + Duration::from_secs(minutes * 60);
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
