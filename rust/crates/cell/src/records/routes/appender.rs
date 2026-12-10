//! Control processes route each pool's journal work to one rendezvous owner.
//! A new owner takes the bounds CAS before it can order another page.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use rtdb_effects::WallClock;
use rtdb_store::register::NodeId;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::peer::{self, Dialer};
use crate::records::MemberRecord;

const QUEUE_LIMIT: usize = 1024;
const ACTIVE_POOLS: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JournalRequest {
    Intent { database: Db, nonce: Uuid },
    Retire,
    BeginDrain,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JournalReply {
    Settled,
    Retired(RoutePosition),
    Draining(RoutePosition),
}

struct Command {
    request: JournalRequest,
    answer: oneshot::Sender<Result<JournalReply>>,
}

/// Passive port to the elected pool appender.
pub(crate) struct RouteAppends {
    tenures: Arc<AppendTenures>,
    send: mpsc::Sender<(Pool, Command)>,
    dialer: Dialer,
}

/// Active Object owned by the control process's supervisor.
pub struct RouteAppender {
    tenures: Arc<AppendTenures>,
    recv: mpsc::Receiver<(Pool, Command)>,
}

/// Passive authority for identifying the current owner and fencing a previous appender.
struct AppendTenures {
    records: ControlRecords,
    cell: Cell,
    node: NodeId,
    instance: Uuid,
    wall: Arc<dyn WallClock>,
}

pub(super) fn tenure_moved(pool: &Pool) -> Anomaly {
    unavailable(format!("The route journal of {pool} changed lifecycle tenure; retry"))
}

impl RouteAppends {
    pub(crate) fn new(
        records: ControlRecords, cell: Cell, dialer: Dialer, instance: Uuid, wall: Arc<dyn WallClock>,
    ) -> (Arc<Self>, RouteAppender) {
        let node = NodeId::new(dialer.identity().node().to_string());
        let tenures = Arc::new(AppendTenures { records, cell, node, instance, wall });
        let (send, recv) = mpsc::channel(QUEUE_LIMIT);
        (Arc::new(Self { tenures: tenures.clone(), send, dialer }), RouteAppender { tenures, recv })
    }

    pub(super) async fn commit(&self, pool: &Pool, database: Db, nonce: Uuid) -> Result<()> {
        match self.submit(pool, JournalRequest::Intent { database, nonce }).await? {
            JournalReply::Settled => Ok(()),
            JournalReply::Retired(_) | JournalReply::Draining(_) => Err(unavailable("The route appender returned a pool state for a route intent")),
        }
    }

    pub(super) async fn retire(&self, pool: &Pool) -> Result<RoutePosition> {
        match self.submit(pool, JournalRequest::Retire).await? {
            JournalReply::Settled | JournalReply::Draining(_) => Err(unavailable("The route appender did not return a retirement position")),
            JournalReply::Retired(position) => Ok(position),
        }
    }

    pub(super) async fn drain(&self, pool: &Pool) -> Result<JournalReply> {
        self.submit(pool, JournalRequest::BeginDrain).await
    }

    async fn submit(&self, pool: &Pool, request: JournalRequest) -> Result<JournalReply> {
        let leader = self.tenures.leader(pool).await?;
        if self.tenures.is_own(&leader) {
            return self.local(pool.clone(), request).await;
        }
        let request = peer::Request::AppendRoutes { pool: pool.clone(), request };
        let (answer, peer) = self.dialer.request(leader.addr(), &request).await?;
        if !peer.scope.is_control() || peer.node.to_string() != leader.node.as_str() {
            return Err(Anomaly::from_code(crate::errors::PEER_IDENTITY, "The route appender's address answered with another identity"));
        }
        match answer {
            peer::Answer::RoutesAppended(reply) => Ok(reply),
            peer::Answer::Refused(error) => Err(error),
            _ => Err(unavailable("The control peer did not answer the route appender request")),
        }
    }

    pub(crate) async fn local(&self, pool: Pool, request: JournalRequest) -> Result<JournalReply> {
        let (answer, reply) = oneshot::channel();
        self.send.try_send((pool, Command { request, answer })).map_err(|error| {
            Anomaly::from_code(crate::errors::ACT_OUTCOME, format!("The route appender could not queue the request: {error}"))
        })?;
        reply.await.map_err(|_| unavailable("The route appender stopped before answering"))?
    }
}

impl RouteAppender {
    pub async fn run(mut self, stop: CancellationToken) {
        let mut queued = BTreeMap::<Pool, VecDeque<Command>>::new();
        let mut ready = VecDeque::new();
        let mut busy = BTreeSet::new();
        let mut pending = 0;
        let mut incoming = Vec::new();
        let mut active = stream::FuturesUnordered::new();
        loop {
            let room = QUEUE_LIMIT - pending;
            tokio::select! {
                _ = stop.cancelled() => return,
                Some(pool) = active.next() => {
                    busy.remove(&pool);
                    if queued.contains_key(&pool) {
                        ready.push_back(pool);
                    }
                }
                count = self.recv.recv_many(&mut incoming, room.min(ROUTE_PAGE_ENTRIES)), if room != 0 => {
                    if count == 0 { return; }
                    for (pool, command) in incoming.drain(..) {
                        let queue = queued.entry(pool.clone()).or_default();
                        if queue.is_empty() && !busy.contains(&pool) {
                            ready.push_back(pool);
                        }
                        queue.push_back(command);
                    }
                    pending += count;
                }
            }
            while active.len() < ACTIVE_POOLS {
                let Some(pool) = ready.pop_front() else { break };
                let queue = queued.get_mut(&pool).expect("a ready pool has a queue");
                let count = queue.len().min(ROUTE_PAGE_ENTRIES);
                let commands: Vec<_> = queue.drain(..count).collect();
                if queue.is_empty() {
                    queued.remove(&pool);
                }
                pending -= count;
                busy.insert(pool.clone());
                let tenures = self.tenures.clone();
                active.push(async move {
                    tenures.finish_batch(&pool, commands).await;
                    pool
                });
            }
        }
    }
}

impl AppendTenures {
    fn is_own(&self, leader: &MemberRecord) -> bool {
        leader.node == self.node && leader.instance == self.instance
    }

    async fn leader(&self, pool: &Pool) -> Result<MemberRecord> {
        let control_pool = Pool::new(rtdb_identity::CONTROL_POOL);
        let members = self.records.list_members(&control_pool).await?;
        let now = crate::wall_millis(self.wall.as_ref());
        let live: Vec<_> = members.into_iter().filter(|member| member.is_control() && member.expires_at_millis > now).collect();
        rtdb_value::rendezvous::rank(b"rtdb.cell.route-appender.v1\0", pool.as_str(), &live, MemberRecord::rank_id)
            .into_iter().next().cloned().ok_or_else(|| tenure_moved(pool))
    }

    async fn acquire(&self, pool: &Pool) -> Result<Option<Tagged<RouteJournalBounds>>> {
        let key = self.records.route_bounds_key(&self.cell, pool)?;
        let journal = self.records.route_journal_bounds();
        let observed = journal.read(&key).await?;
        if !self.is_own(&self.leader(pool).await?) {
            return Err(tenure_moved(pool));
        }
        let Some(mut bounds) = observed else { return Ok(None) };
        if bounds.value.tenure != Some(self.instance) {
            bounds.value.tenure = Some(self.instance);
            bounds.tag = journal.cas(&key, Some(&bounds.tag), &bounds.value).await?.applied()
                .ok_or_else(|| tenure_moved(pool))?;
        }
        self.records.project_route_page(&self.cell, pool, &bounds.value.page).await?;
        Ok(Some(bounds))
    }

    async fn finish_batch(&self, pool: &Pool, commands: Vec<Command>) {
        let mut commands = commands.into_iter().peekable();
        while let Some(Command { request, answer }) = commands.next() {
            match request {
                JournalRequest::Retire => {
                    let _ = answer.send(self.retire(pool).await.map(JournalReply::Retired));
                }
                JournalRequest::BeginDrain => {
                    let _ = answer.send(self.drain(pool).await);
                }
                JournalRequest::Intent { database, nonce } => {
                    let mut intents = vec![(database, nonce)];
                    let mut answers = vec![answer];
                    while let Some(Command { request: JournalRequest::Intent { database, nonce }, answer }) =
                        commands.next_if(|next| matches!(next.request, JournalRequest::Intent { .. }))
                    {
                        intents.push((database, nonce));
                        answers.push(answer);
                    }
                    let result = self.commit(pool, intents).await.map(|()| JournalReply::Settled);
                    for answer in answers {
                        let _ = answer.send(result.clone());
                    }
                }
            }
        }
    }

    async fn commit(&self, pool: &Pool, intents: Vec<(Db, Uuid)>) -> Result<()> {
        let observed = self.acquire(pool).await?;
        self.records.commit_route_batch(&self.cell, pool, observed.as_ref(), Some(self.instance), intents).await
    }

    async fn retire(&self, pool: &Pool) -> Result<RoutePosition> {
        for _ in 0..APPEND_BUDGET {
            let observed = self.acquire(pool).await?;
            if let Some(position) = self.records.retire_route_pool_at(&self.cell, pool, observed.as_ref(), Some(self.instance)).await? {
                return Ok(position);
            }
        }
        Err(conflict(pool.as_str()))
    }

    async fn drain(&self, pool: &Pool) -> Result<JournalReply> {
        for _ in 0..APPEND_BUDGET {
            let observed = self.acquire(pool).await?;
            if let Some(reply) = self.records.drain_route_pool_at(&self.cell, pool, observed.as_ref(), Some(self.instance)).await? {
                return Ok(reply);
            }
        }
        Err(conflict(pool))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::{tests::pending_route_entry, transition::RouteWrite};
    use crate::records::MemberRole;
    use rtdb_effects::manual::FixedWall;
    use rtdb_store::register::RegisterStore;

    #[tokio::test]
    async fn one_pool_commits_one_page_for_queued_intents_and_fences_the_old_incarnation() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let control_pool = Pool::new(rtdb_identity::CONTROL_POOL);
        let node = NodeId::new("control-a");
        let instance = Uuid::from_u128(1);
        let mut member = MemberRecord {
            node: node.clone(), instance, zone: "a".into(), role: MemberRole::Control { addr: "a:1".into() },
            expires_at_millis: 100, utilization: 0.0, writer_append_capacity: None, placement_load: None,
        };
        let key = records.member_key(&control_pool, &node).unwrap();
        let member_tag = records.members().cas(&key, None, &member).await.unwrap().applied().unwrap();
        let tenures = Arc::new(AppendTenures {
            records: records.clone(), cell: cell.clone(), node: node.clone(), instance, wall: FixedWall::at_micros(1_000),
        });
        let (send, recv) = mpsc::channel(QUEUE_LIMIT);
        let mut replies = Vec::new();
        for n in 1..=2 {
            let database = Db(Uuid::from_u128(n.into()));
            let write = RouteWrite::Claim { incarnation: Uuid::new_v4() };
            let (intent, _) = pending_route_entry(&records, &cell, database, &pool, write, RoutePosition(n)).await;
            let request = JournalRequest::Intent { database, nonce: intent.nonce };
            for _ in 0..2 {
                let (answer, reply) = oneshot::channel();
                assert!(send.try_send((pool.clone(), Command { request: request.clone(), answer })).is_ok());
                replies.push(reply);
            }
        }
        let stop = CancellationToken::new();
        let driver = tokio::spawn(RouteAppender { tenures: tenures.clone(), recv }.run(stop.clone()));
        for reply in replies {
            assert_eq!(reply.await.unwrap().unwrap(), JournalReply::Settled);
        }
        stop.cancel();
        driver.await.unwrap();

        let stale = tenures.acquire(&pool).await.unwrap().unwrap();
        assert_eq!(stale.value.tenure, Some(instance));
        assert_eq!(stale.value.page.entries().map(|entry| entry.position).collect::<Vec<_>>(), [RoutePosition(1), RoutePosition(2)]);

        member.instance = Uuid::from_u128(2);
        records.members().cas(&key, Some(&member_tag), &member).await.unwrap().applied().unwrap();
        let replacement = AppendTenures {
            records: records.clone(), cell: cell.clone(), node, instance: member.instance, wall: FixedWall::at_micros(1_000),
        };
        let fence = replacement.acquire(&pool).await.unwrap().unwrap();
        assert_eq!(fence.value.tenure, Some(member.instance));
        assert_ne!(fence.tag, stale.tag);
        assert_eq!(fence.value.page, stale.value.page);
        assert!(tenures.acquire(&pool).await.is_err());

        let write = RouteWrite::Claim { incarnation: Uuid::new_v4() };
        let database = Db(Uuid::from_u128(3));
        let (intent, entry) = pending_route_entry(&records, &cell, database, &pool, write, RoutePosition(3)).await;
        assert!(!records.append_route_page(&cell, &pool, Some(&stale), RouteJournalPage::new(entry, Vec::new()), Some(instance)).await.unwrap());
        replacement.commit(&pool, vec![(database, intent.nonce)]).await.unwrap();
        assert_eq!(records.route_tip(&cell, &pool).await.unwrap(), RoutePosition(3));
    }
}
