//! Control processes route each pool's journal work to one rendezvous owner.
//! A new owner takes the bounds CAS before it can order another page.

#[path = "appender_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod appender_step;
use appender_step as step;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::*;

const QUEUE_LIMIT: usize = 1024;
const ACTIVE_POOLS: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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

impl JournalReply {
    fn shape(self) -> step::Reply {
        match self {
            Self::Settled => step::Reply::Settled,
            Self::Retired(position) => step::Reply::Retired(position.0),
            Self::Draining(_) => step::Reply::Draining,
        }
    }
}

impl JournalRequest {
    fn kind(&self) -> step::RequestKind {
        match self {
            Self::Intent { .. } => step::RequestKind::Intent,
            Self::Retire => step::RequestKind::Retire,
            Self::BeginDrain => step::RequestKind::BeginDrain,
        }
    }
}

type Answer = oneshot::Sender<Result<JournalReply>>;
type Commands = std::iter::Peekable<std::vec::IntoIter<Command>>;

struct Command {
    request: JournalRequest,
    answer: Answer,
}

/// Passive port to the elected pool appender.
pub struct RouteAppends {
    tenures: Arc<AppendTenures>,
    send: mpsc::Sender<(Pool, Command)>,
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
    instance: Uuid,
    authority: Arc<dyn RouteAppendAuthority>,
}

/// The control plane's election and transport for a pool's current appender.
#[async_trait::async_trait]
pub trait RouteAppendAuthority: Send + Sync {
    async fn owns(&self, pool: &Pool) -> Result<bool>;
    async fn dispatch(&self, pool: &Pool, request: JournalRequest) -> Result<AppendDispatch>;
}

pub enum AppendDispatch {
    Local(JournalRequest),
    Forwarded(JournalReply),
}

pub(super) fn tenure_moved(pool: &Pool) -> Anomaly {
    unavailable(format!("The route journal of {pool} changed lifecycle tenure; retry"))
}

impl RouteAppends {
    pub fn new(
        records: ControlRecords, cell: Cell, instance: Uuid, authority: Arc<dyn RouteAppendAuthority>,
    ) -> (Arc<Self>, RouteAppender) {
        let tenures = Arc::new(AppendTenures { records, cell, instance, authority });
        let (send, recv) = mpsc::channel(QUEUE_LIMIT);
        (Arc::new(Self { tenures: tenures.clone(), send }), RouteAppender { tenures, recv })
    }

    pub(super) async fn commit(&self, pool: &Pool, database: Db, nonce: Uuid) -> Result<()> {
        let reply = self.submit(pool, JournalRequest::Intent { database, nonce }).await?;
        step::settled(reply.shape()).then_some(())
            .ok_or_else(|| unavailable("The route appender returned a pool state for a route intent"))
    }

    pub(super) async fn retire(&self, pool: &Pool) -> Result<RoutePosition> {
        let reply = self.submit(pool, JournalRequest::Retire).await?;
        step::retirement(reply.shape()).map(RoutePosition)
            .ok_or_else(|| unavailable("The route appender did not return a retirement position"))
    }

    pub(super) async fn drain(&self, pool: &Pool) -> Result<JournalReply> {
        self.submit(pool, JournalRequest::BeginDrain).await
    }

    async fn submit(&self, pool: &Pool, request: JournalRequest) -> Result<JournalReply> {
        match self.tenures.authority.dispatch(pool, request).await? {
            AppendDispatch::Local(request) => self.local(pool.clone(), request).await,
            AppendDispatch::Forwarded(reply) => Ok(reply),
        }
    }

    pub async fn local(&self, pool: Pool, request: JournalRequest) -> Result<JournalReply> {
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
                biased;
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
                let Some(queue) = queued.get_mut(&pool) else { continue };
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
    async fn acquire(&self, pool: &Pool) -> Result<Option<Tagged<RouteJournalBounds>>> {
        let key = self.records.route_bounds_key(&self.cell, pool)?;
        let journal = self.records.route_journal_bounds();
        let observed = journal.read(&key).await?;
        let owns = self.authority.owns(pool).await?;
        let observed = observed.map(|bounds| (bounds.value.tenure.map(|id| id.as_u128()), bounds));
        let bounds = match step::acquisition(owns, self.instance.as_u128(), observed) {
            step::Acquisition::Moved => return Err(tenure_moved(pool)),
            step::Acquisition::Vacant => return Ok(None),
            step::Acquisition::Held(bounds) => bounds,
            step::Acquisition::Fence(mut bounds) => {
                bounds.value.tenure = Some(self.instance);
                bounds.tag = journal.cas(Expected::held(&bounds.tag), &bounds.value).await?.applied()
                    .ok_or_else(|| tenure_moved(pool))?;
                bounds
            }
        };
        self.records.project_route_page(&self.cell, pool, &bounds.value.page).await?;
        Ok(Some(bounds))
    }

    async fn finish_batch(&self, pool: &Pool, commands: Vec<Command>) {
        let mut commands = commands.into_iter().peekable();
        while let Some(Command { request, answer }) = commands.next() {
            let result = match request {
                JournalRequest::Retire => self.retire(pool).await.map(JournalReply::Retired),
                JournalRequest::BeginDrain => self.drain(pool).await,
                JournalRequest::Intent { database, nonce } => {
                    self.finish_intents(pool, (database, nonce), answer, &mut commands).await;
                    continue;
                }
            };
            let _ = answer.send(result);
        }
    }

    async fn finish_intents(&self, pool: &Pool, first: (Db, Uuid), answer: Answer, commands: &mut Commands) {
        let mut batch = step::first_intent(first, answer);
        while let Some(Command { request: JournalRequest::Intent { database, nonce }, answer }) =
            commands.next_if(|next| step::joins_batch(next.request.kind()))
        {
            batch = step::append_intent(batch, (database, nonce), answer);
        }
        let result = step::commit_reply(self.commit(pool, batch.0).await, JournalReply::Settled);
        for answer in batch.1 {
            let _ = answer.send(result.clone());
        }
    }

    async fn commit(&self, pool: &Pool, intents: Vec<(Db, Uuid)>) -> Result<()> {
        let observed = self.acquire(pool).await?;
        self.records.commit_route_batch(&self.cell, pool, observed.as_ref(), Some(self.instance), intents).await
    }

    async fn retire(&self, pool: &Pool) -> Result<RoutePosition> {
        let mut drained = false;
        let retired = async {
            for _ in 0..APPEND_BUDGET {
                let observed = self.acquire(pool).await?;
                if let Some(position) = self.records.retire_route_pool_at(
                    &self.cell, pool, observed.as_ref(), Some(self.instance), &mut drained,
                ).await? {
                    return Ok(position);
                }
            }
            Err(conflict(pool.as_str()))
        }.await;
        behind_what_stands(drained, retired)
    }

    async fn drain(&self, pool: &Pool) -> Result<JournalReply> {
        let mut remaining = APPEND_BUDGET;
        let mut reply = None;
        loop {
            match step::drain_outcome(reply, remaining) {
                step::Drain::Done(answer) => return Ok(answer),
                step::Drain::Conflict => return Err(conflict(pool)),
                step::Drain::Retry(rest) => remaining = rest,
            }
            let observed = self.acquire(pool).await?;
            reply = self.records.drain_route_pool_at(&self.cell, pool, observed.as_ref(), Some(self.instance)).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::{tests::pending_route_entry, transition::RouteWrite};
    use rtdb_store::register::RegisterStore;

    #[test]
    fn the_current_owner_reuses_only_its_own_fence() {
        use step::{Acquisition::{Fence, Held, Moved, Vacant}, acquisition};

        assert!(matches!(acquisition::<u8>(false, 7, None), Moved));
        assert!(matches!(acquisition(false, 7, Some((Some(7), 12))), Moved));
        assert!(matches!(acquisition::<u8>(true, 7, None), Vacant));
        assert!(matches!(acquisition(true, 7, Some((None, 12))), Fence(12)));
        assert!(matches!(acquisition(true, 7, Some((Some(8), 12))), Fence(12)));
        assert!(matches!(acquisition(true, 7, Some((Some(7), 12))), Held(12)));
    }

    struct LocalAuthority {
        current: Arc<parking_lot::Mutex<Uuid>>,
        instance: Uuid,
    }

    #[async_trait::async_trait]
    impl RouteAppendAuthority for LocalAuthority {
        async fn owns(&self, _: &Pool) -> Result<bool> {
            Ok(*self.current.lock() == self.instance)
        }

        async fn dispatch(&self, pool: &Pool, request: JournalRequest) -> Result<AppendDispatch> {
            if self.owns(pool).await? { Ok(AppendDispatch::Local(request)) } else { Err(tenure_moved(pool)) }
        }
    }

    #[tokio::test]
    async fn one_pool_commits_one_page_for_queued_intents_and_fences_the_old_incarnation() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let instance = Uuid::from_u128(1);
        let current = Arc::new(parking_lot::Mutex::new(instance));
        let tenures = Arc::new(AppendTenures {
            records: records.clone(), cell: cell.clone(), instance,
            authority: Arc::new(LocalAuthority { current: current.clone(), instance }),
        });
        let (send, recv) = mpsc::channel(QUEUE_LIMIT);
        let mut replies = Vec::new();
        for n in 1..=2 {
            let database = Db(Uuid::from_u128(n.into()));
            let write = RouteWrite::Claim { incarnation: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()) };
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

        let new_instance = Uuid::from_u128(2);
        *current.lock() = new_instance;
        let replacement = AppendTenures {
            records: records.clone(), cell: cell.clone(), instance: new_instance,
            authority: Arc::new(LocalAuthority { current, instance: new_instance }),
        };
        let fence = replacement.acquire(&pool).await.unwrap().unwrap();
        assert_eq!(fence.value.tenure, Some(new_instance));
        assert_ne!(fence.tag, stale.tag);
        assert_eq!(fence.value.page, stale.value.page);
        assert!(tenures.acquire(&pool).await.is_err());

        let write = RouteWrite::Claim { incarnation: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()) };
        let database = Db(Uuid::from_u128(3));
        let (intent, entry) = pending_route_entry(&records, &cell, database, &pool, write, RoutePosition(3)).await;
        assert!(!records.append_route_page(&cell, &pool, Some(&stale), RouteJournalPage::new(entry, Vec::new()), Some(instance)).await.unwrap());
        replacement.commit(&pool, vec![(database, intent.nonce)]).await.unwrap();
        assert_eq!(records.route_tip(&cell, &pool).await.unwrap(), RoutePosition(3));
    }
}
