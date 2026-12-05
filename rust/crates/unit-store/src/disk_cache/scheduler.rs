use std::{collections::VecDeque, sync::Arc};

use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::fetch::Fetch;
use rtdb_store::error::{Error, Result};

pub(super) struct Scheduler {
    limit: usize,
    byte_limit: usize,
    bulk_limit: usize,
    bulk_byte_limit: usize,
    queue: Mutex<Queue>,
}

#[derive(Default)]
struct Queue {
    running: usize,
    running_bytes: usize,
    running_bulk: usize,
    running_bulk_bytes: usize,
    groups: VecDeque<Group>,
}

struct Group {
    id: usize,
    dispatched_bytes: usize,
    waiting: VecDeque<Waiter>,
}

struct Waiter {
    fetch: Option<Arc<Fetch>>,
    bytes: usize,
    ready: oneshot::Sender<Permit>,
}

impl Waiter {
    fn rank(&self) -> (bool, bool) {
        self.fetch.as_ref().map_or((false, false), |fetch| (!fetch.is_interactive(), !fetch.is_demand()))
    }

    fn is_cancelled(&self) -> bool {
        self.ready.is_closed() || self.fetch.as_ref().is_some_and(|fetch| fetch.idle.is_cancelled())
    }
}

pub(super) struct Permit {
    scheduler: Option<Arc<Scheduler>>,
    bytes: usize,
    is_bulk: bool,
}

struct Ticket<'a> {
    scheduler: &'a Scheduler,
    group: usize,
    permit: oneshot::Receiver<Permit>,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        self.permit.close();
        self.scheduler.queue.lock().groups.retain_mut(|group| {
            if group.id == self.group { group.waiting.retain(|waiter| !waiter.is_cancelled()); }
            !group.waiting.is_empty()
        });
    }
}

impl Scheduler {
    pub fn new(limit: usize, byte_limit: usize, bulk_byte_limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit, byte_limit, bulk_limit: limit.saturating_sub(1).max(1), bulk_byte_limit, queue: Mutex::new(Queue::default()),
        })
    }

    pub async fn acquire(self: &Arc<Self>, id: usize, bytes: usize, fetch: Option<Arc<Fetch>>) -> Result<Permit> {
        let (ready, permit) = oneshot::channel();
        {
            let mut queue = self.queue.lock();
            let waiter = Waiter { fetch, bytes, ready };
            let (is_scan, is_read_ahead) = waiter.rank();
            let byte_limit = if is_scan || is_read_ahead { self.bulk_byte_limit } else { self.byte_limit };
            if bytes > byte_limit { return Err(Error::ReadTransferLimit { bytes, limit: byte_limit }); }
            let pending = queue.groups.iter().flat_map(|group| &group.waiting).filter(|waiter| !waiter.is_cancelled());
            let (waiting, waiting_bytes, bulk_waiting, bulk_bytes) = pending.fold(
                (0, 0usize, 0, 0usize), |(count, bytes, bulk_count, bulk_bytes), waiter| {
                    let (scan, ahead) = waiter.rank();
                    (count + 1, bytes.saturating_add(waiter.bytes),
                        bulk_count + usize::from(scan || ahead),
                        bulk_bytes.saturating_add(if scan || ahead { waiter.bytes } else { 0 }))
                },
            );
            if waiting >= self.limit * 16 || waiting_bytes.saturating_add(bytes) > self.byte_limit.saturating_mul(2)
                || ((is_scan || is_read_ahead) && (bulk_waiting >= self.bulk_limit * 16
                    || bulk_bytes.saturating_add(bytes) > self.bulk_byte_limit.saturating_mul(2)))
            {
                return Err(Error::ReadQueueFull);
            }
            match queue.groups.iter_mut().find(|group| group.id == id) {
                Some(group) => group.waiting.push_back(waiter),
                None => {
                    let dispatched_bytes = queue.groups.iter().map(|group| group.dispatched_bytes).min().unwrap_or_default();
                    queue.groups.push_back(Group { id, dispatched_bytes, waiting: VecDeque::from([waiter]) });
                }
            }
        }
        let mut ticket = Ticket { scheduler: self, group: id, permit };
        self.dispatch();
        (&mut ticket.permit).await.map_err(|_| super::cache_closed())
    }

    pub fn dispatch(self: &Arc<Self>) {
        while let Some((waiter, is_bulk)) = self.next() {
            let bytes = waiter.bytes;
            let permit = Permit { scheduler: Some(Arc::clone(self)), bytes, is_bulk };
            if let Err(mut unused) = waiter.ready.send(permit) {
                unused.scheduler.take();
                self.release(bytes, is_bulk);
            }
        }
    }

    fn next(&self) -> Option<(Waiter, bool)> {
        let mut queue = self.queue.lock();
        if queue.running == self.limit { return None; }
        queue.groups.retain_mut(|group| {
            group.waiting.retain(|waiter| !waiter.is_cancelled());
            !group.waiting.is_empty()
        });
        let can_start_bulk = queue.running_bulk < self.bulk_limit;
        let remaining_bulk_bytes = self.bulk_byte_limit - queue.running_bulk_bytes;
        let remaining_bytes = self.byte_limit - queue.running_bytes;
        let (group, position, is_bulk) = queue.groups.iter().enumerate().flat_map(|(group, waiting)| {
            waiting.waiting.iter().enumerate().filter_map(move |(position, waiter)| {
                let (is_scan, is_read_ahead) = waiter.rank();
                let is_bulk = is_scan || is_read_ahead;
                if waiter.bytes > remaining_bytes || (is_bulk && (!can_start_bulk || waiter.bytes > remaining_bulk_bytes)) { return None; }
                let rank = (is_read_ahead, is_scan, waiting.dispatched_bytes);
                Some((rank, group, position, is_bulk))
            })
        }).min_by_key(|(rank, ..)| *rank).map(|(_, group, position, running_bulk_bytes)| (group, position, running_bulk_bytes))?;
        let mut group = queue.groups.remove(group).expect("the selected group is waiting");
        let waiter = group.waiting.remove(position).expect("the selected request is waiting");
        group.dispatched_bytes = group.dispatched_bytes.saturating_add(waiter.bytes.max(1));
        if !group.waiting.is_empty() { queue.groups.push_back(group); }
        queue.running += 1;
        queue.running_bytes += waiter.bytes;
        if is_bulk {
            queue.running_bulk += 1;
            queue.running_bulk_bytes += waiter.bytes;
        }
        Some((waiter, is_bulk))
    }

    fn release(&self, bytes: usize, is_bulk: bool) {
        let mut queue = self.queue.lock();
        queue.running -= 1;
        queue.running_bytes -= bytes;
        if is_bulk {
            queue.running_bulk -= 1;
            queue.running_bulk_bytes -= bytes;
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let Some(scheduler) = self.scheduler.take() else { return; };
        scheduler.release(self.bytes, self.is_bulk);
        scheduler.dispatch();
    }
}

#[cfg(test)]
mod tests {
    use futures::poll;

    use super::{Fetch, Scheduler};
    use rtdb_store::error::Error;
    use crate::{IoRegion, ReadPriority};
    use rtdb_budget::memory::MemoryBudget;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn queued_demand_rotates_groups_and_promotes_shared_read_ahead() {
        let scheduler = Scheduler::new(1, 1 << 21, 1 << 20);
        let budget = MemoryBudget::new(1024);
        let (ahead, _ahead_reader, _ahead_completion) = Fetch::new(0..1, budget.reserve(1).unwrap(), CancellationToken::new(), ReadPriority::Interactive);
        let (promoted, _promoted_reader, _promoted_completion) = Fetch::new(1..2, budget.reserve(1).unwrap(), CancellationToken::new(), ReadPriority::Interactive);
        let (abandoned, abandoned_reader, _abandoned_completion) = Fetch::new(2..3, budget.reserve(1).unwrap(), CancellationToken::new(), ReadPriority::Interactive);
        let active = scheduler.acquire(0, 1, None).await.unwrap();
        let mut first = Box::pin(scheduler.acquire(1, 1, None));
        let mut second = Box::pin(scheduler.acquire(1, 1, None));
        let mut ahead = Box::pin(scheduler.acquire(1, 1, Some(ahead)));
        let mut shared = Box::pin(scheduler.acquire(2, 1, Some(promoted.clone())));
        let mut abandoned = Box::pin(scheduler.acquire(3, 1, Some(abandoned)));
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        assert!(poll!(&mut ahead).is_pending());
        assert!(poll!(&mut shared).is_pending());
        assert!(poll!(&mut abandoned).is_pending());
        promoted.prioritize();
        drop(abandoned_reader);
        drop(active);
        let first = first.await.unwrap();
        assert!(poll!(&mut second).is_pending());
        assert!(poll!(&mut shared).is_pending());
        drop(first);
        let promoted = shared.await.unwrap();
        assert!(poll!(&mut second).is_pending());
        assert!(poll!(&mut ahead).is_pending());
        assert!(abandoned.await.is_err());
        drop(promoted);
        drop(second.await.unwrap());
        drop(ahead.await.unwrap());
    }

    #[tokio::test]
    async fn interactive_subscriber_can_use_capacity_reserved_from_scans() {
        let scheduler = Scheduler::new(3, 192, 128);
        let budget = MemoryBudget::new(1024);
        let new_scan = || Fetch::new(0..1, budget.reserve(1).unwrap(), CancellationToken::new(), ReadPriority::Scan);
        let (first, _first_reader, _first_completion) = new_scan();
        let (second, _second_reader, _second_completion) = new_scan();
        let (queued, _queued_reader, _queued_completion) = new_scan();
        let first = scheduler.acquire(1, 64, Some(first)).await.unwrap();
        let second = scheduler.acquire(1, 64, Some(second)).await.unwrap();

        let mut waiting = Box::pin(scheduler.acquire(1, 64, Some(queued.clone())));
        assert!(poll!(&mut waiting).is_pending());
        let _point = queued.subscribe(ReadPriority::Interactive).unwrap();
        queued.prioritize();
        scheduler.dispatch();
        let point = waiting.await.unwrap();

        let (another, _another_reader, _another_completion) = new_scan();
        let mut another = Box::pin(scheduler.acquire(2, 96, Some(another)));
        drop(point);
        drop(second);
        assert!(poll!(&mut another).is_pending());
        drop(first);
        assert!(another.await.is_ok());
    }

    #[tokio::test]
    async fn read_ahead_reserves_both_request_and_byte_capacity_for_demand() {
        let scheduler = Scheduler::new(3, 192, 128);
        let memory = MemoryBudget::new(1024);
        let new_ahead = || Fetch::new(0..1, memory.reserve(1).unwrap(), CancellationToken::new(), ReadPriority::Interactive);
        let (first, _first_reader, _first_completion) = new_ahead();
        let (second, _second_reader, _second_completion) = new_ahead();
        let first = scheduler.acquire(1, 128, Some(first)).await.unwrap();
        let mut second = Box::pin(scheduler.acquire(2, 1, Some(second)));
        assert!(poll!(&mut second).is_pending());
        let demand = scheduler.acquire(3, 64, None).await.unwrap();
        drop(first);
        drop(second.await.unwrap());
        drop(demand);
    }

    #[tokio::test]
    async fn a_full_bulk_queue_leaves_room_for_demand() {
        let scheduler = Scheduler::new(2, 192, 128);
        let memory = MemoryBudget::new(1024);
        let active = scheduler.acquire(0, 192, None).await.unwrap();
        let new_scan = || Fetch::new(0..1, memory.reserve(1).unwrap(), CancellationToken::new(), ReadPriority::Scan);
        let (first, _first_reader, _first_completion) = new_scan();
        let (second, _second_reader, _second_completion) = new_scan();
        let (third, _third_reader, _third_completion) = new_scan();
        let mut first = Box::pin(scheduler.acquire(1, 128, Some(first)));
        let mut second = Box::pin(scheduler.acquire(2, 128, Some(second)));
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        assert!(matches!(scheduler.acquire(3, 1, Some(third)).await, Err(Error::ReadQueueFull)));
        let mut demand = Box::pin(scheduler.acquire(4, 64, None));
        assert!(poll!(&mut demand).is_pending());
        drop(active);
        drop(demand.await.unwrap());
        drop(first.await.unwrap());
        drop(second.await.unwrap());
    }

    #[tokio::test]
    async fn a_cancelled_waiter_retains_capacity_until_its_provider_read_drains() {
        let scheduler = Scheduler::new(1, 128, 64);
        let permit = scheduler.acquire(0, 128, None).await.unwrap();
        let region = IoRegion::new();
        let (started, running) = tokio::sync::oneshot::channel();
        let (complete, drain) = tokio::sync::oneshot::channel();
        let waiter = tokio::spawn(async move {
            IoRegion::retaining(std::sync::Arc::new(permit), region.run_async(async move {
                started.send(()).unwrap();
                drain.await.unwrap();
                Ok(())
            })).await
        });
        running.await.unwrap();
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        let mut next = Box::pin(scheduler.acquire(1, 1, None));
        assert!(poll!(&mut next).is_pending());
        complete.send(()).unwrap();
        drop(next.await.unwrap());
    }

}
