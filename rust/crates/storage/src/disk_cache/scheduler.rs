use std::{collections::VecDeque, sync::Arc};

use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::fetch::Fetch;

pub(super) struct Scheduler {
    limit: usize,
    scan_limit: usize,
    scan_byte_limit: usize,
    queue: Mutex<Queue>,
}

#[derive(Default)]
struct Queue {
    running: usize,
    running_scans: usize,
    scan_bytes: usize,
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

pub(super) struct Permit { scheduler: Option<Arc<Scheduler>>, scan_bytes: Option<usize> }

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
    pub fn new(limit: usize, scan_byte_limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit, scan_limit: limit.saturating_sub(1).max(1), scan_byte_limit, queue: Mutex::new(Queue::default()),
        })
    }

    pub async fn acquire(self: &Arc<Self>, id: usize, bytes: usize, fetch: Option<Arc<Fetch>>) -> Option<Permit> {
        let (ready, permit) = oneshot::channel();
        {
            let mut queue = self.queue.lock();
            let waiter = Waiter { fetch, bytes, ready };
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
        (&mut ticket.permit).await.ok()
    }

    pub fn dispatch(self: &Arc<Self>) {
        while let Some((waiter, scan_bytes)) = self.next() {
            let permit = Permit { scheduler: Some(Arc::clone(self)), scan_bytes };
            if let Err(mut unused) = waiter.ready.send(permit) {
                unused.scheduler.take();
                self.release(scan_bytes);
            }
        }
    }

    fn next(&self) -> Option<(Waiter, Option<usize>)> {
        let mut queue = self.queue.lock();
        if queue.running == self.limit { return None; }
        queue.groups.retain_mut(|group| {
            group.waiting.retain(|waiter| !waiter.is_cancelled());
            !group.waiting.is_empty()
        });
        let can_scan = queue.running_scans < self.scan_limit;
        let remaining_scan_bytes = self.scan_byte_limit - queue.scan_bytes;
        let (group, position, scan_bytes) = queue.groups.iter().enumerate().flat_map(|(group, waiting)| {
            waiting.waiting.iter().enumerate().filter_map(move |(position, waiter)| {
                let (is_scan, is_read_ahead) = waiter.rank();
                if is_scan && (!can_scan || waiter.bytes > remaining_scan_bytes) { return None; }
                let rank = (is_read_ahead, is_scan, waiting.dispatched_bytes);
                Some((rank, group, position, is_scan.then_some(waiter.bytes)))
            })
        }).min_by_key(|(rank, ..)| *rank).map(|(_, group, position, scan_bytes)| (group, position, scan_bytes))?;
        let mut group = queue.groups.remove(group).expect("the selected group is waiting");
        let waiter = group.waiting.remove(position).expect("the selected request is waiting");
        group.dispatched_bytes = group.dispatched_bytes.saturating_add(waiter.bytes.max(1));
        if !group.waiting.is_empty() { queue.groups.push_back(group); }
        queue.running += 1;
        if let Some(bytes) = scan_bytes {
            queue.running_scans += 1;
            queue.scan_bytes += bytes;
        }
        Some((waiter, scan_bytes))
    }

    fn release(&self, scan_bytes: Option<usize>) {
        let mut queue = self.queue.lock();
        queue.running -= 1;
        if let Some(bytes) = scan_bytes {
            queue.running_scans -= 1;
            queue.scan_bytes -= bytes;
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let Some(scheduler) = self.scheduler.take() else { return; };
        scheduler.release(self.scan_bytes);
        scheduler.dispatch();
    }
}

#[cfg(test)]
mod tests {
    use futures::poll;

    use super::{Fetch, Scheduler};
    use crate::ReadPriority;
    use rtdb_columnar::MemoryBudget;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn queued_demand_rotates_groups_and_promotes_shared_read_ahead() {
        let scheduler = Scheduler::new(1, 1 << 20);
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
        assert!(abandoned.await.is_none());
        drop(promoted);
        drop(second.await.unwrap());
        drop(ahead.await.unwrap());
    }

    #[tokio::test]
    async fn interactive_subscriber_can_use_capacity_reserved_from_scans() {
        let scheduler = Scheduler::new(3, 128);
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
        assert!(another.await.is_some());
    }

}
