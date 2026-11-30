use std::{collections::VecDeque, sync::Arc};

use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::fetch::Fetch;

pub(super) struct Scheduler {
    limit: usize,
    queue: Mutex<Queue>,
}

#[derive(Default)]
struct Queue {
    running: usize,
    groups: VecDeque<Group>,
}

struct Group {
    id: usize,
    waiting: VecDeque<Waiter>,
}

struct Waiter {
    fetch: Option<Arc<Fetch>>,
    ready: oneshot::Sender<Permit>,
}

impl Waiter {
    fn is_demand(&self) -> bool { self.fetch.as_ref().is_none_or(|fetch| fetch.is_demand()) }

    fn is_cancelled(&self) -> bool {
        self.ready.is_closed() || self.fetch.as_ref().is_some_and(|fetch| fetch.idle.is_cancelled())
    }
}

pub(super) struct Permit { scheduler: Option<Arc<Scheduler>> }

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
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self { limit, queue: Mutex::new(Queue::default()) })
    }

    pub async fn acquire(self: &Arc<Self>, id: usize, fetch: Option<Arc<Fetch>>) -> Option<Permit> {
        let (ready, permit) = oneshot::channel();
        {
            let mut queue = self.queue.lock();
            let waiter = Waiter { fetch, ready };
            match queue.groups.iter_mut().find(|group| group.id == id) {
                Some(group) => group.waiting.push_back(waiter),
                None => queue.groups.push_back(Group { id, waiting: VecDeque::from([waiter]) }),
            }
        }
        let mut ticket = Ticket { scheduler: self, group: id, permit };
        self.dispatch();
        (&mut ticket.permit).await.ok()
    }

    fn dispatch(self: &Arc<Self>) {
        while let Some(waiter) = self.next() {
            let permit = Permit { scheduler: Some(Arc::clone(self)) };
            if let Err(mut unused) = waiter.ready.send(permit) {
                unused.scheduler.take();
                self.queue.lock().running -= 1;
            }
        }
    }

    fn next(&self) -> Option<Waiter> {
        let mut queue = self.queue.lock();
        if queue.running == self.limit { return None; }
        queue.groups.retain_mut(|group| {
            group.waiting.retain(|waiter| !waiter.is_cancelled());
            !group.waiting.is_empty()
        });
        let demand = queue.groups.iter().enumerate().find_map(|(group, waiting)| {
            waiting.waiting.iter().position(Waiter::is_demand).map(|position| (group, position))
        });
        let (group, position) = demand.unwrap_or((0, 0));
        let mut group = queue.groups.remove(group)?;
        let waiter = group.waiting.remove(position).expect("the selected group is waiting");
        if !group.waiting.is_empty() { queue.groups.push_back(group); }
        queue.running += 1;
        Some(waiter)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let Some(scheduler) = self.scheduler.take() else { return; };
        scheduler.queue.lock().running -= 1;
        scheduler.dispatch();
    }
}

#[cfg(test)]
mod tests {
    use futures::poll;

    use super::{Fetch, Scheduler};
    use rtdb_columnar::MemoryBudget;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn queued_demand_rotates_groups_and_promotes_shared_read_ahead() {
        let scheduler = Scheduler::new(1);
        let budget = MemoryBudget::new(1024);
        let (ahead, _ahead_reader, _ahead_completion) = Fetch::new(0..1, budget.reserve(1).unwrap(), CancellationToken::new());
        let (promoted, _promoted_reader, _promoted_completion) = Fetch::new(1..2, budget.reserve(1).unwrap(), CancellationToken::new());
        let (abandoned, abandoned_reader, _abandoned_completion) = Fetch::new(2..3, budget.reserve(1).unwrap(), CancellationToken::new());
        let active = scheduler.acquire(0, None).await.unwrap();
        let mut first = Box::pin(scheduler.acquire(1, None));
        let mut second = Box::pin(scheduler.acquire(1, None));
        let mut ahead = Box::pin(scheduler.acquire(1, Some(ahead)));
        let mut shared = Box::pin(scheduler.acquire(2, Some(promoted.clone())));
        let mut abandoned = Box::pin(scheduler.acquire(3, Some(abandoned)));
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
}
