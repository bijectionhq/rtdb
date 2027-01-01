//! One overdraft at a time. A released turn belongs to the first queued replay
//! even before it polls again, so a synchronous request cannot jump the queue.

use std::{collections::VecDeque, future::poll_fn, sync::{Arc, Mutex, MutexGuard}, task::{Poll, Waker}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

#[derive(Debug, Default)]
pub(super) struct Turns(Mutex<Queue>);

#[derive(Debug, Default)]
struct Queue {
    held: bool,
    waiting: VecDeque<(Arc<()>, Waker)>,
}

#[derive(Debug)]
pub(super) struct Turn(Arc<Turns>);

impl Turns {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn take(self: &Arc<Self>) -> Option<Arc<Turn>> {
        let mut queue = self.queue();
        let empty = queue.waiting.is_empty();
        if !step::claim(&mut queue.held, empty, None) { return None; }
        Some(Arc::new(Turn(self.clone())))
    }

    pub(super) async fn wait(self: &Arc<Self>) -> Arc<Turn> {
        let request = Request { turns: self, id: Arc::new(()) };
        poll_fn(|cx| {
            let waker = cx.waker().clone();
            let mut queue = self.queue();
            let place = request.queue_index(&queue);
            let empty = queue.waiting.is_empty();
            if step::claim(&mut queue.held, empty, place) {
                let old = queue.waiting.pop_front();
                drop(queue);
                drop(old);
                return Poll::Ready(Arc::new(Turn(self.clone())));
            }
            if let Some((_, previous)) = place.and_then(|i| queue.waiting.get_mut(i)) {
                let old = std::mem::replace(previous, waker);
                drop(queue);
                drop(old);
            } else {
                queue.waiting.push_back((request.id.clone(), waker));
            }
            Poll::Pending
        }).await
    }
}

struct Request<'a> {
    turns: &'a Turns,
    id: Arc<()>,
}

impl Request<'_> {
    fn queue_index(&self, queue: &Queue) -> Option<usize> {
        queue.waiting.iter().position(|(id, _)| Arc::ptr_eq(id, &self.id))
    }
}

impl Drop for Request<'_> {
    fn drop(&mut self) {
        let mut queue = self.turns.queue();
        let Some(place) = self.queue_index(&queue) else { return };
        let removed = queue.waiting.remove(place);
        let next = if step::pass_wake(place, queue.held, queue.waiting.len()) { queue.waiting.front().cloned() } else { None };
        drop(queue);
        drop(removed);
        if let Some((_, waker)) = next { waker.wake(); }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut queue = self.0.queue();
        let waiting = queue.waiting.len();
        let next = if step::release(&mut queue.held, waiting) { queue.waiting.front().cloned() } else { None };
        drop(queue);
        if let Some((_, waker)) = next { waker.wake(); }
    }
}

#[test]
fn cancelling_the_woken_replay_passes_its_place_to_the_next() {
    use std::{future::Future, task::Context};

    let turns = Arc::new(Turns::default());
    let held = turns.take().unwrap();
    let mut first = Box::pin(turns.wait());
    let mut second = Box::pin(turns.wait());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    drop(held);
    drop(first);
    assert!(turns.take().is_none());
    assert!(second.as_mut().poll(&mut cx).is_ready());
    assert!(turns.take().is_some());
}
