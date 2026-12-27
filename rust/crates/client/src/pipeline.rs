//! The order of the submissions of one database handle.
//!
//! Submissions that meet are sent one after the other, in the order in which they were made. All others are in flight together,
//! up to a bound.
use std::collections::BTreeMap;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::{footprint::Footprint, submission_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pipeline_w38_step;

const IN_FLIGHT: usize = 64;

struct Queue {
    next: u64,
    active: usize,
    most: usize,
    entries: BTreeMap<u64, Entry>,
}

struct Entry {
    footprint: Footprint,
    /// How many earlier entries it meets.
    behind: usize,
    active: bool,
}

impl Queue {
    fn new(most: usize) -> Self { Self { next: 0, active: 0, most, entries: BTreeMap::new() } }

    fn enter(&mut self, footprint: Footprint) -> u64 {
        let ticket = self.next;
        self.next = pipeline_w38_step::next_ticket(ticket);
        let behind = self.entries.values()
            .fold(0, |behind, earlier| pipeline_w38_step::with_earlier(behind, earlier.footprint.meets(&footprint)));
        self.entries.insert(ticket, Entry { footprint, behind, active: false });
        ticket
    }

    /// Starts every entry that may go now, the oldest first.
    fn start(&mut self) -> Vec<u64> {
        let mut started = Vec::new();
        for (ticket, entry) in &mut self.entries {
            if pipeline_w38_step::is_full(self.active, self.most) { break; }
            if !submission_step::may_dispatch(self.active, self.most, entry.active, entry.behind) { continue; }
            entry.active = true;
            self.active = pipeline_w38_step::after_start(self.active);
            started.push(*ticket);
        }
        started
    }

    fn leave(&mut self, ticket: u64) {
        let Some(left) = self.entries.remove(&ticket) else { return };
        self.active = pipeline_w38_step::after_leaving(self.active, left.active);
        for (_, later) in self.entries.range_mut(ticket..) {
            later.behind = pipeline_w38_step::still_behind(later.behind, later.footprint.meets(&left.footprint));
        }
    }
}

/// One queue per database handle. Share it across all writers on the handle.
pub struct Pipeline(Mutex<State>);

struct State {
    queue: Queue,
    waiting: BTreeMap<u64, oneshot::Sender<()>>,
}

impl State {
    fn start(&mut self) {
        for ticket in self.queue.start() {
            // A waiter that is gone gives its place up itself.
            if let Some(waiter) = self.waiting.remove(&ticket) { let _ = waiter.send(()); }
        }
    }
}

/// The place of one submission. Dropping it lets those behind it go, whether its turn had come or not.
#[must_use = "hold the turn through the submission decision"]
pub struct Place<'a> {
    pipeline: &'a Pipeline,
    ticket: u64,
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut state = self.pipeline.0.lock();
        state.waiting.remove(&self.ticket);
        state.queue.leave(self.ticket);
        state.start();
    }
}

impl Default for Pipeline {
    fn default() -> Self { Self::new() }
}

impl Pipeline {
    pub fn new() -> Self { Self::bounded(IN_FLIGHT) }

    fn bounded(most: usize) -> Self { Self(Mutex::new(State { queue: Queue::new(most), waiting: BTreeMap::new() })) }

    /// Takes a place now, and returns once it is the turn of the submission. The order is that of the first polls.
    pub fn turn<'a>(&'a self, footprint: Footprint) -> impl std::future::Future<Output = Place<'a>> + Send + 'a {
        let (waiter, turn) = oneshot::channel();
        let place = {
            let mut state = self.0.lock();
            let ticket = state.queue.enter(footprint);
            state.waiting.insert(ticket, waiter);
            state.start();
            Place { pipeline: self, ticket }
        };
        async move {
            // The sender is dropped only by the place, which this future still holds.
            let _ = turn.await;
            place
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{future::Future, pin::{Pin, pin}, task::{Context, Poll, Waker}};

    use super::*;
    use crate::footprint::tests::{delete, request};

    fn row(id: u8) -> Footprint {
        let mut submit = request(vec![], vec![delete("a", id)]);
        submit.retry_key = rtdb_domain::retry_identity::RetryIdentity::perpetual([id; 16]).unwrap();
        Footprint::of(&submit)
    }

    fn poll<T>(future: Pin<&mut impl Future<Output = T>>) -> Option<T> {
        match future.poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => Some(value),
            Poll::Pending => None,
        }
    }

    #[test]
    fn rows_apart_go_together_and_the_same_row_goes_in_turn() {
        let pipeline = Pipeline::new();
        let (mut first, mut second, mut third, mut other) =
            (pin!(pipeline.turn(row(1))), pin!(pipeline.turn(row(1))), pin!(pipeline.turn(row(1))), pin!(pipeline.turn(row(2))));
        let one = poll(first.as_mut()).unwrap();
        assert!(poll(second.as_mut()).is_none());
        assert!(poll(third.as_mut()).is_none());
        let _other = poll(other.as_mut()).unwrap();
        drop(one);
        assert!(poll(third.as_mut()).is_none());
        let two = poll(second.as_mut()).unwrap();
        assert!(poll(third.as_mut()).is_none());
        drop(two);
        assert!(poll(third.as_mut()).is_some());
    }

    #[test]
    fn a_waiter_that_gives_up_lets_the_next_one_through() {
        let pipeline = Pipeline::new();
        let one = poll(pin!(pipeline.turn(row(1)))).unwrap();
        let mut given_up = Box::pin(pipeline.turn(row(1)));
        let mut next = pin!(pipeline.turn(row(1)));
        assert!(poll(given_up.as_mut()).is_none());
        assert!(poll(next.as_mut()).is_none());
        drop(given_up);
        assert!(poll(next.as_mut()).is_none());
        drop(one);
        assert!(poll(next.as_mut()).is_some());
        assert!(pipeline.0.lock().queue.entries.is_empty());
    }

    #[test]
    fn queued_fence_holds_later_disjoint_work_until_cancelled() {
        let pipeline = Pipeline::new();
        let _first = poll(pin!(pipeline.turn(row(1)))).unwrap();
        let mut all = row(2);
        all.barrier();
        let mut fence = Box::pin(pipeline.turn(all));
        let mut later = pin!(pipeline.turn(row(3)));
        assert!(poll(fence.as_mut()).is_none());
        assert!(poll(later.as_mut()).is_none());
        drop(fence);
        assert!(poll(later.as_mut()).is_some());
    }

    #[test]
    fn the_bound_holds_back_the_youngest() {
        let pipeline = Pipeline::bounded(2);
        let one = poll(pin!(pipeline.turn(row(1)))).unwrap();
        let _two = poll(pin!(pipeline.turn(row(2)))).unwrap();
        let (mut third, mut fourth) = (pin!(pipeline.turn(row(3))), pin!(pipeline.turn(row(4))));
        assert!(poll(third.as_mut()).is_none());
        assert!(poll(fourth.as_mut()).is_none());
        drop(one);
        assert!(poll(fourth.as_mut()).is_none());
        assert!(poll(third.as_mut()).is_some());
    }
}
