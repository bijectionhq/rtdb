use std::{collections::{HashMap, VecDeque}, sync::Arc};

use parking_lot::Mutex;
use tokio::sync::oneshot;

use rtdb_types::store::{Error, Result};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IoClass {
    Foreground,
    Replay,
    Background,
}

const WEIGHTS: [u128; 3] = [8, 4, 1];
const MAX_WAITING: usize = 128;
const MAX_WAITING_PER_DEPLOYMENT: usize = MAX_WAITING / 4;
const REQUEST_COST: u64 = 64 << 10;

pub struct IoLane {
    capacity: Capacity,
    reserved: [Capacity; 3],
    state: Mutex<State>,
}

#[derive(Clone, Copy, Default)]
struct Capacity {
    requests: usize,
    bytes: u64,
}

impl Capacity {
    fn new(requests: usize, bytes: u64) -> Self { Self { requests, bytes } }

    fn remaining(self, used: Self) -> Self {
        Self::new(self.requests.saturating_sub(used.requests), self.bytes.saturating_sub(used.bytes))
    }
}

#[derive(Default)]
struct State {
    used: Capacity,
    classes: [Class; 3],
    time: u128,
    active_by_deployment: HashMap<Arc<str>, usize>,
}

#[derive(Default)]
struct Class {
    used: Capacity,
    waiting: VecDeque<Request>,
    finish: u128,
}

struct Request {
    deployment: Option<Arc<str>>,
    bytes: u64,
    charge: u64,
    arrived: u128,
    ready: oneshot::Sender<Admission>,
}

pub(crate) struct Admission {
    lane: Option<Arc<IoLane>>,
    deployment: Option<Arc<str>>,
    class: usize,
    charge: u64,
}

struct Waiting<'a> {
    lane: &'a Arc<IoLane>,
    class: usize,
    ready: oneshot::Receiver<Admission>,
}

impl IoLane {
    pub fn cell() -> Arc<Self> {
        Self::new(
            Capacity::new(16, 512 << 20),
            [Capacity::new(2, 32 << 20), Capacity::new(1, 16 << 20), Capacity::new(1, 16 << 20)],
        )
    }

    fn new(capacity: Capacity, reserved: [Capacity; 3]) -> Arc<Self> {
        Arc::new(Self { capacity, reserved, state: Mutex::default() })
    }

    pub(crate) async fn admit(
        self: &Arc<Self>, class: IoClass, bytes: u64, deployment: Option<&Arc<str>>,
    ) -> Result<Admission> {
        let class = class as usize;
        let maximum = self.reserved.iter().enumerate()
            .filter(|(index, _)| *index != class)
            .fold(self.capacity, |remaining, (_, reserve)| remaining.remaining(*reserve));
        let charge = bytes.min(maximum.bytes);
        let ready = {
            let mut state = self.state.lock();
            let arrived = state.time;
            if state.classes.iter().all(|class| class.waiting.is_empty())
                && self.deployment_fits(&state, deployment)
                && self.fits(&state, class, charge)
            {
                Self::start(&mut state, class, bytes, charge, arrived, deployment);
                return Ok(Admission { lane: Some(self.clone()), deployment: deployment.cloned(), class, charge });
            }
            let queue = &mut state.classes[class].waiting;
            queue.retain(|request| !request.ready.is_closed());
            let mut waiting_bytes = charge;
            let mut deployment_bytes = charge;
            let mut deployment_requests = 1;
            for request in &*queue {
                waiting_bytes = waiting_bytes.saturating_add(request.charge);
                if deployment.is_some() && request.deployment.as_ref() == deployment {
                    deployment_bytes = deployment_bytes.saturating_add(request.charge);
                    deployment_requests += 1;
                }
            }
            if queue.len() >= MAX_WAITING || waiting_bytes > maximum.bytes.saturating_mul(2)
                || deployment_requests > MAX_WAITING_PER_DEPLOYMENT || deployment_bytes > maximum.bytes
            {
                return Err(Error::IoLaneFull);
            }
            let (send, ready) = oneshot::channel();
            queue.push_back(Request { deployment: deployment.cloned(), bytes, charge, arrived, ready: send });
            ready
        };
        let mut waiting = Waiting { lane: self, class, ready };
        self.dispatch();
        (&mut waiting.ready).await.map_err(|_| Error::IoLaneFull)
    }

    fn deployment_fits(&self, state: &State, deployment: Option<&Arc<str>>) -> bool {
        deployment.and_then(|deployment| state.active_by_deployment.get(deployment))
            .is_none_or(|active| *active < self.capacity.requests.div_ceil(2))
    }

    fn fits(&self, state: &State, class: usize, charge: u64) -> bool {
        let remaining = self.reserved.iter().zip(&state.classes).enumerate()
            .filter(|(index, _)| *index != class)
            .fold(self.capacity.remaining(state.used), |remaining, (_, (reserved, other))| {
                remaining.remaining(reserved.remaining(other.used))
            });
        remaining.requests > 0 && charge <= remaining.bytes
    }

    fn finish(state: &State, class: usize, bytes: u64, arrived: u128) -> u128 {
        let start = state.classes[class].finish.max(arrived);
        start + u128::from(bytes.max(REQUEST_COST)).div_ceil(WEIGHTS[class])
    }

    fn start(state: &mut State, class: usize, bytes: u64, charge: u64, arrived: u128, deployment: Option<&Arc<str>>) {
        let finish = Self::finish(state, class, bytes, arrived);
        let start = state.classes[class].finish.max(arrived);
        state.time = state.time.max(start);
        let selected = &mut state.classes[class];
        selected.finish = finish;
        selected.used.requests += 1;
        selected.used.bytes += charge;
        state.used.requests += 1;
        state.used.bytes += charge;
        if let Some(deployment) = deployment {
            *state.active_by_deployment.entry(deployment.clone()).or_default() += 1;
        }
    }

    fn next(self: &Arc<Self>) -> Option<(oneshot::Sender<Admission>, Admission)> {
        let mut state = self.state.lock();
        for class in &mut state.classes {
            while class.waiting.front().is_some_and(|request| request.ready.is_closed()) {
                class.waiting.pop_front();
            }
        }
        let heads = || state.classes.iter().enumerate().filter_map(|(class, queue)| {
            let (index, request) = queue.waiting.iter().enumerate().find(|(_, request)| {
                !request.ready.is_closed() && self.deployment_fits(&state, request.deployment.as_ref())
            })?;
            Some((Self::finish(&state, class, request.bytes, request.arrived), class, index, request.charge))
        });
        let (_, preferred, index, charge) = heads().min()?;
        let (class, index) = if self.fits(&state, preferred, charge) {
            (preferred, index)
        } else {
            let (_, class, index, _) = heads().filter(|&(_, class, _, charge)| {
                let reserve = self.reserved[class].remaining(state.classes[class].used);
                reserve.requests > 0 && charge <= reserve.bytes
            }).min()?;
            (class, index)
        };
        let request = state.classes[class].waiting.remove(index).unwrap();
        Self::start(&mut state, class, request.bytes, request.charge, request.arrived, request.deployment.as_ref());
        Some((request.ready, Admission { lane: Some(self.clone()), deployment: request.deployment, class, charge: request.charge }))
    }

    fn dispatch(self: &Arc<Self>) {
        while let Some((ready, admission)) = self.next() {
            if let Err(mut abandoned) = ready.send(admission) { abandoned.release(); }
        }
    }
}

impl Admission {
    fn release(&mut self) -> Option<Arc<IoLane>> {
        let lane = self.lane.take()?;
        {
            let mut state = lane.state.lock();
            let class = &mut state.classes[self.class];
            class.used.requests -= 1;
            class.used.bytes -= self.charge;
            state.used.requests -= 1;
            state.used.bytes -= self.charge;
            if let Some(deployment) = &self.deployment {
                let active = state.active_by_deployment.get_mut(deployment).expect("an admitted deployment");
                *active -= 1;
                if *active == 0 { state.active_by_deployment.remove(deployment); }
            }
        }
        Some(lane)
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        if let Some(lane) = self.release() { lane.dispatch(); }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.ready.close();
        self.lane.state.lock().classes[self.class].waiting.retain(|request| !request.ready.is_closed());
        self.lane.dispatch();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_deployment_at_its_active_limit_does_not_block_others_in_the_same_class() {
        let lane = IoLane::new(Capacity::new(4, 40), [Capacity::default(); 3]);
        let first = Arc::<str>::from("first");
        let other = Arc::<str>::from("other");
        let foreground = lane.admit(IoClass::Foreground, 1, Some(&first)).await.unwrap();
        let replay = lane.admit(IoClass::Replay, 1, Some(&first)).await.unwrap();
        let mut queued = Box::pin(lane.admit(IoClass::Foreground, 1, Some(&first)));
        assert!(futures::poll!(&mut queued).is_pending());
        let mut peer = Box::pin(lane.admit(IoClass::Foreground, 1, Some(&other)));
        let std::task::Poll::Ready(Ok(peer)) = futures::poll!(&mut peer) else { panic!("peer admission stalled"); };
        assert!(futures::poll!(&mut queued).is_pending());
        drop(replay);
        drop(queued.await.unwrap());
        drop((foreground, peer));
        assert!(lane.state.lock().active_by_deployment.is_empty());
    }

    #[tokio::test]
    async fn one_deployment_cannot_consume_the_class_queue_and_cancellation_returns_its_credit() {
        let lane = IoLane::new(Capacity::new(2, 40), [Capacity::default(); 3]);
        let first = Arc::<str>::from("first");
        let other = Arc::<str>::from("other");
        let active = lane.admit(IoClass::Foreground, 1, Some(&first)).await.unwrap();
        let mut waiting = Vec::new();
        for _ in 0..MAX_WAITING_PER_DEPLOYMENT {
            let mut request = Box::pin(lane.admit(IoClass::Foreground, 0, Some(&first)));
            assert!(futures::poll!(&mut request).is_pending());
            waiting.push(request);
        }
        assert!(matches!(lane.admit(IoClass::Foreground, 1, Some(&first)).await, Err(Error::IoLaneFull)));
        drop(waiting);
        let mut large = Box::pin(lane.admit(IoClass::Foreground, 40, Some(&first)));
        assert!(futures::poll!(&mut large).is_pending());
        assert!(matches!(lane.admit(IoClass::Foreground, 1, Some(&first)).await, Err(Error::IoLaneFull)));
        let mut peer = Box::pin(lane.admit(IoClass::Foreground, 1, Some(&other)));
        let std::task::Poll::Ready(Ok(peer)) = futures::poll!(&mut peer) else { panic!("peer admission stalled"); };
        drop(large);
        let mut next = Box::pin(lane.admit(IoClass::Foreground, 1, Some(&first)));
        assert!(futures::poll!(&mut next).is_pending());
        drop(active);
        drop(next.await.unwrap());
        drop(peer);
    }

    #[tokio::test]
    async fn queued_byte_credits_are_bounded_without_consuming_another_class_reserve() {
        let lane = IoLane::new(Capacity::new(4, 40), [Capacity::new(1, 10); 3]);
        let active = lane.admit(IoClass::Background, 20, None).await.unwrap();
        let mut first = Box::pin(lane.admit(IoClass::Background, 20, None));
        let mut second = Box::pin(lane.admit(IoClass::Background, 20, None));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert!(matches!(lane.admit(IoClass::Background, 1, None).await, Err(Error::IoLaneFull)));
        let foreground = lane.admit(IoClass::Foreground, 10, None).await.unwrap();
        drop(active);
        drop(first.await.unwrap());
        drop(second.await.unwrap());
        drop(foreground);
    }

    #[tokio::test]
    async fn foreground_and_background_keep_capacity_during_a_replay_burst() {
        let lane = IoLane::new(Capacity::new(4, 40), [Capacity::new(1, 10); 3]);
        let replay = lane.admit(IoClass::Replay, 20, None).await.unwrap();
        let mut replay_waiter = Box::pin(lane.admit(IoClass::Replay, 1, None));
        assert!(futures::poll!(&mut replay_waiter).is_pending());
        let foreground = lane.admit(IoClass::Foreground, 10, None).await.unwrap();
        let background = lane.admit(IoClass::Background, 10, None).await.unwrap();
        drop(replay);
        let _admitted = replay_waiter.await.unwrap();
        drop((foreground, background));
    }

    #[tokio::test]
    async fn weighted_finish_orders_shared_capacity_and_cancellation_releases_the_next_waiter() {
        let lane = IoLane::new(Capacity::new(1, 1 << 20), [Capacity::default(); 3]);
        let first = lane.admit(IoClass::Foreground, 1, None).await.unwrap();
        let mut large = Box::pin(lane.admit(IoClass::Foreground, 1 << 20, None));
        let mut small = Box::pin(lane.admit(IoClass::Background, 1, None));
        let mut replay = Box::pin(lane.admit(IoClass::Replay, 1, None));
        assert!(futures::poll!(&mut large).is_pending());
        assert!(futures::poll!(&mut small).is_pending());
        assert!(futures::poll!(&mut replay).is_pending());
        drop(replay);
        drop(first);
        assert!(futures::poll!(&mut large).is_pending());
        drop(small.await.unwrap());
        drop(large.await.unwrap());
        assert_eq!(lane.state.lock().used.requests, 0);
    }

    #[tokio::test]
    async fn a_weighted_head_can_accumulate_shared_bytes_without_blocking_reserved_requests() {
        let unit = REQUEST_COST;
        let lane = IoLane::new(Capacity::new(4, 4 * unit), [Capacity::new(1, unit); 3]);
        let writing = lane.admit(IoClass::Foreground, 3 * unit / 2, None).await.unwrap();
        let mut replay = Box::pin(lane.admit(IoClass::Replay, 2 * unit, None));
        assert!(futures::poll!(&mut replay).is_pending());
        let checkpoint = lane.admit(IoClass::Background, unit, None).await.unwrap();
        drop(checkpoint);
        let mut borrowing = Box::pin(lane.admit(IoClass::Background, 3 * unit / 2, None));
        assert!(futures::poll!(&mut borrowing).is_pending());
        drop(writing);
        let replay = replay.await.unwrap();
        assert!(futures::poll!(&mut borrowing).is_pending());
        drop(replay);
        drop(borrowing.await.unwrap());
    }
}
