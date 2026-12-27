#[path = "io_lane_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod io_lane_step;

#[path = "io_lane_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod io_lane_w46_step;

use std::{collections::{BTreeMap, VecDeque}, sync::Arc};

use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::error::{Error, Result};

pub use bijection_object_store::IoClass;

/// RTDB queue priority, independent of the shared enum's discriminants.
pub(crate) const fn priority(class: IoClass) -> usize {
    use io_lane_w46_step::Queue;
    io_lane_w46_step::priority_index(match class {
        IoClass::Foreground => Queue::Foreground,
        IoClass::Replay => Queue::Replay,
        IoClass::Background => Queue::Background,
    })
}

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
    fn new(requests: usize, bytes: u64) -> Self {
        Self { requests, bytes }
    }

    fn remaining(self, used: Self) -> Self {
        Self::new(
            io_lane_step::requests_left(self.requests, used.requests),
            io_lane_step::bytes_left(self.bytes, used.bytes),
        )
    }
}

#[derive(Default)]
struct State {
    used: Capacity,
    classes: [Class; 3],
    time: u128,
    active_by_deployment: BTreeMap<Arc<str>, usize>,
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
            [
                Capacity::new(2, 32 << 20),
                Capacity::new(1, 16 << 20),
                Capacity::new(1, 16 << 20),
            ],
        )
    }

    fn new(capacity: Capacity, reserved: [Capacity; 3]) -> Arc<Self> {
        Arc::new(Self { capacity, reserved, state: Mutex::default() })
    }

    pub(crate) async fn admit(
        self: &Arc<Self>,
        class: IoClass,
        bytes: u64,
        deployment: Option<&Arc<str>>,
    ) -> Result<Admission> {
        let class = priority(class);
        let maximum = self.maximum(class);
        let charge = io_lane_step::charge(bytes, maximum.bytes);
        let ready = {
            let mut state = self.state.lock();
            let arrived = state.time;
            if state.classes.iter().all(|class| class.waiting.is_empty())
                && self.deployment_fits(&state, deployment)
                && self.fits(&state, class, charge)
            {
                Self::start(&mut state, class, bytes, charge, arrived, deployment);
                return Ok(Admission {
                    lane: Some(self.clone()),
                    deployment: deployment.cloned(),
                    class,
                    charge,
                });
            }
            let queue = &mut state.classes[class].waiting;
            Self::check_queue(queue, charge, deployment, maximum.bytes)?;
            let (send, ready) = oneshot::channel();
            queue.push_back(Request {
                deployment: deployment.cloned(),
                bytes,
                charge,
                arrived,
                ready: send,
            });
            ready
        };
        let mut waiting = Waiting { lane: self, class, ready };
        self.dispatch();
        (&mut waiting.ready).await.map_err(|_| Error::IoLaneFull)
    }

    fn maximum(&self, class: usize) -> Capacity {
        self
            .reserved
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != class)
            .fold(self.capacity, |remaining, (_, reserve)| remaining.remaining(*reserve))
    }

    fn check_queue(
        queue: &mut VecDeque<Request>, charge: u64, deployment: Option<&Arc<str>>, maximum: u64,
    ) -> Result<()> {
        queue.retain(|request| !request.ready.is_closed());
        let mut waiting_bytes = charge;
        let mut deployment_bytes = charge;
        let mut deployment_requests = 1;
        for request in &*queue {
            waiting_bytes = io_lane_step::queued_bytes(waiting_bytes, request.charge);
            if deployment.is_some() && request.deployment.as_ref() == deployment {
                deployment_bytes = io_lane_step::queued_bytes(deployment_bytes, request.charge);
                deployment_requests += 1;
            }
        }
        if !io_lane_step::queue_fits(queue.len(), waiting_bytes, maximum, MAX_WAITING)
            || !io_lane_step::deployment_queue_fits(deployment_requests, deployment_bytes, maximum, MAX_WAITING_PER_DEPLOYMENT)
        {
            return Err(Error::IoLaneFull);
        }
        Ok(())
    }

    fn deployment_fits(&self, state: &State, deployment: Option<&Arc<str>>) -> bool {
        let active = deployment.and_then(|key| state.active_by_deployment.get(key)).copied();
        io_lane_step::active_fits(active, self.capacity.requests)
    }

    fn fits(&self, state: &State, class: usize, charge: u64) -> bool {
        let remaining = self
            .reserved
            .iter()
            .zip(&state.classes)
            .enumerate()
            .filter(|(index, _)| *index != class)
            .fold(self.capacity.remaining(state.used), |remaining, (_, (reserved, other))| {
                remaining.remaining(reserved.remaining(other.used))
            });
        io_lane_step::has_space(remaining.requests, remaining.bytes, charge)
    }

    fn finish(state: &State, class: usize, bytes: u64, arrived: u128) -> u128 {
        let start = io_lane_step::start_time(state.classes[class].finish, arrived);
        let service = u128::from(io_lane_step::cost(bytes, REQUEST_COST)).div_ceil(io_lane_w46_step::service_weight(class));
        io_lane_step::finish_time(start, service)
    }

    fn start(
        state: &mut State,
        class: usize,
        bytes: u64,
        charge: u64,
        arrived: u128,
        deployment: Option<&Arc<str>>,
    ) {
        let finish = Self::finish(state, class, bytes, arrived);
        let start = io_lane_step::start_time(state.classes[class].finish, arrived);
        state.time = io_lane_step::advance(state.time, start);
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

    fn choose(&self, state: &State) -> Option<(usize, usize)> {
        let heads = || {
            state.classes.iter().enumerate().filter_map(|(class, queue)| {
                let (index, request) = queue.waiting.iter().enumerate().find(|(_, request)| {
                    !request.ready.is_closed()
                        && self.deployment_fits(state, request.deployment.as_ref())
                })?;
                Some((
                    Self::finish(state, class, request.bytes, request.arrived),
                    class,
                    index,
                    request.charge,
                ))
            })
        };
        let (_, preferred, index, charge) = heads().min()?;
        if self.fits(state, preferred, charge) {
            Some((preferred, index))
        } else {
            let (_, class, index, _) = heads()
                .filter(|&(_, class, _, charge)| {
                    let reserve = self.reserved[class].remaining(state.classes[class].used);
                    io_lane_step::has_space(reserve.requests, reserve.bytes, charge)
                })
                .min()?;
            Some((class, index))
        }
    }

    fn next(self: &Arc<Self>) -> Option<(oneshot::Sender<Admission>, Admission)> {
        let mut state = self.state.lock();
        for class in &mut state.classes {
            while class.waiting.front().is_some_and(|request| request.ready.is_closed()) {
                class.waiting.pop_front();
            }
        }
        let (class, index) = self.choose(&state)?;
        let request = state.classes[class].waiting.remove(index)?;
        Self::start(
            &mut state,
            class,
            request.bytes,
            request.charge,
            request.arrived,
            request.deployment.as_ref(),
        );
        Some((
            request.ready,
            Admission {
                lane: Some(self.clone()),
                deployment: request.deployment,
                class,
                charge: request.charge,
            },
        ))
    }

    fn dispatch(self: &Arc<Self>) {
        while let Some((ready, admission)) = self.next() {
            if let Err(mut abandoned) = ready.send(admission) {
                abandoned.release();
            }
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
                // `start` counted this admission, so the deployment has an entry until its last one ends.
                if let Some(active) = state.active_by_deployment.get_mut(deployment) {
                    *active -= 1;
                    if *active == 0 {
                        state.active_by_deployment.remove(deployment);
                    }
                }
            }
        }
        Some(lane)
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        if let Some(lane) = self.release() {
            lane.dispatch();
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.ready.close();
        self.lane.state.lock().classes[self.class]
            .waiting
            .retain(|request| !request.ready.is_closed());
        self.lane.dispatch();
    }
}
