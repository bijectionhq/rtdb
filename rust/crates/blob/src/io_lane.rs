#[path = "io_lane_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod io_lane_step;

#[path = "io_lane_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod io_lane_w46_step;

use std::{collections::{BTreeMap, VecDeque}, sync::Arc};

use parking_lot::Mutex;
use tokio::sync::oneshot;

use rtdb_unit_contract::error::{Error, Result};
use io_lane_step::{Capacity, Head, QueueLoad};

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
            if let Some(admission) = self.start_now(&mut state, class, bytes, charge, deployment) {
                return Ok(admission);
            }
            let arrived = state.time;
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

    fn start_now(
        self: &Arc<Self>, state: &mut State, class: usize, bytes: u64, charge: u64, deployment: Option<&Arc<str>>,
    ) -> Option<Admission> {
        let idle = state.classes.iter().all(|class| class.waiting.is_empty());
        let (member, space) = (self.deployment_fits(state, deployment), self.fits(state, class, charge));
        if !io_lane_step::starts_now(idle, member, space) { return None; }
        let arrived = state.time;
        Self::start(state, class, bytes, charge, arrived, deployment);
        Some(Admission { lane: Some(self.clone()), deployment: deployment.cloned(), class, charge })
    }

    fn maximum(&self, class: usize) -> Capacity {
        self
            .reserved
            .iter()
            .enumerate()
            .fold(self.capacity, |remaining, (index, reserve)| {
                remaining.after_reservation(class, index, *reserve)
            })
    }

    fn check_queue(
        queue: &mut VecDeque<Request>, charge: u64, deployment: Option<&Arc<str>>, maximum: u64,
    ) -> Result<()> {
        queue.retain(|request| !request.ready.is_closed());
        let load = queue.iter().fold(QueueLoad::incoming(charge), |load, request| {
            load.including(request.charge, deployment.map(|key| request.deployment.as_ref() == Some(key)))
        });
        if !load.admits(queue.len(), maximum, MAX_WAITING, MAX_WAITING_PER_DEPLOYMENT) {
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
            .fold(self.capacity.remaining(state.used), |remaining, (index, (reserved, other))| {
                remaining.after_reservation(class, index, reserved.remaining(other.used))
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

    /// The first request of `class` that still waits and whose deployment has room.
    fn head(&self, state: &State, class: usize) -> Option<Head> {
        let (index, request) = state.classes[class].waiting.iter().enumerate().find(|(_, request)| {
            !request.ready.is_closed() && self.deployment_fits(state, request.deployment.as_ref())
        })?;
        let finish = Self::finish(state, class, request.bytes, request.arrived);
        Some(Head { finish, class, index, charge: request.charge })
    }

    fn choose(&self, state: &State) -> Option<(usize, usize)> {
        let heads: [Option<Head>; 3] = std::array::from_fn(|class| self.head(state, class));
        let preferred = heads.into_iter().flatten().reduce(Head::earlier)?;
        let reserved = heads.into_iter().flatten()
            .filter(|head| head.fits_reserve(self.reserved[head.class], state.classes[head.class].used))
            .reduce(Head::earlier);
        let selected = preferred.or_reserved(self.fits(state, preferred.class, preferred.charge), reserved)?;
        Some((selected.class, selected.index))
    }

    fn prune(queue: &mut VecDeque<Request>) {
        while queue.front().is_some_and(|request| request.ready.is_closed()) {
            queue.pop_front();
        }
    }

    fn next(self: &Arc<Self>) -> Option<(oneshot::Sender<Admission>, Admission)> {
        let mut state = self.state.lock();
        for class in &mut state.classes { Self::prune(&mut class.waiting); }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fresh_lane_has_its_full_request_and_byte_allowances() {
        let state = State::default();
        let capacity = Capacity::new(1, 1);
        let remaining = capacity.remaining(state.used);
        assert_eq!((remaining.requests, remaining.bytes), (1, 1));
        for class in &state.classes {
            let remaining = capacity.remaining(class.used);
            assert_eq!((remaining.requests, remaining.bytes), (1, 1));
        }
    }

    #[test]
    fn queue_charges_only_the_matching_deployment_and_skips_canceled_requests() {
        let tenant: Arc<str> = "tenant".into();
        let other: Arc<str> = "other".into();
        let (ready, waiting) = oneshot::channel();
        let mut queue = VecDeque::from([Request {
            deployment: Some(tenant.clone()), bytes: 6, charge: 6, arrived: 0, ready,
        }]);

        assert!(IoLane::check_queue(&mut queue, 4, Some(&tenant), 10).is_ok());
        assert!(matches!(IoLane::check_queue(&mut queue, 5, Some(&tenant), 10), Err(Error::IoLaneFull)));
        assert!(IoLane::check_queue(&mut queue, 5, Some(&other), 10).is_ok());
        assert!(IoLane::check_queue(&mut queue, 5, None, 10).is_ok());
        drop(waiting);
        assert!(IoLane::check_queue(&mut queue, 5, Some(&tenant), 10).is_ok());
        assert!(queue.is_empty());
    }

    #[test]
    fn equal_finishes_keep_the_higher_priority_request_and_its_charge() {
        let foreground = Head { finish: 12, class: 0, index: 3, charge: 19 };
        let replay = Head { finish: 12, class: 1, index: 0, charge: 5 };
        for winner in [foreground.earlier(replay), replay.earlier(foreground)] {
            assert_eq!((winner.class, winner.index, winner.charge), (0, 3, 19));
        }
    }

    #[test]
    fn a_blocked_head_yields_only_to_a_request_with_enough_reserve() {
        let lane = IoLane::new(
            Capacity::new(4, 100),
            [Capacity::new(1, 20), Capacity::default(), Capacity::new(1, 30)],
        );
        let mut state = State::default();
        let (foreground, _first) = oneshot::channel();
        let (background, _second) = oneshot::channel();
        state.classes[0].waiting.push_back(Request {
            deployment: None, bytes: 30, charge: 30, arrived: 0, ready: foreground,
        });
        state.classes[2].waiting.push_back(Request {
            deployment: None, bytes: 30, charge: 30, arrived: 0, ready: background,
        });

        assert_eq!(lane.choose(&state), Some((0, 0)));
        state.used = Capacity::new(1, 70);
        state.classes[1].used = state.used;
        assert_eq!(lane.choose(&state), Some((2, 0)));
        state.classes[2].used = Capacity::new(1, 1);
        state.used = Capacity::new(2, 71);
        assert_eq!(lane.choose(&state), None);
    }
}
