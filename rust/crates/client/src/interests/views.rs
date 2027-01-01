//! A subscription owns at most one cached answer. Its timer owns no answer and drives no feed.
use std::{sync::Arc, time::Duration};

use bijection_effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_client_api::{Anomaly, CursorEnd, Cut, ReadAt, ReadRequest, Version, ViewPage, ViewRequest};
use rtdb_effects::{HeldSince, task::TaskGroup};
use rtdb_value::error::public;

use super::{InterestHub, Subscription, Wake, interests_step as step};
use step::{HeadReply, PriorHead, Refresh, SampleAge, ViewCut};
use crate::answers::{invalid, malformed};

const VIEW_WATCH: Duration = Duration::from_secs(5);

async fn expired(clock: &dyn Monotonic, started: HeldSince, lifetime: Duration) {
    while let Some(end) = started.until(lifetime, clock) {
        let watch = clock.now().saturating_add(VIEW_WATCH);
        clock.sleep_until(step::next_view_check(end, watch, end.cmp(&watch))).await;
    }
}

/// The timer and the reader enforce the same exclusive deadline. An outstanding reader keeps its own reference.
pub struct Perishable<T> {
    value: Arc<Mutex<Option<Arc<T>>>>,
    clock: Arc<dyn Monotonic>,
    started: HeldSince,
    lifetime: Duration,
    _timer: TaskGroup,
}

impl<T: Send + Sync + 'static> Perishable<T> {
    fn new(clock: Arc<dyn Monotonic>, value: Arc<T>, lifetime: Duration) -> Result<Self, Anomaly> {
        let timer = TaskGroup::capture().ok_or_else(|| invalid("Expiring copies require a runtime"))?;
        let started = HeldSince::now(clock.as_ref());
        deadline(started.tick(), lifetime)?;
        let value = Arc::new(Mutex::new(Some(value)));
        let weak = Arc::downgrade(&value);
        let wait = clock.clone();
        timer.start(async move {
            expired(wait.as_ref(), started, lifetime).await;
            if let Some(cell) = weak.upgrade() { cell.lock().take(); }
        });
        Ok(Self { value, clock, started, lifetime, _timer: timer })
    }

    pub fn current(&self) -> Option<Arc<T>> {
        let mut held = self.value.lock();
        if self.started.until(self.lifetime, self.clock.as_ref()).is_none() { held.take(); }
        held.clone()
    }
}

fn deadline(now: Tick, span: Duration) -> Result<Tick, Anomaly> {
    if !step::live_interval(span.as_nanos()) { return Err(invalid("The interval must be positive")); }
    now.into_std().checked_add(span).map(Tick::from_std).ok_or_else(|| invalid("The deadline is out of range"))
}

impl InterestHub {
    pub fn perishable<T: Send + Sync + 'static>(&self, value: T, lifetime: Duration) -> Result<Perishable<T>, Anomaly> {
        Perishable::new(self.0.effects.clock.clone(), Arc::new(value), lifetime)
    }

    /// The first answer is at the requested cut. Each change, restore, replay loss or deadline requires a fresh head.
    pub fn subscribe_view(&self, request: ViewRequest, lifetime: Duration) -> Result<ViewSubscription, Anomaly> {
        deadline(self.0.effects.clock.now(), lifetime)?;
        let selection = request.selection()?;
        Ok(ViewSubscription {
            hub: self.clone(), subscription: self.subscribe([selection], Version(0)),
            state: ViewState::Read(request.at), request, lifetime,
        })
    }

    /// Sample immediately and thereafter at the given cadence. Concurrent watchers share each head read.
    pub fn watch_head(&self, period: Duration) -> Result<HeadWatch, Anomaly> {
        deadline(self.0.effects.clock.now(), period)?;
        Ok(HeadWatch { hub: self.clone(), period, seen: None })
    }
}

enum ViewState {
    Read(ReadAt),
    Live(Perishable<ViewPage>, Version),
}

pub struct ViewSubscription {
    hub: InterestHub,
    subscription: Subscription,
    request: ViewRequest,
    state: ViewState,
    lifetime: Duration,
}

impl ViewSubscription {
    pub fn current(&self) -> Option<Arc<ViewPage>> {
        match &self.state {
            ViewState::Live(copy, _) => copy.current(),
            ViewState::Read(_) => None,
        }
    }

    async fn refresh_at(&mut self) -> Result<ReadAt, Anomaly> {
        let clock = &self.hub.0.effects.clock;
        let (copy, version) = match &self.state {
            ViewState::Read(at) => return Ok(*at),
            ViewState::Live(copy, version) => (copy, *version),
        };
        let reason = tokio::select! {
            biased;
            () = expired(clock.as_ref(), copy.started, copy.lifetime) => Refresh::Deadline,
            wake = self.subscription.wake() => match wake? {
                Wake::Touched(touched) => Refresh::Touched(touched.at.basis.version().0),
                Wake::Ended(CursorEnd::Restored(marker)) => Refresh::Restored(marker.at.0),
                Wake::Ended(CursorEnd::Expired(rebuild)) => Refresh::Expired(rebuild.at_least.map(|at| at.0)),
            },
        };
        Ok(step::refresh_floor(version.0, reason).map_or(ReadAt::Head, |at| ReadAt::AtLeast(Version(at))))
    }

    /// Cancellation during refresh preserves the required read, even after the wake has been consumed.
    pub async fn next(&mut self) -> Result<Arc<ViewPage>, Anomaly> {
        let at = self.refresh_at().await?;
        let clock = &self.hub.0.effects.clock;
        self.state = ViewState::Read(at);
        self.request.at = at;
        let page = Arc::new(self.hub.0.source.read_view(&self.request).await?);
        let version = page.cut.basis.version();
        let requested = match at {
            ReadAt::Head => ViewCut::Head,
            ReadAt::AtLeast(minimum) => ViewCut::AtLeast(minimum.0),
            ReadAt::Exact(requested) => ViewCut::Exact(requested.0),
        };
        if !step::admits_view(page.cut.basis.database == self.hub.database_id(), requested, version.0) {
            return Err(malformed());
        }
        let copy = Perishable::new(clock.clone(), page.clone(), self.lifetime)?;
        self.subscription.rearm(version);
        self.state = ViewState::Live(copy, version);
        Ok(page)
    }
}

/// A head observation includes quiet commits and changes outside all registered selections.
pub struct HeadWatch {
    hub: InterestHub,
    period: Duration,
    seen: Option<(Tick, Cut)>,
}

impl HeadWatch {
    pub async fn next(&mut self) -> Result<Cut, Anomaly> {
        loop {
            let sample = self.next_sample().await?;
            let earlier = self.seen.replace(sample);
            if earlier.is_none_or(|(_, cut)| cut != sample.1) { return Ok(sample.1); }
        }
    }

    /// The sample that is due one period after the one that was seen. The first one is due at once.
    async fn next_sample(&self) -> Result<(Tick, Cut), Anomaly> {
        let due = self.seen.map(|(at, _)| deadline(at, self.period)).transpose()?;
        if let Some(due) = due { self.hub.0.effects.clock.sleep_until(due).await; }
        self.sample(due).await
    }

    async fn sample(&self, due: Option<Tick>) -> Result<(Tick, Cut), Anomaly> {
        let hub = &self.hub.0;
        let clock = &hub.effects.clock;
        let mut last = hub.head.lock().await;
        if let Some(sample) = *last {
            let age = match due {
                None => SampleAge::Initial {
                    elapsed: clock.now().saturating_duration_since(sample.0).as_nanos(),
                    period: self.period.as_nanos(),
                },
                Some(at) => SampleAge::Scheduled { remaining: at.saturating_duration_since(sample.0).as_nanos() },
            };
            if step::reuse_sample(age) { return Ok(sample); }
        }
        let page = hub.source.read(&ReadRequest::default()).await?;
        let prior = (*last).map(|(_, cut)| PriorHead {
            version: cut.basis.version().0,
            same_basis: page.cut.basis == cut.basis,
            same_time: page.cut.timestamp == cut.timestamp,
        });
        let local = page.cut.basis.database == hub.source.id();
        match step::head_reply(local, page.answers.len(), page.cut.basis.version().0, prior) {
            HeadReply::Malformed => return Err(malformed()),
            HeadReply::Regressed => return Err(Anomaly::from_code(public::REGRESSED.code(), "The database head contradicts an earlier cut")),
            HeadReply::Accept => {}
        }
        let sample = (clock.now(), page.cut);
        *last = Some(sample);
        Ok(sample)
    }
}
