//! A subscription owns at most one cached answer. Its timer owns no answer and drives no feed.
use std::{sync::Arc, time::Duration};

use bijection_effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_client_api::{Anomaly, CursorEnd, Cut, ReadAt, ReadRequest, Version, ViewPage, ViewRequest};
use rtdb_effects::task::TaskGroup;
use rtdb_value::error::public;

use super::{InterestHub, Subscription, Wake};
use crate::answers::{invalid, malformed};

/// The timer and the reader enforce the same exclusive deadline. An outstanding reader keeps its own reference.
pub struct Perishable<T> {
    value: Arc<Mutex<Option<Arc<T>>>>,
    clock: Arc<dyn Monotonic>,
    ends: Tick,
    _timer: TaskGroup,
}

impl<T: Send + Sync + 'static> Perishable<T> {
    fn new(clock: Arc<dyn Monotonic>, value: Arc<T>, lifetime: Duration) -> Result<Self, Anomaly> {
        let timer = TaskGroup::capture().ok_or_else(|| invalid("Expiring copies require a runtime"))?;
        let ends = deadline(clock.now(), lifetime)?;
        let value = Arc::new(Mutex::new(Some(value)));
        let weak = Arc::downgrade(&value);
        let wait = clock.clone();
        timer.start(async move {
            wait.sleep_until(ends).await;
            if let Some(cell) = weak.upgrade() { cell.lock().take(); }
        });
        Ok(Self { value, clock, ends, _timer: timer })
    }

    pub fn current(&self) -> Option<Arc<T>> {
        let mut held = self.value.lock();
        if self.clock.now() >= self.ends { held.take(); }
        held.clone()
    }
}

fn deadline(now: Tick, span: Duration) -> Result<Tick, Anomaly> {
    if span.is_zero() { return Err(invalid("The interval must be positive")); }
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

    /// Cancellation during refresh preserves the required read, even after the wake has been consumed.
    pub async fn next(&mut self) -> Result<Arc<ViewPage>, Anomaly> {
        let clock = &self.hub.0.effects.clock;
        let at = match &self.state {
            ViewState::Read(at) => *at,
            ViewState::Live(copy, version) => tokio::select! {
                biased;
                () = clock.sleep_until(copy.ends) => ReadAt::AtLeast(*version),
                wake = self.subscription.wake() => match wake? {
                    Wake::Touched(touched) => ReadAt::AtLeast(touched.at.basis.version()),
                    Wake::Ended(CursorEnd::Restored(marker)) => ReadAt::AtLeast(marker.at),
                    Wake::Ended(CursorEnd::Expired(rebuild)) => rebuild.at_least.map_or(ReadAt::Head, ReadAt::AtLeast),
                },
            },
        };
        self.state = ViewState::Read(at);
        self.request.at = at;
        let page = Arc::new(self.hub.0.source.read_view(&self.request).await?);
        let version = page.cut.basis.version();
        let correct_cut = match at {
            ReadAt::Head => true,
            ReadAt::AtLeast(minimum) => version >= minimum,
            ReadAt::Exact(requested) => version == requested,
        };
        if page.cut.basis.database != self.hub.database_id() || !correct_cut { return Err(malformed()); }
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
        let hub = &self.hub.0;
        let clock = &hub.effects.clock;
        loop {
            let due = self.seen.map(|(at, _)| deadline(at, self.period)).transpose()?;
            if let Some(due) = due { clock.sleep_until(due).await; }
            let mut last = hub.head.lock().await;
            let sample = match *last {
                Some(sample) if due.map_or_else(|| clock.now().saturating_duration_since(sample.0) < self.period, |due| sample.0 >= due) => sample,
                prior => {
                    let page = hub.source.read(&ReadRequest::default()).await?;
                    if !page.answers.is_empty() || page.cut.basis.database != hub.source.id() { return Err(malformed()); }
                    if let Some((_, cut)) = prior && (page.cut.basis.version() < cut.basis.version()
                        || (page.cut.basis == cut.basis && page.cut.timestamp != cut.timestamp))
                    {
                        return Err(Anomaly::from_code(public::REGRESSED.code(), "The database head contradicts an earlier cut"));
                    }
                    let sample = (clock.now(), page.cut);
                    *last = Some(sample);
                    sample
                }
            };
            let earlier = self.seen.replace(sample);
            if earlier.is_none_or(|(_, cut)| cut != sample.1) { return Ok(sample.1); }
        }
    }
}
