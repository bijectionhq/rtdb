use std::{
    future::{Future, poll_fn},
    num::NonZeroU64,
    pin::Pin,
    sync::Arc,
    task::Poll,
};

use rtdb_metrics::ThreadCpuMeter;
use rtdb_types::{Anomaly, AnomalyKind, Result};

#[derive(Default)]
pub struct QueryCpu {
    meter: ThreadCpuMeter,
}

impl QueryCpu {
    pub fn limited(millis_per_second: u64) -> Result<Arc<Self>> {
        let allowance = millis_per_second.checked_mul(1_000_000).and_then(NonZeroU64::new)
            .ok_or_else(|| Anomaly::incorrect("rtdb/query-cpu-limit", "The query CPU allowance must be positive and representable"))?;
        let meter = ThreadCpuMeter::limited(allowance)
            .ok_or_else(|| Anomaly::unsupported("rtdb/query-cpu-limit", "This worker cannot measure thread CPU time"))?;
        Ok(Arc::new(Self { meter }))
    }

    pub fn recent_millis(&self) -> u64 { self.meter.recent_millis() }
    pub fn observe(&self) -> Option<u64> { self.meter.observe() }
    pub fn is_observed(&self) -> bool { self.meter.is_observed() }
}

pub(crate) fn measure<T>(counter: Arc<QueryCpu>, mut work: Pin<&mut impl Future<Output = Result<T>>>) -> impl Future<Output = Result<T>> + '_ {
    poll_fn(move |context| {
        counter.meter.measure(|| work.as_mut().poll(context)).unwrap_or_else(|| {
            Poll::Ready(Err(Anomaly::incorrect("rtdb/query-cpu-exhausted", "The database used its query CPU allowance")
                .with_kind(AnomalyKind::ResourceExhausted)))
        })
    })
}
