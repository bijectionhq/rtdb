//! What the kernel reports about itself: metric rows, execution and replica timings, and trace spans, as values and the traits that receive them.

mod catalog;
mod observer;
mod ports;
pub mod reclaim;
mod trace;

pub use catalog::{CatalogMetric, CatalogMetricUnit, CatalogMetrics, CatalogRows};
pub use observer::*;
pub use ports::{
    CounterCell, CounterHandle, GaugeCell, GaugeHandle, Incident, IncidentSink, InstrumentDescriptor,
    MeterProvider, MetricName, Observe, ReplicaFamilyTimers, TimerCell, TimerHandle, TraceEvent,
    format_traceparent, parse_traceparent,
};
pub use reclaim::{
    CollectionObserver, ErasureIncidentKind, NullReclaimObserver, ReclaimObserver,
    WriterIncidentKind, install_reclaim_observer,
};
pub use trace::*;

pub mod diagnostic_trace;
pub mod storage_trace;
