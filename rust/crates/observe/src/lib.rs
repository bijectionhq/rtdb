//! What the kernel reports about itself: metric rows, execution and replica timings, and trace spans, as values and the traits that receive them.
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod catalog;
mod observer;
mod ports;
pub mod recording;
mod trace;
pub mod errors;

pub use catalog::{CatalogMetric, CatalogMetricUnit, CatalogMetrics, CatalogRows};
pub use observer::*;
pub use ports::{
    CounterCell, CounterHandle, GaugeCell, GaugeHandle, Incident, IncidentSink, InstrumentDescriptor,
    MeterProvider, MetricName, Observe, ReplicaFamilyTimers, TimerCell, TimerHandle,
    format_traceparent, parse_traceparent,
};
pub use trace::*;
