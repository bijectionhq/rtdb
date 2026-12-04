//! What the kernel reports about itself: metric rows, execution and replica timings, and trace spans, as values and the traits that receive them.

mod catalog;
mod observer;
mod trace;

pub use catalog::{CatalogMetric, CatalogMetricUnit, CatalogMetrics, CatalogRows};
pub use observer::*;
pub use trace::*;

pub mod diagnostic_trace;
pub mod storage_trace;
