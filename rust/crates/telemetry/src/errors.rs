//! The error codes `rtdb-telemetry` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, IncorrectKind, Kind, UnavailableKind, UnsupportedKind};

#[cfg(feature = "cloudwatch")]
pub(crate) const CLOUDWATCH_EXPORT: Code = Code::new("rtdb.metrics/cloudwatch-export", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg(not(feature = "cloudwatch"))]
pub(crate) const CLOUDWATCH_NOT_COMPILED: Code = Code::new("rtdb.metrics/cloudwatch-not-compiled", Kind::Unsupported(UnsupportedKind::Unsupported));
#[cfg(any(feature = "cloudwatch", test))]
pub(crate) const EXPORT_SIZE: Code = Code::new("rtdb.metrics/export-size", Kind::Incorrect(IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::Program)));
pub(crate) const FORMAT: Code = Code::new("rtdb.logging/format", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const JSON_TEMPLATE: Code = Code::new("rtdb.logging/json-template", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const LEVEL: Code = Code::new("rtdb.logging/level", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const METRICS_EXPORT: Code = Code::new("rtdb.metrics/export", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const TRACING_EXPORT: Code = Code::new("rtdb.tracing/export", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const UNAVAILABLE: Code = Code::new("rtdb.tracing/unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
