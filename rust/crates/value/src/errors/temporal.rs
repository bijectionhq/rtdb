//! The typed refusals raised by the calendar, timestamp reader and time zone rules.

use crate::error::{Code, IncorrectKind, Kind};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_DATE: Code = Code { detail: None, name: "rtdb.value/invalid-date", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_INSTANT: Code = Code { detail: None, name: "rtdb.value/invalid-instant", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TEMPORAL_RANGE: Code = Code { detail: None, name: "rtdb.value/invalid-temporal-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIME: Code = Code { detail: None, name: "rtdb.value/invalid-time", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIMESTAMP: Code = Code { detail: None, name: "rtdb/invalid-timestamp", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_TIMEZONE: Code = Code { detail: None, name: "rtdb/invalid-timezone", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const TIMED_LOG_CUTOFF: Code = Code { detail: None, name: "rtdb.owned/timed-log-cutoff", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const TIME_OVERFLOW: Code = Code { detail: None, name: "rtdb.value/time-overflow", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const ZONE_TIME_OVERFLOW: Code = Code { detail: None, name: "rtdb/time-overflow", kind: Kind::Incorrect(IncorrectKind::NumericValueOutOfRange) };
