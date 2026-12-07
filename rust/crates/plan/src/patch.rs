//! Typed `PatchGaps` endpoints built by front ends (Pass I §3.6, M23, I08-27).
//!
//! No `Value::Keyword("now")` sentinel, no `from_expr`, and no `Null`/`false` fallback.

use rtdb_value::{
    calendar::{CivilDate, CivilDateTime},
    error::{Anomaly, Result},
    instant_text::Instant,
    logical::{LogicalType, ScalarType, TimeUnit},
    timestamp::Timestamp,
    value::Value,
    zone::ZoneId,
};
use serde::{Deserialize, Serialize};

use crate::{Expr, parameters::ParameterIndex};

/// Zone-independent typed datetime literal carried on [`PatchEndpoint::At`].
/// Civil dates and local timestamps resolve against the run's session zone at execution time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PatchDateTime {
    Instant(Instant),
    Date { epoch_day: i64 },
    LocalDateTime { epoch_day: i64, nano_of_day: u64 },
}

impl PatchDateTime {
    pub const fn from_instant(instant: Instant) -> Self {
        Self::Instant(instant)
    }

    pub fn from_timestamp(timestamp: Timestamp) -> Self {
        Self::Instant(Instant::from(timestamp))
    }

    pub const fn from_date(date: CivilDate) -> Self {
        Self::Date { epoch_day: date.epoch_day() }
    }

    pub const fn from_local_datetime(dt: CivilDateTime) -> Self {
        Self::LocalDateTime {
            epoch_day: dt.date().epoch_day(),
            nano_of_day: dt.nano_of_day(),
        }
    }

    /// Converts a temporal [`Value`] literal (`Date`, `DateDay`, `DateMilli`, `Timestamp`) into a
    /// typed [`PatchDateTime`]. Rejects non-temporal values with `rtdb.plan/patch-endpoint`.
    pub fn from_value(value: &Value) -> Result<Self> {
        match value {
            Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
                let day = value.date_days().ok_or_else(invalid_endpoint)?;
                let date = CivilDate::from_epoch_day(day)?;
                Ok(Self::from_date(date))
            }
            Value::Timestamp { value, unit, timezone } => {
                let sp = unit.units_per_second();
                let secs = value.div_euclid(sp);
                let nanos = (value.rem_euclid(sp) * (1_000_000_000 / sp)) as u32;
                if timezone.is_some() {
                    Ok(Self::Instant(Instant::new(secs, nanos)?))
                } else {
                    let local = CivilDateTime::from_epoch_second(secs, nanos)?;
                    Ok(Self::from_local_datetime(local))
                }
            }
            _ => Err(invalid_endpoint()),
        }
    }

    /// Resolves this typed datetime to a concrete [`Instant`] under the run's session `zone`.
    pub fn resolve(self, zone: ZoneId) -> Result<Instant> {
        match self {
            Self::Instant(instant) => Ok(instant),
            Self::Date { epoch_day } => {
                let date = CivilDate::from_epoch_day(epoch_day)?;
                let secs = zone.start_of_day(date)?;
                Instant::new(secs, 0)
            }
            Self::LocalDateTime { epoch_day, nano_of_day } => {
                let date = CivilDate::from_epoch_day(epoch_day)?;
                let local = CivilDateTime::new(date, nano_of_day)?;
                zone.resolve_local(local, None)
            }
        }
    }

    /// Converts this typed datetime back to an [`Expr`] for temporal scan filters / projections.
    pub fn to_expr(self) -> Expr {
        match self {
            Self::Instant(instant) => {
                let micros = instant
                    .as_micros()
                    .map(|t| t.0)
                    .unwrap_or(if instant.seconds() < 0 { i64::MIN } else { i64::MAX });
                Expr::Literal(Value::Timestamp {
                    value: micros,
                    unit: TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                })
            }
            Self::Date { epoch_day } => {
                if let Ok(days) = i32::try_from(epoch_day) {
                    Expr::Literal(Value::DateDay(days))
                } else {
                    Expr::Literal(Value::DateMilli(epoch_day.saturating_mul(86_400_000)))
                }
            }
            Self::LocalDateTime { epoch_day, nano_of_day } => {
                let secs = epoch_day.saturating_mul(86_400).saturating_add((nano_of_day / 1_000_000_000) as i64);
                let micros = secs.saturating_mul(1_000_000).saturating_add(((nano_of_day % 1_000_000_000) / 1_000) as i64);
                Expr::Literal(Value::Timestamp {
                    value: micros,
                    unit: TimeUnit::Microsecond,
                    timezone: None,
                })
            }
        }
    }
}

/// Owned, typed `PatchGaps` endpoint built by front ends (Pass I §3.6, M23).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PatchEndpoint {
    Default,
    CurrentTime,
    At(PatchDateTime),
    Parameter(ParameterIndex),
}

impl PatchEndpoint {
    pub fn at_timestamp(timestamp: Timestamp) -> Self {
        Self::At(PatchDateTime::from_timestamp(timestamp))
    }

    pub const fn at_instant(instant: Instant) -> Self {
        Self::At(PatchDateTime::from_instant(instant))
    }

    pub const fn at_date(date: CivilDate) -> Self {
        Self::At(PatchDateTime::from_date(date))
    }

    pub const fn parameter(index: usize) -> Self {
        Self::Parameter(ParameterIndex(index))
    }

    /// Converts this endpoint into an expression for downstream temporal scan bounds / COALESCE.
    pub fn to_expr(self, lower: bool) -> Expr {
        let instant_type = LogicalType::Scalar(ScalarType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        });
        match self {
            Self::Default if !lower => Expr::Literal(Value::Timestamp {
                value: i64::MAX,
                unit: TimeUnit::Microsecond,
                timezone: Some("UTC".into()),
            }),
            Self::Default | Self::CurrentTime => Expr::call(crate::ScalarId::CurrentTimestamp, vec![])
                .unwrap_or_else(|_| Expr::Literal(Value::Timestamp {
                    value: 0,
                    unit: TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                })),
            Self::At(dt) => dt.to_expr(),
            Self::Parameter(idx) => Expr::Parameter {
                index: idx.0,
                data_type: LogicalType::Nothing,
            },
        }
    }
}

fn invalid_endpoint() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.plan/patch-endpoint",
        "Patch gap endpoints require a datetime literal, parameter or current timestamp",
    )
}
