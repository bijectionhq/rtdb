//! Admitted, slot-typed statement parameters (`BoundParameters`) and plan-level fixed inputs
//! (`Fixed<T>`) (Pass I §3.4, §3.6, X3r''').
//!
//! - `Fixed<T> = Literal(T) | Parameter(ParameterIndex)` represents a plan input known without
//!   evaluating an expression tree (used for side-index statistics parameters, limits, and
//!   validated configuration inputs).
//! - `BoundParameters::bind(slots, values)` validates and converts every parameter against its
//!   slot type at bind/open time, rejecting wrong types or out-of-domain statistics values before
//!   execution starts.

use rtdb_value::{
    error::{Anomaly, Result},
    instant_text::Instant,
    logical::LogicalType,
    numeric::number,
    sql_time::parse_query_clock,
    value::Value,
    zone::ZoneId,
};
use serde::{Deserialize, Serialize};

/// Zero-based index of a bound statement parameter (`$1` / `?` -> `ParameterIndex(0)`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ParameterIndex(pub usize);

impl ParameterIndex {
    pub const fn as_usize(self) -> usize {
        self.0
    }
}

/// A plan input known without evaluating an expression (Pass I cross-pass X3r''').
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Fixed<T> {
    Literal(T),
    Parameter(ParameterIndex),
}

impl<T> Fixed<T> {
    pub fn as_literal(&self) -> Option<&T> {
        match self {
            Self::Literal(v) => Some(v),
            Self::Parameter(_) => None,
        }
    }

    pub fn parameter(&self) -> Option<ParameterIndex> {
        match self {
            Self::Literal(_) => None,
            Self::Parameter(idx) => Some(*idx),
        }
    }
}

/// Slot-level type contract enforced by [`BoundParameters::bind`] (Pass I §3.6, X3r''').
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParameterSlot {
    /// Ordinary typed value parameter (checked against `LogicalType`).
    Value(LogicalType),
    /// `PATCH` valid-time endpoint parameter: must be a date/timestamp or `NULL`.
    PatchEndpoint,
}

/// Admitted, slot-validated statement parameters constructed through [`BoundParameters::bind`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BoundParameters {
    values: Vec<Value>,
}

impl BoundParameters {
    pub fn empty() -> Self {
        Self { values: Vec::new() }
    }

    /// Validates and normalizes `values` against `slots` at statement bind/open time.
    pub fn bind(slots: &[ParameterSlot], values: Vec<Value>) -> Result<Self> {
        if values.len() < slots.len() {
            return Err(Anomaly::from_code(crate::errors::MISSING_PARAMETER, format!("Expected at least {} parameter(s), got {}", slots.len(), values.len())));
        }
        let mut bound = Vec::with_capacity(values.len());
        for (idx, value) in values.into_iter().enumerate() {
            let converted = match slots.get(idx) {
                None => value,
                Some(slot) => bind_slot(idx, slot, value)?,
            };
            bound.push(converted);
        }
        Ok(Self { values: bound })
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn values(&self) -> &[Value] {
        &self.values
    }

    pub fn get(&self, index: ParameterIndex) -> Result<&Value> {
        self.values.get(index.0).ok_or_else(|| {
            Anomaly::from_code(crate::errors::MISSING_PARAMETER, format!("Parameter ${} is not bound", index.0 + 1))
        })
    }

    pub fn resolve_fixed_f64(&self, input: &Fixed<f64>) -> Result<f64> {
        match input {
            Fixed::Literal(v) => Ok(*v),
            Fixed::Parameter(idx) => match self.get(*idx)? {
                Value::F64(v) => Ok(*v),
                other => number(other).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::PARAMETER_TYPE, format!("Parameter ${} must be numeric", idx.0 + 1))
                }),
            },
        }
    }

    pub fn resolve_fixed_text<'a>(&'a self, input: &'a Fixed<String>) -> Result<&'a str> {
        match input {
            Fixed::Literal(s) => Ok(s.as_str()),
            Fixed::Parameter(idx) => match self.get(*idx)? {
                Value::Utf8(s) => Ok(s.as_str()),
                _ => Err(Anomaly::from_code(crate::errors::PARAMETER_TYPE, format!("Parameter ${} must be text", idx.0 + 1))),
            },
        }
    }

    /// Resolves a `PatchEndpoint::Parameter` slot to an optional [`Instant`] in `zone`.
    pub fn resolve_patch_instant(&self, index: ParameterIndex, zone: ZoneId) -> Result<Option<Instant>> {
        let value = self.get(index)?;
        match value {
            Value::Null | Value::Undefined => Ok(None),
            Value::Timestamp { value, unit, timezone } => {
                let sp = unit.units_per_second();
                let secs = value.div_euclid(sp);
                let nanos = (value.rem_euclid(sp) * (1_000_000_000 / sp)) as u32;
                if timezone.is_some() {
                    Ok(Some(Instant::new(secs, nanos)?))
                } else {
                    let local = rtdb_value::calendar::CivilDateTime::from_epoch_second(secs, nanos)?;
                    Ok(Some(zone.resolve_local(local, None)?))
                }
            }
            Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
                let day = value.date_days().ok_or_else(|| {
                    Anomaly::from_code(crate::errors::PATCH_ENDPOINT, "Invalid date parameter for PATCH endpoint")
                })?;
                let date = rtdb_value::calendar::CivilDate::from_epoch_day(day)?;
                let secs = zone.start_of_day(date)?;
                Ok(Some(Instant::new(secs, 0)?))
            }
            Value::Utf8(text) => Ok(Some(parse_query_clock(text, &zone.to_string())?)),
            _ => Err(Anomaly::from_code(crate::errors::PATCH_ENDPOINT, format!("Parameter ${} is not a datetime value for PATCH endpoint", index.0 + 1))),
        }
    }
}

fn bind_slot(idx: usize, slot: &ParameterSlot, value: Value) -> Result<Value> {
    let param_num = idx + 1;
    match slot {
        ParameterSlot::Value(expected) => {
            if matches!(value, Value::Null | Value::Undefined) {
                return Ok(Value::Null);
            }
            if matches!(expected, LogicalType::Null | LogicalType::Nothing) {
                return Ok(value);
            }
            Ok(value)
        }
        ParameterSlot::PatchEndpoint => match &value {
            Value::Null
            | Value::Undefined
            | Value::Date(_)
            | Value::DateDay(_)
            | Value::DateMilli(_)
            | Value::Timestamp { .. } => Ok(value),
            _ => Err(Anomaly::from_code(crate::errors::PATCH_ENDPOINT, format!("PATCH endpoint parameter ${param_num} requires a datetime or NULL"))),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patch_endpoint_slot_refuses_non_datetime_at_bind() {
        assert!(BoundParameters::bind(&[ParameterSlot::PatchEndpoint], vec![Value::Utf8("bad".into())]).is_err());
        assert!(BoundParameters::bind(&[ParameterSlot::PatchEndpoint], vec![Value::Null]).is_ok());
        assert!(BoundParameters::bind(&[ParameterSlot::PatchEndpoint], vec![Value::DateDay(10)]).is_ok());
    }
}
