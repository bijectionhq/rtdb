//! Admitted, slot-typed statement parameters (`BoundParameters`) and plan-level fixed inputs
//! (`Fixed<T>`) (Pass I §3.4, §3.6, X3r''').
//!
//! - `Fixed<T> = Literal(T) | Parameter(ParameterIndex)` represents a plan input known without
//!   evaluating an expression tree (used for side-index statistics parameters, limits, and
//!   validated configuration inputs).
//! - `BoundParameters::bind(slots, values)` checks slot coverage, normalizes ordinary nulls,
//!   validates PATCH endpoint types and preserves surplus values.

#[path = "parameter_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parameter_step;
use parameter_step::{Input, Slot, bind_value, bound_value, covers_slots, parameter_number};

use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::LogicalType,
    value::Value,
}};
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
    /// An ordinary parameter with its planned logical type.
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
        if !covers_slots(slots.len(), values.len()) {
            return Err(Anomaly::from_code(crate::errors::MISSING_PARAMETER, format!("Expected at least {} parameter(s), got {}", slots.len(), values.len())));
        }
        let mut bound = Vec::with_capacity(values.len());
        for (idx, value) in values.into_iter().enumerate() {
            bound.push(bind_slot(idx, slots.get(idx), value)?);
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
        bound_value(&self.values, index.0).map_err(|number| {
            Anomaly::from_code(crate::errors::MISSING_PARAMETER, format!("Parameter ${number} is not bound"))
        })
    }
}

fn bind_slot(idx: usize, slot: Option<&ParameterSlot>, value: Value) -> Result<Value> {
    let slot = slot.map(|slot| match slot {
        ParameterSlot::Value(_) => Slot::Ordinary,
        ParameterSlot::PatchEndpoint => Slot::Endpoint,
    });
    let input = match value {
        Value::Null | Value::Undefined => Input::Nullish(value),
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) | Value::Timestamp { .. } => Input::Temporal(value),
        _ => Input::Other(value),
    };
    bind_value(slot, input, Value::Null).ok_or_else(|| {
        Anomaly::from_code(crate::errors::PATCH_ENDPOINT, format!("PATCH endpoint parameter ${} requires a datetime or NULL", parameter_number(idx)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_parameters_keep_their_one_based_number_even_after_the_last_slot() {
        let bound = BoundParameters::bind(&[], vec![Value::I64(4), Value::I64(8)]).unwrap();
        assert_eq!(bound.get(ParameterIndex(1)).unwrap(), &Value::I64(8));
        for (index, number) in [(2, 3u128), (usize::MAX, 1u128 << usize::BITS)] {
            let failure = bound.get(ParameterIndex(index)).unwrap_err();
            assert_eq!(failure.code, crate::errors::MISSING_PARAMETER);
            let expected = format!("Parameter ${number} is not bound");
            assert_eq!(failure.message.as_deref(), Some(expected.as_str()));
        }
    }

    #[test]
    fn only_ordinary_slots_normalize_undefined_and_the_tail_is_preserved() {
        let slots = [ParameterSlot::Value(LogicalType::Nothing), ParameterSlot::PatchEndpoint];
        assert!(BoundParameters::bind(&slots, vec![Value::Undefined]).is_err());
        let bound = BoundParameters::bind(&slots, vec![Value::Undefined, Value::Undefined, Value::Undefined, Value::I64(5)]).unwrap();
        assert_eq!(bound.values(), &[Value::Null, Value::Undefined, Value::Undefined, Value::I64(5)]);
        let exact = BoundParameters::bind(&slots, vec![Value::I64(7), Value::DateMilli(0)]).unwrap();
        assert_eq!(exact.values(), &[Value::I64(7), Value::DateMilli(0)]);
    }

    #[test]
    fn patch_endpoint_slot_refuses_non_datetime_at_bind() {
        assert!(BoundParameters::bind(&[ParameterSlot::PatchEndpoint], vec![Value::Utf8("bad".into())]).is_err());
        assert!(BoundParameters::bind(&[ParameterSlot::PatchEndpoint], vec![Value::Null]).is_ok());
        assert!(BoundParameters::bind(&[ParameterSlot::PatchEndpoint], vec![Value::DateDay(10)]).is_ok());
    }
}
