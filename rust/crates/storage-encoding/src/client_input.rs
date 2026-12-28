//! Refusal of client parameters and the common diagnostic for scalar and column input.

use {crate::coercion::{Entering, Refusal, refusal}, rtdb_value::error::Anomaly};
#[cfg(feature = "owned")]
use {crate::{coercion::Width, value::Value}, rtdb_value::error::Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parameter_step;

#[path = "client_input_w43_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod client_input_w43_step;

/// Refuses a parameter of an SQL or XTQL statement that holds an unsigned integer above the largest signed integer of its
/// width.
#[cfg(feature = "owned")]
pub fn validate_client_parameters(parameters: &[Value]) -> Result<()> {
    parameters.iter().enumerate().try_for_each(|(index, parameter)| match first_refused(parameter) {
        Some(refused) => Err(refused.at(&format!("Parameter {}", index + 1))),
        None => Ok(()),
    })
}

pub struct Refused { entering: Entering, why: Refusal }

impl Refused {
    pub fn at(&self, place: &str) -> Anomaly {
        Anomaly::from_code(self.why.code(), match self.entering {
            Entering::Unsigned { value, width } => {
                let bits = client_input_w43_step::unsigned_bits(width);
                format!("{place} holds {value}, which is above the largest signed integer of {bits} bits")
            }
            Entering::Integer { value, .. } => format!("{place} holds {value}, which its type cannot hold"),
            Entering::LocalTime { ticks, .. } =>
                format!("{place} holds a local time {ticks} seconds from 1970, which is outside the ISO proleptic Gregorian calendar"),
        })
    }
}

pub fn judged(entering: Entering) -> Option<Refused> {
    let (entering, why) = parameter_step::with_cause(entering, refusal(entering))?;
    Some(Refused { entering, why })
}

/// The first refused part of `value`.
#[cfg(feature = "owned")]
fn first_refused(value: &Value) -> Option<Refused> {
    let entering = match value {
        Value::U8(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W8 },
        Value::U16(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W16 },
        Value::U32(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W32 },
        Value::U64(value) => Entering::Unsigned { value: *value, width: Width::W64 },
        _ => return nested_refusal(value),
    };
    judged(entering)
}

#[cfg(feature = "owned")]
fn nested_refusal(value: &Value) -> Option<Refused> {
    match value {
        Value::List(items) | Value::FixedSizeList(items) => items.iter().find_map(|item| first_refused(&item)),
        Value::Set(items) => items.iter().find_map(first_refused),
        Value::Struct(cells) => cells.values().find_map(first_refused),
        Value::Map { entries, .. } => entries.iter()
            .find_map(|(key, value)| first_refused(key).or_else(|| first_refused(value))),
        _ => None,
    }
}
