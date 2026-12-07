use std::collections::BTreeMap;

use rtdb_budget::memory::MemoryBudget;
use rtdb_java_date::{DateDisplay, DateEnvironment, DateEnvironmentInput, DatePattern, LegacyTimeZone};
use rtdb_value::error::Result;

use crate::admission::Admission;

use super::{T, Time, invalid, time::decode_long};

const INSTANT_PATTERN: &str = "yyyy-MM-dd'T'HH:mm:ss.SSS-00:00";

pub(crate) fn wire_millis(tag: &str, representation: &T) -> Result<i64> {
    match (tag, representation) {
        ("m", T::Integer(millis)) => Ok(*millis),
        ("m", T::String(text)) => decode_long(text),
        ("t", T::String(text)) => match Time::read_text(tag, text)? {
            Some(Time::LegacyDate(millis)) => Ok(millis),
            _ => Err(invalid()),
        },
        _ => Err(invalid()),
    }
}

pub(crate) fn plain(millis: i64, admission: Admission<'_>) -> Result<String> {
    let budget = match admission {
        Admission::Tracked(scope) => std::sync::Arc::clone(scope.memory_budget()),
        Admission::Standalone => MemoryBudget::new(8 << 20),
    };
    let display = DateDisplay::from_zone(LegacyTimeZone::gmt(), 0, &budget)?;
    admission.reserve(display.maximum_output_bytes())?;
    display.format(millis)
}

pub(crate) fn readable(millis: i64, admission: Admission<'_>) -> Result<String> {
    let budget = match admission {
        Admission::Tracked(scope) => std::sync::Arc::clone(scope.memory_budget()),
        Admission::Standalone => MemoryBudget::new(8 << 20),
    };
    let input = DateEnvironmentInput {
        language: "en".into(),
        script: String::new(),
        region: "US".into(),
        variant: String::new(),
        unicode: BTreeMap::new(),
        timezone: "GMT".into(),
        initialized_at: 0,
        observed_at: 0,
        constructed_at: 0,
    };
    let environment = DateEnvironment::from_inputs(input, &budget)?;
    let mut pattern = DatePattern::compile(INSTANT_PATTERN, environment, true)?;
    let bound = pattern.maximum_output_bytes();
    admission.reserve(
        bound
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(128))
            .ok_or_else(crate::numeric::overflow)?,
    )?;
    let value = pattern.format(millis)?;
    let mut text = String::with_capacity(8 + value.len());
    text.push_str("#inst \"");
    text.push_str(&value);
    text.push('"');
    Ok(text)
}
