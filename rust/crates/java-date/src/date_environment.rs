use std::{collections::BTreeMap, sync::Arc};
use {rtdb_budget::memory::{MemoryBudget, MemoryReservation}, rtdb_value::error::Result};
use crate::LegacyTimeZone;
use super::{date_locale::{LocaleData, LocaleId}, date_names::{FieldNames, NameField}, date_number::DateNumber, error};

/// Explicit format locale and timezone inputs for legacy date objects.
/// Locale fields correspond to Java's FORMAT category; Unicode keys are the two-character keys such as `ca`, `nu`, `fw`, `rg`, and `tz`.
/// All timestamps are raw epoch milliseconds: initialization, CLDR name observation, and formatter construction.
/// No field is derived from the host OS.
#[derive(Clone, Debug)]
pub struct DateEnvironmentInput {
    pub language: String,
    pub script: String,
    pub region: String,
    pub variant: String,
    pub unicode: BTreeMap<String, String>,
    pub timezone: String,
    pub initialized_at: i64,
    pub observed_at: i64,
    pub constructed_at: i64,
}

/// Immutable locale/provider data shared by a group of passive formatters.
/// Construction reserves retained and temporary native allocations before resolving locale data.
/// Formatting reads these declared values without inspecting process locale or timezone state.
pub struct DateEnvironment {
    pub(super) locale: LocaleData,
    pub(super) number: DateNumber,
    pub(super) names: [FieldNames; 5],
    pub(super) default_zone: LegacyTimeZone,
    pub(super) calendar_zone: LegacyTimeZone,
    observed_at: i64,
    constructed_at: i64,
    charge: Arc<MemoryReservation>,
}

impl DateEnvironment {
    /// Consumes explicitly declared inputs and returns a shared environment retaining its allocation charges.
    /// Locale/provider errors and exhausted memory are returned before publishing any environment.
    /// Invalid legacy timezone identifiers follow Java's GMT fallback; unsupported Unicode timezone keys leave the default unchanged.
    /// Combined text input is limited to 4096 bytes; locale components and extensions together are limited to 1024 ASCII bytes.
    /// Fixed observation and construction timestamps are reused for every formatter built from this environment.
    pub fn from_inputs(input: DateEnvironmentInput, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let size = [&input.language, &input.script, &input.region, &input.variant, &input.timezone].into_iter()
            .chain(input.unicode.iter().flat_map(|(key, value)| [key, value]))
            .try_fold(0usize, |size, value| size.checked_add(value.len()).ok_or_else(overflow))?;
        if size > 4096 { return Err(error("invalid-date-locale", "Date environment exceeds its input byte bound")); }
        let bound = size.checked_mul(size).and_then(|size| size.checked_mul(128)).and_then(|size| size.checked_add(1 << 20)).ok_or_else(overflow)?;
        let locale_charge = memory.reserve(bound)?;
        let locale = LocaleData::new(LocaleId::from_parts(&input.language, &input.script, &input.region, &input.variant, input.unicode)?)?;
        let number = DateNumber::new(&locale)?;
        let names = [NameField::Era, NameField::Year, NameField::Month, NameField::Weekday, NameField::AmPm].map(|field| FieldNames::new(&locale, field));
        let default_zone = LegacyTimeZone::parse(&input.timezone)?;
        let calendar_zone = locale.locale.extensions.get("tz").and_then(|key| super::locale_data::canonical_zone(key)).map_or(Ok(default_zone), LegacyTimeZone::parse)?;
        Ok(Arc::new(Self {
            locale, number, names, default_zone, calendar_zone,
            observed_at: input.observed_at,
            constructed_at: input.constructed_at,
            charge: locale_charge,
        }))
    }

    pub(super) fn names(&self, field: NameField) -> &FieldNames {
        &self.names[match field { NameField::Era => 0, NameField::Year => 1, NameField::Month => 2, NameField::Weekday => 3, NameField::AmPm => 4 }]
    }

    pub(super) fn memory(&self) -> &Arc<MemoryBudget> { self.charge.budget() }

    /// Reserves memory in the environment's budget for state retained by a caller.
    pub fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>> {
        self.charge.budget().reserve(bytes)
    }

    pub(super) fn constructed_at(&self) -> i64 { self.constructed_at }
    pub(super) fn observed_at(&self) -> i64 { self.observed_at }
}

fn overflow() -> rtdb_value::error::Anomaly { error("allocation-overflow", "Date environment allocation exceeds range") }

#[cfg(test)]
mod tests {
    use super::*;
    fn input() -> DateEnvironmentInput {
        DateEnvironmentInput {
            language: "en".into(), script: String::new(), region: "US".into(), variant: String::new(),
            unicode: BTreeMap::new(), timezone: "Europe/Paris".into(),
            initialized_at: 1_600_000_000_000, observed_at: 1_600_000_000_000, constructed_at: 1_600_000_000_000,
        }
    }

    #[test]
    fn environment_clones_share_retained_provider_data_and_release_their_charge() {
        let memory = MemoryBudget::new(256 << 20);
        let environment = DateEnvironment::from_inputs(input(), &memory).unwrap();
        let retained = memory.used_bytes();
        assert!(retained > 0);
        let clone = Arc::clone(&environment);
        drop(environment);
        assert_eq!(memory.used_bytes(), retained);
        assert_eq!(clone.default_zone.to_string(), "Europe/Paris");
        drop(clone);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn locale_calendar_timezone_override_keeps_process_default_separate() {
        let memory = MemoryBudget::new(256 << 20);
        let mut input = input();
        input.unicode.insert("tz".into(), "usnyc".into());
        let environment = DateEnvironment::from_inputs(input, &memory).unwrap();
        assert_eq!(environment.default_zone.to_string(), "Europe/Paris");
        assert_eq!(environment.calendar_zone.to_string(), "America/New_York");
    }

    #[test]
    fn constructed_at_determines_two_digit_year_pivot() {
        let midnight = |year| rtdb_value::calendar::CivilDate::from_ymd(year, 6, 18).unwrap().epoch_day() * 86_400_000;
        let memory = MemoryBudget::new(256 << 20);
        let mut first_input = input();
        first_input.timezone = "UTC".into();
        first_input.constructed_at = midnight(2020);
        let first_env = DateEnvironment::from_inputs(first_input.clone(), &memory).unwrap();
        let mut first = super::super::date_pattern::DatePattern::compile("yy-MM-dd", first_env, true).unwrap();

        let mut second_input = first_input;
        second_input.constructed_at = midnight(2021);
        let second_env = DateEnvironment::from_inputs(second_input, &memory).unwrap();
        let mut second = super::super::date_pattern::DatePattern::compile("yy-MM-dd", second_env, true).unwrap();

        assert_eq!(first.read("40-06-18").unwrap(), midnight(1940));
        assert_eq!(second.read("40-06-18").unwrap(), midnight(2040));
    }
}
