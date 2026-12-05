use std::sync::{Arc, LazyLock, Mutex, OnceLock};

use rtdb_java_date::{DateClock, DateDisplay, DateEnvironment, DateEnvironmentInput, DatePattern, DatePlatform};
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::memory::MemoryBudget};

use crate::admission::Admission;

use super::{T, Time, invalid, time::decode_long};

pub(crate) const HOST_CAPTURE: bool = cfg!(any(target_os = "linux", target_os = "macos"));
const INSTANT_PATTERN: &str = "yyyy-MM-dd'T'HH:mm:ss.SSS-00:00";
static MEMORY: LazyLock<Arc<MemoryBudget>> = LazyLock::new(|| MemoryBudget::new(16 << 20));
static INITIALIZATION: Mutex<()> = Mutex::new(());
static DISPLAY: OnceLock<DateDisplay> = OnceLock::new();
static FIXED_DISPLAY: OnceLock<DateDisplay> = OnceLock::new();
static FIXED_PRINTED: OnceLock<Mutex<DatePattern>> = OnceLock::new();
static PRINTED: OnceLock<Mutex<DatePattern>> = OnceLock::new();

static PLATFORM: OnceLock<(Arc<dyn DatePlatform>, Arc<dyn DateClock>)> = OnceLock::new();

pub fn install_date_platform(platform: Arc<dyn DatePlatform>, clock: Arc<dyn DateClock>, language: Result<String>) {
    super::super::string::set_case_language(language);
    let _ = PLATFORM.set((platform, clock));
}

struct FixedDates;

impl DatePlatform for FixedDates {
    fn inputs(&self, initialized_at: i64, observed_at: i64) -> Result<DateEnvironmentInput> {
        Ok(DateEnvironmentInput {
            language: "en".into(), region: "US".into(), script: String::new(), variant: String::new(),
            unicode: Default::default(), timezone: self.timezone(observed_at)?,
            initialized_at, observed_at, constructed_at: observed_at,
        })
    }

    fn timezone(&self, _: i64) -> Result<String> { Ok("GMT".into()) }
}

impl DateClock for FixedDates {
    fn now_millis(&self) -> i64 { 0 }
}

fn platform(host: Option<&'static (Arc<dyn DatePlatform>, Arc<dyn DateClock>)>) -> (&'static dyn DatePlatform, Arc<dyn DateClock>) {
    host.map_or_else(
        || (&FixedDates as &dyn DatePlatform, Arc::new(FixedDates) as Arc<dyn DateClock>),
        |(platform, clock)| (platform.as_ref(), Arc::clone(clock)),
    )
}

fn captured<T>(slot: &'static OnceLock<T>, initialize: impl FnOnce() -> Result<T>) -> Result<&'static T> {
    if let Some(value) = slot.get() { return Ok(value); }
    let _initializing = INITIALIZATION.lock().map_err(|_| lock_error())?;
    if let Some(value) = slot.get() { return Ok(value); }
    let value = initialize()?;
    Ok(slot.get_or_init(|| value))
}

fn lock_error() -> Anomaly {
    Anomaly::fault("xtdb.expression/transit-date-text", "The process Date formatter lock was poisoned")
}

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
    let host = PLATFORM.get();
    let slot = if host.is_some() { &DISPLAY } else { &FIXED_DISPLAY };
    let display = captured(slot, || {
        let (platform, clock) = platform(host);
        DateDisplay::capture(platform, clock.now_millis(), &MEMORY)
    })?;
    admission.reserve(display.maximum_output_bytes())?;
    display.format(millis)
}

pub(crate) fn readable(millis: i64, admission: Admission<'_>) -> Result<String> {
    let host = PLATFORM.get();
    let slot = if host.is_some() { &PRINTED } else { &FIXED_PRINTED };
    let pattern = captured(slot, || {
        let (platform, clock) = platform(host);
        let environment = DateEnvironment::capture(platform, &MEMORY, clock.now_millis(), clock)?;
        Ok(Mutex::new(DatePattern::compile(INSTANT_PATTERN, environment, true)?))
    })?;
    let mut pattern = pattern.lock().map_err(|_| lock_error())?;
    let bound = pattern.maximum_output_bytes();
    admission.reserve(bound.checked_mul(2).and_then(|bytes| bytes.checked_add(128)).ok_or_else(crate::numeric::overflow)?)?;
    let value = pattern.format(millis)?;
    let mut text = String::with_capacity(8 + value.len());
    text.push_str("#inst \"");
    text.push_str(&value);
    text.push('"');
    Ok(text)
}
